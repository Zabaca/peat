# Moving the store

Everything Peat keeps lives in one object store: the databases' pages, the write-ahead log and the copy of the controller's records. To
put it somewhere else (a store closer to the machines, a different provider, a store of your own behind a certificate of your own) the
platform is stopped, the store's contents are copied, and the platform is started on the new one.

Peat does the stopping and the starting. The copy is yours, because only you know where the data is going.

## Why it has to be stopped

A pageserver that started on a new store would read indexes the old one has since moved past, and a safekeeper's log would be sent to a
bucket that does not hold what came before it. So every piece that writes to the store ends first, and every piece starts together
after. A change to the store in the Platform is refused while the platform runs: the Platform keeps its own settings until it is stopped,
and says so in its status.

## 1. Stop the platform

```sh
kubectl patch platform peat --type merge -p '{"spec":{"stopped":true}}'
kubectl get platform peat -w
```

The platform reads `Stopping`, then `Stopped`. The order is fixed: the gateways (new connections are refused, open ones end), the
control layer, every compute (each database is put to sleep by Postgres's own shutdown, so everything acknowledged is with the
safekeepers), the storage controller, each pageserver (it flushes and uploads what it holds before it ends, and has five minutes to), and
last the safekeepers, whose disks keep their data. `kubectl get platform peat -o jsonpath='{.status.stop}'` says which step it is at.

Nothing is deleted. The disks, the Platform's objects and the databases' own objects stay; a Database reads asleep. If an upgrade or a
change of settings is under way, the stop waits for it and says so.

A stop of a small platform takes about two minutes, most of it the pieces' own shutdown (a pageserver has up to five minutes to upload what
it holds, so a platform with a large backlog takes longer).

## 2. Copy the store

With the platform `Stopped`, nothing writes to the old store. Copy every object to the new one, keeping its key:

```sh
rclone sync old:peat-data new:peat-data
```

Any tool that copies objects with their keys works (`rclone`, `mc mirror`, `aws s3 sync`). If the platform uses one bucket for each
piece (`objectStore.pageservers`, `safekeepers`, `records`), copy each. Check the count and the sizes on both sides before going on.
Keep the old store until the platform has run on the new one.

## 3. Name the new store

While the platform is stopped, change the store in the Platform. Everything that is about the store can change now: the endpoint, the
region, the bucket or buckets, the Secrets that hold the keys, and the store's authority.

```sh
kubectl patch platform peat --type merge -p '{"spec":{"objectStore":{
  "endpoint":"https://store.internal.example:9000",
  "bucket":"peat-data",
  "credentialsSecret":"peat-store-new",
  "ca":{"configMap":"peat-store-ca"},
  "concurrency":16}}}'
```

A store whose certificate is signed by an authority of your own (a store inside the cluster or on a private network) needs `ca`: a
ConfigMap in the platform namespace (`peat`) that holds the authority's certificate, in PEM, in the entry the `key` names (`ca.crt` by
default).

```sh
kubectl -n peat create configmap peat-store-ca --from-file=ca.crt=./store-ca.pem
```

The pageservers, the storage controller and the safekeepers trust it in addition to the roots their image has, and the control layer
and the operator trust it for the checks and the keys they make. The ConfigMap is read when a piece starts: to change the certificate, make
a ConfigMap of another name and name it here, then stop and start the platform.

`concurrency` caps how many requests each piece has open to the store at once (reads and writes, a whole number from 1 to 1000; Neon's own
default is 100). Set it when the store, or the link to it, is slow and answers many requests worse than a few. It is a cap on each piece's
requests, not on the whole platform's, and it applies besides `objectStore.uploads`, which holds the writes alone for a slow link.

If the store is on a private address, the pieces' network policies leave private ranges out unless you say otherwise:
`objectStore.egressExcept: []` lets them reach it.

## 4. Start the platform

```sh
kubectl patch platform peat --type merge -p '{"spec":{"stopped":false}}'
```

Before anything starts, the operator asks the new store for each piece's bucket with that piece's key. If one answers with an error
(a bucket that is not there, a key that is refused, a certificate that is not trusted), the platform stays `Stopped` and the status says
what the store said. Put it right in the Platform (the store may still be changed while the status reads `Stopped`, whatever `stopped`
says) and the start goes on by itself.

Then every piece starts at once, on the new store: the safekeepers are made again with its settings (they carry them in their
command), the storage controller and the pageservers read it from their configuration. The platform reads `Starting`. The gateways open
last, when every piece is ready and the storage is settled (every pageserver active, every shard attached, every safekeeper answering),
and the platform reads `Ready`.

The databases come back asleep, and each wakes on its first connection, as after any sleep. Connect to one and read it; it should hold
every row it had.

## If something is wrong

- The platform stays `Stopped` and says what the store said: the store's own error, not Peat's. Fix the bucket, the key or the authority
  in the Platform.
- The platform stays `Starting`: the status names the piece it waits for or the storage's own check. `kubectl -n peat get pods` shows
  the piece; [When something is wrong](troubleshooting.md) has the rest.
- To go back, stop it again (`stopped: true`), name the old store and start it. The old store is as it was left.

A store change made while the platform runs is not applied; the status says "is not applied" and names what it keeps running on. Stop the
platform first. A Platform that has never been `Ready` is not held to this: a first install may be given any store.
