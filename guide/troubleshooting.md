# When something is wrong

Start with the status. Peat says in words what it is waiting for.

```sh
peat status                          # the platform, each piece, and why
kubectl get platform peat -o wide    # the same, in one line
peat show orders                     # one database
kubectl get database -A              # every database and where to reach it
```

## The Platform is not Ready

| The message is about | What to do |
|---|---|
| no machine labelled | `kubectl label node <node> peat.zabaca.com/machine=true` |
| the Secret `peat-store` missing, or lacking a key | `kubectl -n peat create secret generic peat-store --from-literal=AWS_ACCESS_KEY_ID=<key id> --from-literal=AWS_SECRET_ACCESS_KEY=<secret key>` |
| the store's own error (`NoSuchBucket`, a refused key) | Make the bucket, or correct `objectStore.endpoint`, `bucket` or the key. This is only checked on a first install. |
| an image that cannot be pulled | `release` names a release that does not exist. Check it against the [releases page](https://github.com/Zabaca/peat/releases). |
| a pod that cannot be placed | Fewer labelled machines than the spread needs, or too little free memory on them. |
| an object the operator did not make | Something else in the cluster already has that name. Peat leaves it alone; remove or rename it. |
| cert-manager or an issuer | You set `certificates.issuer`: install cert-manager, or correct the issuer's name. |
| `the API server refused the operator (403: ...)` | The words after `403` say why. `cannot ... resource` or `not currently held`: the operator's account lacks a right its image needs, so apply the install file of the operator's release. `exceeded quota` or `being terminated`: the namespace of the object named takes nothing new. Where nothing else depends on the object (a disruption budget, a database's copy of `peat-ca` or its login, a removal), the rest of the platform is still looked after; otherwise the Platform is `Failed` until then. |

The pods themselves are in the `peat` namespace: `kubectl -n peat get pods`, then `kubectl -n peat logs <pod>`.

## The pieces cannot reach the bucket

Each piece may only reach the addresses it needs. For a store with a public name, the private address ranges are left out, so a
piece cannot reach other devices on your network. If your store has a public name that leads to a private address (an S3 interface
endpoint, a MinIO behind split DNS), allow it:

```yaml
spec:
  objectStore:
    egressExcept: []
```

## A client cannot connect

- **"connection refused" or a timeout from outside:** check the front door has an address (`kubectl -n peat-gateway get svc pg-front`),
  that your wildcard DNS name points at it, and that the client's address is inside `gateways.allowFrom`.
- **A certificate error:** the client must connect by the database's name and trust the authority in the ConfigMap `peat-ca`
  (`peat ca > peat-ca.crt`). Connecting by IP address fails the check.
- **It hangs, then works:** the database was asleep and woke. Give clients a connect timeout of a minute. pgjdbc's own is 10
  seconds, after which it gives up (`SSL error: Read timed out`): set `connectTimeout=60`.
- **"SSL error: tlsv1 unrecognized name":** the front door has no open database of that name. Check the spelling
  (`peat list -A`); the database may also be closed (`peat show <db>`; `peat open <db>`), or being moved to a newer
  Postgres version.
- **"SSL error: tlsv1 alert no application protocol":** the client used direct TLS (`sslnegotiation=direct`) and offered no
  ALPN protocol `postgresql`, which Peat requires, as Postgres does. libpq and a driver's own TLS settings offer it; a TLS
  context of your own has to be told to (in Python, `context.set_alpn_protocols(['postgresql'])`). Or leave direct TLS off.
- **One failed connection right after a database is made or woken:** a client that connects in the first seconds can fail once. Retry.

## A database does not become ready

`peat show <db>` gives the reason. The usual ones: the platform itself is not Ready; no machine has memory for the compute
(`kubectl -n peat-compute get pods`); or it was made from a parent that does not exist in that namespace.

## A link to the store that is too slow

On machines behind an ordinary connection (a home or office uplink), a big write (a restore, a load of many gigabytes) produces data
faster than the link can send it to the bucket. Three things show it: the link is full and other users of it complain, data files
or log waiting to be uploaded keep growing (`PeatLayersNotReachingBucket`, `PeatLogNotReachingBucket`), and the pageserver or a
safekeeper logs the same upload failing again (`failed to perform remote task UploadLayer ..., will retry (attempt N)`, or
`failed while offloading range ... Failed to upload data of length 16777216`) with little reaching the bucket in the hours that follow.

The cause is how uploads behave on such a link. An upload that fails starts again from its first byte, and the uploads that run
together share the link: a hundred of them each get a hundredth of it, so each takes longer than any timer between you and the
bucket (a router's, the store's, Peat's own twenty minutes) and every one of them is ended and sent again from the start. What was
sent is lost each time.

Peat therefore keeps each pageserver and each safekeeper to **four uploads at once** (`objectStore.uploads.concurrency`, the
default), so that each finishes and its data stays in the bucket, and a piece with more waiting takes them in turn. Reads from the
bucket are not held to that. Four at once still fill the link, though: to leave room for what else uses it, give each piece a rate:

```yaml
spec:
  objectStore:
    uploads:
      concurrency: 4   # the default
      maxMbit: 8       # megabits a second, for each pageserver and each safekeeper
```

`maxMbit` is for each piece on its own: a pageserver and the one safekeeper that is sending a database's log send at the same time, so
give each about a third of what the link can spare (a link of 35 Mbit with a third left for other use: `maxMbit: 8`). With no
`maxMbit` an upload sends as fast as the link lets it. A platform in a data centre can raise `concurrency`.

**The two must fit together.** The uploads of a piece share its `maxMbit`, and a request is given 20 minutes (1200 seconds). A layer
is up to 128 MiB (an image layer; the newest layers reach 256 MiB when a pageserver's memory limit is raised), so the last of
`concurrency` layers sent together takes about `concurrency` x 128 MiB / `maxMbit` (in MiB a second, 1 Mbit being 0.119 MiB). When
that is more than 1200 seconds the layer is ended and sent again from its first byte, which is the loop this setting is for, so Peat
refuses the Platform and says what would do: `concurrency: 4` with `maxMbit: 3` would take about 1432 seconds, and `maxMbit: 4` (or
`concurrency: 3`) fits. Layers of 256 MiB take twice as long, so on a raised memory limit leave a margin: take `concurrency` to
half of what the rule allows, or `maxMbit` to twice. A link of a few Mbit wants `concurrency: 1`.

Changing it restarts each pageserver and each safekeeper, one at a time and checked in between, as any change of their settings does (`peat status` shows the steps).

A database deleted while its uploads were failing used to stay stuck ("Tenant is being modified concurrently") until its
pageserver was restarted: the pageserver waited for the uploads that were under way to finish, which could take as long as their
timeout. A detach or a delete (the pageserver's hard shutdown of a timeline) now ends them, and the deletion goes ahead at once. A
restart of a pageserver, and its other ways of shutting a timeline down (freeze and flush, reload), still let the queued uploads
finish before they stop, as in Neon: on a link that cannot keep up those wait as long as the uploads take.

## A pageserver is killed for memory

`kubectl -n peat get pods` shows a pageserver restarting, and `kubectl -n peat describe pod <pageserver pod>` says `OOMKilled`
(its last state), usually some gigabytes into a heavy write load or a large restore. The pageserver merges its newest layers in
one pass, and a pass holds about as much memory as the layers it merges. Peat sets the size of those layers, how many it merges
and how many may wait from the pageserver's memory limit (`spec.pageservers.memory.limit`, 1.5 GiB by default), so that one pass
holds a quarter of the limit at most: 48 MiB layers, 4 merged at a time, a page cache of 64 MiB, at the default. A platform
installed before this was set runs Neon's defaults (10 layers of 256 MiB, 2.5 GiB for one pass) until its pageservers are
restarted by an upgrade to a release that has it.

If it is still killed, raise `spec.pageservers.memory.limit` (the settings follow it) and check that the machine has the room. The
pageserver also holds one Postgres process for each database it serves, so many databases on a pageserver want a larger limit.

## An upgrade halted

`peat status` names the step and the failed check. Fix the cause and `peat retry`, or set the earlier release back.
[Upgrading](upgrading.md#if-it-halts) says more.

## A machine is lost

With three machines the platform keeps working through the loss of one. The control layer replaces a lost safekeeper by itself, and
the storage controller moves the lost pageserver's databases to the other. `peat status` says what is missing while a machine is gone.

With two machines of the platform and machines outside them for a keeper and the storage controller, the same holds: the control layer
declares a lost platform machine dead after a few seconds, with the two outside machines counted as witnesses, and replaces its
databases at once. A witness that is down too (the `PeatWitnessDown` alert, and a line in the control layer's log) matters only for two
platform machines: with one of the two lost and a witness down, two of the four machines fail, which is half, so nothing is declared;
Kubernetes' own eviction replaces the databases after about a minute, and the control layer's declaration follows when the witness
answers again. With three platform machines a witness that is down never holds a declaration back. A platform machine
deleted from the cluster for good takes its placement with it: the next pass of the operator chooses it again (a keeper's slot goes
to the outside keeper machine, and no keeper starts, stops or moves because of it), and a pageserver on it, and the storage controller
and the broker if they were there, are placed on another machine of the platform at once.

**A machine that is lost for good.** Tell the platform so one way: `kubectl delete node <machine>`. Label the machine that takes its
place (`kubectl label node <machine> peat.zabaca.com/machine=true`), unless one is already labelled and free. The pageserver is then made
again on it, registers as the same pageserver, and reads its databases back from the store; the event `MovedOffLostMachine` on the Platform
says what was moved, and `peat status` reads Ready when every piece is ready. Nothing is edited by hand. A machine that is only
unreachable or rebooting is not moved from: its Node is still there. A machine whose label was taken off but whose Node is there is
refused (a pageserver may still be running on it), and the status says to delete the Node if it is lost. If the machine comes back
after its Node was deleted, it is harmless: nothing is placed on it, and the new pageserver's generations fence out any process of the old
one. The safekeepers are not part of this: a member on the lost machine is replaced by the control layer as for any lost safekeeper. A
one-machine platform (`spread none`) has every member there, and loses the log of the last minutes with them: its databases come back as
of the pageserver's last upload to the store (see "When every safekeeper is lost" in the control layer's README).

With the control layer on machines of its own (`spec.control.outside`, [how it works](how-it-works.md#the-control-layer-on-machines-of-its-own)),
the loss of one of those machines leaves its pod waiting for it and the other pod acting: `peat status` reads the control layer as 1 of
2 ready. Nothing is made elsewhere, as the platform's machines are not named for it; when the machine returns, its pod is made again.
A machine named that the cluster does not have says so in the status, and the rest of the platform goes on. If the machine or the link
of the acting pod is lost, that pod stops acting after seven seconds, and the other takes the lease when it has not changed for ten
seconds (the lease is not given up when a pod is lost, only when it is told to stop), and goes on acting after the first returns,
until it is deleted. Calls reach the control layer only through the pod that carries the label `peat.zabaca.com/acting`
(`kubectl get pods -n peat -l peat.zabaca.com/acting=true`): exactly one pod should have it, and the pod that holds the lease is the one
(`peat_control_acting_label`). A handover leaves the control layer without an endpoint for a few seconds, about 2 to 4 when the acting pod
was told to stop (a drain, a delete) and the preferred pod takes over, 7 to 10 when the other pod does, and 11 to 19 when the acting pod
was lost; a call made in those seconds is refused and the next one reaches the new pod. If none has the label and the lease has a
holder for longer, the holder's pod cannot patch itself (look for `acting label` in its log) and nothing reaches the control layer
until it can; a Role refused when the Platform was applied (`forbidden: user ... is attempting to grant RBAC permissions not
currently held`, patch on pods) says the install file of this release has not been applied. After a stop and a start with a machine away
the gateways open when a ready pod carries the label, and the status reads `Installing` while the other machine is away; with none
ready they stay closed until one is.

## A copy of a database fails with `invalid page` in a `_fsm` or `_vm` file

`CREATE DATABASE ... TEMPLATE` fails with `invalid page in block 1 of relation "base/16384/16390_fsm"`, or with
`3 invalid pages among blocks 0..2 of relation "base/16384/16390_fsm"`, or a `VACUUM` warns that it is `zeroing out page`. Releases up to
`release-2026-12-22` could damage an empty page of a free space map or visibility map when the compute wrote it out. The damage did not
reach the pages of tables or indexes, and the maps are only hints, so queries are not affected by it.

Upgrading stops new damage, and the compute it starts no longer holds the pages that were damaged only in its cache. A database copied from
one that held them may have them in storage, where a restart does not clear them and a plain `VACUUM` may leave them.

The error names a file of the database that was being copied **from** (`base/16384/...` is that database's directory), so connect to that
database, as its owner. The file may belong to a table, to an index or to a table's TOAST table; rewrite the table it belongs to (rewriting
a TOAST table itself fails for an owner with `permission denied for schema pg_toast`):

```sql
-- the table to rewrite, for the number before _fsm or _vm in the error (here 16390)
SELECT coalesce(t.oid, r.oid)::regclass
  FROM (SELECT coalesce(i.indrelid, f.oid) AS oid
          FROM (SELECT pg_filenode_relation(0, 16390)::oid AS oid) f
          LEFT JOIN pg_index i ON i.indexrelid = f.oid) r
  LEFT JOIN pg_class t ON t.reltoastrelid = r.oid;

VACUUM (FULL) orders;   -- the table it named, or VACUUM (FULL); for the whole database
```

`VACUUM (FULL)` locks each table while it rewrites it and needs room for the copy.

## A database made with `TEMPLATE` and its BRIN indexes

On releases up to and including `release-2026-12-22`, `CREATE DATABASE ... TEMPLATE` does not keep a BRIN index's range map: once the new
database's compute has lost the copy from its cache, the map reads as empty while the old summaries stay in the index. **A query through
such an index can then miss rows**, once the table has grown enough for the map to need a new page (about every 1.4 GB of table at the
default `pages_per_range`, sooner with a smaller one). `VACUUM` does not repair it.

Later releases keep the map in new copies on Postgres 18 and 19. **A copy made before the upgrade still needs its `REINDEX`**, and so does
a copy, a branch or a restore of it. Postgres 15 to 17 are not fixed: Peat publishes no computes for them, and a compute built for one of
them from this repository loses the map in every copy. Postgres 14 copies a database's files and is not affected.

`REINDEX` every BRIN index in such a database, in that database, as the owner of the tables (in `psql`):

```sql
SELECT format('REINDEX INDEX CONCURRENTLY %s', c.oid::regclass)
  FROM pg_class c JOIN pg_am a ON a.oid = c.relam
 WHERE a.amname = 'brin' AND c.relkind = 'i' \gexec
```

## Watching it over time

A dashboard and alerts are in [Monitoring](monitoring.md).

## Asking for help

Open an issue at [github.com/Zabaca/peat/issues](https://github.com/Zabaca/peat/issues) with the output of `peat status`, the release,
and your Kubernetes version. Leave out passwords and `peat url` output.
