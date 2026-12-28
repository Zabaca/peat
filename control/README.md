# control: Peat's control layer, gateways, drills and operator

The program that runs a Peat platform on Kubernetes, beside the storage code it runs: one TypeScript program, run by Bun, in one image with
an entry per role. It is the program that has run a production Peat platform since 2026-11-20, brought here with every name of that install
made a setting, and the operator that installs and keeps a whole platform from one object.

| Part | What it is | Where |
|---|---|---|
| The control layer | Turns "a database" into Neon's terms (tenant, timeline, compute); starts and stops computes; replaces a compute or a safekeeper that is lost; repoints computes when the storage controller moves a tenant; trims old WAL from the store. Two pods, one acting at a time, on two of the platform's machines or, with `control.outside`, on machines named for it ([the guide](../guide/how-it-works.md#the-control-layer-on-machines-of-its-own)). | `src/control.ts`, with its pure decisions in `src/storage-spec.ts` |
| The gateways | The one front door: a client connects to `<database>.<domain>`, the gateway reads the name from TLS (without decrypting), wakes the database if it sleeps, and passes the bytes through. Puts a database to sleep after its idle time. | `src/gateway/` |
| The drills | Failure drills runnable against an install: pods cut, disks wiped, machines cut (by a command the installer supplies), the store unreachable, the controller's records restored. Every cutting step goes through one guard. A platform with one pageserver (`spread: none`) holds no secondary copy of a tenant, and its known-good-state check says so and passes; the one drill that measures a failover to a secondary (`ps-hold`) refuses to start there, and the rest run, the restore drills among them. | `src/drills/` |
| The operator | Reads the one Platform object and makes every piece of it: the namespaces, the keys and a certificate authority when none are given, the storage (pinned to machines by the spread rules), the control layer, the gateways and the admission rules that hold the control layer's account. Keeps each as declared, removes what it made and no longer renders, never touches what it did not make, and reports each piece and its release in the Platform's status. | `src/operator/` |
| The install file | The kinds, the operator's namespace and account, and its Deployment. | `src/install/install.ts` |
| The object kinds | `Platform` and `Database` in `peat.zabaca.com/v1alpha1`. | `src/api/v1alpha1.ts`, examples in `examples/` |
| The storage's checks | What an upgrade reads between steps (every node active, every shard attached, every secondary warm) and a pageserver's drain and fill. | `src/storage/` |
| Shared names | Namespaces, the machine label, the dead taint, the API group: neutral defaults, each a setting. | `src/names.ts` |

## Upgrades

Changing the Platform's `release` (and its `images`, for an install that pins them) moves the platform one piece at a time: the storage
controller and the broker; each pageserver, drained first (its shards moved to the others), restarted and filled again; each safekeeper; the
gateways; the control layer. The whole platform is checked before and after every step (every piece ready, every pageserver Active, every
shard attached, nothing reconciling, every secondary copy warm, every safekeeper answering). A check that does not pass within
`upgrades.checkTimeout` (a duration, `10m` by default) halts the upgrade with the step and the reason in the status (`peat status`); it stays halted until `peat retry`
(it goes on from that step) or until the earlier release is set back (only what had moved goes back, last first, with the same checks,
except that the check before each step back leaves out that step's own piece and its own storage readings: it is the broken piece the way
back mends). With two pieces broken at once the way back halts at the first it reaches: for the keepers this is the safe side (a write needs
two of three); the way out is `suspend: true` on the Platform and a fix by hand. The storage readings of every check, and a pageserver's
drain and fill, go through the storage controller, and the way back reaches the controller last: a controller that breaks after later
pieces moved halts the way back at the first of those it takes back. The way out is `suspend: true` on the Platform and the controller put
back on its earlier image by hand. Changing the target's images while an upgrade is under way
(the release kept, its images pinned anew to mend a bad one) takes back what moved and then runs the upgrade again to the new images. No
upgrade starts from pieces that do not all run the same images (one changed by hand while no release is recorded), nor from images no
release records (pieces without the operator's release stamp): the status says which, and nothing is recorded or started until they
agree (pinning `spec.images` to what runs records the release under the spec's name). A drain is asked again when its node reads Active, or
PauseForRestart with shards still attached; this also restarts one a person cancelled, until `upgrades.checkTimeout` halts it.
No step starts inside `upgrades.quietHours`: an upgrade under way waits at the next step boundary. A compute takes the new image at its
next start, or, awake, inside `upgrades.restartHours`, one at a time. The state is in `status.upgrade`, so a restarted operator goes on.

**A change of settings goes the same way.** A piece's pod is only ever changed in that piece's own step (but for a safekeeper that serves
nothing, below). Once the platform has been Ready, a change that would restart a piece with the release kept (its memory, where it may run,
what a newer operator renders for it) is not applied at once: the pieces it changes take it one at a time, in the order above, each checked
before and after, a pageserver drained first and its pod made again, and no step starts inside `upgrades.quietHours`. The status reads
`Upgrading` with "a change of settings", and `status.upgrade` has the one release at both ends. An upgrade carries such a change too: each
piece takes its new image and its new settings together, in its step. There is no way back of its own: the pieces still to change are read
again between steps, so settings set back end it there (a piece already changed goes back in a step of its own), and a release set meanwhile
ends it at the next step boundary and starts the upgrade, which carries what is left. A halt waits for `peat retry`. What does not restart a
piece (a count of gateways, a Service, a network rule, a ConfigMap) is applied at once, as before; so is everything on a platform that has
never been Ready. A safekeeper's own settings are the control layer's to apply, not part of this; where it may run is the Platform's (the
`machines` label and taint, or the keeper's in `safekeepers.outside`), and a change to it reaches each safekeeper in its own step, as for
the other pieces (one whose pod could not be placed serves nothing, and takes it at once, its pod made again; so does one whose pod is not
Ready on a first install, which serves nothing yet). A safekeeper whose pod is Ready is never given it outside its own step, whatever the
status says. On a platform that serves but has never read Ready (a piece of it not ready since its install) there is no step, as a change of
settings starts only once a platform has been Ready: a safekeeper that is running keeps the placement it has until the platform reads Ready,
and then takes it in its own step; a release upgrade carries it in each safekeeper's step; and one whose pod is made again and cannot be
placed is mended at once. A Platform restored without its status over a running platform reads as a first install: its Ready safekeepers are
left for their steps, and the pieces the operator renders itself are applied at once (a first install's rule). Its step first reads the
machine the safekeeper is pinned to: one that lacks a label the new placement selects (a keeper machine removed from `safekeepers.outside`,
or a changed label not yet put on the machine) would leave the pod Pending with its member down, so the step restarts nothing and waits,
naming the machine and the label, and halts at `upgrades.checkTimeout` like any wait; label the machine (taints are not read), then
`peat retry`. A compute takes it whenever its pod is made again: at a wake from sleep, or when the control layer replaces its pod, which
brings its Deployment current only if that pod is the Deployment's sole pod (an ended or terminating leftover, or a pod no Deployment owns,
is only deleted: the pod its Deployment has already made would be restarted a second time by the patch); a pod the scheduler says it cannot
place, of a compute that has the old placement, is replaced at once, not after the 120 s a stuck pod waits (the default; `STUCK_S` sets it). A pod is stuck when it has been not Ready for that long in a row, counted from when its Ready condition last turned (from when it was made, if it never was Ready): a compute that serves and misses its readiness query for a few seconds is kept, since replacing it ends every session it holds.
If its Deployment cannot be given the placement (the patch is refused, or another pod of it is one its Deployment runs), the pod is kept and
the at-once replacement is not tried again for it, so it waits for the stuck check as before: a refused patch costs one attempt per pod, not
one every few seconds. So a taint of effect `NoSchedule` disturbs nothing running, and one of effect `NoExecute` restarts every awake
database once, when the machines are tainted: each is away from the eviction until its new pod is ready, which takes the control layer's
next look and a compute's start (longer where the machine must pull the compute image).

## Moving the store

`spec.stopped` stops the platform as a whole and starts it again; [the guide](../guide/moving-the-store.md) says how to use it to move the
store. The operator does all of it, in `src/operator/stop.ts`, one phase a pass, each left when what it stopped is gone: `door` (the
gateways), `control` (the control layer: nothing wakes, trims, replaces a keeper or rolls a database over from here), `computes` (every
compute's Deployment to zero and its pod deleted, as a sleep does it, then every Database marked asleep), `controller` (the storage
controller and the broker), `pageservers` (SIGTERM, with `terminationGracePeriodSeconds` 300 so that each flushes and uploads), `keepers` (the
safekeepers' StatefulSets, which are the control layer's and not rendered, scaled to zero), then `stopped`. A stop waits while an upgrade or a
change of settings is under way, and an upgrade does not start while a stop is active.

A start asks the store, when it changed, for each piece's bucket with its own key (the platform stays `Stopped` with the store's own error until
every one answers), rebuilds each safekeeper's StatefulSet from `safekeeperStatefulSet` with the settings the Platform now says (a keeper
carries the store in its command, and the operator's walk does not otherwise touch a keeper's template), scales it to one, and lets every
other piece start from the render (`Resolved.halted` is what a phase holds at zero). The gateways stay at zero through `starting` and open when
every piece is ready and `Storage.problems()` is empty.

The store is held two ways. The status's `store` records the identity of the store (the endpoint, region, buckets, Secrets and authority) the pieces
run on; a Platform that has been Ready whose spec names another is rendered with the recorded one, and the status says so, until it is
`Stopped`. And the Platform kind has a rule over the whole object (`platformRules` in `src/api/v1alpha1.ts`) that refuses a change to any of
those fields on a Platform that has been Ready unless `spec.stopped` is true in the same object or the status already reads `Stopped`. The record is written by the stop's own pass before any piece of a start begins (with the state `starting`), so that a stop asked meanwhile, or a pass that fails part way, finds every piece on one store; a stop that was called off before it reached `Stopped` starts on the recorded store, and the change asked with it stays held. A Platform made before that record existed
takes its spec at the first pass as the record.

The `ca` of `objectStore` (a ConfigMap in the platform namespace) is for a store whose certificate a private authority signed. The Rust pieces read their
roots from the one file `SSL_CERT_FILE` names, so each makes a bundle of the image's roots and the authority (`/tmp/store-ca-bundle.pem`) before
it starts; the Bun pieces take it through `NODE_EXTRA_CA_CERTS` (the control layer) or the `ca` option of `fetch`'s `tls` (the operator's bucket check, since
`S3Client` takes no per-client authority). The `concurrency` of `objectStore` is Neon's `concurrency_limit` (default 100) on each piece's remote storage.

## A machine that is lost

The operator keeps each pinned piece on the machine it chose (a pageserver's and a safekeeper's data is there). A machine that is lost
for good is told to the operator one way: **delete its Node** (`kubectl delete node <machine>`, or the cloud does it when it removes the
machine). The operator cannot tell a machine that is lost from one whose Node was deleted and made again (a cloud's controller that
removes a Node of a machine that is only stopped, a machine that rejoins under its name): a pageserver on a Node that is deleted is
moved either way, and reloads its databases cold from the store on the new machine, so delete a Node only for a machine that is not
coming back soon. Label the machine that is to take its place (`kubectl label node <machine> peat.zabaca.com/machine=true`, or name it in
`pageservers.machines`); a machine that is already labelled and has room needs nothing. For the pageserver and the storage controller
nothing is edited by hand: not the placements, not a node selector, not the Platform's kind. (The safekeepers are the control layer's: a
member pinned to the machine that is gone is marked a minute after its Node is gone, and replaced on an allowed machine as any
lost safekeeper is, with no edit of its selectors. Its disk is not taken to be lost: retiring it, `POST /sk/<id>/decommission`,
needs `force=1` unless the members that answer hold all its timelines. With `spread none` every member was on that machine: the
three are replaced, retired with `force=1` and `recover` run, accepting the loss of what was not uploaded. All of this is for a machine
that is destroyed: [Before you retire a safekeeper](#before-you-retire-a-safekeeper).)

What the next pass does for a pageserver whose Node is gone: it chooses the pageserver's machine again by the rules of a first choice
(`spread none`: the first labelled machine; `spread machines`: a labelled machine with no other pageserver, and not the controller's),
keeps the id and the **zone** it registers with the storage controller under (below), gives its StatefulSet the new machine **at once**
(not in a walk of settings, whose check before its first step waits for every piece to be ready, and these cannot be until they are moved),
and deletes its pod, bound to the machine that is gone, so that the StatefulSet makes it again there. The storage controller's pieces
(the controller and the broker, pinned to the controller's machine) move the same way when their machine is the one that is gone. The new
pageserver starts with an empty directory, registers (the storage controller takes it for the same node), re-attaches its tenants at new
generations and reads their layers from the store; the platform reads Ready when every piece does, and the event `MovedOffLostMachine`
on the Platform says what was moved. Only what had been uploaded to the store comes back (a pageserver uploads each tenant at its
checkpoint, `checkpoint_timeout`; the safekeepers' log is the control layer's, [the guide](../guide/troubleshooting.md#a-machine-is-lost)).

**What does not move a pageserver.** A machine that is unreachable, rebooting or `NotReady` is still a Node and still labelled: nothing
moves, and the pods wait for it (the cluster's own eviction applies to what it evicts, and a StatefulSet's pod of a machine that never
answers waits for it). A machine whose label is taken off but whose Node is there is refused, as before (a pageserver may still run
there); the status says to delete the Node if the machine is lost. Two pageservers of one identity is the danger, and the only thing that
moves one is the cluster no longer having the machine.

**A machine that comes back after its Node was deleted** is a new Node (its kubelet registers it again) with no pageserver on it: the
placement was written down, so nothing is pinned to it, and its kubelet removes the containers of the pod the API no longer has. If a
process of the old pageserver outlived that (a machine cut off from the cluster but still running), it is fenced by the storage layer's
generations: the new pageserver's attach raised each tenant's generation, so the old one's uploads carry a number no reader takes, and its
deletions are refused when it asks the storage controller to validate them. Its directory stays on that machine (`identity.toml` names the
pageserver it was). A pageserver is placed there again only by a later move that chooses it (with `spread none`, the first labelled machine
by name: a machine that returns still labelled, from its machine configuration, can be that one), and then the pageserver starts on the old
directory of its own id. That is safe: at startup the storage controller's answer decides which tenants the pageserver holds (a tenant it
does not list is detached and its directory purged, `pageserver/src/tenant/mgr.rs`, init), and each is attached at the generation the
controller gives. Each timeline's local layers are then reconciled with the store's current index (`init::reconcile`,
`tenant/timeline/init.rs`): a layer the index does not name is deleted, one of another size is deleted, one past the index's
`disk_consistent_lsn` is deleted, and only one with the same name and size is kept as it is (a layer's name is its key and LSN range, and
the local copy's generation suffix is not compared). The rest is read from the store as needed.

**The zone.** A pageserver registers with the storage controller under an availability zone, and the controller refuses a node id that
registers again under another one (`Node is already registered with different address`). The zone used to be the machine's name, so a
pageserver could not change machines. It is now the pageserver's own, kept in its placement (`peat-placements`): `pageserver-<id>` for a
pageserver placed by this release, and `pageservers.zones` for a platform made again over a store whose records are restored (the zones
its pageservers were registered under; for an install made before, the names of their machines). A platform that was running with no zone
recorded changes nothing when the operator is updated: its pod template is the same, and the zone is written down when its pageserver
first moves, as the name of the machine it left. A zone is never changed once a placement has one.

The record of placements (`peat-placements`) is what keeps a pageserver on its machine and its zone: the operator reads it each pass,
stops the pass on any answer but 200 or 404 and on a record that does not parse, and never chooses again over a missing one on a
platform that has run (it has been Ready, or a pageserver StatefulSet exists): the status says to put the record back, with the command.
Only a platform with neither is a first install.

A pod of a pageserver that is Pending with the template of before (made again when its machine went, from the template of that day, and
never replaced by the StatefulSet's `OnDelete`) is deleted at once, as a safekeeper's is.

## When something is lost

What survives is what reached the store: every database's data up to the pageserver's last upload (`checkpoint_timeout`, 60 s for a database made now), and a copy of the
control layer's records and the storage controller's. What does not is anything written after that upload, and the keys and certificate authority unless they were kept
outside the cluster. Three disasters, each with a checklist below (each command is the one to paste; `kubectl` points at the platform's cluster, and `peat` is the platform's namespace):

| Disaster | Checklist | Seen in the lab (kind, the default two pageservers and three keepers on separate machines, two databases) |
|---|---|---|
| The disks of the pageserver and the safekeepers are gone, the machine is back | [Disks lost](#disks-lost) | 39 s from the wipe to the first acknowledged write, under a steady writer (a one-machine platform, an earlier run) |
| A machine is gone for good | [A machine lost](#a-machine-lost) | 2 min 29 s from the machine's loss to the platform reading Ready again (3 min 12 s before the operator changes of PR 170); writes stalled 37 s and lost no row (the machine held a pageserver, a control pod and one keeper) |
| The whole cluster is gone, the store and what was kept outside remain | [The whole cluster lost](#the-whole-cluster-lost) | 2 min 1 s from the first command to the first answered query, steps pasted as written (88 s to the last `recover`, the rest the name reaching the new cluster's DNS) |

On a platform in single mode (`spread: none`: all three keepers and the pageserver on one machine) the rehearsal of these checklists on kind took, each to the first write: disks lost 53 s, machine lost 245 s, cluster lost 104 s (42 s of it making the lab's new cluster).

The Platform's status speaks of Peat's pieces, not of each database. After the disks died it read Ready again at 23 s, while no database took a write until `recover`: after any of these, the proof is a
write to each database, not the status. And while the operator's own machine is down the status stays as last written; only `checkedAt` in it (`kubectl get platform peat -o jsonpath='{.status.checkedAt}'`) shows that nothing has refreshed it.

What `recover` answers about the loss, before you start: it says the **amount is unknown**, and gives the moment the recovered data reaches (`reachesAt`, the last commit the store
holds) when the pageserver can tell it; **everything written after that moment is lost**. A pageserver that lost its disk cannot know what it held, so the answer never gives a
count that could read as "nothing lost". `loss.atLeastBytes` appears only when the pageserver still held records past its upload (a real number, and a floor). On the first `?dry=1` ask it adds that waiting for the
pageserver's next upload and asking again would save them; a recovery already begun (its mark exists, so the position is fixed) does not say that, since a later upload would not move it.

### Reaching the control layer's own routes

`POST /sk/<id>/decommission`, `POST /db/<name>/recover`, `GET /records-copy` and the other operator routes are held to the control pod's own loopback: no caller, inside the cluster or
out, reaches them but a process in that pod. The image has no `curl`; it has Bun. A function that asks the acting pod (the pod that holds the lease `peat-control-leader`, with or
without `control.outside`; `kubectl -n peat get lease peat-control-leader -o jsonpath='{.spec.holderIdentity}'` names it):

```sh
peatctl() {
  until pod=$(kubectl -n peat get lease peat-control-leader -o jsonpath='{.spec.holderIdentity}' 2>/dev/null) && [ -n "$pod" ]; do sleep 2; done
  kubectl -n peat exec "$pod" -c control -- bun -e 'const r = await fetch("http://localhost:8080" + process.argv[2], { method: process.argv[1] }); console.log(r.status, await r.text())' "$@"
}
peatctl GET /records-copy
```

It prints the status and the answer's body. The pod to ask is the acting one, since each call reads what only that pod holds in memory (a replacement's progress, the one-call guard of a recovery): `recover`
(a real one), `move` and `records-copy/restore` refuse on the other pod with a 409 that names the holder; `decommission` and `records/copy` do not check, and are answered from whichever pod is asked, so ask the acting one.
With `control.outside` the acting pod also carries the label `peat.zabaca.com/acting=true` (`kubectl -n peat get pods -l peat.zabaca.com/acting=true`), which the control layer's Service selects by; without it
no pod carries the label, and the lease is the way to tell. A refusal that waits for the platform's own work (the storage controller not back, a retired member's pod not gone yet, a
replacement open, a machine's replacement not running) is a 409 with `retryAfterS` and a sentence that names what it waits for (`waitingFor`): it changed nothing, and is asked again after that many seconds.

### Before you retire a safekeeper

**Retire a member only when you know its disk is lost.** `POST /sk/<id>/decommission` is final, and it cannot see a disk. Before each call:

1. **See what is up:** `kubectl -n peat get pods -l app=safekeeper -o wide`. A member whose pod is `1/1` is serving: never retire it. If one is `1/1` and an answer says nobody answers, the control pod is cut off from it:
   stop, and find out why (the control pod's machine and its network, a network policy) before retiring anything.
2. **A machine that is only away** (rebooting, `NotReady`, unreachable, or its Node deleted while the machine exists) still has its disk: bring it back, and its member starts on its data.
3. **A disk is known lost** when the member has the mark `sk-lost-<id>` (it asked to start on an empty folder: `kubectl -n peat get cm -o name | grep sk-lost-`), its pod is not `1/1`, and you have seen on its machine that the
   disk is mounted (an unmounted one looks empty: mount it and delete the pod) and that its folder there, `sk-<id>`, holds no file `identity`; or when you know its machine or its disk is destroyed. **A folder with an `identity`
   file has data: that member is intact**, whatever its mark says (a mark can outlast a disk that was mounted again, by the time below). Delete its pod and let it start.

**What the call checks itself.** A member that answers is refused. While other members answer, a silent one is retired without `force` only when they answered for every timeline and none lists it. When no other member answers, it is retired
without `force` only when its own pod is not Ready and its mark is current (the pod that is there now asked to start on an empty disk in the last 10 minutes), and each other member carries such a mark, or has its pod not Ready on a Ready machine and stays silent for a
minute. A member that is only silent is refused, so a control pod cut off from the safekeepers retires none. What is left: a disk mounted back under a pod that has not restarted since it last asked counts as empty until that pod's next try (within about 6 minutes, never more than 10), if the control pod does not
hear the member. Delete its pod once the disk is mounted: the old pod's mark then counts for nothing, whether or not the new one can start. `force=1` checks none of this. A call named in an answer (of `recover`, of `GET /sk-replace`) is under the same rule.

**A release up to `release-2026-12-22` checks much less.** With no other member answering it asks the member once, for 3 seconds, and takes the others for lost by any lost-disk mark, or by silence from pods on machines that are Ready. It removes a mark only when the member is retired, so a mark outlasts a disk mounted again. A member
that is intact and misses one answer can be retired without `force`, and a control pod cut off from three healthy safekeepers retires all three in three calls.

**An answer that ends `(force=1 retires it anyway)` is not advice to do it.** A release up to `release-2026-12-22` gives that same answer while a replacement is still moving timelines off the member: `peatctl GET /sk-replace` shows
the job (`current`, with `lost` the member and `done` of `total` moved); wait for it. Its `history` is kept in the control pod's memory and is empty after that pod restarts.

Decide this for each member by itself, before the first call: a loop over ids holds only members you have decided it for. A member that is left is not lost by waiting; a retired one does not come back.
With two disks lost and one intact, retire none of the three before you have read [Two of three safekeeper disks lost](#two-of-three-safekeeper-disks-lost): retiring can give up acknowledged writes.

### Keeping the keys

The databases' logins are sealed in the control layer's records copy under a key derived from the platform's auth private key, and clients verify the certificates against the
platform's certificate authority. Both are made anew by the operator unless the Platform names Secrets that hold kept ones, and then the old logins cannot be opened and every
`verify-full` client is refused. So make them yourself before the platform is first applied, keep the files outside the cluster (where the store's key is kept), and name the Secrets.

**Where the files are made.** A secret is never typed on a command line (it would stay in the shell's history and show in the process list): the files are made in a folder of your own, with a umask
that lets nobody else read them, and the store's key is read from the keyboard into its two files. The folder is a working place only; the last step below moves it to where the keys are kept and removes it. The block is in parentheses, a subshell, so that the umask does not stay set in your shell.

```sh
(
  umask 077; mkdir -p "$HOME/peat-work" && cd "$HOME/peat-work" || exit 1
  openssl genpkey -algorithm ed25519 -out auth_private_key.pem
  openssl pkey -in auth_private_key.pem -pubout -out auth_public_key.pem
  openssl ecparam -name prime256v1 -genkey -noout | openssl pkcs8 -topk8 -nocrypt -out tls.key
  openssl req -x509 -new -key tls.key -sha256 -days 3650 -subj '/CN=Peat platform CA' \
    -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign,cRLSign' -out tls.crt
  printf 'access key id: ';     read -rs v; echo; printf %s "$v" > AWS_ACCESS_KEY_ID
  printf 'secret access key: '; read -rs v; echo; printf %s "$v" > AWS_SECRET_ACCESS_KEY; unset v
  for f in auth_private_key.pem auth_public_key.pem tls.key tls.crt AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY; do [ -s "$f" ] || { echo "$f is empty: nothing was made"; exit 1; }; done
  kubectl -n peat create secret generic peat-store     --from-file=AWS_ACCESS_KEY_ID --from-file=AWS_SECRET_ACCESS_KEY
  kubectl -n peat create secret generic peat-kept-auth --from-file=auth_private_key.pem --from-file=auth_public_key.pem
  kubectl -n peat create secret generic peat-kept-ca   --from-file=tls.crt --from-file=tls.key
)
```

The first two commands make the key pair the storage's tokens are signed with (the same two as `docs/authentication.md`, "CLI"); the next two make the authority, a P-256 key (any subject will do, this is one); the two `read` lines take the store's key from the keyboard, showing nothing and leaving nothing in the history; the loop stops the recipe, before anything reaches the cluster, if any file came out empty. The blocks here carry no comments, so that they paste safely into an interactive zsh (macOS's default), where a comment is not a comment and an apostrophe in one swallows the lines after it, as into bash.

In the Platform `objectStore: { credentialsSecret: peat-store, ... }` and `keys: { authSecret: peat-kept-auth, caSecret: peat-kept-ca }`. (`openssl` is OpenSSL 3 here; the LibreSSL that macOS ships does not take `-addext`;
`brew install openssl` does. A store given a key of its own for each piece (`objectStore.pageservers`, `safekeepers`, `records`) has a Secret for each: make the same two files for each, with other names.)
**Any subject name will do** for the authority, with an ECDSA key (P-256, P-384 or P-521) or an RSA key of at least 2048 bits; an authority of your own that is an intermediate goes with its chain in
`tls.crt` (this certificate first, each issuer after it up to the root), which is what clients verify against. A certificate that is not an authority, one that has expired, a key that is not its own, and an
intermediate with nothing above it fail the Platform with the reason in its status, and nothing is signed.

**A platform that is running and made its own** keeps them in the Secret `peat-keys` of the platform namespace (entries `auth_private_key.pem`, `auth_public_key.pem`, `ca.crt`, `ca.key`).
Copy them out into the same four files, in the same kind of folder, and keep those outside the cluster; in a lost cluster, make the two Secrets above from them and name them in the new Platform:

```sh
(
  umask 077; mkdir -p "$HOME/peat-work" && cd "$HOME/peat-work"
  kubectl -n peat get secret peat-keys -o go-template='{{index .data "auth_private_key.pem"}}' | base64 -d > auth_private_key.pem
  kubectl -n peat get secret peat-keys -o go-template='{{index .data "auth_public_key.pem"}}' | base64 -d > auth_public_key.pem
  kubectl -n peat get secret peat-keys -o go-template='{{index .data "ca.crt"}}' | base64 -d > tls.crt
  kubectl -n peat get secret peat-keys -o go-template='{{index .data "ca.key"}}' | base64 -d > tls.key
)
```

(Run on a platform whose keys came from kept Secrets, the four files are identical to the kept ones. The authority the operator makes is a self-signed P-256 authority that may sign certificates, so it
meets the rule above; using one in `keys.caSecret` of a new platform was not run.) Also keep outside the cluster: the Platform file, the Database files, the store's credentials, and each
application's password. The tokens in `peat-keys` are not kept: the new platform makes them again from the key pair.

**Then move them and remove the copies.** Put the folder's files where they are kept (a password manager, an encrypted volume), check you can read them back from there, and remove the working folder; the same
for the folder of the lost-cluster steps below:

```sh
cd "$HOME" && rm -r "$HOME/peat-work"
```

(On a disk with wear levelling a removed file is not wiped; the copies in the cluster's Secrets are the platform's own and stay.)

### Disks lost

The machine is back (or never left), its pageserver and safekeeper disks are empty, and the platform's pods are running. The store holds everything up to the pageserver's last upload.

1. Check the loss is real: the safekeepers' data disk is mounted on the machine where the Platform's safekeeper `hostPath` points (on Talos `talosctl -n <machine> get mountstatus`, elsewhere
   `findmnt -T <path>`, whose TARGET column must be the mount you expect for that folder, not `/`: plain `findmnt <path>` prints nothing when the folder is not a mount of its own, which says nothing about the disk). A member that started empty only because its disk was not mounted is not lost: mount it and delete its pod. Then look in each member's folder there, `sk-<id>`: one with a file `identity` has its data and is not lost.
2. See which members the control layer found empty (each has a mark), and wait for its replacements to start:
   ```sh
   kubectl -n peat get cm -o name | grep 'sk-lost-'
   kubectl -n peat get pods -l app=safekeeper
   ```
   Expect one `configmap/sk-lost-<id>` per empty member, and new pods `safekeeper-w<n>-0` (new ids) running 1/1; the control layer says "done with unknowns" in its log when it has made them and kept the lost ones.
3. Retire each lost member, and no other, with the `peatctl` above. **Each id in the loop** has a pod that is not `1/1`, and either its `sk-lost-<id>` mark (step 2) and a disk you checked (step 1), or a disk you know is
   destroyed. **If one member's disk is intact, stop here and bring that member back first:** it may hold the only copy of the newest writes. Leave it out of the loop, and retire none of the others until it answers
   ([Before you retire a safekeeper](#before-you-retire-a-safekeeper)). If it answers, two others are lost and the databases still do not start, go to
   [Two of three safekeeper disks lost](#two-of-three-safekeeper-disks-lost):
   ```sh
   for id in 4 5 6; do peatctl POST "/sk/$id/decommission"; done   # your lost ids, not these
   ```
   (Here the lost members were 4, 5 and 6.) Expect `200 {"decommissioned":4}` and so on. A 409 with `retryAfterS` is a wait (the storage controller not back, a replacement running): ask again after that many seconds.
4. Recover each database, dry first:
   ```sh
   peatctl POST '/db/<name>/recover?dry=1'
   peatctl POST '/db/<name>/recover'
   ```
   The first answers 409 with `retryAfterS` (30) while a retired member's pod is being removed; ask again. The 200 carries `reachesAt` and the `loss`: read them, and tell whoever needs to know that everything written after `reachesAt` is gone.
5. Check: a client connects with its old connection string and reads its rows (the compute starts on the first connection). The first connection to a sleeping database right after `recover` can drop once; try again.

#### Two of three safekeeper disks lost

Two members lost their disks and the third is intact and answers. No database can be written to: two of a timeline's three members make its quorum, and a replacement cannot move a timeline without one (each move fails with
`not enough successful reconciliations to reach quorum size`, and the job starts again). No answer names the way out. `recover` says there is nothing to recover while the intact member knows the timeline; a decommission of a
lost member says to wait for a replacement whose count never falls, or offers `force=1`; and `force=1` on the two lost ones alone brings no database back. The way out retires the intact member too and recovers each database
from what the pageserver has **uploaded** to the store. **A write that is not in the store by then is given up**, whatever the intact member's disk holds. Here member 3 is intact and members 1 and 2 are lost: use your own ids.

**What each database was told is saved is known to its running compute and nowhere else**, and no compute can start until these steps are done. So until then delete, restart or resize no compute, and run step 2 at once, because
a compute can go by itself and take what it knows with it. A compute with no client is put to sleep in its time (30 minutes by default, less where a database says so), and neither a dump nor a `psql` run inside the compute
counts as a client (in a lab run an admin's session was ended after 65 s, in the middle of its work, with an `idleAfter` of a minute). And Kubernetes can evict one: in a lab run a compute in the middle of a large load went
two and a half minutes after the loss (`pgdata exceeds the limit`).

1. Check the two disks are lost and the third is not (step 1 of [Disks lost](#disks-lost), and [Before you retire a safekeeper](#before-you-retire-a-safekeeper)).
2. In a new, empty directory: from every running compute, note what it was told is saved, keep it from going to sleep, then dump it.
   ```sh
   computes() { kubectl -n peat-compute get pods -L compute --no-headers | awk '{print $1, $NF}'; }   # pod, database
   position() {   # pod, database
     kubectl -n peat-compute exec "$1" -c compute -- timeout 20 psql -h 127.0.0.1 -U cloud_admin -d postgres -XAtF' ' -c \
       "select '$2', restart_lsn, to_char(pg_postmaster_start_time() at time zone 'utc', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') from pg_replication_slots where slot_name = 'wal_proposer_slot'" >> told.txt || echo "NO POSITION: $2"
   }
   dump() {   # pod, database
     if kubectl -n peat-compute exec "$1" -c compute -- timeout 30m pg_dumpall -h 127.0.0.1 -U cloud_admin --lock-wait-timeout=20s > "dump-$2-$1.sql.part" 2> "dump-$2-$1.err"
     then mv "dump-$2-$1.sql.part" "dump-$2-$1.sql"; echo "dumped: $2"; else echo "NOT DUMPED: $2 (dump-$2-$1.err)"; fi
   }
   touch told.txt   # it stays empty when no compute is running
   computes | { while read -r pod db; do position "$pod" "$db" </dev/null & done; wait; }
   cat told.txt
   [ -e idle-before.txt ] || { kubectl get databases.peat.zabaca.com -A --no-headers -o "custom-columns=NS:.metadata.namespace,NAME:.metadata['name'],IDLE:.spec.idleAfter" > idle-before.tmp && mv idle-before.tmp idle-before.txt; }
   if [ -e idle-before.txt ]; then   # no sleep for a database with a compute; nothing is changed before the old values are saved
     kubectl get databases.peat.zabaca.com -A --no-headers | while read -r ns db rest; do
       computes | grep -q " $db\$" && kubectl -n "$ns" patch databases.peat.zabaca.com "$db" --type merge -p '{"spec":{"idleAfter":"24h"}}' </dev/null
     done
   else echo "NOT SAVED: idleAfter is unchanged, run these lines again"; fi
   computes | { while read -r pod db; do dump "$pod" "$db" </dev/null & done; wait; }
   ```
   A line of `told.txt` is a database, a log position (every write its compute was told was saved is at or before it) and when that compute started (UTC). Delete the line of a compute that started after the disks were lost, or only seconds
   before: it may not have learned its position. After a `NO POSITION`, run the `position` line again for that compute. `idle-before.txt` has each database's `idleAfter` as it was, written once: step 6 ends by putting it back (if you stop before that, run its last block once you no longer need the computes).

   A dump is your data and its roles' password hashes: keep it as you keep the database. It reads what was committed, without the writes that are still waiting for the quorum. Only a file that ends `.sql` is whole.

   **Two kinds of write are answered before the quorum has them, and neither the positions nor the steps below cover them.** A session that set `synchronous_commit` to `off` or `local`. And a commit that was cancelled while it
   waited for the quorum (a cancel request, which some drivers send at their own query timeout, or `pg_cancel_backend`): the client is told `INSERT 0 1`, say, with a warning. In a lab run such a row was gone after recovering a database
   that read `all`. The dump has both, if it was taken after them.

   **A dump that failed** says why in its `.err` file, and the `.part` file beside it is not whole. The likely cause: a statement that waits for the quorum keeps its locks until it ends, so a table that an `ALTER TABLE` or a `TRUNCATE`
   holds cannot be read (`canceling statement due to statement timeout`, `waiting for AccessShareLock`), and `pg_dumpall` stops there, leaving the later databases of that compute undumped. `pg_dump --exclude-table` is no way round: it
   still reads parts of a left-out table (a `serial` column's default, a view over it) and waits for the lock with no time limit, as lab runs showed. Copy that compute's tables one by one instead, which locks only the table being read:
   ```sh
   pod=POD db=DATABASE   # both from the name of the failed dump's .err file: dump-DATABASE-POD.err
   run() { kubectl -n peat-compute exec "$pod" -c compute -- env PGOPTIONS='-c lock_timeout=20s' timeout 30m psql -h 127.0.0.1 -U cloud_admin -XAt "$@" </dev/null; }
   for d in $(run -d postgres -c "select datname from pg_database where datallowconn and not datistemplate"); do
     run -d "$d" -c "select oid::regclass from pg_class where relkind = 'r' and relnamespace::regnamespace::text not in ('pg_catalog', 'information_schema')" | while read -r t; do echo "$d $t"; done
   done | { n=0; while read -r d t; do   # the files are numbered: a table's name may not do as a file's
     n=$((n+1)); f="$db.$n.copy"
     if run -d "$d" -c "copy $t to stdout" > "$f.part"; then mv "$f.part" "$f"; echo "$f $d $t"; else echo "NOT COPIED: $d $t"; fi
   done; } | tee "$db.copies.txt"
   ```
   `DATABASE.copies.txt` says which file holds which table. These are rows only. Missing from them: table definitions, roles, sequence positions, large objects, views and materialized views, foreign tables, and every table named `NOT COPIED`.

   **Never end a waiting statement, whatever it is: it takes effect at once, and a transaction shows only as `commit`, so you cannot see what it would do.** The held tables stay uncopied. If step 3 reads `all` for the database, the store has
   their acknowledged rows and no copy is needed; if it reads `short`, stop and ask in an issue on this repository. The `30m` above and in `dump` is a limit on each command: raise it for a database that takes longer.
3. **Compare with the store**, before anything is retired:
   ```sh
   peatstore() {   # the intact member's id
     kubectl -n peat exec "$(kubectl -n peat get lease peat-control-leader -o jsonpath='{.spec.holderIdentity}')" -c control -- bun -e '
       const [member, told] = process.argv.slice(1)
       const { scoped, storcon } = await import("/app/src/control/cluster.ts")
       const { attachedPageserverApi } = await import("/app/src/control/calls.ts")
       const at = (lsn) => { const [high, low] = lsn.split("/"); return (BigInt("0x" + high) << 32n) + BigInt("0x" + low) }
       const get = async (u, scope) => {   // ten seconds for each request; null is "it does not have the timeline", anything else unanswered is an error
         const r = await fetch(u, { headers: scoped(scope), signal: AbortSignal.timeout(10_000) }).catch((e) => { throw new Error(u + " gave no answer: " + e.message) })
         if (r.status === 404) return null
         if (!r.ok) throw new Error(u + " answered " + r.status)
         return r.json()
       }
       const saved = {}
       for (const line of told.split("\n")) { const [db, lsn] = line.split(" "); if (lsn && (!saved[db] || at(lsn) > at(saved[db]))) saved[db] = lsn }
       for (const { name, tenant, timeline, mode } of await (await fetch("http://localhost:8080/dbs")).json()) {
         if (mode !== "primary") continue
         if ((await storcon("GET", "/control/v1/tenant/" + tenant)).json.shards.length > 1) { console.log("sharded", name, "(not covered: stop)"); continue }
         const path = `/v1/tenant/${tenant}/timeline/${timeline}`
         const sk = await get(`http://safekeeper-w${member}-0.safekeeper:7676${path}`, "safekeeperdata")
         const ps = await get((await attachedPageserverApi(tenant)) + path, "pageserverapi")
         if (!ps) { console.log("absent", name, "(the pageserver does not have it: stop)"); continue }
         const store = ps.remote_consistent_lsn_visible, want = saved[name]
         const coming = (lsn) => at(ps.last_record_lsn) >= at(lsn) || (sk !== null && at(sk.flush_lsn) >= at(lsn))
         if (want) console.log(at(store) >= at(want) ? "all   " : coming(want) ? "wait  " : "short ", name, "told", want, "store", store)
         else if (!sk) console.log("absent", name, "(not on member " + member + ")", "store", store)
         else if (at(store) >= at(sk.flush_lsn)) console.log("disk  ", name, "store", store)
         else if (at(sk.commit_lsn) > at(store) || at(ps.last_record_lsn) > at(store)) console.log("wait  ", name, "store", store, "member", sk.flush_lsn)
         else console.log("more  ", name, "store", store, "member", sk.flush_lsn)
       }
     ' "$1" "$(cat told.txt)"
   }
   peatstore 3
   ```
   - `all`: **the store holds every write the database's compute was told was saved.** Nothing acknowledged is lost, however far behind member 3 is, apart from the two kinds of step 2 (`synchronous_commit` off or local, and a commit
     cancelled while it waited).
   - `wait`: the store is behind, and the pageserver or member 3 holds what is missing: run it again. The pageserver uploads by itself within 10 minutes, later with a slow store. Still `wait` after 15 minutes with the store reachable: treat it as `short` if it
     has a `told` position, as `more` if not.
   - `short`: the compute was told of writes that the store does not have and that neither the pageserver nor member 3 holds. A compute that is up sends member 3 what it still keeps, so run it once more after a few minutes; if it
     stays `short`, member 3 is further behind than the compute's log goes, and recovery gives those writes up. The dump of step 2 has them, but for a table that was held.
   - `disk`: no compute to ask. The store holds everything on member 3's disk, and **nothing can show that member 3 had every write**: the newest ones may be lost, and how many cannot be known. In lab runs one such database came
     back with every row, another with 100 of its 600 acknowledged rows.
   - `more`: no compute to ask, and member 3's disk holds writes past the store that will not be uploaded (it does not know them to be committed, as after a hard restart). Recovery gives them up, acknowledged or not: the database goes back to `store`, which can
     be far behind (in a lab run, to before its tables were made). They stay on its disk.
   - An error (a member or a pageserver that does not answer in ten seconds) shows nothing: run it again.

   **If any database that cannot be written to reads anything but `all`, stop.** Steps 4 to 6 cannot be undone, and they decide for every database at once: retiring member 3 takes its disk from all of them. Up to here nothing has been
   retired, and every disk and compute is as it was. Go on only if the owner of each database that reads something else agrees to lose its newest writes, or all of them: how far back a database goes is shown only after member 3 is
   retired, by the preview of step 6. A database that was asleep when the disks were lost can never read `all`. A database that takes writes has two other members and needs none of this, whatever its line says.
4. Retire the two lost members:
   ```sh
   for id in 1 2; do peatctl POST "/sk/$id/decommission?force=1"; done   # your two lost ids
   ```
5. Stop the intact member, then retire it. Its folder `sk-3` stays on its machine: leave it there until you have checked your rows.
   ```sh
   kubectl -n peat scale statefulset safekeeper-w3 --replicas=0
   kubectl -n peat wait --for=delete pod/safekeeper-w3-0 --timeout=120s
   peatctl POST '/sk/3/decommission?force=1'
   ```
6. Recover each database, dry first (as in step 4 of [Disks lost](#disks-lost)). The preview's `lsn` is where the data will reach: **if it is lower than that database's `store` in step 3, do not recover; ask in an issue on this repository.** The preview's `loss`
   note speaks of a pageserver that lost its disk; here it did not. A `short` database gets its missing rows back from its dump, by hand, after the recovery.

   Then, in the directory of step 2, put back each database's own `idleAfter`:
   ```sh
   while read -r ns db idle; do
     [ "$idle" = "<none>" ] && v=null || v="\"$idle\""
     kubectl -n "$ns" patch databases.peat.zabaca.com "$db" --type merge -p "{\"spec\":{\"idleAfter\":$v}}" </dev/null
   done < idle-before.txt
   ```

Run on a kind cluster (2026-12-23) with these commands, two of three safekeeper folders wiped each time (the numbering of the copied files and the saving and putting back of `idleAfter` came later, and were tried without a cluster):

- under a writer, with the store reachable: `all` for the database being written, `disk` for one asleep and uploaded; after the recovery both had every row.
- uploads frozen, three databases asleep with their last writes not uploaded, the third member and a pageserver killed, the store back and 10 minutes waited: the three read `more`, and one recovered anyway came back without its table. The
  database with a compute read `wait`, then `all`, and had every acknowledged row.
- the third member stopped through 390 MB of writes, the compute never restarted, the pageservers paused and then killed: `short`. The dump held all 200,001 rows; the recovered database had 180,001.
- the same lag with the pageservers left running: `wait`, then `all` within two minutes although the third member stayed some 390 MB behind, and the recovered database had all 200,001 rows.
- statements left waiting for the quorum in two of the computes: an `ALTER TABLE` made that database's dump fail while the others were dumped, and the table-by-table copy got every table but the held one.
- a commit cancelled while it waited: answered `INSERT 0 1`, its database `all`, the row gone after the recovery.
- a database asleep when the disks were lost, its third member stopped before its last 500 writes and the store frozen then: `disk`, and 100 of its 600 acknowledged rows after the recovery.

### A machine lost

The machine is gone for good (with `spread: none` that is every piece; otherwise the pieces that were on it: a pageserver, the controller or the control layer, and perhaps one safekeeper).

1. Tell the cluster the machine is gone, and name the machine that takes its place. The new machine must be one that holds no safekeeper of the platform (a safekeeper's replacement never goes beside another member), so with three
   safekeepers on three machines it is a fourth:
   ```sh
   kubectl delete node <lost-machine>
   kubectl label node <new-machine> peat.zabaca.com/machine=true
   ```
   If the cluster has not noticed the machine yet (a `NotReady` Node is not moved, whatever its state), delete its Node anyway: a Node that is deleted is moved at once.
2. Wait for the operator to place the pageserver, the storage controller and the control layer that were on the lost machine on the new one (a minute or two in the lab; up to 150 s when the operator's pod was
   on the lost machine too, most of it the cluster's own wait before it evicts a pod of a machine that is gone):
   ```sh
   kubectl -n peat get pods -o wide
   kubectl get events --field-selector reason=MovedOffLostMachine
   ```
   Expect every pod Running 1/1, none on the lost machine, and the event on the Platform. Until then `peatctl` may fail ("pods ... not found"): the lease can still name a control pod that was on the lost machine, and
   the call is made when the acting pod is on a machine that is there.
3. Wait for the control layer's replacements. It marks each safekeeper whose Node is gone (`sk-nodegone-<id>`, up to a minute or two after the Node was deleted) and makes a new member for each on the new machine, one at a
   time. **Retire the old members only after the new ones run.** The retirement says so itself: for a member whose machine is gone, `decommission` answers 409 (with `force=1` too) until its replacement is Ready, and names what
   it waits for. Retiring early is what it keeps you from: with no member left to replace, the control layer seeds three new ones on the machines its own settings name, which still name the lost one until the operator has moved
   them (a step that waits for every piece to be ready), and they stay Pending.
   ```sh
   kubectl -n peat get pods -l app=safekeeper -o wide
   ```
   Expect a new pod (a new id) Running 1/1 on the new machine for each old member of the lost one, beside the old, Pending (about a minute and a half in the lab for one member; three more minutes for three).
4. Retire each old member of the lost machine that is still there (the Pending pods' ids; the Zone column of `kubectl -n peat get safekeepers.storagecontroller.peat.zabaca.com` names the machine each was on; a replacement that moved
   every timeline has closed its old member itself). **First be sure the lost machine is destroyed, and retire only its members** (a machine that can come back still holds what its member wrote: bring it back). If the
   members that were not on it do not answer either, stop and find out why ([Before you retire a safekeeper](#before-you-retire-a-safekeeper)). Ask without `force` first:
   ```sh
   peatctl POST '/sk/<id>/decommission'
   ```
   Expect `200 {"decommissioned":<id>}`. While other members answer, that says every timeline it was in is held by them; when none does, only that it was marked lost and each other was shown lost. A 409 with `retryAfterS` is a wait: ask again after that many seconds. Its `waitingFor` is one of:
   - `the control layer to make the replacement ...`: the control layer has not made it yet (it starts a minute or so after the Node was deleted);
   - `the replacement of safekeeper <id>, member <new id>, to be Ready`: it is being made;
   - `a machine that can take the replacement: label one ...`: **no machine can take it** (every labelled machine already holds a member, or is gone): label one with `kubectl label node <machine> peat.zabaca.com/machine=true`
     and the control layer makes the replacement within a minute;
   - `the replacement of safekeeper <id> to end`: it runs and is moving the timelines. The answer also counts the ones that still list the member (`todo`): **ask again while that count falls.**
   It never holds back a member whose machine is there (a disk that died: [Disks lost](#disks-lost); a machine that came back), nor the old members of a lost cluster, which have no pod.

   A 409 without `retryAfterS` is a refusal: it says that the disks of the lost machine may still hold the newest writes, or counts the timelines that still list the member or were not answered about. If the machine can come back,
   bring it back (its Node, and its platform label): the member answers again, and the control layer tries its replacement again by itself, within about five minutes, and closes it once every timeline has moved. A member that
   answers is never decommissioned by hand, with `force=1` either.

   **Do not force while the replacement still moves timelines:** `force=1` ends the job where it is. `peatctl GET /sk-replace` shows it: `current` is the job under way (`lost` is the member it replaces, `done` of `total`
   timelines moved) or null, and `history` how the earlier runs ended (`phase`: `done`, `done with unknowns`, `done with failures` or `failed`; it is kept in the control pod's memory and is empty after that pod restarts). While the member is not retired the control layer may run the job again, so force
   only once a run for this member has ended in `history` and the count is no lower than before that run, and only when the machine is not coming back (destroyed, or its disk gone):
   ```sh
   peatctl POST '/sk/<id>/decommission?force=1'
   ```
   `force=1` retires the member whatever it alone holds. Lost with it: what was written and not yet uploaded to the store, for every timeline whose newest writes are only on members that are gone. No command brings the member back.
5. Wait for the platform, and recover only what the answer says is lost:
   ```sh
   kubectl wait --for=jsonpath='{.status.phase}'=Ready platform/peat --timeout=900s
   peatctl POST '/db/<name>/recover?dry=1'
   ```
   With the default three keepers on three machines a machine holds one of them, so two still know each database's timeline: the answer is a 409 "nothing to recover" and the database is whole (the lab: both databases
   kept every row). Recover as in [Disks lost](#disks-lost), step 4, when the lost machine held a majority of the keepers (with `spread: none`, all of them), and check as in its step 5.

The machine coming back instead (a Node of its name, with the label) needs none of this: see "A machine that comes back" above.

**Already retired too early (a release before the refusal)?** The signs: new safekeeper pods that stay Pending with no node (`kubectl -n peat get pods -l app=safekeeper -o wide`), and the Platform reading `Upgrading` ("precheck: the platform is
not settled: safekeeper-w<id> is not ready"), `Halted` after ten minutes of it, or `Failed` for want of machines. The new members never started, so they hold nothing. The cause is the control layer's settings, which still name
the lost machine for the members it seeds, and the operator's step that would correct them waits for every piece to be ready. What does **not** get out of it: deleting the Pending member's StatefulSet (tried: the control layer makes it again, on the machine it recorded,
"finishing a seeding that stopped half way"), `stopped: true` (tried: a stop waits for the settings change to end, and sat there fifteen minutes), and retiring the member (it was never registered with the storage controller, so
`decommission` has nothing to retire; by the code, not tried). What does, tried in the lab (the whole block as written, on the code with PR 170: Ready a minute after the patch on a platform with no databases; about three and a half minutes with two databases, before PR 170), is one edit to the Pending member's StatefulSet, to a live machine that holds no other member:
When no labelled machine without a member is left (the Platform reads `Failed` for want of one), first label one:
```sh
kubectl label node <machine> peat.zabaca.com/machine=true
```
Then the patch, which stops unless the member never started (its pod is Pending) and the storage controller does not list it: a member that ran, or is listed, holds or is named by timelines, and is not to be moved by a selector:
```sh
(
  set -e
  id=<id>; machine=<machine>
  [ "$(kubectl -n peat get pod safekeeper-w$id-0 -o jsonpath='{.status.phase}')" = Pending ] || { echo "safekeeper $id is not Pending: not patched"; exit 1; }
  if kubectl -n peat get safekeepers.storagecontroller.peat.zabaca.com safekeeper-$id >/dev/null 2>&1; then echo "safekeeper $id is listed by the storage controller: not patched"; exit 1; fi
  kubectl -n peat patch sts safekeeper-w$id --type merge -p "{\"spec\":{\"template\":{\"spec\":{\"nodeSelector\":{\"kubernetes.io/hostname\":\"$machine\"}}}}}"
)
kubectl wait --for=jsonpath='{.status.phase}'=Ready platform/peat --timeout=900s
```
Do it for each Pending member, each on a machine of its own. The pod starts there, the control layer registers it, the check passes and the operator writes the settings with the machines that are there now. A platform that had already
reached `Halted` (ten minutes of the check failing) needs the halted step asked for again once the member runs: `kubectl patch platform peat --type merge -p "{\"spec\":{\"requests\":{\"retry\":\"$(date -u +%Y-%m-%dT%H:%M:%SZ)\"}}}"` (what `peat retry` writes).

### The whole cluster lost

The store, and what was kept outside the cluster (the Platform file, the Database files, the store's credentials, the keys of [Keeping the keys](#keeping-the-keys)) remain. Everything else is
rebuilt from the store. **Node names:** the new cluster's machines need not carry the old names. A pageserver registers with the storage controller under a zone, which is `pageserver-<id>` for a pageserver
the operator placed with a release that records zones (the `zone` in the ConfigMap `peat-placements`; `kubectl -n peat get cm peat-placements -o jsonpath='{.data}'` on the old platform shows it), and the
restored records carry that zone, so a new cluster under other node names registers the same one with no edit (the lab rebuilt under other names with none). A platform whose pageservers were
registered under their machines' names (a placement with no `zone`, made before zones were recorded, never moved) needs `pageservers.zones` in the new Platform naming those zones (the old machines' names)
before the Platform is first applied, since a zone is never changed once placed: read them from the old platform's `peat-placements` or from the copy (`storcon_records dump`, below, `availabilityZoneId`
of each pageserver). That second case follows from the code (`choosePlacements`, `render.ts`) and was not run.

1. **A new cluster, the same Platform, applied stopped.** Install the operator, label every machine the platform is to run on (at least as many as its keepers, three by default), put the kept Secrets in the platform namespace,
   and apply the Platform with the same `objectStore` and `keys` and **`spec.stopped: true`**: the operator makes every piece and starts none, so the pageservers and the controller never wait for records that are not there
   yet (a pageserver started before the restore sits in a retry loop that ignores a stop for the whole of its five-minute grace period, which is what this order spares; it needs a release that has `spec.stopped`, this one does). Do not apply any Database object. `peat.yaml` is the install file of the Platform's release; the files are in the working folder of [Keeping the keys](#keeping-the-keys) (`cd "$HOME/peat-work"`, a private folder,
   made with `umask 077`; the store's key is in its two `AWS_` files, so nothing secret is typed here):
   ```sh
   cd "$HOME/peat-work"
   kubectl apply --server-side -f peat.yaml
   kubectl label node <machine> peat.zabaca.com/machine=true
   kubectl -n peat create secret generic peat-store     --from-file=AWS_ACCESS_KEY_ID --from-file=AWS_SECRET_ACCESS_KEY
   kubectl -n peat create secret generic peat-kept-auth --from-file=auth_private_key.pem --from-file=auth_public_key.pem
   kubectl -n peat create secret generic peat-kept-ca   --from-file=tls.crt --from-file=tls.key
   kubectl patch --local -f platform.yaml --type merge -p '{"spec":{"stopped":true}}' -o yaml | kubectl apply -f -
   kubectl wait --for=jsonpath='{.status.phase}'=Stopped platform/peat --timeout=600s
   ```
   (`peat-store` and the others are the names your Platform gives; with a store of its own for each piece, one Secret for each, made the same way.) Expect `platform.peat.zabaca.com/peat condition met` after a minute or two:
   the Deployments and StatefulSets exist at no replicas, and `kubectl -n peat get pods` lists none.
2. **The tool's settings.** `storcon_records` takes the store as a `remote_storage` setting: `remote_storage={ endpoint='<objectStore.endpoint>', bucket_name='<bucket>', bucket_region='<region>', prefix_in_bucket='<folder>' }`,
   with the folder `pageserver` for the pageservers' store and `storage-controller` for the copy of the records (the defaults; with a store of its own per piece, that piece's bucket). The platform's own pieces carry exactly the settings
   they run with, so read them from there, with the Secret that holds each store's key and the private authority, if the store has one:
   ```sh
   PS=$(kubectl -n peat get sts pageserver-w1 -o jsonpath='{.spec.template.spec.initContainers[1].args[0]}' | grep '^remote_storage=')
   RC=$(kubectl -n peat get deploy storage-controller -o jsonpath='{.spec.template.spec.containers[0].command}' | grep -o 'remote_storage=[^"]*')
   field() { kubectl get platform peat -o jsonpath="{.spec.objectStore$1}"; }
   PS_SECRET=$(field .pageservers.credentialsSecret); PS_SECRET=${PS_SECRET:-$(field .credentialsSecret)}
   RC_SECRET=$(field .records.credentialsSecret);     RC_SECRET=${RC_SECRET:-$(field .credentialsSecret)}
   CA_CONFIGMAP=$(field .ca.configMap); CA_KEY=$(field .ca.key); CA_KEY=${CA_KEY:-ca.crt}; CA_MARK=${CA_CONFIGMAP:+'#CA#'}
   echo "$PS"; echo "$RC"; echo "$PS_SECRET $RC_SECRET ${CA_CONFIGMAP:-no private authority}"
   ```
   Expect two lines starting `remote_storage={ endpoint=`, then the Secrets' names. (`pageserver-w1` is the first pageserver; every pageserver has the same store.)
3. **The tool's pod, and the storage controller's records.** A pod made of the storage image, under the storage controller's account and with its label (its network policy lets it reach the store), from
   [`examples/records-tool.yaml`](examples/records-tool.yaml), run from this folder (`control/` of a checkout of this repository). It mounts each store's Secret, and the private authority's ConfigMap when there is one (`CA_MARK` is `#CA#` only then, and the `sed` takes it off those lines), and the key is read inside the pod:
   ```sh
   cd <this folder>
   IMAGE=$(kubectl -n peat get deploy storage-controller -o jsonpath='{.spec.template.spec.containers[0].image}')
   sed -e "s|@IMAGE@|$IMAGE|g" -e "s|@PS_SECRET@|$PS_SECRET|g" -e "s|@RC_SECRET@|$RC_SECRET|g" -e "s|@CA_CONFIGMAP@|$CA_CONFIGMAP|g" -e "s|@CA_KEY@|$CA_KEY|g" \
     -e "s|^$CA_MARK||" examples/records-tool.yaml | kubectl apply -f -
   kubectl -n peat wait --for=condition=Ready pod/records-tool --timeout=180s
   kubectl -n peat exec records-tool -- sh -c 'AWS_ACCESS_KEY_ID=$(cat /ps/AWS_ACCESS_KEY_ID) AWS_SECRET_ACCESS_KEY=$(cat /ps/AWS_SECRET_ACCESS_KEY) storcon_records scan-generations --pageserver-storage "$1" --output /tmp/generations.json' sh "$PS"
   kubectl -n peat exec records-tool -- sh -c 'AWS_ACCESS_KEY_ID=$(cat /rc/AWS_ACCESS_KEY_ID) AWS_SECRET_ACCESS_KEY=$(cat /rc/AWS_SECRET_ACCESS_KEY) storcon_records restore --to kubernetes --records-copy-storage "$1" --generations /tmp/generations.json --assume-stopped --accept-silent-safekeepers' sh "$RC"
   kubectl -n peat delete pod records-tool
   ```
   Expect the scan to print `N tenant shards ... found` (N is every database's shards) and the restore to end with `restored and compared: equal`. The two last flags say what
   the cluster's loss means: the old controller's pod address is gone (`--assume-stopped`: nothing runs, since step 1 started nothing) and so is every safekeeper's disk (`--accept-silent-safekeepers`). The flags and what they check
   are in [the tool's page](../storage_controller/kubernetes/README.md#the-copy-tool).
4. **Start the platform; the controller and the pageservers start, and the pageservers attach from the store.** Only now, and only after step 3 printed `restored and compared: equal`: a controller started before the records are
   back refuses to run, and a pageserver started before it sits in a retry loop that ignores a stop for the whole of its five-minute grace period. Then wait until every Deployment and StatefulSet has all the replicas it wants
   ready (read from the objects, so no count is assumed):
   ```sh
   kubectl patch platform peat --type merge -p '{"spec":{"stopped":false}}'
   kubectl wait --for=jsonpath='{.status.phase}'=Starting platform/peat --timeout=300s
   settled() { kubectl -n peat get deploy,sts --no-headers -o custom-columns=W:.spec.replicas,R:.status.readyReplicas | awk '$1 > 0 { n++ } $1 != ($2 + 0) { bad = 1 } END { exit !(n > 0 && !bad) }'; }
   for i in $(seq 1 200); do settled && break; sleep 3; done; settled && echo ready || echo "not ready after 10 minutes"
   ```
   Expect `ready` about 20 s after the platform reads `Starting`, whatever the number of pageservers and control pods. (The safekeepers are not made yet: they wait for the next step, and the Platform
   reads `Starting: waiting for safekeepers` until they are.)
5. **The old safekeepers.** The loop below retires every member it lists, with `force=1`, so run it only when all of this is true: this is the new cluster; no safekeeper pod is in it (`kubectl -n peat get pods -l app=safekeeper`
   prints `No resources found`); and the old cluster's safekeeper disks are gone, or given up for good (if the old machines can be brought back, they hold writes the store does not). **Do not run it again once the new
   members exist:** it would ask to retire them too, and `force=1` retires one that misses a single probe. To ask again for one that was refused, name its id.

   The restored records still name the lost members, and no StatefulSet exists for them, so the seeding of new ones waits until each is retired. Retire every member that is not already
   `decomissioned` (the list reads each one's scheduling policy; a copy written after earlier losses has some retired already), with the `peatctl` of ["Reaching the control layer's own routes"](#reaching-the-control-layers-own-routes):
   ```sh
   for name in $(kubectl -n peat get safekeepers.storagecontroller.peat.zabaca.com --no-headers | awk '$NF != "decomissioned" {print $1}'); do peatctl POST "/sk/${name#safekeeper-}/decommission?force=1"; done
   kubectl wait --for=jsonpath='{.status.phase}'=Ready platform/peat --timeout=900s
   ```
   Expect `200 {"decommissioned":<id>}` for each, and then the platform reads `Ready` within a minute or two: the control layer has made new members (`kubectl -n peat get pods -l app=safekeeper`).
   `force=1` is needed because nobody answers; without it the call is 409 and says so. A 409 with `retryAfterS` and "Waiting for: the storage controller to answer" is the controller not being back: ask again. These
   old members have no pod and no machine, so the refusal of [A machine lost](#a-machine-lost) never holds them.
6. **The control layer's records.** On the acting control pod:
   ```sh
   peatctl POST '/records-copy/restore?dry=1'
   peatctl POST /records-copy/restore
   ```
   The dry answer gives the copy's time, the records by kind, and `loginsToSupply`; the second writes them. It refuses, and writes nothing, when the cluster already holds any record or login, when the bucket holds no copy and when the copy cannot be
   read; a write that fails part way takes back what it wrote, so it can be asked again. The cluster becomes the copy's origin, so the same copy goes on being kept. With the same keys every login opens (`loginsToSupply` is `[]`). With keys made anew, each of
   those databases is back with no login and does not start until one exists: put the password the application holds in a file in the working folder (typed as in [Keeping the keys](#keeping-the-keys): `read -rs`), then
   `kubectl -n peat create secret generic db-<name>-login --from-file=password=<file>` and `kubectl -n peat annotate secret db-<name>-login peat.zabaca.com/tenant=<the tenant the answer shows>`.
7. **The Database objects.** Make the namespaces the databases lived in (a record names its namespace), then either apply your Database files, or have the control layer make one for each record (with the default settings):
   ```sh
   kubectl create namespace <the database's namespace>
   peatctl POST /records/copy
   ```
   Expect `"copied":["<name>"...]`. A Database object whose record is there attaches to the same data.
8. **Each database, under its own name.**
   ```sh
   peatctl POST '/db/<name>/recover?dry=1'
   peatctl POST '/db/<name>/recover'
   ```
   A 404 `no database <name>` just after the previous step, or a 409 with `retryAfterS`, is asked again after that many seconds. The 200 gives `reachesAt` and the `loss` (everything after `reachesAt` is gone). A restore to a moment before an earlier recovery
   works, since the recovery marks came back with the records.
9. **Check.** Give the operator half a minute to publish the database's name in its namespace (`kubectl -n peat-db get svc` lists it). A client connects with its old connection string, host and password, and verifies against the
   same authority (`peat-ca`, the kept one): its rows are those up to `reachesAt`. Clients keep their connection string, once the name leads to the new cluster's gateways.
10. **Put the keys away.** Move the working folder to where the keys are kept and remove it, as at the end of [Keeping the keys](#keeping-the-keys) (`cd "$HOME" && rm -r "$HOME/peat-work"`).

### Rehearsing with the drills

The drills (`src/drills/`) rehearse these recoveries on a platform, and are the way to find out before a disaster that the steps above still work. Run from this folder, with the platform's own kubeconfig named
(the shell's `KUBECONFIG` is never used, and the API server is printed first):

```sh
bun src/drills/run.ts list
bun src/drills/run.ts plan restore-store
bun src/drills/run.ts run setup --kubeconfig <file> --yes
bun src/drills/run.ts run restore-store --kubeconfig <file> --yes
bun src/drills/run.ts run recover-name --kubeconfig <file> --yes
```

`plan` prints every step against a fake world and changes nothing. `setup` makes the drills' database, `drill-par200` (about 8 minutes), and every other drill expects it: without it a run stops at "the platform is not in a known
good state" and changes nothing. `restore-store` wipes every pageserver volume and then every safekeeper volume and recovers the database from the store; `recover-name` loses every safekeeper's copy and recovers each database under its
own name. Both pass on a platform with one pageserver, `spread: none` (a rerun on kind took 372 s and 347 s). A run that was killed or could not undo is cleaned up with `bun src/drills/run.ts recover --kubeconfig <file>`;
the record of each run is kept under `$XDG_STATE_HOME/peat-drills` (`~/.local/state/peat-drills`). The header of `src/drills/run.ts` lists the rest (the settings a drill takes from the environment, the machine command for the drills that cut a machine).

**They are for a platform with no real databases.** `restore-store` and the other drills that wipe volumes refuse to start while the control layer lists any database whose name does not begin with `drill`: they would lose what had not
reached the store, of every database. `recover-name` refuses unless every database matches `PEAT_DRILL_RECREATABLE` (a pattern; names beginning `drill` always do). So rehearse on a platform made for it, or one whose databases are all
drills' own, not on the platform that holds real data.

## Deleting a Platform

Deleting the Platform object stops the operator acting; it does not take the platform apart. Everything it made stays as it is and keeps
running: the four namespaces and all in them (the storage controller and its records, the pageservers, the safekeepers and their data on
the machines, the control layer, the gateways, the computes), the databases and their data in the store, the logins and `peat-ca` copies
in the databases' namespaces, the admission policies and the cluster-wide roles. This is on purpose: a `kubectl delete platform` by
mistake costs nothing, and a Platform applied again (the same name and namespaces) is taken up where it was, by the operator's record of
what it made (`peat-owned` in its own namespace). The one thing that goes is the operator's own rule in its namespace for reaching the
store (`peat-operator-store`), which only the operator's checks of a Platform used.

To take a platform apart, by hand and in this order: delete every Database object while the control layer still runs (each one's
compute goes at once and its data after `databases.deleteHold`, a throwaway database's at once, while the control layer runs to remove it; a Database deleted once the
control layer is gone keeps its finalizer and waits); then delete the four namespaces (the pieces stop; the safekeepers' and
pageservers' folders stay on the machines, under the Platform's `hostPath`s, to be removed there); then the store's bucket or folders
if the data is to go. Removing Peat altogether is then `kubectl delete -f peat.yaml` (the install file's objects, the kinds included:
removing the kinds removes every Platform and Database object left).

## What the operator does not take over

Adoption, taking over a platform installed another way, is not in this release: a Platform that names `adopt` or `requests.applyPending`
is refused. An existing object of a piece's name that the operator did not make is refused and left alone (the Platform reads Installing,
naming it); the operator's record of what it made, in its own namespace, decides what is its own, and it never applies over, nor deletes,
an object outside it. A lost record (its ConfigMap deleted, a cluster restored with new UIDs) has no way back in this release: every piece
is then refused and left alone, the status says the record was made new, and the recovery is by hand (the record rebuilt from the objects'
UIDs, or the objects removed so the operator makes them again). Once any piece runs, a changed release goes through the ordered steps,
from the images the live pieces run when no release has been recorded yet.

## Disruption budgets

The operator renders them (`render.ts`, `budget`) for the safekeepers (one over every member's StatefulSet), the pageservers, the control
layer and the gateways: `maxUnavailable: 1`, `unhealthyPodEvictionPolicy: AlwaysAllow`, none for a single pod and none with `spread: none`
([the guide](../guide/how-it-works.md#draining-a-machine)). `maxUnavailable` counts from the replicas of the pods' controllers, so a
safekeeper being replaced (four StatefulSets, one member away) lets none be evicted, which a `minAvailable` would not. The other side of
it: the count fails while any pod under the budget has no controller. A replaced safekeeper on a machine that is switched off leaves such a
pod (`Terminating`, its StatefulSet gone, or made again under its name), so the control layer removes its object (`removeLeftoverPods`,
`control/safekeepers.ts`).

## A right the operator lacks

A 403 on a disruption budget, on a Job, on a copy published into a database's namespace (`peat-ca`, a login; a namespace being deleted or
over its quota answers 403 too), on a Database's status, on the count of the gateway ports taken or on removing what is no longer rendered
is listed in the pass's `refused` and in the status with the API server's words, and the pass goes on; a database whose copy was refused is
not told it has it. A 403 on anything else the pass reads or writes, once it has read the Platform, ends it there with the Platform
`Failed`, naming what was asked: what comes after could run without it (`NOTHING_RESTS_ON`, `reconcile.ts`). A refused write of the
Platform's own status is only in the operator's log. What is done on the side is best effort and may fail unsaid on the Platform: its
events, why a piece's pods are not ready, the move grants taken back by a pass that stops early, the budgets lifted for an absent control
layer.

## A copy the API server will not take

A copy published into a database's namespace that is refused for what it is (a webhook's denial, an invalid object, one too large: a 400, a 413, a 422, or the API server's words for too large) does not end the pass. The
status names the first three and counts the rest, the Platform reads Installing, and a database is not told of a login or a certificate that is not there. A certificate copy already there with the platform's certificate still
counts: only its update was refused. Any other failure of those writes ends the pass, as on every other object. Before anything is made, the record's entries for copies that went with their databases are dropped in one write:
a record grown too large takes no new entry, and this makes room.

## Databases

A database is a Database object, in any namespace; its name is unique across the platform. The control layer makes the storage behind
it (a new database, a branch of `parent`, a restore of `parent` to the moment `at`, a replica of `replicaOf`) and keeps its record in
the object's status, with a copy in the platform namespace (a ConfigMap `db-<name>`) from which a lost status is written again (so a
Database object deleted without its finalizer and made again, while that ConfigMap is there, attaches to the same data); the
operator publishes, in the object's namespace, the Secret `<name>-login` (username, password, host, URL) and the ConfigMap `peat-ca`
(the authority's certificate, for `sslmode=verify-full`; not published when `certificates.issuer` is set and `keys.caSecret` is not,
since the platform's own authority then signs nothing), and the status names both. `spec.closed: true` refuses every connection until it
is false again; `spec.requests.stop` puts it to sleep now (`peat stop` returns once its compute has ended, and `status.awake` turns false then). A stop, a person's or a gateway's idle sleep, shuts a door first: the database is marked `status.stopping`, so no gateway is handed its compute (none keeps its address, and it reads asleep) for the few seconds the gateways take to drop it, and only then is the compute stopped; a connection meanwhile or after waits and wakes a fresh compute, never one that is ending. `spec.idleAfter` is its own idle time before it sleeps (a primary, a branch or a replica alike; in whole minutes, at least one), in place of the Platform's `computes.idleAfter`; a change to it applies to an awake database at the gateways' next look. A deleted database's compute goes at once and its data after the Platform's
`databases.deleteHold` (`never` keeps it; a hold is fixed when the database is deleted; a [throwaway database](../guide/throwaway.md)'s goes at once, with no hold, when its object's spec and the platform's record both say it is one); a database made from another waits for its
branches to be deleted first, and the name can be used again at once. The control layer's HTTP API (`POST /db`, `/branch`, `/restore`,
`/replica`, `DELETE /db/<name>`) writes the same objects. `POST /records/copy` makes a Database object for every record that has none
(an install whose records are the control layer's older ConfigMaps, or a cluster whose objects were lost) and compares the two
(`?dry=1` compares only); `?held=<name>` first brings a deleted database back from its held data while the hold lasts.

`spec.requests.reset` resets a child to its parent's current head, while `spec.requests.restore` restores an existing database from
its own history to a timestamp or LSN. Both use a durable replacement-timeline mark, leave the old timeline active until the new one
exists, and preserve the Database name, route, port and login. Descendants,
replicas (for restore) and root databases (for reset) are refused. An in-place restore takes the database's own history, or a copy one of
its own restores kept (below); any other source is refused.
How it goes is `src/control/repoint-run.ts` (`runRepoint`), decided in `src/databases.ts`:

- **The door is shut only for the switch.** While the replacement is made the phase is unchanged and the database serves; the phase
  `Resetting` or `Restoring` (read as closed: no start, no rollover) is set just before the compute is stopped, and a failure before the
  record names the new timeline opens the door again. The stop is a close's and a move's (`stopCompute`, waited for until the pods are
  gone), not the stop through a door: that one joins a stop another pod began and stops nothing itself, so after a control layer that
  ended in the middle the record would be switched under a compute still running on the old timeline. A pod still there when the
  stop's wait is over is an error, said: the record is not switched under it. A pod told to go on a machine the control layer has
  found dead (`nodeStates`, the watch's) counts as gone, for every stop that waits: nothing will ever say it went.
- **The compute is looked at after the switch** (`startOnNew`). A wake that read the database before the door was shut can write its
  compute's spec and bring it up after the stop, and a start that finds the Deployment up keeps that spec. Whatever is up must be told
  the new timeline: one that is not is stopped and started once more; found a second time, the operation fails with the door shut and
  is tried again. A start is also refused a record whose timeline the database has left since it was read (`StaleDb`), and reads the
  database once more when its compute is up (`stillTheTimeline`): a slow start that outlived a whole reset, or one of a database that
  was asleep (which the reset does not start, so has nothing to look at), finds the timeline changed, stops the compute it made and
  is refused; one that only kept a spec already naming the new timeline leaves the compute alone.
- **A mark is its request's own.** An operation under way is settled before another request is read (`settleRepoint`), and nothing
  but its own request goes on with a mark: a newer request, or a status written again from the record (`settleRebuilt`), ends it by
  what the record names. On the old timeline it is given up and its unused timeline removed, however far the mark says it got; on the
  new one its end is carried out. A mark left over is never the timeline a later request switches to (it was made when the mark was,
  and every write since would be dropped).
- **Two control layers and one mark.** The mark is written and removed only on the version it was read at. A give-up claims it
  first (`givenUp`, before anything is removed, so one that stopped half way is finished and never gone on with), and the switch
  writes it once more just before the record (`switchAt`): of a control layer that lost the lead in the middle of its switch and the
  one that took over and gave the operation up, only one goes on.
- **The stored record and the status are two writes** (`saveDb`: the ConfigMap, then the status, which is the one read). A switch
  whose second write failed is put back to one at once, and again at a give-up (`mendRecord`): left apart, a status written again
  from the stored record would put the database on the replacement.
- **A replacement still being made is waited for.** The storage controller answers 409 for every refusal a pageserver gives it (429
  still making the timeline, 406 a point the history does not hold, 409 a timeline that exists), so on a 409 the pageserver is asked
  whether the timeline is there: there, it is the one made; not there and still being made, the next pass asks again for the same
  one; not there with a pageserver's refusal in the text, it is a refusal; not there with none (the controller's own conflict, a
  shard split under way), it is asked again. A refusal removes a replacement an earlier try may have made.
- **A reset takes the parent's version.** The record's `pg` becomes the source's, and the compute's Deployment is removed so the next
  start makes it for that version (as a move does); a child whose spec names another version is refused.
- **A warm rollover ends first.** The switch waits for a rollover that is under way, and `rollable` leaves a database with a reset or
  restore under way alone.
- **The timeline left behind.** A reset's is held for `databases.deleteHold` (a throwaway database's is removed at once, by the same two
  records as its delete; it has no restore). A restore's is the new timeline's ancestor: on a root it
  is not held (it goes with the database; held, it and the deleted root's data would each wait for the other), and a mark
  `restored-<new timeline>` (label `peat-recovered`, the shape of a recovery's) lets a later restore find a moment before it.
- **A restore can keep what it replaces** (`requests.restore.preserveAs`). The name is checked in `databaseAction` before anything
  changes (`preserveAsRefusal`: not the database's own, a valid new name, free across namespaces and records), and read into the mark
  once. At the step the timeline would be held, `keepAsBranch` makes it a Database of that name instead, as a move makes its old copy
  (`makeCopyObject`'s shape): the object first with `COPYING` and `PRESERVED` (`peat.zabaca.com/preserved-by: <database>`, `spec.parent`
  the database), then its record on the replaced timeline (the root's login, a port claim of its own, asleep), then the mark taken
  off. Every step is safe to repeat; a failure after the switch is tried again like any other. A name taken since is `NameTaken`: the
  timeline is held as a reset's is and the status says so, never an operation that keeps the database shut. The copy has no delete
  time: the platform never deletes it. It is not a descendant for the database's next reset or restore (`isBackupOf`), but it is for its
  deletion, which waits for it. **The way back** is a restore whose `source` is such a copy: `databaseAction` allows it (and then `at`
  is optional: none branches from the copy's head), the rest is `runRepoint` as for a reset from a parent (`createBranchTimeline` on the
  source). No restore mark (`restored-<new timeline>`) is written for a branch at a head, as no position is known, so a moment before
  it on the history the database had before is looked up on the copy.
- A database deleted meanwhile takes its unfinished operation with it (`dropRepoint`), and a status written again from the record
  counts a restore request as answered by its id.

### Read replicas

A replica (`spec.replicaOf: <primary>`, or `peat replica <primary> <name>`, or `POST /replica`) is a second compute on its primary's
data, read only, and is reached like any database: through the front door by its own name (`<name>.<database namespace>.svc`, or
`<name>.<domain>`), with its own `<name>-login` (the primary's login) and `sslmode=verify-full` against the published authority. It
reads the primary's rows with the usual replica lag (its compute streams the primary's write-ahead log from the safekeepers, and reads
pages from the pageservers), and a write is refused with Postgres's own error ("cannot execute ... in a read-only transaction"). The
gateways wake it on a connection and put it to sleep when idle, as a primary, and each on its own; waking it does not wake the primary.
A woken replica is Ready, and the gateways pass it a caller, only once it has replayed its primary's write-ahead log up to where the
safekeepers had committed it when the replica was started, so its first read sees every write acknowledged before the wake (asleep
or awake, the primary's last writes included). If it cannot catch up within 20 s of Postgres starting
(the safekeepers or the pageserver are slow), it answers anyway and its status says so, and it then catches up as it streams.
A replica runs its primary's version: moving a replica is refused, and moving its primary is refused while it has replicas (delete
them, move, make them again); deleting the primary waits for its replicas to be deleted first, as for its branches. A branch, a
restore or a replica of a replica is refused, naming the primary to make it from. A replica made before replicas had routes is given
its route by the control layer's next pass.

When every safekeeper is lost (every member's disk, so no member holds a timeline's write-ahead log), no database can start: what
each one wrote and the pageservers uploaded to the store is kept; what was written and not yet uploaded is gone.

**What that costs.** The writes since the pageserver's last upload, at most the tenant's `checkpoint_timeout`. A database made now has
60 s (Neon's own default is 600 s; an existing database keeps what it has, and `POST /db/<name>/history?days=<d>&checkpoint=<s>` sets it
for one, from 10 to 600; a throwaway database's history is not set, and the call is refused with a 409). A recovery keeps the tenant, so keeps its setting. Measured on kind with a writer of 43 small commits a second (13 KB/s of
log): at 600 s the acknowledged writes lost were 265 s on average and up to 597 s; at 60 s, 42 s on average and up to 60 s. The upload
cost of 60 s is about what the database writes (5.2 MB in 330 s for 13 KB/s of log), so a busy database uploads its writes once either
way and a quiet one a small file a minute. At a high write rate (0.3 MB/s on average) the pageserver also flushes at 48 MiB of log, so 600 s
lost 30 s on average and up to 109 s. The safekeepers' own copy of the log in the store is not a cheaper way to the same bound: a short
`partial-backup-timeout` (60 s) bounded the loss to about 60 s too, but each of the three members re-uploaded the unfinished 16 MiB segment
from its start each time, 0.55 MiB/s for one database writing 13 KB/s, about 35 times the pageserver's upload. The recovery does not
replay the stored log; it branches at the pageserver's last upload.

The way on:

1. The control layer's replacement job makes a new member for each lost one (it does so before anything else, one job at a time, a
   few seconds each), so three new members usually exist by the time a person looks; it then keeps the lost members and says
   "done with unknowns": it never accepts a total loss by itself. A job that ended that way holds back no other member's job.
   A member pinned to a machine whose Node was deleted is marked (`sk-nodegone-<id>`, apart from the lost-disk mark) a minute after
   the Node is gone, and replaced on an allowed machine the same way, with no edit of its selectors; a machine that is only
   unreachable or rebooting, or whose label was removed with the Node still there, is never treated so, and a Node that comes back
   before a replacement began clears the mark. A deleted Node is not evidence that the disk is lost: it may be whole and hold the
   newest writes. So retiring such a member (step 3) is refused, saying so, unless a closing count shows its timelines are all held
   by members that answer, or `force=1` is added to accept losing what was not uploaded.
2. A person checks that the loss is real before retiring anything: every lost member's machine has its data disk mounted where the
   Platform's safekeeper `hostPath` points (on Talos, `talosctl -n <machine> mounts` or `talosctl -n <machine> get mountstatus`;
   elsewhere `findmnt -T <path>` or `df <path>` on the machine; read the TARGET or the Mounted-on column). A member that restarted on an empty folder because its disk was not
   mounted is not lost: mount the disk and restart its pod, and it starts on its data (the replacement made meanwhile is then finished
   by the control layer, its timelines moved to the new member, as for any lost member that answers again).
3. The person retires each lost member, **and only a lost one** ([Before you retire a safekeeper](#before-you-retire-a-safekeeper)): one that does not answer but has no lost-disk mark is not known to be lost.
   `POST /sk/<id>/decommission`, in any order and at any moment, also while a replacement job
   runs: a job whose member was retired stops and keeps what it made, and whatever the retirements leave short of the Platform's
   number of members (the three, or five) the control layer makes itself, on machines that hold none, on its next pass (every 5 s, once no
   replacement is running; each new member then takes some seconds to start) (`sk-topup:` in its log). A timeline no member answers about counts as answered when
   every member its set lists carries a current lost-disk mark (and has no Ready pod) or is already retired; one member alive, or only silent with no mark, keeps
   it unknown and refuses (`force=1` retires anyway). When no member answers, a silent one is refused all the same unless it is itself marked and each other is shown lost. A retirement removes the member's StatefulSet and marks it retired in the
   storage controller; its folder on the disk stays, but no command brings that member back.
   A member that is only Node-gone (step 1) is refused, whatever else answers, until the person has decided the machine is not coming
   back: `POST /sk/<id>/decommission?force=1` for each member of the destroyed machine (on `spread: none` all three), accepting the loss of what was not uploaded
   (the `recover` answer says the amount is unknown, and the moment the recovered data reaches: [When something is lost](#when-something-is-lost)). If the machine comes back instead (a Node of its name, and its
   platform label, which a returned Node does not have), its members start on their disks, answer again, and the control layer
   finishes the replacements it made, moving each timeline to the new members: nothing is lost and no retirement is needed.
4. If every listed member is retired and no safekeeper StatefulSet exists, the control layer seeds three.
5. Each database is recovered under its own name, `POST /db/<name>/recover` (`?dry=1` first says what it would do): a new timeline
   from the store's last upload, the same name, address and login. Asked before three Active members answer, or while a lost member
   is not retired, it refuses and says what it waits for ("Waiting for: safekeeper 1, 2 do not answer and are not retired: ..."). Asked just after the retirements, while a retired member's pod is still being removed (a minute at most), or while the control layer is still making a missing member, the 409 carries `retryAfterS` (30) and says to ask again: that is a wait, not a refusal, and the drills ask again a bounded number of times (six) before they fail. A member that may still hold the timeline (not retired, silent) never carries one.

### Gateway ports

Every database, replica and branch has a port of its own behind the front door, from 15010 to 32767 (17,758 ports; a deleted database's stays taken while its data is held). The range is one setting
that the control layer, the gateways and the operator share (`src/route-ports.ts`). It ends below 32768, where the kernel's ephemeral range starts in a pod, so an outbound dial can never hold a
route's port: a change that widens the gateway pods' `ip_local_port_range` downward breaks that. A new one is the first free, so a port above 19998 is handed out only when every one below it is taken.
`peat status`, `.status.routePorts` of the Platform and the metrics `peat_control_route_ports_used` and `peat_control_route_ports_total` say how many are taken.

**The ports are not the number of databases a platform takes.** It is supported with up to 5,000 databases, replicas and branches ([how many databases](../guide/monitoring.md#how-many-databases)): the operator's own objects grow with each and the API
server refuses them long before the ports run out. `peat status` and an alert warn from 4,000 ports taken (`DATABASES_WARNED` in `src/route-ports.ts`).

A gateway is ready once it has tried to listen on every route of a list it read (`/health?ready=1` on its metrics port, the readiness probe; the liveness probe asks `/health`, which does not
wait), so that a rolling upgrade keeps the other one until then. A route it cannot listen on does not hold it back, and with no list to read it is ready after two minutes.

A gateway of an earlier release listens only up to 19999. An upgrade restarts the gateways before the control layer, so none is handed a port its gateway refuses, but going back to such a release
leaves the databases whose port is above 19999 unreachable until the platform is on the later release again. Only a platform that has ever had more than 4,989 ports taken at once has any
([how to list them](../guide/upgrading.md#going-back-with-more-than-4989-ports-taken)).

### Who closes a connection first

The end of a TCP connection that sends the first FIN can keep it in TIME_WAIT for a minute. Toward a compute that end must not be the gateway: it would hold one of the gateway's local ports to that
one address, and a few hundred new connections a second would run them out. So when a caller goes, the gateway gives the compute 100 ms to close by itself (`computeCloseMs`), as Postgres does once
it has read Terminate, and ends it after that. A caller that vanishes with no Terminate is never closed over, and its backend holds a connection slot until the gateway ends it, so only so many of
one compute's connections are given the time at once (`computeCloseLimit`) and the rest are ended at once. Without that limit a pool of callers killed together, then made again, was refused for
lack of slots. The pooler's own connections to a compute go through the same code and share the limit.

Each gateway counts its own, so the operator gives each its share of about 20 (`closeLimitOf`: 20 divided by `gateways.count`, 10 at the most and 1 at the fewest), in the ConfigMap
`peat-gateway-share`. The gateways read it as a file, again every 10 s: a change of the count reaches them within a minute or two and restarts none. With no file (an operator of an earlier release)
a gateway takes 10; a gateway of an earlier release reads nothing.

**Some TIME_WAIT on the gateway's side is expected:** a connection ended at once because the limit was reached may be one the gateway closes first. Measured with one gateway and a driver that sends
Terminate and no TLS close (asyncpg's `terminate()`), about 1 in 100 at 64 closing at once. `pg_gateway_tcp_time_wait` on a gateway's metrics page is the kernel's count for the whole pod.

The pooled address dials the pod's own loopback for every client, to the pooler's one port among others, and those closes are left as they are: Linux reuses a loopback port in TIME_WAIT after a
second (`tcp_tw_reuse=2`, the default). Measured in a lab, 880 new pooled logins a second for 150 s had no error and no drift. At most 4,102 sockets were in TIME_WAIT toward the pooler, the port
that could run out, and about 16,000 in the whole pod, the pooler's own closes and the other loopback ones with them.

The gateway pods set no `net.ipv4.ip_local_port_range`. Route ports reach 32767, so a range must start at 32768, where the kernel's own starts: the most it could add is 32768 to 65535, a sixth
more ports than the default, and a lower start would let an outbound dial take a route's port.

### The warm rollover

An awake compute is replaced without a cold start by `src/control/rollover.ts` (the loop; the decisions and shapes are in `src/rollover.ts`, with no cluster). The user's account
is `guide/rollover.md`; this is how it keeps one writer.

- **The pod.** The compute's own Deployment is patched: its template gets the label `peat.zabaca.com/roll=<id>`, `ROLL=<id>` in the environment and a readiness probe that also
  asks `not pg_is_in_recovery()`, and its strategy `maxSurge 1, maxUnavailable 0`, so the Deployment controller makes a second pod beside the old one and takes the old one away only
  once the second is Ready. The template before is kept in the compute's Secret (`before-<id>.json`) for the way back.
- **The standby** is a Replica-mode spec on the primary's timeline (it streams from the safekeepers), in its own key of the Secret (`standby-<id>.json`): the hooks and the cache
  follower write only `config.json`, so a primary is never handed it. A pod of a `ROLL` template asks `GET /compute/standby?name=&roll=` before it starts compute_ctl and is
  answered `standby` (its own file), `primary` (only when `status.rollover.completed` is its id) or `hold` (it waits): a restarted standby never becomes a primary by itself.
- **The switch.** It waits for a quiet moment (no transaction older than `computes.rollover.longTransaction`, the standby within 8 MiB of the old compute's log; a stale compute's rollover also
  is put off, with its standby removed, when quiet hours begin), then shuts the door (`computeAddrs` gives no address for the database, the hooks answer 503 and `/compute/current` says no to the old pod), waits the settle, and
  measures the standby's lag again (at most 10 s to come within 8 MiB, else the rollover is put off with the old compute untouched). Then it writes `status.rollover.terminateAskedAt`, and asks the
  old compute_ctl to `/terminate` (Postgres shuts down fast, then the safekeepers elect at a higher term, which fences it for good, and the flushed position is returned). **Only a 200 or 201 that
  carries that position lets the standby be promoted** (`/promote` at that position); anything else takes the cold way below. compute_ctl's promotion ends in a reconfigure step that has
  panicked in every build tried (it blocks on the runtime it runs in) after Postgres has been promoted and elected: the standby is then asked whether it is a writable primary, and when it is,
  the spec is applied with `/configure`. The panic is raised while the step has `neon.max_cluster_size=-1` (no write backpressure) in a temporary file that postgresql.conf includes last.
  compute_ctl clears that file as the panic unwinds, so that `/configure`, which skips the catalog step and never touches the file, reloads with the spec's `0`. With a compute image from before
  that clearing, a rolled-over compute has no backpressure until it next starts or is reconfigured with the catalog step. The new compute is the database's once it is Ready; `config.json` then
  holds its spec. Every step is behind `leading()`: a pod that lost the lease stops there and writes nothing; the acting pod goes on from the status.
- **Failure.** Before `terminateAskedAt` the template and strategy are put back, the standby deleted, the old compute serves (a lost old pod or a Deployment stopped meanwhile ends it the same way,
  so no replica is made from the rollover's template with no writer). From it, the cold way: the Deployment is scaled to none, every pod of the database (the old, the standby, promoted or not) is
  deleted, the template and strategy are put back, and `startCompute` makes the next compute at once from a fresh spec, as any wake does: nothing waits for the pods to be gone (a wake meanwhile starts the
  same compute, and the start of a primary settles the log with the safekeepers at a higher term, which fences any writer left), and `status.awake` is true. Only a failure of the switch (the door was shut,
  `status.rollover.switchFailedAt` for an automatic one) counts against the platform; a standby that never ran in `ROLLOVER_STANDBY_WAIT_MS` (`StandbyNeverRan`, a put-off that is counted) counts toward the database's own `failures` and never `switchFailedAt`; a check that fails, no room, a long transaction are put-offs that count nothing. A failure raises an event on the Database (`RolloverFailed`; `RolloverStopped` when its
  automatic rollovers stop). What fails after the status says `done` is logged, never undone. A control layer
  that restarts reads `status.rollover`: `preparing` is put back; `switching` without `terminateAskedAt` is put back; with it, a Ready standby (writable primary) has its spec applied by `/configure`
  and is finished, else the cold way. The standby that the scheduler cannot place for 30 s (`ROLLOVER_UNPLACED_MS`) puts the rollover off with no failure; the size loop's step down skips it.
- **Guards** are one pure function, `rolloverVerdict`: the setting, a person's request, the owner's opt-out (`spec.rollover.automatic: false`), the stop (three failures in a day, kept in
  `stoppedAt` until a rollover of it ends well, told once by `stopTold`; `platformStop`: `switchFailedAt` within the last day on three databases and since the Platform's `computes.rollover.resumeAfter` (the operator's way to clear it sooner), shown in the Platform's `status.rollover`, and told by the operator as an event on the Platform when it trips), the put-off, one
  automatic rollover an hour, the quiet hours (a stale compute's alone), one rollover per machine (the standby's machine is in the status as soon as the scheduler names it), and the release
  trigger's wait, and last, for a rollover the platform starts by itself (a stale compute's, a growth's step; never the owner's larger size, a resize its machine cannot hold, a person's request or a drain) that would otherwise start, the platform's concurrency (`computes.rollover.concurrency`, 1: `rolloversUnderWay` counts the other rollovers whose status says so and the runs this layer started in this pass, so databases that fall due together start one after another; a wait, not a put-off). A standby's pod template prefers (a weight, never a requirement) the machine of its own database's pods (`computePodTemplate`). The step trigger has two sources, both judged against the step the pod's mark says it started in (`startedTop`), as a start would take the step (a step no machine can place, or one a start was capped below, is
  not a target): the owner's floor (`stepUp`: a larger size, a higher least, goes at once as a person's resize) and growth (`stepGrowth`, `growthWhy`: the size loop's `status.step.held`, which only a compute's own period writes (`heldAt` is its
  mark's `at`), above the mark's top, for a database with a range; the platform's own doing, so it waits out the quiet hours as a release does, counts toward `stepUps`/`stepUpsSince` (at most `computes.rollover.stepUpsPerDay` a day,
  a person's request is not held by it), and is switched by `computes.rollover.stepUp` except for a database named `drill*`). The standby is planned with `atLeast` the old compute's limit (its memory is never less) and `minConnections` the old compute's connection limit (`status.step.maxConnections`, which the status still holds until the rollover ends: a rollover may take a smaller step, with a smaller buffer and less memory, but never gives a running database a lower connection limit than its old compute had; a wake from sleep may still go lower), and its step is the one holding `held` when the old compute measured it (`carriesHeld`: `heldAt` is its own mark's `at`; `measured` in `planStart`), so that a spike that grew the limit does not lift it into a step it does not use; only when it has measured none (a compute of the earlier release, or awake for less than 15 minutes) is it the one holding the larger of the limit and `held` (never above the owner's most). The status text says which decided. `status.rollover.growth` and `carriesHeld` are written when it starts, so a layer that takes the rollover over ends it with the same count and carry. A rollover that ends carries `held` to the new compute (`recordStep`
  `heldAt`), so a sleep soon after takes the step it grew into. A rollover that a layer other than the one that began it finishes (`resumeRollover`) records the step under the standby's own mark time (the `at` of its pod's mark), not the time of its own plan: the size loop ties what a compute held to the status by that time, and with another one the compute's need would go unmeasured, and the growth trigger and the `next` field of `status.step` off, for the rest of the awake period. `stepNote` writes the `next` field of `status.step`, what an owner reads in `peat show`: that it needs more than its step's top, and what becomes of it or why not. A compute with no mark is never rolled for a step. A database with unlogged tables that hold rows is left to a sleep, the restart hours or a person (`peat rollover --unlogged`).
- **Drains.** `watchDrain` (in the loop) keeps, per awake database that a rollover handles (rollovers on for the platform, a primary that is Ready and not moving, closed, stopping or being reset or restored in place; or one with a rollover under way), a `PodDisruptionBudget` `compute-<db>` (`minAvailable: 1`, selector `app=peat-compute,compute=<db>`, label `peat-compute-budget`); an eviction of the only
  ready pod is refused (429), which is what makes `kubectl drain` wait. The default `IfHealthyBudget` policy is kept on purpose: a compute that is not Ready (the old one, between its terminate and the standby's promotion) is not evictable
  either until the standby serves. A machine is being emptied (`drainReason`: cordoned, or a removal tool's `NoSchedule` taint, `REMOVAL_TAINTS`) for a compute that sits on it: the first time is kept in `status.rollover.drainSince`, the trigger is
  `drain` (not held by the opt-out, the quiet hours, the stops or the hour between automatic rollovers; held only by a put-off a drain's own rollover left, one rollover a machine and a long transaction), a rollover put off for a drain is tried again after
  `DRAIN_RETRY_MS` (a minute while the wait lasts, the normal put-off after it for a drain nothing forces: each try makes a standby), and after `computes.rollover.drainWait` it also ignores a long transaction and unlogged rows (`forced`) **only when a removal tool marked the machine** (`drainIsRemoval`: the autoscaler's or Karpenter's taint; a cordon is also the taint `node.kubernetes.io/unschedulable`, and an eviction cannot be seen coming, so a cordon is never forced); what was forced is told as `DrainForced`. The budget is lifted (deleted, an event `DrainGoesOn`) at `drainSince + drainWait` once no rollover of
  that database is active, and at twice the wait whatever; it is not made again while the wait is over, and made again when the drain is. A budget of a database that is gone, or of one the rollover no longer handles, is deleted by the loop; it is owned by the compute's Deployment; and the operator (`liftBudgetsOfAbsentControl`) deletes them all when the Lease `peat-control-leader`'s resourceVersion has not changed for `CONTROL_DOWN_MS` (3 minutes) on the operator's own clock (never by its `renewTime`, which another machine's clock wrote). The trigger `resize` is a pod whose
  `PodResizePending` condition says `Infeasible`: the standby is made at the size now asked for, on a machine that can hold it. The control layer's namespace Role holds `poddisruptionbudgets` (get, list, create, delete) and the operator's install ClusterRole holds it so
  that it can be granted (and, with update and patch, to make its [own budgets](#disruption-budgets)).
- **The start path** reads where the tenant is attached from the pageservers (`observedNode`: every node the controller names, asked at once; the intended node's answer is the answer when it serves, so a secondary's machine that is off is not waited for, and the others are waited for only when it does not; a node counts as serving only when the pageserver says the tenant is
  Active and attached), not the storage controller's intent, which differs while a storage migration is in flight.
- **Drills** may inject a fault into a rollover of their own database: the control layer's own environment variable `ROLLOVER_DRILL_FAULT` (`<database>=<fault>`, set on its Deployment by the drills'
  guard and put back by its undo log; `standby-stuck`, `promote`, `crash-preparing`, `crash-after-terminate`), honoured only for a database named `drill*`. Nothing in a Database object turns a fault on.

### The control layer's records, copied into the store

The control layer's own records are Kubernetes objects of the platform namespace: a ConfigMap `db-<name>` for each database (its tenant, timeline,
port and the database it was made from), `port-<n>` (a gateway port claimed), `held-<name>-<timeline>` (a deleted database's data kept for its hold),
`recovered-<timeline>` and `restored-<timeline>` (where a recovered or restored timeline begins: a restore to a moment before a recovery reads them)
and the login Secrets `db-<name>-login`. A cluster lost with its etcd would lose them, and with them the names, ports and logins of every database whose data
is safe in the store. So the acting control layer keeps a copy of them in the store, in the safekeepers' bucket and folder under `control-records/records.json`, one
document written again within about ten seconds of a change (and every ten minutes whether or not one came), whole.

- **A failed copy is seen, never felt.** The copy is its own loop; a store that does not answer, a refusal or an unreadable cluster is a state (`GET /records-copy`
  on the control pod's loopback: `state`, `message`, `lastWrittenAt`, `failures`) and the metrics `peat_control_records_copy_ok` (0 when the last pass
  did not write or find the copy current), `peat_control_records_copy_blocked` (1 for the three states below that wait for a person),
  `peat_control_records_copy_failures_total`, `peat_control_records_copy_age_seconds` (-1 before the first write) and `peat_control_records_copy_logins_left_out`,
  from the acting pod. No database operation waits for it or fails with it.
- **Logins are not in it in plain.** A password is sealed with AES-256-GCM under a key derived (HKDF-SHA256) from the platform's auth private key, the one the control layer
  signs with, and is bound to the login's name and tenant. Whoever reads the bucket alone reads no password and no key. The key survives the cluster only if it is
  kept: name a Secret in `keys.authSecret` (and one in `keys.caSecret`, so that clients' `peat-ca` stays valid) from the day the platform is made, and keep their content
  outside the cluster, where the store's own credentials are. A platform whose keys were made anew by the operator cannot open the old logins: its restore brings back
  every record and lists the logins to supply (below). A control layer that cannot read its key writes no login at all and says how many it left out.
- **Whose copy it is.** The cluster has an origin, a random id in the ConfigMap `peat-records-origin` made by the first pass of a control layer on it, and the copy names the origin that
  wrote it. The writer never overwrites a copy of another origin that holds records: a new, empty platform on an old bucket writes nothing, and says
  `foreign` (`peat_control_records_copy_blocked 1`). It does not write a copy with no records over one that holds some either, until it has seen records in the cluster itself
  (`held-back`: a cluster whose objects were all lost, or a pod started before a restore), and it never writes over a copy it cannot read (`unreadable`). The way on from
  each is the restore below, or, for a copy that is meant to go, `POST /records-copy/take-over?replace=<n>` with the count of records and logins the state shows
  (a wrong count changes nothing; the old copy is kept under `control-records/replaced/`, five of them for a week, and a take-over has no `dry`). A pod that restarts on a
  platform that was emptied on purpose is not `held-back`: the pass that saw the records go marks the origin (`emptied`), and the mark is cleared when records come back.
- **A mistaken delete.** The copy is a mirror, so deleting a database's record or its login by mistake reaches the bucket within ten seconds. A write that takes a record or a
  login out of the copy keeps the copy it replaces under `control-records/previous/<time>.json`: at most ten, none older than 48 hours, so a database deleted on purpose does not
  leave its sealed password in the bucket for ever. To get back what was deleted, read the key names (`aws s3 ls` on the bucket's `control-records/previous/`, or the store's own
  listing), pick the last one from before the mistake, and on the acting control pod ask what would come back and then do it:
  `POST /records-copy/restore?from=previous/<time>.json&missing=1&dry=1`, then the same without `dry`. `missing=1` writes only the records and logins the cluster lacks (what
  it holds is left as it is) and only from a copy this cluster wrote; without it a restore refuses a cluster that holds any record. Take the kept copy before the ten
  newer ones push it out, or the 48 hours pass.
- **What it does not hold:** the Database objects' own settings (a Database object is made again from its record by `POST /records/copy`, with the defaults; apply your own Database objects from where you keep them), the
  `pooler-login` master secret (made anew; the pooled lookups are made again by the control layer), the platform's keys and CA, and anything in the storage controller (its records
  have their own copy: [the storage controller's records](../storage_controller/kubernetes/README.md#the-copy-in-the-bucket)).

## Install on a real cluster

To try Peat on a laptop first, run `examples/try-it.sh` (about two minutes; the root README says what it needs). The same install as a step-by-step guide is [the guide](../guide/install.md); this section is the reference. For a real cluster:

What the cluster needs:

- **Kubernetes 1.30 or newer** (tested on 1.30.13 and 1.34; the operator installs `ValidatingAdmissionPolicy` rules). IPv6-only clusters are not supported yet. A cluster whose network plugin enforces `NetworkPolicy` gets the operator's per-piece network rules; one that does not still runs.
- **Three machines** labelled for the platform (`kubectl label node <node> peat.zabaca.com/machine=true`), each with a local directory for the storage (by default `/var/lib/peat`, which the operator makes) or a storage class instead (`storage.storageClass` under `pageservers` and `safekeepers` in the Platform). The pieces are spread so one machine's loss is survived; the Platform's status says what it survives. Images are built for amd64 and arm64.
- **An S3-compatible bucket, made beforehand, and a key** for it (one bucket for the whole platform, or one per piece), put in a Secret named in the Platform (`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`). The operator limits what each piece may reach on the network, with the store by its port: [Installing](#installing) says what that means for a store behind a private address.
- **cert-manager only if you want it:** by default the platform's own certificate authority signs the databases' certificates; name a cert-manager issuer in `certificates.issuer` to use yours.
- **To reach databases from outside the cluster:** `gateways.domain` and a wildcard DNS name for it pointing at the front door (a `LoadBalancer` or `NodePort` Service, `gateways.service.type`). Clients check the certificate with the `peat-ca` ConfigMap's authority (`sslmode=verify-full`).

**A store for trying it:** with no bucket to hand, `kubectl apply -f examples/minio.yaml` makes a MinIO in the cluster with a bucket named
`peat` (its endpoint is `http://minio.minio.svc:9000`, which `examples/trial.yaml` names, and the key is in step 2's Secret below with the values
`peat-try` and `peat-try-secret`). **For trials only:** one pod, no persistent volume, a root login written in the file; the data goes with
the pod. A platform you keep needs a real bucket.

The steps (a trial on one machine: `examples/trial.yaml` in place of `examples/platform.yaml`, and the machine label on that one node):

```sh
# 1. The install file: the operator and Peat's two object kinds (Platform and Database). Each release on
#    https://github.com/Zabaca/peat/releases carries its own, peat.yaml:
kubectl apply --server-side -f https://github.com/Zabaca/peat/releases/download/release-2026-12-26/peat.yaml
#    (To install a commit of main whose images are published instead, make the file from a checkout, Bun needed:
#     bun src/install/install.ts --image ghcr.io/zabaca/peat/control:<commit> | kubectl apply --server-side -f - )
git clone --depth 1 --branch release-2026-12-26 https://github.com/Zabaca/peat && cd peat/control   # for examples/ and the peat command

# 2. The machines, the store's key, the platform.
kubectl label node <node-1> <node-2> <node-3> peat.zabaca.com/machine=true
#    Make the bucket first, then put its key in a Secret (the namespace `peat` is made by the install file), both BEFORE the
#    Platform is applied.
kubectl -n peat create secret generic peat-store --from-literal=AWS_ACCESS_KEY_ID=<key> --from-literal=AWS_SECRET_ACCESS_KEY=<secret>
cp examples/platform.yaml my-platform.yaml   # set release (release-2026-12-26), objectStore, gateways.domain
kubectl apply -f my-platform.yaml
kubectl get platform peat -w                  # Installing, then Ready
kubectl get platform peat -o jsonpath='{.status.message}'   # why, when it is not Ready; .status.pieces lists each piece

# 3. A database.
bun src/cli/peat.ts make orders              # or apply examples/database.yaml
bun src/cli/peat.ts url orders               # where to connect; the login is the Secret orders-login
```

`peat` is the same program as `bun src/cli/peat.ts`; CI also builds it as one file for Linux and macOS and attaches it to each release.

**If the Platform is not Ready:** `kubectl get platform peat -o wide` shows its phase, and its Message column says what it is waiting for (the same text is `.status.message`; `.status.pieces` lists each piece and the release it runs; a piece also reads not ready while a machine under one of its pods is not Ready, does not report or is no longer in the cluster, and a safekeeper the control layer marked lost says why; `.status.checkedAt` is when the operator last looked, to within a minute, and `peat status` says when that is more than three minutes ago: no pass has ended since, because the operator is not running, cannot reach the cluster, or its passes keep failing, and its log says which). What the platform needs from outside is checked before anything is made, and a missing one is Failed with the command to run: no machine labelled (`kubectl label node <node> peat.zabaca.com/machine=true`), the `peat-store` Secret missing or lacking a key (`kubectl -n peat create secret generic peat-store --from-literal=AWS_ACCESS_KEY_ID=<key id> --from-literal=AWS_SECRET_ACCESS_KEY=<secret key>`), and, with `certificates.issuer`, cert-manager or the issuer not there. On a first install a bucket that does not exist, or credentials the store refuses, fail the Platform with the store's own error (for example `NoSuchBucket`). A piece that is not ready says why: an image that cannot be pulled (a `release` whose images are not published), a container that cannot start, or a pod that cannot be placed. [Installing](#installing) has the rest.

**Limits to know:**

- **One Platform per cluster**, and the operator takes over nothing it did not make: **adopting an existing install is not supported**.
- **IPv6-only clusters are not supported** (a pod's address cannot yet be passed to the storage controller as a URL).
- The images are tagged with a release name or a commit of main; there is no `latest`.
- `peat.zabaca.com/v1alpha1` is alpha: a field may change between releases, and what a release changes is in its notes once there are any.

## Installing

The control image is `ghcr.io/zabaca/peat/control`, published with the storage and compute images on every merge to main, tagged with
the commit (`.github/peat/control.Dockerfile`; one program, the role named by its first argument: `operator`, `control` or `gateway`).

A tag can be moved on the registry; a digest names one image. Each publish therefore also makes the release's image map (`images.json`:
the storage, control and both compute images, each `<image>:<tag>@sha256:<digest>`, the digest of what was just pushed and read back
under the tag) and its install file (`peat.yaml`) from it, kept as the run's `peat-install` artifact and attached to a `release-*` tag's
GitHub release (`.github/peat/image-map.sh`). That install file runs the operator by digest and hands it the map (`PEAT_RELEASE_IMAGES`):
a Platform of that release and registry then runs every image it does not pin by the map's digest, and its status records the digests.
An image the Platform pins in `images` comes first, and a Platform of another release or registry runs the tags (its status says the
map is of another release). A tag and its digest are one image: a platform already on the release by tags stays on them (no piece
restarts) and goes to digests at its next upgrade, and an upgrade by tags under way when the install file lands goes on, never back.
The usual order, the new release's install file first and then its `release` in the Platform, makes one upgrade, to the digests.

An unreleased build of main has the same files without a release: every merge that publishes images keeps its `peat-install` (`peat.yaml`,
`images.json`) and `peat-command` (the command, `SHA256SUMS`) artifacts, made by the same jobs as a release's, and `control/examples/edge.sh
[<commit> | latest]` downloads them (it needs `gh`, signed in as any GitHub account); the install file is kept 90 days, the command 30.
Releases are made weekly; use an edge build to test before one ([the guide](../guide/upgrading.md#trying-a-build-before-its-release)).

A release is made from images main already published, when it can be: a commit of main gets its images under its own hash only after
the regression suites and the install test passed on them, so a `release-*` tag whose commit has them, or differs from one of the nine
commits listed before it that has them only in prose, the guide and `control/examples` (what the commit that names a release changes), gets
those same images under the release's tag (`.github/peat/promote-images.sh`), with its own image map and install file, in a few minutes.
Otherwise the tag builds and runs everything itself, about an hour. So: let main's run for the last code change finish, then tag.

1. Apply the install file: `kubectl apply --server-side -f peat.yaml` with a release's own, or make one:
   `bun src/install/install.ts --image ghcr.io/zabaca/peat/control:<tag> | kubectl apply --server-side -f -` (add `--images images.json`
   to make it from an image map; `--image` may then be left out).
   It makes the platform's four namespaces and binds the operator's narrower rights in them: every right on Secrets there (elsewhere
   only read, made and patched: each database's login), exec in the compute namespace only (to grant it to a move); it deletes no
   namespace and changes no admission policy but its own. A Platform that names its own namespaces (`spec.namespaces`) needs the same
   names here: `--namespaces <platform>,<computes>,<gateways>,<databases>` (a release's own install file is made for the default ones);
   a Platform whose namespaces the install does not cover is Failed, its status naming them and the `--namespaces` to install with.
2. Label the machines the platform may use: `kubectl label node <node> peat.zabaca.com/machine=true` (three for the default spread; one
   for a trial with `spread: none`).
3. Put the store's Secret in the platform namespace (`peat` by default, made by the install file): `AWS_ACCESS_KEY_ID`,
   `AWS_SECRET_ACCESS_KEY`.
4. Apply a Platform (`examples/platform.yaml`, or `examples/trial.yaml` for one machine) and read `kubectl get platform` until it says
   Ready.

`kubectl get platform` says Installing as soon as the Platform is taken up, and `kubectl get platform -o wide` (the Message column)
says what it waits for. What it needs from outside is checked first, and each is Failed with what to do, before any piece is made: no
machine labelled (the `kubectl label node` command); the store's Secret missing or without `AWS_ACCESS_KEY_ID` or
`AWS_SECRET_ACCESS_KEY` (the `kubectl create secret` command); with `records: postgres`, the records' Secret; with
`certificates.issuer`, cert-manager not installed or the issuer not there. On a first install (its status has
no `firstReadyAt`, which is written when every piece is first ready, the platform then reading `Ready`, or `Installing` over a refusal its
message names), the operator also makes one request to the store for each bucket, all at once; a platform that has run asks the
store nothing, whatever its phase later (a piece restarting, an upgrade): a bucket the store does not have, or credentials it refuses, fail the Platform with the endpoint,
the bucket and the store's own error (never the key); a store that does not answer is only logged. A piece that is not ready says why
its pods are not: an image that cannot be pulled (the image and the pull's error, as for a `release` whose images are not published), a
container that cannot start or keeps failing, a pod that cannot be placed. `kubectl get database` shows each database's Host: the name
inside the cluster, or `<name>.<domain>` with `gateways.domain`.

`examples/try-it.sh` does the four steps above for a person trying Peat, on a throwaway kind cluster with a MinIO store (about two minutes), then makes a
database, writes and reads it with `psql`, puts it to sleep and wakes it by connecting. `.github/peat/install-test.sh` does it for CI, on one too (a one-machine trial with a MinIO store), then makes a
database, writes and reads it through the front door with `sslmode=verify-full`, puts it to sleep and wakes it by connecting, and has
the cluster's API server judge the admission rules as the control layer's account. CI runs it on every pull request (this change's
control image against main's published storage images) and on every merge (that run's images), and publishes nothing a failed run
built. It needs kind, kubectl, docker, bun and psql; locally, `KIND=<path to kind> .github/peat/install-test.sh <storage> <compute 18>
<compute 19> <control>` with the control image built into the local Docker.

On Talos the kubelet runs in a container of its own, with its own view of the machine's folders: another folder under `/var/lib`, and
the machine's own under `/var/mnt`, read-only. So a pageserver and a safekeeper mount their host directory as itself, never through
`subPath` (which the kubelet resolves in its view), and address their own folder inside it (`neon`, `sk-<id>`); with `create: true` the
directory is mounted unchecked, so the container runtime makes a missing one on the machine itself. Both the default paths under
`/var/lib/peat` and paths under `/var/mnt` (a disk Talos mounts there) then work with `create: true`, and an existing directory with
`create: false`.

A pageserver or a safekeeper whose folder is wiped while it runs is restarted by its liveness probe: a look every 10 s, 5 s for each,
three missed in a row, so 30 to 35 s (a stall of the disk shorter than that is not taken for a wipe). A pageserver then makes its folder
again and re-attaches its tenants from the controller; a safekeeper finds its folder empty, and as a registered member is refused by
the empty-disk guard, treated as lost and replaced. The first start's own probe of a safekeeper waits 90 s (its start may wait up to
60 s for the control layer's answer). A pageserver's and a safekeeper's start make the volume's root theirs (uid 1000), so a restart
can make the folder again.

The storage controller names itself to its peers by its pod's address (`http://$(POD_IP):1234`, from the downward API). On a cluster
whose pods have only IPv6 addresses that is not a valid URL (it needs brackets, which the downward API cannot add, and the controller
takes no address but a URL); such a cluster is not supported yet: it needs a wrapper that writes the address before the controller
starts.

Each piece's network rules let it reach only what it uses; the pieces that use the store (the pageservers, the safekeepers, the
storage controller with its records' copy, the control layer) reach any address on the store's port, less
`objectStore.egressExcept`. By default that is the private ranges (10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16, 169.254.0.0/16,
100.64.0.0/10) when the endpoint is a public host, so a piece on a machine of a home or office network cannot reach that network's
devices on that port; and nothing when the endpoint is a cluster Service, a single-label or private name, or a private address, so an
in-cluster or private-network store keeps working. Set it for a public name that leads to a private address (`[]`), or to ranges of
your own.

The storage controller (with records kubernetes) and the control layer reach the API server only at the addresses and ports of the
cluster's own endpoint for it (the EndpointSlice `kubernetes` in `default`, read at every pass, so the rule follows a control plane
machine replaced), or at `network.apiServer` (`addresses` as CIDRs and `ports`) for a cluster whose pods reach it at another address;
with neither known, at any address on 443 and 6443. The control layer reaches the kubelet port (10250) of the labelled machines (and
the outside keepers') only. The front door takes 5432 from any pod of the cluster, and from outside from `gateways.allowFrom` (CIDRs, all
by default); a client's own address reaches the rule only where the way in keeps it (a Service with `externalTrafficPolicy: Local`, or a
load balancer that does), and through one that does not every client comes from a machine's address.

The operator's own namespace is closed too, by the install file: a default-deny, and the operator's pod takes only 8081 (its metrics
and health) and reaches only DNS, the API server (any address on 443 and 6443, or the CIDRs `--api-server` names when the file is made:
`bun src/install/install.ts ... --api-server 192.0.2.10/32`), and the platform's pieces it reads (the storage controller, the
pageservers', the safekeepers' and the control layer's APIs, in the platform namespace `--namespaces` names). Its way to the store,
for a first install's bucket check, is a rule the operator makes from the Platform in its own namespace (`peat-operator-store`), as the
store's address is the Platform's. The install file reads the API server's endpoint by name only (a Role in `default`).

On upgrade an install with a public store has its store rule narrowed by these ranges; that breaks it only where a public name leads
to a private address (an S3 interface endpoint with private DNS, a split-horizon MinIO, a private gateway): set
`objectStore.egressExcept: []` there before upgrading.

## The objects

A whole install is one `Platform` (cluster-scoped, one per cluster) and its databases are `Database` objects (namespaced). Every field, its
meaning and its default is in `src/api/v1alpha1.ts`, which the CustomResourceDefinitions are rendered from, so `kubectl explain
platform.spec` and `kubectl explain database.spec` print the same text. In short:

- **Platform** `spec`: `release` (every piece runs it; changing it upgrades), `images`, `namespaces`, `machines` (the label that marks the
  platform's machines, their taint), `spread` (`machines`, or `none` for a one-machine trial), `objectStore` (one bucket and Secret, or one
  per piece), `pageservers`, `safekeepers` (three or five, their zone label, `outside` machines that may hold one member), `controller`
  (`records: kubernetes` or `postgres`), `gateways` (count, `domain`, how the front door is exposed), `certificates` (a cert-manager issuer,
  or the platform's own authority), `computes` (default Postgres version, `idleAfter`, memory), `databases.deleteHold`, `upgrades`
  (`quietHours`, `restartHours`, `checkTimeout`), `keys` (given, or made), `control`, `suspend`, `requests.retry` (`adopt` and
  `requests.applyPending` are refused: not in this release). Every duration is a number and a unit (`30m`, `7d`). Rules across fields (a namespace never changes; a
  version never lowered; `parent`, `at` and `replicaOf` fixed once made) are the API server's, in the CustomResourceDefinitions.
- **Database** `spec`: `pgVersion` (raising it moves the database to the newer major under its own name), `parent` and `at` (a branch, or
  a restore to a moment as a new database), `replicaOf`, `idleAfter`, `memory`, `closed`, `keepOldFor`, `requests.stop`,
  `requests.rehearseMove`. Its `status` says where to connect (`host`, `serviceHost`, `port`), the login Secret and the authority's
  certificate in the database's own namespace.

## Moving a database to a newer Postgres version

Raising a Database's `spec.pgVersion` (or `peat move <db> --pg 19`) moves it to the newer version under its own name, address, port and
login. Neon has no in-place major upgrade, so a move is a copy, in the control layer's background, with its state in `status.move`:

- A new timeline of the newer version is made in the database's own tenant, and a compute of its own (an internal name, `mv-...`) is
  started on it.
- The door is shut (`phase: Moving`: new connections are refused, open sessions ended) for the copy's length. The control layer waits
  12 s (two of a gateway's reads of its routes) before it stops the old compute and starts it again for the copy. A gateway whose read failed
  keeps the old route, so a client may still get in. Before the comparison every session on the old compute that is not the compute's own
  is ended (what it wrote is compared), and the old compute's counts of rows written are read (`pg_stat_database`). After it, a session
  still open, or a count that grew (a client that came, wrote and left), fails the move, and the old compute is stopped at once. What
  remains: a write that lands between that last look and the old compute's shutdown (the stop's calls to the API server, tens of
  milliseconds in the install test, then the kubelet's signal to the pod and Postgres's fast shutdown, not measured), and one by a session
  that ends at the very moment of the look, between leaving the list of sessions and its counts reaching the totals (microseconds). A
  control layer that restarts during the comparison starts the copy again; once `switching` is recorded the old compute was already
  stopped after the last look, and nothing starts it again while the door is shut.
- A temporary superuser, `peat_move_<hex>`, is made on the old compute (from its password's SCRAM verifier: the password itself is never in a statement). The new compute reads the old one over TLS as that role,
  verified against the platform's authority:
  - every role (its password's verifier, its attributes, its memberships, its settings), then every database (each object made by
    its own owner, and its settings and its roles' settings in it);
  - and loads it all locally.
- The copy stops at its first error. Then both sides are compared: the database list, the roles, the settings (of each database, each
  role, and each role in a database), every database's tables, views, sequences (their parameters too), functions, triggers, rules,
  event triggers, types, indexes, constraints, privileges (a column's too) and default privileges, row-level security (each table's
  flags, each policy), publications, subscriptions, large objects (their number, owners and privileges), and every table's row count. A database holding what the comparison cannot read (a foreign
  table) fails the move, and the message names it. That is a real move's check (`moveVerify: counts`, the default). With
  `moveVerify: full` (`peat move <db> --pg 19 --verify full`) it also compares every row, as a rehearsal always does: each row's hash,
  summed per table, so order does not matter and no table is too large for it, and each large object's content (one object read
  whole, so one above 1 GB fails the comparison and the move). A row count costs a read of the table; a hash of every
  row costs that read and a hash of each row (on a Postgres 17, 3 million rows in memory: 30 ms counted, 2.4 s hashed).
- What a real move does not catch: a copy wrong in a way no count shows (a value changed in the copy, with the same number of rows) on a
  move made without a rehearsal or `--verify full`. The old copy and the way back remain for that. Rehearse first
  (`peat move <db> --pg 19 --rehearse`): it copies and compares every row with the door open, and switches nothing.
- What a move does not carry over: a replication slot (the move's message counts the logical ones the old version held, to be made
  again), and whether a subscription is enabled (it comes over disabled, as `pg_dump` writes it; enable it once its slot exists).
- A move, its switch and its way back are the acting control layer's alone: a pod that loses the Lease while it runs one stops at its
  next step and touches nothing more, and the acting pod goes on from the checkpoint.
- Equal, the database's record is pointed at the new timeline and version, and the door opens. The old timeline is kept as a stopped
  database `<name>-pg<old>` for `keepOldFor` (30 days by default), then deleted, its data then held as any deleted database's.

A failed move switches nothing, opens the door and waits for `requests.retryMove` (`peat move <db> --retry`). A rehearsal
(`requests.rehearseMove: 19@<anything>`, `peat move <db> --pg 19 --rehearse`) copies and compares with the door open and switches
nothing; `status.move.seconds` is how long the copy took.

While the old copy is kept, `requests.moveBack` (`peat move <db> --back`) goes back: a return to the frozen copy the move left, which
nothing prevents. The door is shut and the database's compute stopped (its sessions ended); the version being left is kept as a
database of its own, `<name>-pg<newer>`, stopped, for `keepOldFor` from then; and the name is pointed at the old copy as it was at the
move. Nothing is read or compared, so it takes seconds whatever the size. It writes what it needs to finish (`state: going-back`)
before its first step, so a control layer that restarts in the middle goes on with it, each step safe to repeat; the door stays shut
until it is back. It costs what was written since the move: that is in
`<name>-pg<newer>` until its keep period ends (connect to it by its own name, with the database's login, to read it or copy from it by
hand). The status says so: back on Postgres N as of the move; what was written since is in `<name>-pg<newer>` until a time. It is
refused only when it cannot be done: no move to go back from (or one under way), the old copy or its timeline gone, or every name for
the newer copy taken. A second way back (moved, back, forward again, back again) keeps the version it leaves under the next free name,
`<name>-pg<newer>-2` (then `-3`, up to `-9`; a name any Database holds, made or not, is passed over), beside the earlier copy; each copy carries its own delete time
(`peat.zabaca.com/delete-after`), so the earlier one is still deleted when its keep period ends. A refusal is answered at once:
`peat move <db> --back` prints its reason and exits 1 (it is also the status's message, `status.move.backRefused`, and the control
layer's log). Asked while a move is under way, it says so and waits: the move runs to its end first. After a way back `spec.pgVersion` still names the
newer version (the API server refuses to lower it, the guard against an accidental downgrade) while `status.pgVersion` says what runs.
Moving forward again is a new move from what the database holds now, asked with `requests.retryMove` (`peat move <db> --retry`, or
`peat move <db> --pg <newer>`, which asks the same when the spec already names that version, as it does after a way back): it
copies the old version's database into a new timeline of the newer one, and does not take up `<name>-pg<newer>`, which stays, with its
own keep period, beside it. A
restore of a moved database to a moment before its move is refused, and names the old copy, which holds that history. A replica does
not move, nor a database that has replicas (delete them, move, make them again); branches stay on the old version.

What a move leaves out of the copy and the comparison, matched by exact name, never a prefix:
- the compute's own roles (`cloud_admin`, `neon_superuser`, the platform's login `app`, which each side's compute makes, and the move's
  own `peat_move_*`);
- the compute's own schemas `neon` and `neon_migration`, its extension `neon`, and its table `public.health_check` in the database
  `postgres`.

A person's role granted to `app`, and a person's role's membership in `neon_superuser`, are copied.

What guards it:
- The control layer's account holds no exec of its own. For a step of a move that needs one (the copy, the comparison, the switch; a
  way back needs none), it names the pods in the Database's `status.move.pods`; the operator, woken by its watch of the Databases, grants exec on
  exactly those of them that are the database's own, by a Role `peat-move-<database>` in the compute namespace naming them, and takes
  it back when the step ends, the move fails, or the Database goes. The control layer waits for the grant at most 60 s, then the move
  fails and goes on when asked again. A pod is the database's own when it exists, is not on its way out, is a compute, and is the
  database's compute or its move's target (a name `mv-<hex>` with the target label). A stale name (a compute restarted mid-move) names no pod and is never granted.
- The grant is taken back by the operator: at the end of each pass, and also by a pass that stops early (a Platform not valid, the
  keys, the placements). With the operator down (or the Platform suspended), a grant outlives its move until the operator's next pass;
  after a failed move the source compute runs on under the same name, so the control layer can still run psql there until then.
- A move under way on the old control layer while the platform is upgraded to this release fails safely: the new operator takes exec
  out of the control layer's Role before the move asks the new way. Ask again with `requests.retryMove` once the upgrade is done.
- What the control layer could still widen: it writes `status.move` (and so the target's name), and it makes the
  computes' Deployments (and so their labels). A control layer that misbehaves could name, or relabel, another database's compute as
  a move's target and be granted it. The check bounds a fault in the control layer (a pod of another database named by mistake is
  refused), not one that sets out to reach another database.
- One admission rule holds the shape, with no parameter: an exec, not an attach, only into a compute's container in the compute
  namespace, only `psql` or `bash /move/copy.sh` (the script the operator renders into the compute namespace, which the control layer
  cannot write). It judges no account but the control layer's. (An earlier release also read a list of pods from a ConfigMap as the
  rule's parameter; an API server's copy of such an object can go stale until it restarts, kubernetes#141015, so no rule reads one now.
  The operator removes that rule, its binding and its `peat-move-pods`; a `peat-move-execs` an earlier control layer or a person made is
  left behind, read by nothing, and may be deleted.)
- An upgrade from a release that had that rule removes its binding. On Kubernetes versions with kubernetes#141015 (before the v1.38
  fix), a policy left without a binding freezes the API server's copy of every ConfigMap used as a policy parameter, for every policy in
  the cluster, until the API server restarts. Affected: another policy of the cluster whose `paramKind` is a ConfigMap (or another
  built-in kind) and that reads a parameter changed after the upgrade. To tell: such a policy goes on judging by an older value of its
  ConfigMap, or answers "no params found" for one that exists. The policies it can touch are those with a `paramKind` (in
  `kubectl get validatingadmissionpolicies -o yaml`).
  Restarting the API server clears it. Peat itself reads no parameter, so it is not affected.
- The rule does not bound `psql`'s arguments, so in a granted pod the control layer may run any SQL as the local superuser, and so any
  shell command in that container (`\!`, `-o '|command'`, `COPY ... TO PROGRAM`).
- The rule is an admission policy and its binding: if either is missing (deleted, or a cluster without admission policies), RBAC alone
  bounds the control layer's exec, to the pods granted.
- The operator holds `pods/exec` in every namespace, only to grant it to the control layer (Kubernetes refuses a grant of a right the
  granter does not hold, and its check does not look at admission rules). A rule of the install file, `peat-operator-runs-no-exec`,
  refuses every exec and attach by the operator's account. Its reach: the operator may also change admission policies (it makes the
  guards), so the rule bounds a fault in the operator, not an operator that sets out to remove it.
- The temporary role is reachable through the gateways like any login (the front door passes TLS through and never sees a user's name).
  Its protection is its 256-bit random password, a validity of 10 minutes renewed every 3, a limit of four connections, and its drop on
  every exit: success, failure, and a control layer that restarted (the next attempt drops every `peat_move_` role it finds).
- The copy's password and the roles' verifiers are held in memory only, never logged or stored.
- Only a move's target compute may reach another compute's port.

## The command

`peat` (`src/cli/peat.ts`: `bun src/cli/peat.ts`, or the one-file program for Linux and macOS that CI builds on main and attaches,
with its SHA256SUMS, to each `release-*` tag), working through the user's own Kubernetes login on Database objects (so the cluster's
permissions decide who may do what; a token, a client certificate or an exec credential plugin, and a KUBECONFIG of several files, as
kubectl reads them), each change read back until the control layer has answered it:
`peat list`, `peat show <db>`, `peat make <db> [--pg 18|19]`, `peat branch <from> <db>`, `peat restore <from> <db> --at <time>`,
`peat restore <db> --in-place --at <time> [--keep-as <name>] --yes` (and `--from <copy> [--at <time>]`, the way back to a copy `--keep-as` kept), `peat reset <db> --parent --yes` (the in-place ones discard data from the owner's view and ask
for `--yes` as a delete does, saying what is kept),
`peat replica <of> <db>`, `peat stop <db>`, `peat resize <db> --memory <size> [--request <size>]` (or `--min <size> --max <size>`, its size left to its use), `peat rollover <db>` (the warm rollover, above), `peat close <db>`, `peat open <db>`, `peat delete <db> --yes`, `peat url <db>`,
`peat ca [<db>]`, and for the platform `peat status` and `peat retry [<platform>]`. A database is looked up in the kubeconfig context's
namespace, or `-n`'s; `-A` looks in every namespace and refuses a name more than one holds. A delete and a close name the context and
server they act on.

`--at` takes an ISO 8601 time in UTC, in the past (`2026-11-28T08:58:09Z`), or a log position (`16/B374D848`). `peat url <db>` prints the
connection URL **with the database's password in it**: a secret, so it is for a terminal you are alone at, not a log or a shared screen
(the same password is in the Secret `<db>-login`). The program needs no `bun install`: it imports only Bun's and Node's own modules.

## Settings

Each piece reads its settings from its environment, which the operator writes from the Platform; unset, each is the neutral default.
The names every piece shares are `NAMESPACE`, `COMPUTE_NAMESPACE`, `GATEWAY_NAMESPACE`, `DB_NAMESPACE`, `MACHINE_LABEL` (`key=value`),
`MACHINE_TAINT` and `DEAD_TAINT` (`key=value:Effect`), read by `src/names.ts`. The rest are read where they are used, at the top of each
program: `src/control.ts` and the files of `src/control/`, `src/gateway/settings.ts`, `src/drills/guard.ts` (the drills also take `--kubeconfig`, which `run` and `recover`
require), and the storage's scripts, `src/storage/api.ts` (`KEY_DIR`, the signing key's folder, `/keys` by default) and
`src/storage/roll.ts` (`ROLL_ACTION`, `ROLL_NODE`, `ROLL_WAIT_S`).

## Working here

```sh
cd control
bun install
bun test            # every test, the public-names check among them
bun run typecheck
```

Peat's CI runs the same on every pull request and every merge (the `control` job of `.github/workflows/peat-ci.yml`), with `PEAT_TEST_POSTGRES` set so that
`test/lookup-postgres.test.ts` runs on a real Postgres 18 and 19 too (the file says how to run it here; without the setting it is skipped).

`bench/gateway-throughput.ts` starts the gateway and its front door in front of a local Postgres, for measuring what they cost with `pgbench` (its header says how); it is not a test.

**Everything here is public.** Code, tests, comments and examples name no real person, company, host, address, bucket or record: hosts are
`example.com` and its kind, addresses are in the documentation ranges (192.0.2.0/24, 198.51.100.0/24, 203.0.113.0/24), and machines are
`machine-1` and the like. `test/public-names.test.ts` fails on anything else it can recognise, in this folder and in the repository's
`.github` (`src/public-names.ts` says what it looks for and what it allows); the maintainer also runs a check with a private list of names before a change here merges. No em dashes or en dashes.
