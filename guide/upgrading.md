# Upgrading

A Peat upgrade is two commands. The operator does the rest, one piece at a time, and stops if anything looks wrong.

```sh
# 1. The new release's install file: the new operator and object kinds.
kubectl apply --server-side -f https://github.com/Zabaca/peat/releases/download/<new release>/peat.yaml

# 2. The new release's name in your Platform.
kubectl patch platform peat --type merge -p '{"spec":{"release":"<new release>"}}'

peat status        # or: kubectl get platform peat -w
```

If you keep `platform.yaml` in git, change `release` there and apply the file instead of patching.

**Pull the images first** where the registry is slow or far: a compute that is still pulling its image after two minutes is made again, so its database waits longer. Pull the new
release's storage and control images, and its compute image for each Postgres version you run, onto each machine of the platform before step 1. If you use `alerts.yaml`, apply the new release's file too.

## Trying a build before its release

Releases are made weekly (a release notifies everyone watching the repository, so they are not made to try a build). To install or
upgrade to what is on `main` now, or any commit of it whose images are published, use its edge build: the same install file, image map
and `peat` command a release carries, with no release made. You need a clone of the repository and the GitHub CLI (`gh`), signed in as
any GitHub account:

```sh
control/examples/edge.sh              # the newest merge to main that published images (or: edge.sh <commit>)
kubectl apply --server-side -f peat-edge/<commit>/peat.yaml
kubectl patch platform peat --type merge -p '{"spec":{"release":"<commit>"}}'
```

The script prints the commit and the two commands. An edge build is not a release: it has no notes, and it is every merge, so expect it
to move. The files are kept by the CI run of the merge (the install file for 90 days, the command for 30); the images stay.

## Passwords set on a release up to `release-2026-12-22`

Up to that release, a compute wrote the statement of each role change into its log. A password given to `CREATE ROLE` or
`ALTER ROLE` as plain text is in that log, and so is one set through a function or a `DO` block that made the change. Change
every such password now, with psql's `\password` ([setting a password](connecting.md#setting-a-password)): it sends only the
SCRAM verifier, on the older release too, so there is no need to wait for the upgrade. Where the same password is used
elsewhere, change it there as well. The logs that may hold one are the compute pods' (namespace `peat-compute`) and every copy
your cluster keeps of them: a log collector, its storage and its backups. The passwords Peat sets itself are sent as SCRAM
verifiers and need no change.

## What happens

The pieces move in a fixed order: the storage controller, each pageserver, each safekeeper, the gateways, the control layer. Before a
pageserver restarts, the databases it serves are moved to the other one, and moved back after.

The whole platform is checked before and after every step. The Platform reads `Upgrading`, with the step it is on, and `Ready` when
every piece runs the new release.

**What the control layer may make while and after it moves.** The control layer's account is held by admission rules (the operator
makes them; `kubectl get validatingadmissionpolicies`). One of them lets it make a compute's Deployment only of the platform's compute
images, and a change that keeps a compute's images, a stop for one, is not judged on them. The images it names are the release's, and
the release before it: the two ends of the last upgrade (`status.upgrade` keeps `fromImages` and `toImages` after the upgrade finishes,
until the next one replaces them). The release before is named because a compute made on it keeps its image until its next start, and a
[warm rollover](rollover.md) that an upgrade came in the middle of is put back by the control layer to the template the compute's
Deployment had, which holds that release's image. Without it the API server refuses the clean-up (HTTP 422) and the Deployment keeps the
rollover's template. Two releases back are not named, and no other image is: the rule is otherwise as strict as before (the compute
namespace only, no host namespace, nothing privileged, no host port or volume, no account token). A change of settings is an upgrade
of one release and replaces the record, but it carries the release before forward (`status.upgrade.earlierCompute`), through any number of
changes of settings, so the release before the last upgrade of release stays named; the next upgrade of release starts a record without
it, and then the release before that one is the one named. Never more than one release back.

## What clients see

Databases stay available throughout. A connection that is open when a piece on its path restarts may be dropped, so clients should
reconnect and retry, as they should for any Postgres.

**How many times, coming from `release-2026-12-22`.** In a lab upgrade (one machine, two gateways) a direct connection was cut three times: when the new operator restarted the gateways, when the release did,
and when its database's compute was rolled over. A pooled connection was cut twice, by the gateways only. Most clients had an answer again within 3 seconds, the slowest after 6.

A gateway restarted by an upgrade drops the connections it holds, pooled or not (the upgrade restarts them one at a time, so the other keeps the front door): a client reconnects, and its connection goes to the gateway that is up. A pooled client has no state to lose between transactions, so only a transaction in flight is cut.

The release that brought the pooled address also refuses new databases named `...-pooled` or `pgbouncer`. A database that already has such a name keeps working at its own address, and has no pooled address.

The control layer now writes into every awake database a schema `peat_pool`, a function `peat_pool.lookup` and a role `peat_pool_<database>` (what the pooled address needs; a database that sleeps keeps them in its data). It checks them about once a minute, logging in as the database's own `app` login for a few seconds, and puts them right if they were changed. Owners should leave them alone: they show in `pg_dump` and, while checked, in `pg_stat_activity`. A restore of a dump that holds them into another database prints one failed grant (the `peat_pool_<database>` role of the first database is not there in the second), which is harmless: the control layer makes the second database's own objects again, and a database made after dropping them gets them back within a minute.

**What the pooled address is, on and off.** On (`gateways.pooler.enabled`, the default, and with `certificates.issuer` only when `keys.caSecret` gives the issuer's certificate): the gateways run the pooler, the control layer makes the `pooler-login` Secret in the platform's namespace, a `<database>-pooled` Service for each database (and, with an issuer, a cert-manager Certificate and its Secret `pooled-tls-<database>` in the compute namespace), and, in each awake database, the objects above. Off: the gateways run no pooler, the control layer makes no `pooler-login` Secret, no pooled Service and no pooled Certificate, writes nothing into any database, logs in to none for it, and logins name no pooled address. Switching it off takes away the pooled Services, and an issuer's pooled Certificates with their Secrets (at the control layer's next minute) and leaves the rest: the `pooler-login` Secret (it holds only the platform's own key for the pooler and is used again if it is switched on), and the `peat_pool` schema, the function and the `peat_pool_<database>` role already in the databases. Those do nothing without a pooler, but the role is a login that exists; to remove them, in each database as its owner: `drop schema peat_pool cascade; drop role peat_pool_<database>;`. Switched on again, the control layer makes them again.

**An expired login is refused there too.** From the release that carries this note, a role whose password is past its `valid until`, or that has no password, is refused at the pooled address, as at the direct one. After the upgrade the control layer writes the new `peat_pool.lookup` into every awake database, and into a sleeping one once it wakes; until it has, that database's pooled address answers as it did before.

**A database that keeps out of it.** `spec.pooled: false` on a Database gives it no pooled address: no pooled Service (an existing one is taken away within a minute; new pooled clients are refused within about 30 seconds, and a pooled client already connected stays until it leaves), nothing written into it or looked at in it, and no pooled fields in its login. Others keep theirs. What was written into it before is left (drop it as above). It can be set on a database that already has the objects, and set back to true (or removed) to have the address again.

Each root database's SCRAM verifier changes once, at its next start: the platform now keeps a random salt for it in its login Secret (a field `salt`, given once), where it was drawn at each start before. Its password is the same and its clients notice nothing.

The gateways' memory limit stays what your Platform holds: the default was raised for the pooler (to 512 MiB, which holds the 10,000 clients), but a Platform made before keeps the 192 MiB it was given until `gateways.memory.limit` is raised. That limit holds about 3,300 pooled clients per gateway.
A gateway takes only as many pooled clients as its limit holds (it says so in its log, and refuses the next before any TLS is made for it); set `gateways.memory.limit` to `512Mi` (or more) to take the 10,000.
Each database takes about 16 KB of the limit too, so with many of them a gateway holds fewer pooled clients. **With more than 1,000 databases**, raise the control layer's limit (`control.memory.limit`) to `512Mi`
and see that `gateways.memory.limit` is at least `512Mi`. A platform is supported with up to 5,000 databases, replicas and branches: [how many databases](monitoring.md#how-many-databases).

A gateway is ready once it has tried to listen on the port of every database, so an upgrade does not stop the second one before the first can take its callers. That check is part of the gateway's pod, so the new
operator may restart the gateways, one at a time, as soon as it is installed (a change of settings), before the release is changed.

A database's own compute takes the new release the next time it starts. One that stays awake is replaced by a
[warm rollover](rollover.md): a compute that is already running is promoted in place of the old one, as soon as the platform sees the
old one stale (inside `upgrades.restartHours` if you set them, or after `computes.rollover.staleAfter` if you set a wait). An upgrade replaces no running compute itself.

**Before you upgrade: after an upgrade the platform rolls every awake database's compute onto the new release by itself**
(as soon as it sees the compute stale, one at a time, waiting for a moment with no long transaction), unless you turn it off. It waits
only for what you have set: inside `upgrades.restartHours`, after `computes.rollover.staleAfter` (`24h` is the day it used to wait),
and never inside `upgrades.quietHours`; with none of them set, nothing holds it back. **A Platform made before this default holds
`computes.rollover.staleAfter: 24h`** (the API server stored the old default, and it cannot be told from a wait you chose), so it still
waits a day until you set `staleAfter: 0s` (or remove the field); its status says so. **A rollover ends the sessions that are open at the switch**; applications reconnect,
and a connection made during the switch waits a few seconds. What it skips: a database whose unlogged tables hold rows is not rolled
by the platform (a rollover empties them, as any restart does; it waits for the next sleep, the restart hours or a person), a replica
is restarted as before, and a database that is asleep takes the release when it wakes. How to keep it from happening: set
`computes.rollover.enabled: false` on the Platform to stop every automatic rollover, or `spec.rollover.automatic: false` on a Database
to opt that one out (it is then replaced at its next sleep or in the restart hours, as before rollovers).

An upgrade from a release made before the [memory steps](resizing.md#memory-steps) rolls no database for its step: the computes it made record no
step, so none is rolled for a step whatever size its owner gave it, and each is replaced, warm, like any stale compute: as soon as the platform sees it stale, one at a time, or in the restart hours or after
`computes.rollover.staleAfter` when you set them (`24h` waits a day, which is what it was before the default was `0s`).

**A one-machine platform (`spread: none`): the release that brought `machines.unreachablePatience` restarts every piece, and each database, once; do the two steps in the order below or some restart twice.**
The setting defaults to `unlimited` on `spread: none`, so a link to the machine that drops for a while (the machine marked unreachable) removes no pod: the pieces keep running where they
are, and the machine's kubelet no longer ends and cold-starts every database when the link returns. The pods made before carry the old tolerations (5 seconds on the computes, the gateways
and the control layer, the 300 seconds Kubernetes adds on the others), and a pod's tolerations cannot be changed in place, so every piece is made again: the storage controller and the broker,
the pageserver and the safekeepers, the gateways and the control layer in the [usual order](#what-happens), and each awake database's compute by a [warm rollover](rollover.md) as soon as the platform
sees it stale (inside `upgrades.restartHours` when you set them, never inside `upgrades.quietHours`, one at a time). **That rollover ends the sessions open at the switch on the direct address**, as
any rollover does; a pooled client is not cut. A database that is asleep takes the new tolerations when it wakes. A platform of several machines keeps `short` and its pods are rendered as before:
no piece of it restarts for this.

*Why the order matters.* The new operator starts as soon as the install file is applied, and on its first pass it finds that the one-machine pieces' templates differ (the tolerations) while `release`
still names the old one. That is a change of settings, and it starts at once: the storage controller and the broker restart on that pass. A release patched a minute later ends it at its next step
boundary (the step under way finishes) and starts the upgrade, which moves each piece again: the controller and the broker restart twice, and when the release patch is slow, every piece does, and the
awake computes are rolled twice (once for the settings, once for the new release). Nothing makes the install file and the release one step, but an open quiet window holds the operator's first pass:

1. Before the install file, open a window that never closes (`00:00` to `00:00` runs past midnight, on every day):
   `kubectl patch platform peat --type merge -p '{"spec":{"upgrades":{"quietHours":[{"start":"00:00","end":"00:00"}]}}}'`.
   Its own change of settings (the control layer's environment) is held the same way, so nothing restarts. The Platform reads `Paused` ("the change of settings ... waits for the quiet hours"); that is the held pass.
2. Apply the install file (step 1 above). The new operator starts (its own pod restarts) and its first pass is held at the boundary before any step: no pod of the platform restarts, and the Platform still reads `Paused`.
3. To keep the old behaviour, set `machines.unreachablePatience: short` now. It can be set only now: the field is in the new definition, and the older definition drops it (or kubectl refuses it), so
   there is no earlier moment, and without the window it is too late once the operator has made its first pass.
4. Patch the release and remove the window in one change:
   `kubectl patch platform peat --type merge -p '{"spec":{"release":"<new release>","upgrades":{"quietHours":null}}}'`.
   The held change of settings ends at its boundary and the upgrade of the release starts: each piece restarts once, in the order above, and the computes follow by warm rollover once the control layer
   runs the new release. Leave the window in place instead if you want the rollovers to wait for it to end: they start only outside quiet hours. A window left in the Platform changes the control layer's
   environment when it is removed later, which restarts the control layer once more; removing it with the release patch costs nothing.

This order was read in the code (and the decisions are pinned by a test, `upgrade.test.ts`), not run on a cluster. A `short` entry can also come back through your own tolerations: Kubernetes keeps the
shortest matching toleration of a taint, so a toleration of `node.kubernetes.io/unreachable` or `not-ready` with `tolerationSeconds` in `controller.outside.tolerations`,
`control.outside.tolerations` or `safekeepers.outside.tolerations` still makes that piece leave after those seconds. A keeper-prep Job of a platform with `safekeepers.outside` is made again once (its
template cannot change), which only repeats its `mkdir`.

Draining a machine (`kubectl drain`) does not cut an awake database either: each awake compute has a disruption budget, the compute rolls
to another machine, and the drain goes on once it has (after `computes.rollover.drainWait`, 10 minutes, it goes on anyway). The budget
needs the permission the new install file carries, so apply it first, as step 1 says; see [Drains](rollover.md#drains).
The safekeepers, the pageservers, the control layer and the gateways have one too ([Draining a machine](how-it-works.md#draining-a-machine)): a drain
takes one of each at a time. The operator makes them as soon as it is updated, and no pod restarts for it. Before upgrading, remove any
budget of your own over those pods: a pod under two budgets cannot be evicted at all. On a one-machine platform (`spread: none`) there are
none, and the gateways' budget that an earlier release made there is removed: with two gateways it held a drain of the machine for good.

A Platform that places the control layer on machines of its own (`control.outside`, [how it works](how-it-works.md#the-control-layer-on-machines-of-its-own))
needs the install file of this release applied before it is set: the control layer's account then patches pods in the platform's
namespace, and the operator may grant only what it holds, so with an older install file the API server refuses the control layer's
Role and the Platform is `Failed` until the file is applied. Two changes of that release reach every platform with no setting: a
control layer pod that has not renewed the lease for seven of its ten seconds stops acting, and the acting pod gives the lease up
when it is told to stop, so a drain or a rollout hands it over in seconds instead of waiting the lease out.

The memory steps ([Resizing](resizing.md#memory-steps)) and the cache's new ceiling reach a database the same way: at its next start, or by
the warm rollover of an awake one. A Platform made before them may still hold a `computes.cache` of `1Gi` (the old default, which
the operator stored): it is no longer read, except `0`, which turns the cache off. A compute's cache may now be as large as its
database's most (or, for a fixed size, the top of its step); set `computes.cacheMax` to put an upper bound on it (`0` turns the cache off). The Platform's status says when it holds a `computes.cache`
that is not read.

## BRIN indexes of databases made with `TEMPLATE`

Up to `release-2026-12-22`, `CREATE DATABASE ... TEMPLATE` left the range map of a BRIN index behind (Postgres 18 and 19), and a
query through such an index can miss rows once the table has grown ([more](troubleshooting.md#a-database-made-with-template-and-its-brin-indexes)).
Later releases keep the map, in copies made by a compute that runs one. **They do not repair a copy already made**, and a copy of
an unrepaired database is as wrong as its source. After the upgrade, `REINDEX` every BRIN index in every database that was made with `TEMPLATE`, and in the branches and restores of one.
A copy now writes more log, up to about twice the size of the database it is made from.
Connect to each as the owner of its tables, in `psql`:

```sql
SELECT format('REINDEX INDEX CONCURRENTLY %s', c.oid::regclass)
  FROM pg_class c JOIN pg_am a ON a.oid = c.relam
 WHERE a.amname = 'brin' AND c.relkind = 'i' \gexec
```

## Keeping upgrades out of busy hours

```yaml
spec:
  upgrades:
    quietHours:
      - start: "08:00"
        end: "18:00"
        timeZone: America/New_York
        days: [Mon, Tue, Wed, Thu, Fri]
```

No step starts inside quiet hours. An upgrade under way pauses at its next step and goes on afterwards; the status says so.

## If it halts

A check that does not pass within `upgrades.checkTimeout` (10 minutes by default) halts the upgrade. Nothing more is changed, and the
status names the step and the reason:

```sh
peat status
```

Then either:

- **fix the cause and go on:** `peat retry`, which continues from that step; or
- **go back:** set `release` to the earlier one. Only the pieces that had moved go back, last first, with the same checks. With more than 4,989 gateway ports ever taken at once, read
  [this](#going-back-with-more-than-4989-ports-taken) first. With [throwaway databases](throwaway.md), [delete them](#going-back-with-throwaway-databases) first.

A halted upgrade never resumes by itself.

**Going back after an upgrade that finished** is the same change, `release` set to the earlier one, and it runs as an upgrade does: every piece, in the usual order. In a lab run it took about 5 minutes, cut each connection once
more, and lost no write. Computes that are awake stay on the newer image for a time, since a database is not rolled over again within an hour of its last one: `peat rollover` moves one at once, and cuts its direct connections.
What the newer release fixed is back once the older one runs.

## Going back with throwaway databases

A release from before [throwaway databases](throwaway.md) does not know them. It drops their mark from the records as it writes them,
holds a deleted one as any other, and lets a normal branch be made of one, on a family that keeps only minutes of history.
**Delete your throwaway databases before you go back** to such a release, branches first. List them:

```sh
kubectl get database -A -o custom-columns=NAMESPACE:.metadata.namespace,NAME:.metadata.name,THROWAWAY:.spec.throwaway | awk 'NR > 1 && $3 == "true"'
```

No line means none.

**Coming forward again does not put right one you left there.** Its `Database` object has lost `spec.throwaway` for good, so it lists as
a normal database and its data is held when you delete it, while its history is still only minutes. A branch made of it on the earlier
release stays a normal database with only minutes of history. Copy what you need out with `pg_dump`, then delete them, branches first.

## Going back with more than 4,989 ports taken

Every database, replica and branch has a gateway port, the first free one from 15010. A gateway of a release made before the ports went up to 32767 listens only up to 19999. A platform that has at
some time had more than 4,989 ports taken at once can hold databases above that, and they cannot be reached while it is on such a release. They keep their port, so deleting others does not move
them. List them before you go back:

```sh
kubectl get database -A -o custom-columns=NAMESPACE:.metadata.namespace,NAME:.metadata.name,PORT:.status.record.port | awk 'NR > 1 && $3+0 > 19999'
```

No line means none. Otherwise go back only if those databases can be away until the platform is on the later release again.

## A change of settings

Changing a setting that restarts a piece (its memory, where it may run) goes the same careful way: one piece at a time, checked before
and after, outside quiet hours. The status reads `Upgrading` with "a change of settings". Settings that restart nothing apply at once.
A new machine label or taint (`machines`) reaches the safekeepers too, each in its own step, and a release upgrade carries it in each
safekeeper's step. On a platform that has never read `Ready` there are no steps, so there it goes like this: a safekeeper whose pod cannot
be placed, or is not ready on a first install, is given the new placement at once; one whose pod is ready keeps the placement it has until
the platform reads `Ready`, and then takes it in its own step. A database's compute takes it when its pod is next made (a wake from sleep,
or a replacement), so what the taint does to the databases depends on its effect:

- **`NoSchedule`:** nothing running is disturbed. Each database takes the new placement when its pod is next made.
- **`NoExecute`:** every awake database is restarted when the machines are tainted, all at once: the taint evicts its pod, and the pod
  made in its place cannot be placed until the control layer gives the database the new placement. Each is away from the eviction until
  its new pod is ready: the control layer's next look (a few seconds), then a compute's start (seconds on a machine that already holds
  the compute image, longer where it must pull it). A client reconnects. Databases that are asleep are not touched. Taint at a time of
  little traffic.

A safekeeper is restarted onto its new placement only if the machine it is pinned to carries the labels that placement selects (a keeper
machine removed from `safekeepers.outside` carries only the keeper's label, not the platform's): otherwise its step waits, with a message
naming the machine and the label, and halts at `upgrades.checkTimeout` with the safekeeper still running. Label the machine and run
`peat retry`.

Taint the machines once the Platform reads `Ready` again, so that no piece is made again where it is not yet tolerated. On a platform
that serves but has never read `Ready`, a `NoExecute` taint evicts all its safekeepers together, and each is mended at once as its new pod
cannot be placed, so writes stop for that time.
