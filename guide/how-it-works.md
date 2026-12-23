# How it works

Peat is Neon's storage engine, run for you by a Kubernetes operator. You describe the whole install in one object, a `Platform`, and
each database in another, a `Database`. The operator makes everything else and keeps it as you declared it.

## Storage and compute are separate

An ordinary Postgres keeps its data on the disk of the machine it runs on. In Peat the two are apart:

- **A compute** is a Postgres process with no data of its own. It is a pod, started when a client connects and removed when nobody
  uses the database.
- **The storage** keeps every database's data and its whole history of changes, and serves pages of it to whichever compute asks.

A compute keeps a local cache of the pages it has read, so reading them again does not go back to the storage. The cache is as large as
the compute's memory, up to the most its database may have (its range's most, or the top of its step for a fixed size), and it grows and shrinks with the memory when a database is resized
or autoscaled, with no restart. The cache is empty after a wake and fills as the database is used.

That split is where Peat's features come from. A database with no compute costs no memory or CPU, so it can sleep. A branch is a new
compute reading the same stored history from a chosen point, so it copies nothing. A restore to a moment is the same thing at an
earlier point.

## The pieces

| Piece | What it does | How many |
|---|---|---|
| Safekeepers | Take each write from a compute and keep it durable. A write is acknowledged once two of three hold it. | 3 |
| Pageservers | Turn the stream of writes into pages, serve them to computes, and upload everything to your bucket. | 2 |
| Storage controller | Decides which pageserver serves which database, and moves them when one is drained or lost. | 1 |
| Gateways | The front door. A client connects to a database's name; the gateway wakes it if it sleeps and passes the connection through. A client of a database's pooled name (`<name>-pooled`) ends its TLS there and goes through the PgBouncer each gateway runs ([connecting](connecting.md#the-pooled-address)). | 2 |
| Control layer | Turns "a database" into storage and a compute, starts and stops computes, replaces what is lost. | 2, one acting |
| Operator | Reads the Platform and makes all of the above. Runs upgrades one piece at a time. | 1 |

Your bucket holds the lasting copy of every database. The machines' local directories hold what is recent and what is being served.

## Why three machines

Every write must reach two of the three safekeepers before the client is told it is safe, and each safekeeper is on a machine of its
own. Lose one machine and two safekeepers still agree, so writes go on. With two machines, losing one would stop every write.

The other pieces follow the same thinking: the two pageservers are on different machines, and the storage controller is never on a
pageserver's machine. Three machines is the fewest that fits all of it. The Platform's status says in words what your install
survives.

These are Kubernetes nodes. Three virtual machines on one physical box pass the rule and survive one virtual machine failing, but not
the box.

Two machines of the platform also pass it, when two other machines stand beside them. Each of the three safekeepers must still be on a
machine of its own, so the third goes on a machine outside the platform's (`spec.safekeepers.outside`), and the storage controller, which
may not share a pageserver's machine, goes on another machine outside it (`spec.controller.outside`, the node of a control plane, say).
Nothing else of the platform is ever placed on either: they carry no machine label, and a pod is placed on them by the machine's name
alone. The same two machines are witnesses when the control layer decides a platform machine is dead: it probes them with the platform's
machines and does not declare anything dead when half or more of the machines fail at once. It reads that rule twice and either reading
lets a declaration through: over the platform's machines alone (as with no witness), or over all of them. So with two machines and two
witnesses it still declares one of the two dead within seconds, and a witness that is down never stops a declaration that three machines
of the platform's own would make; it can only help. It never declares a witness dead or taints it. The cost against three machines of the platform's own is what lives outside: the controller
and the keeper there are the platform's to keep running, the loss of one platform machine puts that outside keeper on the write path
(a commit then waits on it), and a keeper on a machine gone for half an hour is not replaced when no other platform machine is free of a
member, so the platform runs on the two that are left until the machine returns.

A one-machine trial (`spread: none`) runs everything on one node. It works fully, and its status says it survives no machine's loss.

**When the machine is lost from sight.** Kubernetes marks a machine `unreachable` or `not ready` when the link to it drops for about 45 seconds, and removes
the pods that do not tolerate that mark. On one machine the removal buys nothing (there is nowhere else to run) and costs everything: the machine never
stopped, but when the link returns its kubelet ends every pod that was removed and starts it cold, every database's compute included. So with one machine
(`spread: none`) every piece tolerates the mark with no time limit and a lost link removes nothing; `machines.unreachablePatience` says it
([Every setting](settings.md)). With several machines the default is `short`: the computes, the gateways and the control layer leave a lost machine after 5 seconds
and are made again on another, and the pieces pinned to a machine keep the 300 seconds Kubernetes gives every pod. `unlimited` on several machines is
allowed, and then only the control layer's own replacement of a machine it declares dead moves the computes and the pieces that are made again.

## Draining a machine

Peat's pieces have disruption budgets (`PodDisruptionBudget`), so that two drains at once, or an autoscaler removing two machines, cannot
take what the platform needs. `kubectl drain` waits at a pod whose budget refuses it, and goes on by itself once it may:

| Pods | A drain may take | Budget |
|---|---|---|
| The safekeepers (3 or 5) | one at a time: a write needs most of them | `safekeeper`, in the platform namespace |
| The pageservers (2 or more) | one at a time: the other serves the page reads | `pageserver` |
| The control layer (`control.replicas` 2 or more) | one at a time | `peat-control` |
| The gateways (`gateways.count` 2 or more) | one at a time | `peat-gateway`, in the gateways' namespace |
| Each awake database's compute | after it has rolled to another machine ([Drains](rollover.md#drains)) | `compute-<database>` |

A pod that is not Ready may always be evicted. A safekeeper and a pageserver keep their data on their machine, so an evicted one waits,
`Pending`, until that machine is uncordoned: drain one machine, do the work, uncordon it, then drain the next. A single pageserver,
gateway or control pod has no budget, and a one-machine platform (`spread: none`) has none of the first four: a pod evicted there could
not be placed again while the machine is cordoned, so the next eviction would be refused for as long as the drain lasted. The platform's
own restarts and replacements (an upgrade, a change of settings, a lost safekeeper replaced) delete pods, which no budget is asked about.

**A drain that does not go on** is waiting for a pod that is away. Bring it back, or say that it is not coming:

- **A machine is down:** its safekeeper, pageserver or control pod counts as away. If the machine is gone for good, delete its Node
  ([A machine is lost](troubleshooting.md#a-machine-is-lost)).
- **A safekeeper is down** (its machine, or its pod not Ready): no other safekeeper is evicted until it is back or replaced, so a drain of
  another safekeeper's machine waits too. A second one away could leave writes without their majority.
- **A safekeeper's replacement is open:** no safekeeper is evicted until the old member is closed. That happens by itself once every
  timeline has moved, and the control layer tries again by itself once the old member answers, so bringing its machine back is enough.
  While it is still moving timelines, wait: a decommission asked then answers that it is running (a release up to `release-2026-12-22`
  does not say so), and the command below with the path
  `/sk-replace` and no `method` shows the job (`current`) and how the earlier runs ended (`history`).
  A replacement that ended with timelines it could not ask about or move, for a member that is not coming back, is closed by hand.
  **Only when its disk is known to be lost** ([Before you retire a safekeeper](../control/README.md#before-you-retire-a-safekeeper)):
  the call cannot see a disk, and a release up to `release-2026-12-22` can retire an intact member without `force` when no other one
  answers, so first make sure that the control pod is not cut off and that no machine is merely away.
  In the command, `<id>` is the old member's: the number in `sk-replacement-<id>` of `kubectl -n peat get configmaps -l peat-sk-open`.
  ```sh
  kubectl -n peat exec "$(kubectl -n peat get lease peat-control-leader -o jsonpath='{.spec.holderIdentity}')" -c control -- \
    bun -e 'const r = await fetch("http://localhost:8080/sk/<id>/decommission", { method: "POST" }); console.log(r.status, await r.text())'
  ```
  **Decommissioning is final:** no command brings the member back. A member that answers is always refused. A silent one is refused
  while it could lose writes, and when no other member answers it is retired without `force` only if it refused to start on an empty
  disk itself (a release up to `release-2026-12-22` asks less). An answer with `retryAfterS` is a wait: ask again, for as long as the
  count of timelines that still list the member falls. `force=1` overrides a refusal of a silent member, and loses whatever only that
  member holds and the store does not have yet: it is for a disk that is gone, once the replacement has ended, never for freeing a
  drain ([A machine lost](../control/README.md#a-machine-lost), step 4).
- **More control pods or gateways are asked for than can be placed:** lower `control.replicas` or `gateways.count`.

Each pod may be under one budget only: with a budget of your own over these pods, the API server refuses every eviction of them.

## The control layer on machines of its own

By default the two control layer pods run on two of the platform's machines, and one of them acts. That is the machines a drain, a
reboot or a crash takes: a drain that evicts the acting pod in the middle of a rollover or a move ends what it was doing, and the other
pod goes on from the status. To keep the control layer off the platform's machines, name machines for it:

```yaml
spec:
  control:
    outside:
      machines: [control-plane-1, workstation-vm-1]   # node names; the one that should act first
      tolerations:                                    # what those machines carry, if they are tainted
        - { key: node-role.kubernetes.io/control-plane, operator: Exists, effect: NoSchedule }
```

Use it when the platform's machines are drained or restarted often (a shared cluster, machines of a home or office), and a control
plane or a machine that is not one of the platform's is steadier. Leave it out otherwise: the default is simpler and needs no machine
beyond the platform's.

**Apply the install file of the release first.** The control layer's account needs the right to patch pods in the platform's
namespace (for the label below), and the operator may grant only what it holds: with the install file of an earlier release the
API server refuses the control layer's Role, and the Platform stays `Failed` until the install file of this release is applied
(step 1 of [Upgrading](upgrading.md)). A Platform that does not set `control.outside` needs nothing more.

**Two changes reach every platform, with or without `control.outside`:** the renew deadline (below), and the acting pod giving the lease
up when it is told to stop. The rest here is only for a Platform that sets it.

- **The machines** must exist, must not carry the platform's machine label (they are not the platform's), and are named once. The
  pods go on them by name, one on each machine at most, so `control.replicas` (2 by default) may not be more than the machines named;
  the Platform is refused otherwise, with the count and what to change. Nothing else of the platform is ever placed on them.
- **The first machine named is the preferred one.** When no pod holds the lease (a start, or the acting pod gone), its pod takes it
  and the other waits five seconds more before it contends. This is a preference of that moment only: a pod that holds the lease keeps
  it. After a failover the pod that took over goes on acting until it ends; to hand the lease back, delete the acting pod (it gives the
  lease up as it stops, and the preferred pod, when it is up, takes it first). Handing it back by itself would end every move,
  rollover and replacement under way on the pod that gives it up, as a failure does, so it is left to a person.
- **Only the acting pod is sent calls.** The control layer's Service selects the pod that carries a label, `peat.zabaca.com/acting`:
  the pod that holds the lease puts it on itself and takes it off every other pod, and a pod that is not acting takes it off itself
  (a container that restarted in the acting pod keeps its label until its first renew has returned). So a spare on a distant machine
  serves no wake, no pooler login, no gateway lease and no address lookup across its link, and one whose link to the platform is down
  is sent none while its `/healthz` still answers. A pod that cannot reach the API server (the reason it lost the lease) keeps a label
  it cannot remove, and the new acting pod removes it. The account holds the right to patch pods in the platform's namespace for this
  label, and only with `control.outside`; `peat_control_acting_label` is 1 on the pod that carries it.
- **A handover leaves the control layer without an endpoint for some seconds,** because the new acting pod must take the lease and
  then label itself before the Service has a pod to send to; a call made then is refused (or, from a gateway or a compute, waits
  and is tried again), and the next one reaches the new pod. Databases that are awake keep serving throughout: only a wake, a new
  database, a pooled login and what the control layer does by itself wait. What the gap is:
  - **The acting pod is told to stop** (a drain, a rollout, a delete, `ctl-leader`): the pod gives the lease up as it stops, so the
    other takes it at its next look (every two seconds). When the pod that takes over is the preferred one, or the stopped pod's
    replacement starts on the preferred machine, the gap is about 2 to 4 seconds. When the pod that takes over is not the preferred
    one (the preferred machine is drained, so no replacement starts there) it waits five seconds more first, a preference of that
    moment alone, and the gap is about 7 to 10 seconds.
  - **What a stopping pod is serving finishes:** told to stop, the pod gives the lease up, takes no new call, and lets the calls it is
    serving (a wake, say, which a gateway does not try again) finish, for up to 20 of the 30 seconds it is given, before it exits.
  - **The acting pod is lost** (its machine or its link goes, the container is killed, the node loses power): nothing is given up, so
    the other pod takes the lease only when it has not changed for ten seconds: about 11 to 14 seconds when the preferred pod takes
    over, and 16 to 19 when the other does. The lost pod itself stops acting at seven seconds (below). A container that restarts in the
    acting pod takes its own lease again at once and keeps its label, so the gap is the container's restart.
  - **A start of the whole platform** (`stopped` false after true) opens the gateways when a control layer pod that is ready *and
    carries the label* is there, so the gateways, which open last, find an endpoint: there is no gap at the start.
- **A pod stops acting at its renew deadline.** The acting pod renews the lease every two seconds. If its last renew began more than
  seven of the ten seconds ago (a slow or unreachable API server; a call may wait fifteen seconds), it stops acting: it takes nothing
  further in hand, a move or a rollover under way stops at its next step, and it loses its label. The other pod takes the lease only
  when it has not changed for ten seconds, so the two never act at once. This holds for every platform, whether it sets
  `control.outside` or not: before it, a pod that could not reach the API server stopped acting only when its call returned, which
  may take fifteen seconds.
- **A pod on a distant machine runs everything across that link while it acts.** Every call of the acting pod (to the Kubernetes API
  server, the storage controller, the pageservers, the safekeepers, the computes, the gateways' pooler and the object store) is made from
  its machine. A pod on a machine far from the platform, a workstation's virtual machine over a VPN, makes each of them over that
  link while it acts: wakes, rollovers and moves are slower, and a link that drops makes it unable to do any of them until it
  loses the lease (at seven seconds) and the other takes it (about ten seconds when the other is the preferred pod, fifteen when it is
  not). As a spare it makes none of them for anyone: it is sent no calls, and only watches the lease. Name the machine nearest the
  platform first, and put a distant one second as the spare.
- **A machine that is lost** leaves its pod waiting for it: Kubernetes ends the pod there after about a minute and, since the other
  machines are not named, does not make it elsewhere. The other pod acts meanwhile. `peat status` reads the control layer as 1 of 2
  ready; the machines named here are not probed, so no `PeatWitnessDown` alert names one. When the machine returns, its pod is made
  again. A machine named that the cluster does not have is said in the status's message and does not stop the operator's pass: the
  rest of the platform is kept as declared.
- **A start with one of the machines lost still opens the gateways.** After `stopped` goes true and then false, the platform starts
  when its pieces are ready, and the gateways open only then. With `control.outside` the control layer counts as ready for that
  at one ready pod that carries the acting label, so a machine that is away does not hold every database unreachable, and the
  gateways find an endpoint when they open. The status then reads `Installing`, with
  the control layer at 1 of 2, until the machine returns. With no pod ready the start waits, as for any piece. An upgrade or a change
  of settings still wants both pods ready before it goes on: it moves the pods one at a time and a hold there is the right one.
- **The machines named are not witnesses,** and a pod on them counts the other machines it probes (the keeper's and the
  controller's, outside the platform) in the rule that nothing is declared dead when half or more of the machines fail at once only
  while at least one platform machine answers it. A machine outside the platform is on its pod's own side of a cut: a pod that
  reaches its own network and no platform machine would otherwise find the machines it probes answering, and declare every platform
  machine dead. So with every platform machine failing nothing is declared; with one answering, the pod is not cut off, and the
  rule is the same as for any pod: a platform of two machines with one lost, and the keeper's and the controller's machines
  answering, declares the lost one (one of four), and without those machines it declares none (one of two is half). The keeper's and the
  controller's machines are still probed, and `PeatWitnessDown` tells when one stops answering. The control layer never declares one
  of the machines named dead and never taints it. A failed probe counts toward a declaration only in a round in which a declaration is
  allowed (for every pod, on or off the platform): when a total cut heals unevenly, the machine that is still failing is declared after
  its own three failed rounds from then, not at once on the rounds counted while every machine failed.
- **Changing it** is a change of settings (where a piece may run): the control layer takes it in its own step, one pod at a time, and
  a pod on a machine no longer named is made again on one that is. While a pod waits for its machine `peat status` reads the control
  layer as 1 of 2 ready, and an upgrade, whose checks want every piece ready, waits for it.

## Where things live

| Namespace | What is in it |
|---|---|
| `peat` | The storage pieces and the control layer |
| `peat-compute` | The databases' computes, one pod each while awake |
| `peat-gateway` | The gateways and the front door, the Service `pg-front` |
| `peat-db` | A name inside the cluster for each database |

Your `Database` objects go in your own namespaces, beside the applications that use them. Each gets its login Secret there.

## How Peat relates to Neon

The storage engine and the compute are Neon's open-source code, kept current on Postgres 18 and 19. What Peat adds is the part that
runs it on your own cluster: the operator, the control layer, the gateways and the `peat` command.
[`FORK.md`](../FORK.md) lists every change made to Neon's code.
