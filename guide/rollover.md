# Replacing a compute without a cold start

A database's compute is replaced when it has a new image or new settings, or when its owner's size moves it into a higher
[step](resizing.md#memory-steps). Without more, that is a restart: the old compute stops, a new one starts from nothing, and the
database answers again once it has started and read what it needs from storage. The **warm rollover** replaces an awake compute with
one that is already running, so that the wait is a few seconds and the new compute has the old one's cache.

```sh
peat rollover orders
```

A person's request goes at once, at any hour.

```
default/orders: asked for a rollover
  making the standby
  the standby is running: carrying the cache and waiting for a quiet moment
  switching: the old compute is being stopped and the standby promoted
  rolled over to compute-orders-6c8757c94b-9ccnr: 30642 of 31488 pages carried in 0 s
default/orders: rolled over; writes waited about 3.0 s; 4 session(s) were open
```

## What happens

1. A standby is started beside the running compute, from the same timeline. It reads the log from the safekeepers as a read replica
   does, with the settings of the step the database is going to. It is never Ready, so no client is sent to it. It prefers the machine
   its own database's compute is on (a preference, not a rule: where that machine has no room for it, is cordoned, or is too small for
   a larger size, the scheduler puts it on another), so that standbys of rollovers that run together do not land on one another's machines.
2. The old compute's cache is carried to it: it reads the same pages again from storage.
3. When no transaction has been open for a moment and the standby is caught up, new connections are held (as for a database that is
   starting) and the standby's lag is measured once more, with the door shut. If it is not within a short distance and replaying, or cannot catch up within a few seconds, the old
   compute is not touched and the rollover is put off. Otherwise the old compute is asked to stop: Postgres shuts down, then the
   safekeepers refuse it for good and it answers the log position it stopped at.
4. Only that answer, a success carrying the position, lets the standby be promoted, at that position. The old compute has stopped
   before the new one writes: no moment has two writers. On every other outcome (no answer, a refusal, an answer with no position)
   the standby is not promoted at all: the control layer removes the standby and the old pod and starts a new compute at once, as
   a plain replacement does. That start writes a fresh spec and settles the log with the safekeepers at a higher term, which shuts
   out any writer that is left (the old compute, or a standby that was promoted) for good. It does not wait for the old pods to be
   gone, and a connection that wakes the database meanwhile starts the same compute.
5. The standby becomes the database's compute, and the old pod goes.

**What a client sees.** A connection made during the switch waits a few seconds (`status.rollover.gapMs` says how long) and then
works. Sessions that are open when the old compute stops are ended, as in any restart; applications reconnect. No commit that was
acknowledged is lost, and the new compute does not start cold: in a drill, the first read of a 580 MB table on it took about as long
as on the old compute (216 ms against 144 ms), where a compute started from nothing took 4253 ms.

**On the pooled address.** A client of [the pooled address](connecting.md#the-pooled-address) is not cut. Once the door is shut and the standby is caught up, right before the old compute is asked to stop, the pooler in each gateway holds the
database's new transactions and lets the running ones finish; one still running 5 s later is ended (its client sees a closed connection) and the others go on. The pooler lets them go on against the new compute when it
serves. In the lab a pooled client with no state between transactions waited at most 1.7 s through a rollover and saw no error, where a client of the direct name had its connection cut. The status says how long the hold was
(`the pooled address held its transactions 9 ms`). A pooler that cannot be reached is not waited for (the rollover goes on), and a pooler releases a hold by itself after a minute.

**Under a heavy writer.** The switch waits for a quiet moment without a long transaction, not for a quiet database: a database that
is being written to hard is switched while it writes, and what was being written when the old compute stopped is waited for by the
standby before it is promoted. A standby that falls behind such a writer is not promoted over a gap: the rollover is put off (with
no failure counted) and tried again.

**Unlogged tables** are in no log, so they come up empty after a rollover, as after any restart. A rollover the platform starts by
itself therefore does not run on a database whose unlogged tables hold rows: it waits for the database's next sleep, the restart
hours or a person, and `status.rollover` says why. `peat rollover <db>` on such a database says so and goes ahead only with
`--unlogged`; the status then says how many tables came up empty. The check does not wait for a table that is locked: it waits 2
seconds for a lock and 10 seconds for a statement, and when it cannot be made the rollover is put off (no failure counted) and the
old compute is not touched.

## When it starts

- **You ask for it:** `peat rollover <db>`, or set `spec.requests.rollover` of the Database to a new value. It goes at once, at any
  hour. It is not held by the put-off an earlier rollover left. It clears the failures counted against the database, and the stop
  below, only when it ends well: a request that is put off (no room, a long transaction, unlogged rows) clears nothing.
- **Its size is in a higher step than its compute runs in**, because you gave it a larger fixed size or a higher range: your resize
  goes at once, at any hour, too. The new compute has the higher step's buffer and connection limit. A size that no machine can
  hold does not count (the compute runs in the highest step a machine can place, and that is the step it is judged against), and a lower size never does. A compute
  with no step recorded (made by a release older than the memory steps) is never rolled for one: it is stale, and is replaced like any
  stale compute, as below (and the new compute records its step).
- **Its memory need has passed the top of its step** (a database with a range, `--min` and `--max`): autoscale gives it memory in place,
  but the buffer and the connection limit are fixed when its compute starts, so a database that needs more than its step's top for
  15 minutes in a row (what its sessions hold, or the data it reads when that is more) is rolled warm into the step that holds what it
  needs, within its most: a jump of several steps is one rollover. It is the platform's own doing, so it follows the rules a stale compute
  does: never inside `upgrades.quietHours`, one automatic rollover an hour, not for a database whose owner turned automatic rollovers off,
  one machine at a time (and `computes.rollover.concurrency` across the platform), and only where a machine has room for the standby. The standby never starts with less memory than the compute it
  replaces holds now, and never with a lower connection limit than that compute had (a rollover may take a smaller step, with a smaller buffer
  and less memory, but the apps that are connected must find their connections again when they reconnect; a wake from sleep may still go lower), and takes the step of what the database held for 15 minutes in the compute's own period: a short spike that autoscale
  grew the compute for does not lift it into a step it does not use. Only a compute that has measured no need yet (one made by the earlier
  release, or one awake for less than 15 minutes) has nothing to go by but its limit, so the standby takes the step of the larger of that
  and what the status last held, and a compute grown to 3 GiB is rolled into the step that holds it, not into the first and stepped up an hour later. **The size loop never steps a running compute down.** The next compute (a wake, or a rollover for any other
  reason) takes the step of what the database held; a rollover may therefore move an awake database into a smaller step, with the smaller buffer and floor, but it keeps the connection limit of the compute it replaces, which comes down only at a wake from sleep. Three things keep it from going round in a circle:
  the rollover carries what the old compute held to the new one, so a sleep soon after the step-up wakes it in the step it grew
  into and not the one it grew out of (no up, sleep, down, up again); it needs 15 minutes in a row above the step's top in the new
  compute's own period; and a database steps up by itself at most `computes.rollover.stepUpsPerDay` times in a day (3), after which it
  keeps its step until the day is over, or until you ask for a rollover (`peat rollover <db>`, which takes the step it needs). That
  last one is what stops a database that fills whatever memory it is given (a leak, a cache that takes everything) from being followed
  up the table for ever. Peat cannot tell such a database from one that truly grows, from its memory reading alone. `computes.rollover.stepUp: false`
  turns the automatic step-up off for the platform (the database takes the step at its next start); a database whose name begins
  `drill` is stepped whatever it says. `peat show` and `status.step.next` say what an owner needs to know: that the database needs
  more than its step's top, that a step-up is coming, and when and what holds it (quiet hours, no room for the standby, the hour
  between two rollovers, the day's step-ups, the switch, the opt-out, no machine that can hold the step above). A step-up counts the same as any other
  rollover for the failures of a database and of the platform.
- **Its machine is being emptied** (a drain): the machine its compute runs on is cordoned (`kubectl drain` does that first) or
  carries a taint that a tool puts on a machine it is about to remove (the cluster autoscaler's, Karpenter's). The compute rolls
  to another machine at once, at any hour, and the drain goes on once the old pod is gone. See [Drains](#drains) below.
- **Its resize does not fit its machine:** the size its owner asked for is one its machine can never hold (the kubelet says the
  resize is infeasible there). The compute rolls to a machine that can hold it, at once, and the new compute has the new size. A
  resize that only waits for room on its machine is left to wait, as before.
- **Its compute is older than the platform:** a new compute image, or new settings that a start fixes (the steps, the cache rules).
  By default it is rolled as soon as the platform first sees it stale (`computes.rollover.staleAfter` is `0s`), so a day of old and
  new releases side by side after an upgrade does not happen. It is still one at a time across the platform, waits for a moment with no long
  transaction, and waits for a machine no other rollover is using. On a large platform that adds up: one at a time, each waiting
  up to `computes.rollover.wait` for a moment with no long transaction and put off for `computes.rollover.putOff` when there is none, a
  rollover of every database can take hours, so the platform is not on the new release all at once. To wait, set `computes.rollover.staleAfter` (`24h` waits a day after
  the platform first saw it, which is what it was before), or set `upgrades.restartHours` and it is rolled only inside them.
  **A Platform made before this default holds `staleAfter: 24h`**: the API server stored the old default in it, and a stored value cannot be
  told from a wait you chose, so it is kept and the Platform's status says it. Set `staleAfter: 0s` (or remove the field) to roll at once. If you set
  `upgrades.quietHours` (there are none unless you do), it never switches inside them: one that is preparing when they begin is put off and its
  standby is removed (it is not kept running for hours), and it is tried again after they end. A compute made by a release before the
  rollover is rolled the same way. An upgrade does not replace a running compute itself; the platform does, as soon as it sees it stale.

Automatic rollovers (a larger size, a resize that does not fit, a stale compute) happen at most once an hour for a database, counted from the end of the last automatic one; a
person's own rollover does not hold your resize's.

**One at a time across the platform.** Rollovers the platform starts by itself that fall due together (a release that makes many computes stale, a day on which
several databases pass the top of their step by their use) start one after another, not all in one pass: such a rollover begins only while fewer than
`computes.rollover.concurrency` (1) rollovers of any kind are under way on the platform, and the others say in `status.rollover` that they
wait for another rollover to end and start as soon as it has ended. Waiting this way is not a put-off: it counts
against nothing, and it does not move the time a put-off, a stale compute's wait (`staleAfter`) or the hour between two automatic rollovers is counted
from. A person's request, a drain and your own resize (a larger size, or one its machine cannot hold) are never held by it.

## Drains

Each awake compute that a rollover handles has a **disruption budget** (a `PodDisruptionBudget` named `compute-<db>`, one pod always
available, labelled `peat-compute-budget=true`) that refuses its eviction, so `kubectl drain <machine>` waits at the compute instead of
cutting it. The control layer sees the machine cordoned, rolls the compute warm to another machine, and the drain goes on by itself when
the old pod is gone. A drain is a person's doing: it is not held by the owner's opt-out, by the quiet hours, by the stops below, by the hour
between two automatic rollovers, or by the put-off another kind of rollover left (a release's 15 minutes); only a drain's own put-off holds it
(a minute at most).

**What a drain does to each kind of compute:**

| The compute | A drain of its machine |
|---|---|
| An awake primary the rollover handles (including one whose owner opted out of automatic rollovers, and one holding unlogged rows) | Held by the budget; rolled warm to another machine, as above. |
| Any compute, with rollovers switched off for the platform (`computes.rollover.enabled: false`) | No budget is made (and one made earlier is taken back): nothing would roll it, so the drain evicts it at once, cold. A rollover a person asked for that is under way is let finish. |
| A replica | No budget: a replica is restarted, never rolled, so the drain evicts it and it wakes again on another machine. |
| A database being moved, a closed one, one with a reset or a restore pending, one that is stopping, a compute that is not Ready | No budget: the drain evicts it. A move, a reset or a restore in place that was under way finds its compute gone and goes on or is put right as after any restart of it. |
| A sleeping database | No compute: a drain of its machine starts nothing. |

A drain is **never held for ever**. If the compute is still on the machine `computes.rollover.drainWait` (10 minutes) after the machine was
first seen emptied (`status.rollover.drainSince`), the budget is lifted and the drain evicts the compute as it would any pod: its sessions
are cut and it starts again, cold, on another machine. An event on the Database (`DrainGoesOn`) says so, and says what the lifting means: a
drain that evicts cuts the sessions; a cordon alone evicts nothing and the compute stays where it is. A rollover that is under way at that
moment is let finish first (lifting the budget in the middle of the switch would evict the old compute while the standby is promoted), and at
twice the wait the budget is lifted whatever the rollover does. Meanwhile:

- a rollover that cannot run (no machine has room for the standby, a transaction is open, unlogged tables hold rows) is put off and
  `status.rollover.message` says why and until when the drain waits; for a drain it is tried again within a minute, not after 15 minutes;
- **a cordon is never forced.** Peat cannot tell a person who cordons a machine and evicts nothing from `kubectl drain`, which cordons first
  and then asks for evictions: the Kubernetes API does not record a refused eviction anywhere the control layer can read. So the safe
  reading holds: a rollover of a drain that only cordoned waits for a long transaction (two minutes, then it is put off and tried again) and
  does not empty unlogged tables, whatever the time. Only a machine that a removal tool has marked (the cluster autoscaler's
  `ToBeDeletedByClusterAutoscaler` taint, Karpenter's `karpenter.sh/disrupted`) is going for certain: there, once the drain has waited its 10
  minutes, a long transaction no longer holds the rollover and neither do unlogged tables (the compute is going anyway, and the rollover
  ends the transaction at the switch where the eviction would have ended the whole compute). An event on the Database (`DrainForced`) says
  when a rollover did that: the transaction it ended, the unlogged tables it emptied. A `kubectl drain` of a machine with a long
  transaction therefore ends, after the wait, with the budget lifted and the eviction cutting the compute cold, as any eviction does;
- one rollover at a time on a machine still holds, so a machine with many awake databases is emptied one database after another; those
  not rolled when the wait ends are evicted as above.

**When the control layer is down,** nothing rolls the computes and nothing lifts the budgets, and a drain would wait for ever. The operator
takes the budgets back when the control layer's lease (`peat-control-leader`) has not changed for 3 minutes by the operator's own clock (it judges by whether the lease was written again, never by the time the lease says); the control layer makes them again
when it acts. To end the wait by hand, delete them: `kubectl -n peat-compute delete poddisruptionbudget -l peat-compute-budget=true`. A budget is
owned by its compute's Deployment, so it goes with the compute, and with the compute namespace when a platform is [removed](removing.md).

Not tried: the cluster autoscaler. Its removal taint is read as above, but no autoscaler has been run against Peat, and this guide does not
name it as supported.

The budget is made by the control layer and needs the permission to make it: an installation made before this change needs its
install file applied again (see [Upgrading](upgrading.md)).

## When it waits

A rollover does not start, or waits, when:

- it is a stale compute's and it is inside `upgrades.quietHours` (a person's request and your resize are not held by them);
- another rollover is using the machine its compute is on (one at a time on a machine);
- it is a stale compute's or a growth's and `computes.rollover.concurrency` rollovers are already under way on the platform (above): it starts when one ends;
- no machine has room for the standby beside the compute: after the scheduler's refusal has stood for half a minute it is put off
  and tried again after the put-off (15 minutes, `putOff`), without counting a failure. A rollover that is put off or has failed is
  tried again after the put-off, a stale compute included;
- a transaction is open: the switch waits up to `computes.rollover.wait` (2 minutes) for it to end and then puts the rollover off,
  without counting a failure. A long transaction is never cut for growth;
- the standby cannot catch up with the writes (above): put off, no failure counted.
- the database is stopped meanwhile (`peat stop`, the gateways' idle sleep), at any moment, the door shut or not: the rollover ends at once (it
  does not wait out its calls to pods the stop removed), the door opens, and no compute is made for it; the next connection wakes the
  database as after any stop. No failure is counted. A stop is seen as the compute's Deployment gone or asking for no pod; an API server
  that answers an error, or not at all, is never taken for one (the calls go on, or the rollover is put off, and nothing is counted).

## When it stops

Two kinds of failure count, and each counts against a different thing.

- A failure of the **switch**: the door was shut, the old compute was asked to stop, and the standby did not take over. It counts
  against the database and, when the rollover was automatic, against the platform.
- A **standby that never ran** (an image that cannot be pulled, a compute that crashes at its start, nothing running in 5
  minutes): no session was cut and the old compute was not touched, so it is not a failure of the switch, but a database that
  does it every 15 minutes for ever is a fault to look at. It counts against **that database only**, never against the platform. So does a
  **resize that no machine can hold** (the standby the larger size needs is placed nowhere for 30 seconds): waiting does not mend it, so
  after `failuresPerDay` tries the database starts no more rollovers by itself, and an event (`RolloverFailed`) says why each time.

A check that could not be made, no room, a long transaction, a standby that could not catch up and quiet hours beginning are
put-offs: they count against nothing, because a tenant can bring each of them about and none of them cuts a session.

- A database whose rollovers failed `computes.rollover.failuresPerDay` (3) times in a day (either kind above, a person's own
  request included) stops starting them by itself, and says so in `status.rollover` (`phase: stopped`, `stoppedAt`) and in an event
  on the Database (`RolloverStopped`, raised once). The stop does not age out. A person asks for a rollover
  (`peat rollover <db>`), which also runs it, and **it clears the stop only when it ends well**: a request that is merely put off
  leaves it. A person's own failed switch counts toward that database's stop, but **not toward the platform's**: it never
  stops anyone else's rollovers.
- When the switch of an automatic rollover (a release's or a resize's) has failed on three different databases **within a day**,
  **every** automatic rollover on the platform stops, the Platform's `status.rollover` says so, and an event on the Platform
  (`RolloverStopped`, raised once when it trips) tells the operator. Three is the least that is a pattern and not one database's
  own trouble (a release that rolls badly), and stopping costs little: a stale compute takes the new settings at its next sleep
  or in the restart hours, as before. The window is a day, not the current release: a release that rolls badly shows itself
  within the day (a stale compute is rolled as soon as it is seen, or in the restart hours or after `staleAfter` when you set them), and three failures of
  unrelated causes months apart are not a pattern and must not stop every rollover for ever with no one the wiser. The stop
  therefore ends by itself a day after the last of the three, and the operator can end it sooner: **only the platform operator
  clears it**, by setting the Platform's `computes.rollover.resumeAfter` to the time now, and failures before that time are not
  counted. A rollover that ends well, a person's included, does not clear it, because the person could be the tenant who caused
  it. (A person's own request still runs while the platform is stopped, and a drain is not held by it.)
- The owner of a database can opt it out of automatic rollovers, for a database that must not be touched this way:
  `spec.rollover.automatic: false`. It is then replaced at its next sleep or in the restart hours as before, and a person's
  request still rolls it.

A rollover that fails, and a database that stops, raise an event on the Database (`kubectl describe database <name>`), so that
you find out without reading its status.

## When it fails

`status.rollover` says what happened. Before the old compute is asked to stop, nothing is changed that cannot be put back: the
standby is removed, the compute's Deployment is put back as it was, and the old compute keeps serving. A lost or replaced old pod
(a machine lost while the standby was being made) ends the rollover at once the same way, so that the database is never left with
only a replica. Once the old compute was asked to stop, the way back is the cold one described above: the database answers again
within a cold start (a fresh compute started at once), with every acknowledged commit in it. What fails after the status says `done` is told and never undone: the
promoted compute serves, and nothing takes it down.

If the control layer itself restarts in the middle, the one that takes over reads the status. Before the ask it puts the rollover
back; after it, a standby that serves has the spec applied and the rollover is finished, and otherwise the cold way is taken. A
control layer that loses its lease stops where it is and touches nothing more: the acting one goes on from the status.

**When the clean-up could not put the Deployment back** (the API server refused the change, or the control layer that was doing it ended), the
Deployment keeps the abandoned rollover's template and goes on making a pod of it. That pod is told to hold, so it is never Ready, and it
serves nothing: the old compute is still the database's compute. The control layer does not take it for the compute, and does not wait for it
before a rollover: on its next pass (every few seconds) it puts the Deployment back as it was (from the copy kept in the compute's Secret),
removes the pod and the copy's keys, and only then may a rollover of the database start. Nothing is cut: the old compute is not touched. It
says so in its log (`the pods of the rollover ... were never Ready`) and counts it (`peat_control_rollover_leftovers_cleared_total`). If the
Deployment cannot be put back, or the API server fails for a moment while it is read (anything but "found" or "gone"), nothing is removed
and the copy's keys stay, and the next pass tries again. If it still cannot, no rollover of that database starts (a rollover keeps the Deployment's template as the one to put back, and it
must be the compute's own), and `status.rollover.message` says why; `peat stop <db>` clears it, since the next start makes the Deployment's
template again. A pod that is Ready is never taken for one of these.

## Read replicas

A replica is not rolled over: it restarts as before. When a database moves to a higher step, its awake replicas are put to sleep once
the new compute serves, so that they wake with the connection limit the primary now has (a replica must allow at least as many
connections as its primary).

## Settings

`computes.rollover` on the Platform: `enabled`, `longTransaction`, `wait`, `putOff`, `failuresPerDay`, `staleAfter` (`0s`: a stale compute is rolled as soon as it is seen; `24h` waits a day), `drainWait`, `concurrency`, `resumeAfter`. With
`enabled: false` nothing starts by itself and `peat rollover` still works. `spec.rollover.automatic: false` on a Database opts it out;
see [Settings](settings.md).
