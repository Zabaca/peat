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
   does, with the settings of the step the database is going to. It is never Ready, so no client is sent to it.
2. The old compute's cache is carried to it: it reads the same pages again from storage.
3. When no transaction has been open for a moment and the standby is caught up, new connections are held (as for a database that is
   starting) and the standby's lag is measured once more, with the door shut. If it is not within a short distance and replaying, or cannot catch up within a few seconds, the old
   compute is not touched and the rollover is put off. Otherwise the old compute is asked to stop: Postgres shuts down, then the
   safekeepers refuse it for good and it answers the log position it stopped at.
4. Only that answer, a success carrying the position, lets the standby be promoted, at that position. The old compute has stopped
   before the new one writes: no moment has two writers. On every other outcome (no answer, a refusal, an answer with no position)
   the standby is not promoted at all: the control layer removes the standby and the old pod, waits until **every** pod of the
   database is gone, and only then makes a new compute from the stored spec, which settles the log with the safekeepers itself,
   as a plain replacement does. If a pod cannot be confirmed gone, no new compute is made: the database is left stopped, the status
   says so, and it starts at its next connection.
5. The standby becomes the database's compute, and the old pod goes.

**What a client sees.** A connection made during the switch waits a few seconds (`status.rollover.gapMs` says how long) and then
works. Sessions that are open when the old compute stops are ended, as in any restart; applications reconnect. No commit that was
acknowledged is lost, and the new compute does not start cold: in a drill, the first read of a 580 MB table on it took about as long
as on the old compute (216 ms against 144 ms), where a compute started from nothing took 4253 ms.

**Under a heavy writer.** The switch waits for a quiet moment without a long transaction, not for a quiet database: a database that
is being written to hard is switched while it writes, and what was being written when the old compute stopped is waited for by the
standby before it is promoted. A standby that falls behind such a writer is not promoted over a gap: the rollover is put off (with
no failure counted) and tried again.

**Unlogged tables** are in no log, so they come up empty after a rollover, as after any restart. A rollover the platform starts by
itself therefore does not run on a database whose unlogged tables hold rows: it waits for the database's next sleep, the restart
hours or a person, and `status.rollover` says why. `peat rollover <db>` on such a database says so and goes ahead only with
`--unlogged`; the status then says how many tables came up empty.

## When it starts

- **You ask for it:** `peat rollover <db>`, or set `spec.requests.rollover` of the Database to a new value. It goes at once, at any
  hour. It clears the failures counted against the database, and the stop below.
- **Its size is in a higher step than its compute runs in**, because you gave it a larger fixed size or a higher range: your resize
  goes at once, at any hour, too. The new compute has the higher step's buffer and connection limit. A size that no machine can
  hold does not count (the compute runs in the highest step a machine can place, and that is the step it is judged against), growth
  by autoscale never starts one (a database that grows by itself keeps its step until it next starts), and a lower size never does.
- **Its compute is older than the platform:** a new compute image, or new settings that a start fixes (the steps, the cache rules).
  Inside `upgrades.restartHours` when you set them, else a day (`computes.rollover.staleAfter`) after the platform first saw it. It
  never switches inside `upgrades.quietHours`: one that is preparing when they begin waits for them to end. A compute made by a
  release before the rollover is rolled the same way. A plain upgrade replaces no running compute at once.

Automatic rollovers (the last two) happen at most once an hour for a database, counted from the end of the last automatic one; a
person's own rollover does not hold your resize's.

## When it waits

A rollover does not start, or waits, when:

- it is a stale compute's and it is inside `upgrades.quietHours` (a person's request and your resize are not held by them);
- another rollover is using the machine its compute is on (one at a time on a machine);
- no machine has room for the standby beside the compute: after the scheduler's refusal has stood for half a minute it is put off
  and tried again after the put-off (15 minutes, `putOff`), without counting a failure. A rollover that is put off or has failed is
  tried again after the put-off, a stale compute included;
- a transaction is open: the switch waits up to `computes.rollover.wait` (2 minutes) for it to end and then puts the rollover off,
  without counting a failure. A long transaction is never cut for growth;
- the standby cannot catch up with the writes (above): put off, no failure counted.

## When it stops

- A database whose automatic rollovers failed `computes.rollover.failuresPerDay` (3) times in a day stops starting them by itself,
  and says so in `status.rollover` (`phase: stopped`). The stop does not age out: a person clears it by asking for a rollover
  (`peat rollover <db>`), which also runs it.
- When the last three databases to try an automatic rollover (a release's or a resize's) have all failed, with none ending well
  since, **every** automatic rollover on the platform stops and the Platform's `status.rollover` says so. Three is the least that is
  a pattern and not one database's own trouble (a release that rolls badly), and stopping costs little: a stale compute takes the
  new settings at its next sleep or in the restart hours, as before. A person clears it by asking for a rollover that ends well
  (`peat rollover <db>` on any database).
- The owner of a database can opt it out of automatic rollovers, for a database that must not be touched this way:
  `spec.rollover.automatic: false`. It is then replaced at its next sleep or in the restart hours as before, and a person's
  request still rolls it.

## When it fails

`status.rollover` says what happened. Before the old compute is asked to stop, nothing is changed that cannot be put back: the
standby is removed, the compute's Deployment is put back as it was, and the old compute keeps serving. A lost or replaced old pod
(a machine lost while the standby was being made) ends the rollover at once the same way, so that the database is never left with
only a replica. Once the old compute was asked to stop, the way back is the cold one described above: the database answers again
within a cold start, with every acknowledged commit in it. What fails after the status says `done` is told and never undone: the
promoted compute serves, and nothing takes it down.

If the control layer itself restarts in the middle, the one that takes over reads the status. Before the ask it puts the rollover
back; after it, a standby that serves has the spec applied and the rollover is finished, and otherwise the cold way is taken. A
control layer that loses its lease stops where it is and touches nothing more: the acting one goes on from the status.

## Read replicas

A replica is not rolled over: it restarts as before. When a database moves to a higher step, its awake replicas are put to sleep once
the new compute serves, so that they wake with the connection limit the primary now has (a replica must allow at least as many
connections as its primary).

## Settings

`computes.rollover` on the Platform: `enabled`, `longTransaction`, `wait`, `putOff`, `failuresPerDay`, `staleAfter`. With
`enabled: false` nothing starts by itself and `peat rollover` still works. `spec.rollover.automatic: false` on a Database opts it out;
see [Settings](settings.md).
