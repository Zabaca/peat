# Replacing a compute without a cold start

A database's compute is replaced when it has a new image or new settings, or when its owner's size moves it into a higher
[step](resizing.md#memory-steps). Without more, that is a restart: the old compute stops, a new one starts from nothing, and the
database answers again once it has started and read what it needs from storage. The **warm rollover** replaces an awake compute with
one that is already running, so that the wait is a few seconds and the new compute has the old one's cache.

```sh
peat rollover orders
```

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
3. When no transaction has been open for a moment, new connections are held (as for a database that is starting), the old compute is
   stopped, and the standby is promoted at the position the old one reached. The old compute stops before the new one writes, and the
   safekeepers refuse the old one for good: no moment has two writers.
4. The standby becomes the database's compute, and the old pod goes.

**What a client sees.** A connection made during the switch waits a few seconds (`status.rollover.gapMs` says how long) and then
works. Sessions that are open when the old compute stops are ended, as in any restart; applications reconnect. No commit that was
acknowledged is lost, and the new compute does not start cold: in a drill, the first read of a 200 MB table on it took as long as on
the old compute, where a compute started from nothing reads it from storage.

**Unlogged tables** are in no log, so they come up empty after a rollover, as after any restart; the status says how many.

## When it starts

- **You ask for it:** `peat rollover <db>`, or set `spec.requests.rollover` of the Database to a new value. It clears the failures
  counted against the database.
- **Its size is in a higher step than its compute runs in**, because you gave it a larger fixed size or a higher range. The new
  compute has the higher step's buffer and connection limit. Growth by autoscale never starts one (a database that grows by itself
  keeps its step until it next starts), and a lower size never does either.
- **Its compute is older than the platform:** a new compute image, or new settings that a start fixes (the steps, the cache rules).
  Inside `upgrades.restartHours` when you set them, else a day (`computes.rollover.staleAfter`) after the platform first saw it.
  A compute made by a release before the rollover is rolled the same way. A plain upgrade replaces no running compute at once.

## When it waits

A rollover does not start, or waits, when:

- it is inside `upgrades.quietHours` (a person's request waits for the end of them too);
- another rollover is using the machine its compute is on (one at a time on a machine);
- a transaction is open: the switch waits up to `computes.rollover.wait` (2 minutes) for it to end and then puts the rollover off
  (15 minutes, `putOff`), without counting a failure. A long transaction is never cut for growth.
- it has failed `computes.rollover.failuresPerDay` (3) times in a day: it stops starting by itself and says so in
  `status.rollover`; `peat rollover` asks again.

## When it fails

`status.rollover` says what happened. Before the old compute is stopped, nothing is changed that cannot be put back: the standby is
removed, the compute's Deployment is put back as it was, and the old compute keeps serving. If the old compute was already stopped
(the promotion could not finish, or the control layer ended there), the standby is removed and the compute is made again from the
stored spec, as a plain replacement does; the database is answering again within a cold start, with every acknowledged commit in it.
If the control layer itself restarts in the middle, the one that takes over reads the status and does one or the other.

## Read replicas

A replica is not rolled over: it restarts as before. When a database moves to a higher step, its awake replicas are put to sleep once
the new compute serves, so that they wake with the connection limit the primary now has (a replica must allow at least as many
connections as its primary).

## Settings

`computes.rollover` on the Platform: `enabled`, `longTransaction`, `wait`, `putOff`, `failuresPerDay`, `staleAfter`. With
`enabled: false` nothing starts by itself and `peat rollover` still works; see [Settings](settings.md).
