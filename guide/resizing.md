# Resizing a database

A database's size is the memory its compute may use. Every database starts at the platform's size (`computes.memory`, 1 GiB by
default). You can give one database a size of its own, and change it while the database is running.

```sh
peat resize orders --memory 4Gi
```

- **A running database is resized where it runs.** There is no restart: sessions stay connected and queries go on. It takes a few
  seconds.
- **A sleeping database** takes its new size the next time it wakes.

As an object:

```yaml
apiVersion: peat.zabaca.com/v1alpha1
kind: Database
metadata:
  name: orders
spec:
  memory:
    limit: 4Gi       # what it may use
    request: 1Gi     # what it is guaranteed; the platform's when left out
```

`--request` sets the guaranteed part from the command line. Kubernetes places a database on a machine by its request, and stops one
that goes over its limit.

## What more memory gives

- **A larger local cache, and more of it in memory.** A compute keeps the pages it has read in a cache file on its machine's disk. The
  cache is as large as the compute's memory, so a database given 4 GiB caches up to 4 GiB of what it reads, and the more memory it
  has, the more of that file is served from memory instead of disk. The cache follows the memory as it changes, in a resize or by
  autoscale, with no restart; its pages stay, apart from those a smaller cache gives up. How large it may become is fixed when the
  compute starts: the most of its database's range, or, for a fixed size, the top of its step (so a resize inside the step is followed), within
  `computes.cacheMax` on the Platform if you set one (`computes.cacheMax: 0` turns the cache off, as `computes.cache: 0` does). A compute that started before the cache followed memory keeps its cache as it was until its next start.
- **More room for sorts, joins and sessions** before a query spills to temporary files.

It raises the number of connections a database takes only at its next start: that is set when the database starts, from its memory
step (below).

## What a compute needs from its machine's disk

A database's data is in the storage, not on its compute's machine, so a compute's disk need does not grow with the size of the
database; it follows the compute's memory and what its queries spill. A compute has two volumes of its own and asks its machine for
a share of them:

| | Limit | What is in it |
|---|---|---|
| Cache volume | twice the cache's largest size (its database's most memory, or less with `computes.cacheMax`) | the cache's file, which Postgres keeps within the cache's size; the limit is a tripwire |
| Data volume | `computes.scratch` (2Gi) for temporary files, plus 2Gi for the write-ahead log | sorts, index builds and spilled hashes; the log until a checkpoint |
| Asked for (`ephemeral-storage`) | the cache at the size the compute starts with, plus 1Gi | what the scheduler counts, so a machine is not given more computes than its disk holds; there is no limit on the pod's disk |

A 1 GiB compute asks its machine for 2 GiB and may use up to 2 GiB for its cache and 4 GiB in its data volume at once; one that may
use 8 GiB and starts at 1 GiB asks for 2 GiB and may use 16 GiB and 4 GiB. The kubelet ends a compute (cuts its connections, loses
its cache) when a volume passes its limit: the event on the pod says which. With the limits before `release-2026-12-17` (a cache volume
a tenth over the cache, 1127 MiB for 1 GiB, and a data volume of 2 GiB) a 1 GiB compute was ended that way by a 2.8 GB and a 3.8 GB
load, twice for its cache volume and once for its data volume. What fills the data volume is the log as well as temporary files: a
primary key on 25 million rows (a table of 3 GB) left 0.5 GB of temporary files when measured, so a table's temporary files are a
sixth of its size or so, and `computes.scratch` is the setting to raise for tables much larger. A compute made by an older release
keeps its old volumes until it starts again; computes are rolled onto the new ones as any compute made from other settings is.

To read what a compute really uses, ask the machine's kubelet for its pod's volumes (`kubectl get --raw
"/api/v1/nodes/<machine>/proxy/stats/summary"`, the pod's `volume` entries: `usedBytes` of `cache` and `pgdata`) during a load.
The cache volume's used bytes can be above the cache's size (the kubelet counts the blocks the file system gave the file); the
tripwire is set for that, and the reading is what says whether twice is enough.

## Shared memory for parallel work (`/dev/shm`)

Postgres keeps what the workers of a parallel query or a parallel index build share (the graph of an HNSW build in pgvector, a
parallel hash join) in shared memory that lives under `/dev/shm`. A container's own `/dev/shm` is 64 MiB whatever its memory, so a
parallel build with `maintenance_work_mem` above that failed with `could not resize shared memory segment ... No space left on
device`. A compute therefore mounts a memory-backed volume there, half the size of its memory limit, but no more than the limit leaves
after the compute's buffer (`shared_buffers`) and 128 MiB for its sessions and the machine's page cache: 512 MiB for a 1 GiB database,
2 GiB for a 4 GiB one, 256 MiB for one of 512 MiB. It is never under 64 MiB, the container's own, whatever the memory: a 256 MiB
database, whose buffer is half its memory, gets 64 MiB, as it always had.

- **It is memory, not disk.** The pages of the volume are charged to the compute's memory limit, like the buffer and the sessions. The
  size leaves the rest for those, and makes a build that asks for too much fail with the error above, for that one statement, instead
  of the kubelet ending the whole compute for memory. (Half of a 256 MiB database's memory would be 128 MiB, which with its 128 MB buffer
  leaves nothing, so a small database keeps the 64 MiB it always had, and a larger parallel build there fails with the error above:
  lower `maintenance_work_mem` or set a larger `shm` if you choose to risk the memory.) Nothing is asked of the machine in advance: the compute's memory request does not
  change, and the volume holds only what is written to it.
- **It is fixed when the compute starts, from the limit it starts with.** Kubernetes sets the size of a memory-backed volume when the
  pod starts and does not change it when the running pod is resized (read on Kubernetes 1.34). So a new step, a wake from sleep and a
  [warm rollover](rollover.md) give the volume their own limit's half, but a [resize](#what-more-memory-gives) or an autoscale growth
  of a running compute does not grow it: it keeps the size of its start until the next one. A database that
  grows by autoscale and runs a parallel build that needs more than its start gave can ask for a rollover
  (`requests.rollover`, or `peat rollover <name>`) or set a larger `shm`. The other way holds too: **a shrink does not shrink the
  volume.** A compute that autoscale or a resize makes smaller keeps the volume of its start, which can then be more than the limit
  leaves room for, until its next start (a wake from sleep or a warm rollover) sizes it again from the limit it starts with.
  A database that is shrunk below a few hundred MiB while a large parallel build runs can be killed for memory; keep
  `maintenance_work_mem` and `max_parallel_maintenance_workers` for that database in proportion to its smallest size.
- **Keep `maintenance_work_mem` under it.** A parallel build asks for about `maintenance_work_mem` of this volume. In a 1 GiB database
  the default 64MB is far inside it, and 256MB is too; a build that must not run in parallel can set
  `max_parallel_maintenance_workers = 0` for the session.

To choose another size, set `shm` on the Platform's `computes` (for every database) or on a Database (its own, which wins):

```yaml
spec:
  computes:
    shm: 25%        # a quarter of each compute's limit (a percentage follows the limit it starts with)
---
spec:
  shm: 1Gi          # this database only: a quantity, cut to its limit
```

A percentage is of the memory limit, 1% to 100%; a quantity is that size, and either is cut to the limit but not to the room the
buffer leaves (a value you set is used as it is). A change to the Platform's
`shm` makes the computes stale, so they are rolled as for any changed setting; a change to a Database's reaches it at its next start.

## Memory steps

Some of what Postgres is told at start depends on how much memory the database may have: its buffer (`shared_buffers`) and its number
of connections (`max_connections`), and Postgres reads both only at start. So Peat sorts a database's memory into **steps**, each twice
as wide as the one before, and starts a database with the settings of its step:

| Memory | Step | Buffer | Connections | Asks its machine for at least |
|---|---|---|---|---|
| up to 1 GiB | 1 | 128MB | 100 | what it asked for |
| 1 to 2 GiB | 2 | 256MB | up to 200 | 512 MiB |
| 2 to 4 GiB | 3 | 512MB | up to 400 | 1 GiB |
| 4 to 8 GiB | 4 | 1 GiB | up to 800 | 2 GiB |
| 8 to 16 GiB | 5 | 2 GiB | up to 1,600 | 4 GiB |
| 16 to 32 GiB | 6 | 4 GiB | up to 3,200 | 8 GiB |
| 32 to 64 GiB | 7 | 8 GiB | up to 4,000 | 16 GiB |

The buffer is a quarter of the bottom of the step, and never below 128MB; connections are 100 for each GiB of the step's top, cut to
the database's most when that is lower (a database that may use at most 2 GiB gets 200, not 400), between 100 and 4,000; and a
database in step 2 or above asks its machine for at least twice its buffer. A database
up to 1 GiB gets exactly the settings every database had before steps. All the numbers can be changed in the Platform's
`computes.steps` (`width`, `bufferShare`, `connectionsPerGiB`, `maxConnections`, `requestBuffers`); see [Settings](settings.md).

**Why 2.** A buffer at a quarter of the memory measurably speeds reads, and one at a sixteenth barely does. With steps twice as wide the
buffer is at worst an eighth of the memory (just above a step's bottom, where the buffer is a quarter of the bottom); with steps four times
as wide it fell to a sixteenth. The price is twice as many changes of step as a database grows, each one a [warm rollover](rollover.md)
when it is awake. `computes.steps.width: 4` gives the wider table back (1 to 4, 4 to 16, 16 to 64 GiB).
A database that grows steadily from under 1 GiB to 64 GiB steps up six times in its life (at 1, 2, 4, 8, 16 and 32 GiB), once for each doubling of what it needs: one that grows by a tenth a month rolls about every seven months, one that doubles every day rolls daily (and no more than three times a day), and one that jumps over several steps at once, a bulk load, rolls once, into the step that holds it.

**A change of the width moves no running compute at once.** A compute is judged against the step it started in (its pod records the step's
bottom and top), never against the table of now, so the change starts no rollover by itself and the owner's own resize is judged the same
way. The width is one of the settings a compute is made from, though, so a compute made under the other width is stale like any made from
settings the platform has since changed: it is rolled [warm](rollover.md) as soon as the platform sees it stale (inside the restart hours when you set them,
or `computes.rollover.staleAfter` after it was first seen when you set a wait; never in the quiet hours when you set them), and the new compute takes the step of the new width that holds its memory. A
database that started under the 4 times wider steps and sits in 1 to 4 GiB is therefore replaced once, warm, and
meanwhile runs in the step it started in. A compute with no step recorded at all (made by a release older than the memory steps) is not
rolled for a step either: it is stale, and is replaced the same way.

- **Fixed size:** the step of that size. `peat resize orders --memory 6Gi` puts the database in step 4 (4 to 8 GiB) at its next start, or at once by a [warm rollover](rollover.md) when it is awake.
- **A range** (`--min` and `--max`): the step is the one holding what the database held, inside the range; the connection limit is the
  step's, cut to the most the database may have (at a start; a [warm rollover](rollover.md) keeps the higher limit of the compute it replaces). A database whose range is inside one step always starts in that step.
- **What it held:** every start looks at the most memory the database needed for 15 minutes in a row in its last awake period (what its
  sessions held, or the data it read, whichever was more) and takes the step holding that, never below its least or past its most. A
  database that has not been awake for 15 minutes, or never held more than the step below, starts in the step of its least.
- **While it runs, it keeps its step's bottom.** A database whose compute started in step 4 is not taken below 4 GiB for as long as that
  compute runs, so the buffer it was given is not left larger than its memory. A [warm rollover](rollover.md) makes a new compute, and
  that one has the bottom of the step it was made in, which may be a lower step (see below). That holds for an autoscaled one even if you lower its most below the
  bottom (it sits at the bottom), and for a fixed one given a smaller `--memory`: the lowering is applied at the next start, and
  `status.resize` says so. A database that never idles has no next start of its own: `peat stop orders` puts it to sleep now, and the
  next connection wakes it with the new size.
- **A wake is not refused for the step.** A step whose request no machine could ever give is not started in. A step the machines
  have no memory for now is not kept either: a start whose pod the scheduler cannot place for want of memory is started again one
  step down, and again, down to the first. That happens within the wake when its time lasts, and after 30 seconds unplaced otherwise;
  `status.step.cap` names the highest step the next start may take, and `status.step.because` says why it took the step it did. The
  step it comes up in is then kept until its next start (a database that never idles: `peat stop` and a connection start it again),
  and what it held before is not remembered: its next start takes the step of what it holds from then on. A start that fails for another
  reason (a taint, an affinity rule, too little CPU, an image being pulled, a pageserver out of reach) is not stepped down: a smaller
  step would not mend it. A wake is still refused when even the first step has no room: that is a full cluster, not a step.
- **With a cluster autoscaler,** a start that finds no memory is stepped down within seconds, before a new machine can arrive. Keep
  room on the machines for the steps of your databases (a machine kept running beyond the pods now on it) to avoid it; there is no
  setting for the wait yet.
- **A replica** takes at least its primary's connection limit.

A database takes its step **at a start of its compute**, not while that compute runs: a running compute keeps the settings it started
with. A start is a wake from sleep or a [warm rollover](rollover.md), which replaces a running compute with a new one while the database
stays awake. The exceptions that move an awake database up are its owner's size: when you give an awake database a size or a range whose least is in a higher step than its compute started
in, the platform replaces its compute by a [warm rollover](rollover.md), so that it has the higher step's buffer and connection limit
within seconds, with no cold start. A database with a range whose memory need has passed the top of its step for 15 minutes in a row takes the
step it needs by a warm rollover too, outside the quiet hours when you set them and at most once an hour and three times a day ([when it starts](rollover.md#when-it-starts));
`peat show` and `status.step.next` say that it is coming, or what holds it. The size loop never steps a running compute down. A warm rollover for another reason (a release, a person's request, a drain) can
take an awake database into a smaller step, when what it held for 15 minutes fits one: the new compute has the smaller step's buffer and
memory floor, but keeps the memory the old compute holds at that moment (autoscale lowers it later, down to the new floor) and never gets a
lower connection limit than the old compute had, because the apps that are connected would be refused on reconnect. The connection limit
comes down only at a wake from sleep, which includes the wake after an owner lowers the database's most: a rollover keeps the old limit. The
Database's `status.step` says the step it started in and why: its bottom and top, the buffer and connection limit, the cache's largest
size, and `held`, the most it needed for 15 minutes in a row (the data it read counts for no more than the memory it had). `held` is kept
through the next start and cleared once that compute is Ready (as is `cap`); a warm rollover carries it to the compute that takes over, because a rollover goes on with the same awake period, so a database that stepped up and goes to sleep soon after wakes in the step it grew into. The step is Peat's choice and is never written into the Database's spec.

## When a size cannot be given

`peat resize` waits for the answer and says it in words. `peat show` and the Database's `status.resize` say the same later.

| It says | What it means |
|---|---|
| resized without a restart | Done. `status.memory` shows what the compute has. |
| its new size waits for room on its machine | The machine is full now. Kubernetes applies the size when room frees up. A larger `--request` holds that room on its machine while it waits, so other databases may not be placed there: set it back if it should not wait. |
| its new size could not be applied | A limit lowered below what the database holds right now. It keeps its size; try again when it is quieter, or ask for more. |
| its new size was refused, or does not fit its machine | The machine can never hold that request. The database keeps its size. Ask for less, or see below. |
| this cluster cannot resize a running pod | Kubernetes older than 1.33. The size is taken at the database's next start: `peat stop`, then connect. |

A resize never moves a database to another machine. A database that needs more than its machine has free takes the new size at its
next start, when it is placed again: `peat stop orders`, then connect.

## Shrinking

Lowering a database's own size works the same way on Kubernetes 1.35 or newer. The cache itself becomes smaller with the memory, once
the lower limit is applied. The kubelet applies a lower limit only when the memory the compute holds, the cache's pages in memory
included, is under it: under a steady read load that fills the cache, a shrink (an autoscale step down included) waits, and is asked
again each minute, until the load eases. Do not set a limit below what its sessions and queries actually need: a
database that goes over its limit is restarted, and its sessions end.

- **Kubernetes 1.33 and 1.34** may refuse to lower a running pod's memory limit. The answer then says it was refused, and the size is
  taken at the database's next start.
- **The platform's size made smaller** (`computes.memory` on the Platform) does not shrink running databases. Each takes it at its
  next start. A larger platform size does reach running databases at once.

## Which databases take a size

A size set on a database is that database's alone. Its branches, its read replicas and the copy a version move works on each have the
platform's size unless you set their own.

## A size that follows use

Give a database a least and a most, and Peat sets its size between them by itself:

```sh
peat resize orders --min 512Mi --max 8Gi
```

```yaml
spec:
  autoscale:
    min: 512Mi
    max: 8Gi
```

- **It starts at the least of its memory step** each time it wakes (the least, unless it held more for 15 minutes before it slept:
  see Memory steps above), whatever it grew to before it slept, and climbs again in steps of a second or two.
- **It grows at once.** A small watcher beside Postgres reads the database's own memory four times a second. When what its sessions
  and queries hold passes three quarters of its limit, it asks for room and gets enough that it sits at half: in our test a database
  went from 512 MiB to 3.7 GiB in four steps while fourteen sessions piled up 2.3 GB between them, and none was cut.
- **It shrinks slowly.** After five quiet minutes below 40% of its limit it comes down to twice what it holds, never below the least.
  Kubernetes refuses to lower a limit below what a database holds, so a shrink cannot squeeze a busy one.
- **It does not grow into a full machine.** The Database's `status.scaled` says the last change and why, or that its machine had no
  room.
- **`peat resize orders --memory 4Gi`** sets a fixed size again.

What it follows is the memory that sessions and queries hold, and the data the database has read: the size of the set of pages its
cache has read in the last 15 minutes, which the compute reports, counted once a minute. Of the two, the larger counts, so a database
that reads a lot but holds little in its sessions grows until its limit holds what it reads, and a shrink never goes below it. A
growth by what it reads is steadier than one by sessions: it follows the data a load touches, not a single query. A compute that does
not report this (the cache is off, or the compute is older) is followed by its sessions alone.

**What it cannot outrun:** one query that takes gigabytes within a second or two. A resize takes a second or two to land, and a
database that passes its limit first is restarted. Set a least large enough for your heaviest single query, or cap what one query may
use (`work_mem`).

A database given a least and a most while it is running takes the watcher at its next start; until then its size is still adjusted,
from a reading that is some seconds old.

It needs Kubernetes 1.33 or newer. On an older cluster the database runs at its least. A size that follows use is in `release-2026-11-29.2` and later.
