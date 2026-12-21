# Sleep and wake

A database nobody is using is put to sleep: its compute, the Postgres process, is removed. Its data stays in the storage. The next
connection wakes it.

## What a client sees

- **Awake:** an ordinary Postgres connection.
- **Asleep:** the connection is held at the front door while a compute starts, usually a few seconds (one to six in our tests), and then goes through. Nothing
  special is needed in the client except patience: allow a connect timeout of a minute.
- **Sessions do not survive a sleep.** A database only sleeps when it has no session, so nothing is cut off, but session state and
  temporary tables from before are gone, as after any reconnect.

## The cache after a wake

A compute keeps the pages it has read from the storage in a local cache, a file on its own volume. That file goes with the compute, so a database woken from sleep used to
start with an empty cache and read everything again, each first read waiting for the storage. Now the compute saves the list of pages its cache holds (not the pages: a few
tens of bytes for each MiB of cache, the hottest 16 GiB at most) to the control layer as it is put to sleep and every five minutes while it is awake, and the next compute of the
database reads those pages back from the storage in the background once it is running. Nothing waits for it: the database is ready and serves as soon as it did, and the pages
arrive while it does. A prewarm that is still reading after two minutes is stopped (the pages it has read stay).

- Only a database with a cache has one; a first wake, or a wake after a reset or a restore in place (the list belongs to the timeline it was taken on), has no list and starts cold.
- A list is kept as one object in the platform's object store (the safekeepers' bucket, `cache-state/<database>` in the safekeepers' folder), not in the cluster: the cluster's own database holds nothing per database for it, however many databases there are. It goes with the database when it is deleted. A list the same as the one kept is not written again, so a database that holds still does not write to the store at every save (each save costs the store one read). A store that does not answer leaves the list kept as it was, and tells the compute so (it is not told "nothing saved").
- The control layer's key for the safekeepers' bucket (`objectStore.walTrim`, or the safekeepers' own) must be able to read, write and delete there, and, on AWS S3, to list the bucket (`s3:ListBucket`): without it S3 answers 403, not "not found", for an object that is not there, so a database's first save cannot tell "nothing kept" from "refused" and no list is ever saved. A key that cannot read `cache-state/` leaves a database whose list is still a Secret (below) served from the Secret, and any other database starting cold.
- Platforms that ran the release before this one kept each list as a Secret `lfc-<database>` in the compute namespace. The acting control layer moves them (at most 20 a pass, every 30 seconds): it writes the list to the store only if the store has no object for the database (a conditional write, `If-None-Match: *`, so a list a compute saved meanwhile is never written over), reads it back, and deletes the Secret only when what it read back is exactly what the Secret held. A Secret that cannot be moved stays and is tried again later: because the store does not answer or does not keep the write, because the store already holds a list for the database that is not the Secret's (it is not written over, and the Secret goes with the database's next changed save), or because its database is gone. Until a Secret is moved, the database is still given its list from it, also when the store cannot be read. With `computes.cacheState.enabled: false` the Secrets are not moved: they stay as they are. The control layer's log says `cache list(s) moved from Secrets to the store`, and `peat_control_lfc_state_moved_total`, `_kept_total`, `_store_errors_total` and `_kube_errors_total` count what happened. A store that does not hold the conditional write (one that ignores `If-None-Match`) writes without the condition, as before it.
- The warm rollover carries the old compute's cache to the new one as before, all of it; this is for the sleep.
- A prewarm that was cancelled at its time limit, or that failed (the control layer could not be reached as the compute woke), leaves the compute's timer saves off for that awake period (compute_ctl saves on its timer only after a prewarm that finished or found nothing). The save as the database is put to sleep still runs, unless the prewarm is still reading at that moment; it keeps the pages the cache holds then. Only a compute that ends without a normal stop (its machine lost, killed) keeps the list from before.
- The save at sleep is bounded as a whole to 5 seconds from the start of the stop, so a slow cluster API or compute never holds a sleep.
- `computes.cacheState` on the Platform turns it off (`enabled: false`) or changes the interval and the time limit; a change reaches a database at its next start.

The reads a prewarm makes come from the storage like any other, so a database woken with a large list asks its pageserver for a burst of pages in its first seconds.

## Measuring the cache after a wake

To check that it helps on a real install, use a database with a cache and a table of 500 MB or more, read by a fixed set of queries, and measure the same way each time. The time that counts is the first-query latency from the moment the database is Ready (the compute's pod Ready), taken at fixed delays after it, not from the connection:

1. Warm baseline: run the set twice while awake; the second run's total and its first query are the warm numbers.
2. Cold baseline: `computes.cacheState.enabled: false` (or the release before it), `peat stop`, wake, and at 0, 10 and 30 seconds after Ready run the set once and record each first-query latency and total; use a fresh stop and wake for each delay. Five wakes for each delay, medians.
3. With it on: run the set awake for over a minute, `peat stop` (the control layer's log says `the cache's list: saved`, and the object `cache-state/<database>` is in the store), then the same wakes, delays and counts as the cold baseline.
4. One more wake with it on, where the set is run only after the compute's `/lfc/prewarm` reports `completed` (`total`, `prewarmed`, `skipped` and `prewarm_time_ms` are in it): the best case this can give.
5. Also record the time to Ready (it must not change from the cold baseline) and the pageserver's page-read rate in the 30 seconds after a wake (a prewarm is a burst of reads).

The change helps when the latencies at 0 and 10 seconds move toward the warm numbers. If they stay slow with `prewarmed` equal to `total`, the cost is in `shared_buffers` (this warms the local file cache only) or in the compute's own start.

## Setting the idle time

For every database, on the Platform (30 minutes by default):

```yaml
spec:
  computes:
    idleAfter: 30m
```

For one database, on the Database, in whole minutes:

```yaml
spec:
  idleAfter: 5m
```

A change applies to a database that is awake, too.

## By hand

```sh
peat stop orders      # asleep now; the next connection wakes it
peat close orders     # refuses every connection and stays asleep
peat open orders      # takes connections again
peat show orders      # says whether it is awake
```

Use `close` when a database must not be touched, during an investigation for instance. A closed database does not wake.

## Keeping one awake

There is no "never sleep" switch. A client that holds a session open keeps its database awake; a connection pool with one idle
connection is enough. Set a long `idleAfter` for a database that should ride out quiet periods.
