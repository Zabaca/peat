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
- A list is kept in one small Secret of the database's in the compute namespace and goes with the database when it is deleted.
- The warm rollover carries the old compute's cache to the new one as before; this is for the sleep.
- `computes.cacheState` on the Platform turns it off (`enabled: false`) or changes the interval and the time limit; a change reaches a database at its next start.

The reads a prewarm makes come from the storage like any other, so a database woken with a large list asks its pageserver for a burst of pages in its first seconds.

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
