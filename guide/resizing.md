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

- **More of the local cache in memory.** A compute keeps the pages it has read in a cache file on its machine's disk. The more memory
  it has, the more of that file is served from memory instead of disk.
- **More room for sorts, joins and sessions** before a query spills to temporary files.

It does not raise the number of connections a database takes. That is set when the database starts.

## When a size cannot be given

`peat resize` waits for the answer and says it in words. `peat show` and the Database's `status.resize` say the same later.

| It says | What it means |
|---|---|
| resized without a restart | Done. `status.memory` shows what the compute has. |
| its new size waits for room on its machine | The machine is full now. Kubernetes applies the size when room frees up. |
| its new size was refused, or does not fit its machine | The machine can never hold that request. The database keeps its size. Ask for less, or see below. |
| this cluster cannot resize a running pod | Kubernetes older than 1.33. The size is taken at the database's next start: `peat stop`, then connect. |

A resize never moves a database to another machine. A database that needs more than its machine has free takes the new size at its
next start, when it is placed again: `peat stop orders`, then connect.

## Shrinking

Lowering the size works the same way. The cache's pages in memory are given back as the limit falls, so a database is not stopped for
holding cached data. Do not set a limit below what its sessions and queries actually need.

## What is not here yet

Peat does not resize a database by itself as load changes. The size is what you set.
