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
