# Branches and restore

Both are the same thing underneath: a new database that reads an existing one's stored history from a chosen point. Nothing is copied,
so they are made in seconds whatever the size, and they cost storage only for what is written to them afterwards.

## A branch

```sh
peat branch orders orders-dev
```

`orders-dev` is a full database with `orders`' data as of now. It has a name and address of its own and uses `orders`' login.
Writes to either never reach the other. Use it to try a migration, to give a test run real data, or to give each pull request a
database.

As an object:

```yaml
apiVersion: peat.zabaca.com/v1alpha1
kind: Database
metadata:
  name: orders-dev
spec:
  parent: orders
```

## Back to a moment

```sh
peat restore orders orders-tuesday --at 2026-12-01T09:30:00Z
```

This makes a **new** database, `orders-tuesday`, as `orders` was at that moment. `orders` itself is untouched and keeps running. Look
at the restored copy, take from it what you need, or point your application at it.

- `--at` is a time in UTC, in the past, written like `2026-12-01T09:30:00Z`. It can also be a log position (`16/B374D848`).
- The moment must be after the database was made.

As an object, it is a branch with `at`:

```yaml
spec:
  parent: orders
  at: "2026-12-01T09:30:00Z"
```

## Reset or restore in place

```sh
peat reset orders-dev --parent --yes
peat restore orders --in-place --at 2026-12-01T09:30:00Z --yes
peat restore orders --in-place --at 2026-12-01T09:30:00Z --keep-as orders-before --yes
```

These replace the state behind an **existing** Database. Its Kubernetes object, name, address, port and login stay the same. Reset
is for a child branch and uses its parent's current head; in-place restore uses that Database's own history, or a copy one of its own
restores kept (below). Neither operation merges changes.

Both discard data from your view, so `peat` asks for `--yes`, as `peat delete` does; without it the command changes nothing and
says what would be kept. After a reset, what the child held is kept in storage for the Platform's `databases.deleteHold` (7 days
unless the Platform sets another), then removed. After a restore in place, what was written after the restore point stays in storage
but no `peat` command reaches it again, unless the restore was asked to keep it as a database of its own: `--keep-as <name>`
(below). Or restore into a new database instead (`peat restore <from> <db> --at`), which leaves the original as it is. A request
written into `spec.requests` by hand is not asked twice: the request is the yes.

### Keeping what a restore replaces, and going back

```sh
peat restore orders --in-place --at 2026-12-01T09:30:00Z --keep-as orders-before --yes
```

`orders` is put back to that moment, as above, and what it held until then is kept as a new database, `orders-before`: exactly the
state `orders` was in when its compute was stopped for the switch, with an address, port and login of its own (the login is
`orders`'). It has no compute until a client connects to it, as any database sleeps, so it costs storage only. Look at it, take
from it what you need, or branch it (`peat branch orders-before <db>`). The name has to be free: a name that is taken, or cannot be
a database's name, refuses the restore before anything changes.

The way back is a restore of the same database from that copy:

```sh
peat restore orders --in-place --from orders-before --yes
```

`orders` is put on a new timeline made from `orders-before` as it stands, and keeps its name, address, port and login. Add
`--at 2026-12-01T09:30:00Z` to go to a moment of the copy's history instead. What `orders` held until then is held for the
Platform's `databases.deleteHold`, as after a reset, unless the way back is asked to keep it too (`--keep-as orders-after`), which
makes the way back undoable in turn. The copy itself is untouched by a way back.

- The platform never deletes a kept copy: it stays until you delete it (`peat delete orders-before --yes`, and its data is then
  held for `databases.deleteHold` as any deleted database's). Until it is deleted, deleting `orders` waits for it, as for any
  database made from `orders`.
- A kept copy does not stop `orders` from being restored or reset again, as a branch made from it does.
- The copy of a restore of a child database (a branch) is made the same way, and uses the root's login too.
- If the name is taken after the request was read (a Database of that name made meanwhile) the restore still ends: no copy is made,
  the timeline it left is held as after a reset, and `status.repoint` and the command say so. Nothing of the other database is
  touched, and `orders` is never left shut for it.
- The way back from a copy is made from the copy's head, so a moment before it, on the history `orders` had before the way back,
  is reached through the copy (`peat restore orders-before <db> --at ...`), not through `orders`.

With a kept copy, `status.repoint.preservedAs` names it.

The control layer creates the replacement timeline first, and the database serves on while it does. Only then is the database shut
(its phase reads `Resetting` or `Restoring`), its compute stopped and its record switched; a database that was awake is started
again, and one that slept wakes at its next connection. Open sessions end at the switch. A failure before the switch leaves the old
timeline serving, with the door open, and is tried again; an interrupted switch resumes from a durable operation mark. A target with
child databases is refused: delete its descendants first.

What becomes of the timeline it left:

- After a reset it is kept for the Platform's `databases.deleteHold`, then removed.
- After a restore it stays as the database's history: the restored timeline is made from it. Moments before the restore point stay
  reachable, in place or with `peat restore <from> <db> --at`. What was written after the restore point is replaced: a time or log
  position after the point no longer leads to it, unless the restore kept it as a database of its own (`--keep-as`, above), which
  then names it. A timeline that a second restore leaves beside the history is kept for the hold, then removed (or kept as a
  database, the same way).

Asking again while an operation is under way never leaves the database shut. One that has not switched the database yet is given
up (its request is answered as refused, saying so, and its unused timeline is removed) and the new one starts; one that has ends
first, then the new one runs. A request never goes on with an earlier request's replacement: that one was made when the earlier
request was, and would drop what was written since.

A reset takes the parent's Postgres version with its data: after the parent has moved to a newer version, a reset child is on that
version too. A child whose own `pgVersion` names another version is refused until it is changed or removed.

When the storage controller cannot make the replacement timeline for a reason of its own (for example, a shard split of the tenant under
way), the control layer asks again with a growing wait, 2 seconds doubling to 60, and `status.repoint.message` says which try it is of
8 and when the next ask is. After the eighth the operation ends as refused with that reason, its replacement removed and the database
serving on its old timeline; ask again once the storage is settled.

If two control layers meet in the middle of a switch (the acting one changed), the record is written only on the version the old one
read: a write it makes after the new one gave the operation up is refused, so the database's record never names a timeline that was
removed.

A warm rollover of the database's compute ([rollover.md](rollover.md)) ends first: the switch waits for it, and no rollover
starts on a database that is being reset or restored.

As requests on an existing Database, set a new value to ask again:

```yaml
spec:
  requests:
    reset: 2026-12-11T12:00:00Z
    # or:
    restore:
      id: 2026-12-11T12:00:00Z
      source: orders
      at: "2026-12-01T09:30:00Z"
      preserveAs: orders-before   # optional: keep what is replaced as this database
```

The way back from a kept copy is the same request with the copy as its source (no `at`: the copy as it stands):

```yaml
spec:
  requests:
    restore:
      id: 2026-12-11T13:00:00Z
      source: orders-before
```

`status.answered.reset` or `status.answered.restore` acknowledges the operation id; `status.repoint` describes its state.

## Deleting

```sh
peat delete orders-dev --yes
```

A database that others were made from waits for those to be deleted first. A deleted database's compute goes at once; its data is
removed after the Platform's `databases.deleteHold`, and `never` keeps it.

## Rules

- A branch or restore lives in the same namespace as its parent.
- `parent` and `at` cannot be changed once the database is made.
- A branch of a read replica is refused; branch its primary.
- A reset is refused for a root; an in-place restore is refused for a read replica or a source other than itself or a copy one of its own restores kept.
- A restore in place asked to keep what it replaces (`preserveAs`) is refused, before anything changes, for a name that is the database's own, cannot be a database's name, or is taken by any database or record of the platform.
- An in-place restore to a moment before the database moved to a newer Postgres version is refused: that history is its old copy's, which can be restored into a new database.
- A branch or a replica of a database that is being reset or restored is made once that has ended.
- A [throwaway database](throwaway.md) keeps no history to restore from: of one, only a branch that is throwaway too is made, and reset works, with what it replaces removed at once.
