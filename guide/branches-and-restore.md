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
peat reset orders-dev --parent
peat restore orders --in-place --at 2026-12-01T09:30:00Z
```

These replace the state behind an **existing** Database. Its Kubernetes object, name, address, port and login stay the same. Reset
is for a child branch and uses its parent's current head; in-place restore uses only that Database's own history in this version.
Neither operation merges changes.

The control layer creates the replacement timeline first, quiesces the target, then switches its record. A failure before the switch
leaves the old timeline serving; an interrupted switch resumes from a durable operation mark. The displaced timeline is retained
according to the Platform's `databases.deleteHold`. A target with child databases is refused: delete its descendants first.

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
- A reset is refused for a root; an in-place restore is refused for a read replica or a source other than itself.
