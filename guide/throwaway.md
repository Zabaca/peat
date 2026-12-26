# Throwaway databases

A throwaway database is one for tests: one that is made, written hard, and dropped, again and again, and whose data nobody would miss.
**Its data is lost.** There is no restore to an earlier moment, and deleting it removes it for good, at once. Never put anything in one
that you would want back.

```sh
peat make scratch --throwaway
```

or

```yaml
apiVersion: peat.zabaca.com/v1alpha1
kind: Database
metadata:
  name: scratch
spec:
  throwaway: true
```

`peat show` and `peat list` say which databases are throwaway, and `kubectl get databases` has a `Throwaway` column.

## What is different

- **About ten minutes of history** instead of seven days. The space its pages took in the store is given back 10 to 15 minutes
  after a write, also while the database sleeps. Without this, a database that is rewritten all day keeps every version of every page
  for a week. After the storage's pageserver restarts, the cleanup waits ten minutes before it starts again.
- **Its log in the store is trimmed every ten minutes** where the others' is trimmed every hour (`WAL_TRIM_EVERY_S`). A trim acts on
  the position it read the time before, so a segment goes up to about twenty minutes after it was written. The newest segments stay
  until the database is deleted.
- **Deleting it removes it at once,** from the pageserver, the safekeepers and the object store. The platform's `databases.deleteHold`
  does not apply. A copy of the bucket that you make yourself (a backup, the bucket's versioning) keeps what it copied.
- **It is read, written, put to sleep and woken like any database,** and its login is made the same way.

The platform removes a database's data with no hold only when two records agree that it is throwaway: the `Database` object's
`spec.throwaway`, and the platform's own record of the database. If they disagree, or one cannot be read, the data is held as any
other database's is.

## Said once, at the start

`throwaway` is set when the database is made and can never be changed, in either direction. To keep what a throwaway database holds,
copy it into a normal one with `pg_dump`.

The history belongs to the whole family of a database and its branches, so the two kinds are never mixed:

- A branch of a throwaway database is throwaway, and says so: `peat branch scratch scratch-dev --throwaway`.
- A branch of a normal database cannot be throwaway.
- `peat reset` works on a throwaway branch, and what the branch held before is removed at once.

## What it does not have

| Not there | Why, and what to do |
|---|---|
| Read replicas | A running replica stops the cleanup of the whole family. |
| Restore, into a new database or in place | It keeps no history to restore from. |
| A move to a newer Postgres version | Make a new one on the version you want. |
| A warm [rollover](rollover.md) | A rollover starts a replica for a moment. A throwaway database takes a new release or a larger memory step at its next start: after a sleep, or restarted in `upgrades.restartHours`. A drain of its machine cuts its sessions and it starts on another. |
| A history setting of its own | `history` is refused. |

A release from before throwaway databases does not know them. [Delete your throwaway databases before going back to
one](upgrading.md#going-back-with-throwaway-databases).
