import { describe, expect, test } from 'bun:test'
import { COPYING, DEFAULT_SHARED_BUFFERS, DRILL, DRILL_SHARED_BUFFERS, FINALIZER, PRESERVED, databaseAction, deleteAfter, purgeDue, repointPending, requestId, sharedBuffersOf, type DbObject } from '../src/databases'

// What the control layer does about one Database object: made as its spec says, closed, opened, stopped, deleted (a root after its branches).

let n = 0
const db = (name: string, more: Partial<DbObject> & { ns?: string; made?: boolean; pg?: number } = {}): DbObject => ({
  metadata: { name, namespace: more.ns ?? 'shop', creationTimestamp: new Date(1_800_000_000_000 + n++ * 1000).toISOString(), finalizers: [FINALIZER], ...more.metadata },
  spec: more.spec ?? {},
  ...(more.made ? { status: { tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), pgVersion: more.pg ?? 19, phase: 'Ready', ...more.status } } : more.status ? { status: more.status } : {}),
})
const act = (o: DbObject, all: DbObject[] = [o], open: string | null = null) => databaseAction(o, all, { replacementOpen: open })

describe('made as its spec says', () => {
  test('first the finalizer, so a delete waits for the storage to be taken apart', () => {
    expect(act(db('orders', { metadata: { name: 'orders', namespace: 'shop', finalizers: [] } }))).toEqual({ do: 'finalize' })
  })
  test('a new database, at the version asked or the platform\'s default', () => {
    expect(act(db('orders'))).toEqual({ do: 'make', kind: 'root' })
    expect(act(db('orders', { spec: { pgVersion: 18 } }))).toEqual({ do: 'make', kind: 'root', pg: 18 })
  })
  test('a branch, a restore to a moment and a replica, once the parent is made; the parent must be in the same namespace', () => {
    const parent = db('orders', { made: true })
    expect(act(db('orders-dev', { spec: { parent: 'orders' } }), [parent, db('orders-dev', { spec: { parent: 'orders' } })])).toMatchObject({ do: 'make', kind: 'branch', from: 'orders' })
    const restore = db('orders-tue', { spec: { parent: 'orders', at: '2026-12-01T09:30:00Z' } })
    expect(act(restore, [parent, restore])).toEqual({ do: 'make', kind: 'branch', from: 'orders', at: '2026-12-01T09:30:00Z' })
    const replica = db('orders-ro', { spec: { replicaOf: 'orders' } })
    expect(act(replica, [parent, replica])).toEqual({ do: 'make', kind: 'replica', from: 'orders' })
    const unmade = db('orders')
    const child = db('orders-dev', { spec: { parent: 'orders' } })
    expect(act(child, [unmade, child])).toEqual({ do: 'wait', why: 'orders is not made yet' })
    const elsewhere = db('x', { spec: { parent: 'orders' }, ns: 'other' })
    expect(act(elsewhere, [parent, elsewhere])).toEqual({ do: 'wait', why: 'no database orders in other to make it from' })
  })
  test('a branch, a restore or a replica of a replica is refused, naming the primary to make it from', () => {
    const primary = db('orders', { made: true }), ro = db('orders-ro', { made: true, spec: { replicaOf: 'orders' } })
    const branch = db('ro-dev', { spec: { parent: 'orders-ro' } }), restore = db('ro-tue', { spec: { parent: 'orders-ro', at: '2026-12-01T09:30:00Z' } }), again = db('ro-ro', { spec: { replicaOf: 'orders-ro' } })
    expect(act(branch, [primary, ro, branch])).toEqual({ do: 'refuse', why: 'orders-ro is a replica of orders: make a branch of orders instead' })
    expect(act(restore, [primary, ro, restore])).toEqual({ do: 'refuse', why: 'orders-ro is a replica of orders: make a restore of orders instead' })
    expect(act(again, [primary, ro, again])).toEqual({ do: 'refuse', why: 'orders-ro is a replica of orders: make a replica of orders instead' })
  })
  test('a new database named like a pooled address or the pooler\'s console is refused; one made before keeps working (its record is brought back, its object is left alone)', () => {
    expect(act(db('orders-pooled'))).toMatchObject({ do: 'refuse' })
    expect(act(db('pgbouncer'))).toMatchObject({ do: 'refuse' })
    expect((act(db('orders-pooled')) as { why: string }).why).toContain('-pooled')
    expect(act(db('orders-pooled-2'))).toEqual({ do: 'make', kind: 'root' })
    // made earlier: nothing is refused, whatever its name
    expect(act(db('orders-pooled', { made: true }))).toEqual({ do: 'none' })
    expect(databaseAction(db('orders-pooled'), [db('orders-pooled')], { replacementOpen: null, records: new Map([['orders-pooled', { namespace: 'shop' }]]) })).toEqual({ do: 'rebuild' })
  })
  test('a name is unique across the platform: the oldest object keeps it, a later one in another namespace is refused', () => {
    const first = db('orders', { ns: 'a' }), second = db('orders', { ns: 'b' })
    expect(act(first, [first, second])).toMatchObject({ do: 'make' })
    expect(act(second, [first, second])).toEqual({ do: 'refuse', why: 'the name orders is taken by the database in a: a name is unique across the platform' })
  })
  test('a status that lost its record is written again from the platform\'s record, never made again; a record in another namespace holds the name', () => {
    const records = new Map([['orders', { namespace: 'shop' }]])
    expect(databaseAction(db('orders'), [db('orders')], { replacementOpen: null, records })).toEqual({ do: 'rebuild' })
    const other = db('orders', { ns: 'elsewhere' })
    expect(databaseAction(other, [other], { replacementOpen: null, records })).toEqual({ do: 'refuse', why: 'the name orders is taken by the database in shop: a name is unique across the platform' })
    // a deleted object whose status lost its record still waits for what was made from it
    const root = { ...db('orders'), metadata: { ...db('orders').metadata, deletionTimestamp: '2026-12-01T00:00:00Z' } }
    const branch = db('orders-dev', { made: true, spec: { parent: 'orders' } })
    expect(databaseAction(root, [root, branch], { replacementOpen: null, records })).toMatchObject({ do: 'wait' })
  })
  test('refused: a malformed name, a drill\'s name, a parent and a replica at once, a moment with no parent, a branch of another version', () => {
    expect(act(db('Orders'))).toMatchObject({ do: 'refuse' })
    expect(act(db('drill-x'))).toMatchObject({ do: 'refuse', why: expect.stringContaining('drills') })
    expect(act(db('drill-x', { metadata: { name: 'drill-x', namespace: 'shop', finalizers: [FINALIZER], annotations: { [DRILL]: 'true' } } }))).toMatchObject({ do: 'make' })
    expect(act(db('x', { spec: { parent: 'a', replicaOf: 'a' } }))).toMatchObject({ do: 'refuse', why: expect.stringContaining('not both') })
    expect(act(db('x', { spec: { at: '2026-12-01T00:00:00Z' } }))).toMatchObject({ do: 'refuse', why: expect.stringContaining('name the parent') })
    const p = db('orders', { made: true, pg: 18 }), c = db('c', { spec: { parent: 'orders', pgVersion: 19 } })
    expect(act(c, [p, c])).toMatchObject({ do: 'refuse', why: expect.stringContaining('of its parent\'s version (18)') })
  })
  test('nothing is made while a safekeeper replacement is open', () => {
    expect(act(db('orders'), undefined, 'safekeeper 2 is being replaced')).toEqual({ do: 'wait', why: 'new databases wait while a safekeeper replacement is open: safekeeper 2 is being replaced' })
  })
  test('an object the copy of older records is writing is left alone', () => {
    expect(act(db('orders', { metadata: { name: 'orders', namespace: 'shop', annotations: { [COPYING]: 'true' } } }))).toEqual({ do: 'none' })
  })
})

describe('kept as its spec says', () => {
  test('closed, then opened', () => {
    expect(act(db('orders', { made: true, spec: { closed: true } }))).toEqual({ do: 'close' })
    expect(act(db('orders', { made: true, spec: { closed: true }, status: { phase: 'Closed' } }))).toEqual({ do: 'none' })
    expect(act(db('orders', { made: true, spec: { closed: false }, status: { phase: 'Closed' } }))).toEqual({ do: 'open' })
  })
  test('a stop request is answered once', () => {
    expect(act(db('orders', { made: true, spec: { requests: { stop: '1' } } }))).toEqual({ do: 'stop', request: '1' })
    expect(act(db('orders', { made: true, spec: { requests: { stop: '1' } }, status: { answered: { stop: '1' } } }))).toEqual({ do: 'none' })
  })
  test('a child can reset from its parent once, and a database can restore only its own history', () => {
    const parent = db('orders', { made: true })
    const child = db('orders-dev', { made: true, spec: { parent: 'orders', requests: { reset: 'r1' } } })
    expect(act(child, [parent, child])).toEqual({ do: 'reset', request: 'r1', source: 'orders' })
    expect(act(db('orders', { made: true, spec: { requests: { reset: 'r1' } } }))).toMatchObject({ do: 'refuseRequest', kind: 'reset' })
    const restore = db('orders', { made: true, spec: { requests: { restore: { id: 'r2', source: 'orders', at: '16/B374D848' } } } })
    expect(act(restore)).toEqual({ do: 'restore', request: 'r2', source: 'orders', at: '16/B374D848' })
    const cross = db('orders', { made: true, spec: { requests: { restore: { id: 'r3', source: 'elsewhere', at: '16/B374D848' } } } })
    expect(act(cross)).toMatchObject({ do: 'refuseRequest', kind: 'restore', why: expect.stringContaining('own history') })
  })
  test('reset and restore refuse descendants and serialize with each other and moves', () => {
    const target = db('orders-dev', { made: true, spec: { parent: 'orders', requests: { reset: 'r1' } } })
    const descendant = db('orders-test', { made: true, spec: { parent: 'orders-dev' } })
    expect(act(target, [target, descendant])).toMatchObject({ do: 'refuseRequest', why: expect.stringContaining('orders-test') })
    const root = db('orders', { made: true, spec: { pgVersion: 19, requests: { reset: 'r1', restore: { id: 'r2', source: 'orders', at: '16/1' } } }, pg: 18 })
    expect(act(root)).toMatchObject({ do: 'refuseRequest', why: expect.stringContaining('at once') })
    const underway = db('orders-dev', { made: true, spec: { parent: 'orders', pgVersion: 19, requests: { reset: 'r4' } }, pg: 18, status: { repoint: { kind: 'reset', request: 'r4', state: 'recoverable-failure' } } })
    expect(act(underway)).toEqual({ do: 'reset', request: 'r4', source: 'orders' })
  })
  test('a request asked while another is under way is not begun, refused or left to wait behind it: the one under way is settled first', () => {
    const parent = db('orders', { made: true })
    // asked again (a new value) while the first is being tried again
    const again = db('orders-dev', { made: true, spec: { parent: 'orders', requests: { reset: 'r2' } }, status: { repoint: { kind: 'reset', request: 'r1', state: 'recoverable-failure' } } })
    expect(act(again, [parent, again])).toEqual({ do: 'settleRepoint' })
    // the other kind, and a request that would be refused by itself (both at once, a descendant): the status of the one under way is not written over
    const other = db('orders-dev', { made: true, spec: { parent: 'orders', requests: { reset: 'r1', restore: { id: 'r2', source: 'orders-dev', at: '16/1' } } }, status: { answered: { reset: 'r0' }, repoint: { kind: 'restore', request: 'r9', state: 'switching' } } })
    expect(act(other, [parent, other, db('orders-test', { made: true, spec: { parent: 'orders-dev' } })])).toEqual({ do: 'settleRepoint' })
    // the request taken away
    expect(act(db('orders-dev', { made: true, spec: { parent: 'orders' }, status: { repoint: { kind: 'reset', request: 'r1', state: 'preparing' } } }))).toEqual({ do: 'settleRepoint' })
    // once it has ended, the newer request is read as any other
    const after = db('orders-dev', { made: true, spec: { parent: 'orders', requests: { reset: 'r2' } }, status: { answered: { reset: 'r1' }, repoint: { kind: 'reset', request: 'r1', state: 'done' } } })
    expect(act(after, [parent, after])).toEqual({ do: 'reset', request: 'r2', source: 'orders' })
    expect(repointPending({ kind: 'reset', request: 'r1', state: 'refused' })).toBeNull()
    expect(repointPending({ kind: 'reset', request: 'r1', state: 'switching' })).toMatchObject({ request: 'r1' })
  })
  test('a reset takes its parent\'s version: refused when the child\'s own spec names another, or the parent is not there', () => {
    const moved = db('orders', { made: true, pg: 19 })
    const named = db('orders-dev', { made: true, pg: 18, spec: { parent: 'orders', pgVersion: 18, requests: { reset: 'r1' } } })
    expect(act(named, [moved, named])).toEqual({ do: 'refuseRequest', kind: 'reset', request: 'r1', why: "orders-dev's spec names Postgres 18 and its parent orders is on 19: a reset takes the parent's version, so set its pgVersion to 19 (or remove it) and ask again" })
    const unnamed = db('orders-dev', { made: true, pg: 18, spec: { parent: 'orders', requests: { reset: 'r1' } } })
    expect(act(unnamed, [moved, unnamed])).toEqual({ do: 'reset', request: 'r1', source: 'orders' })
    expect(act(unnamed, [unnamed])).toMatchObject({ do: 'refuseRequest', kind: 'reset', why: 'its parent orders is not in shop' })
    expect(act(unnamed, [db('orders', { made: true, ns: 'other' }), unnamed])).toMatchObject({ do: 'refuseRequest', kind: 'reset', why: 'its parent orders is not in shop' })
  })
  test('a restore in place to a moment before the database moved to a newer version is refused, naming the old copy that holds that history', () => {
    const move = { state: 'done', from: 18, to: 19, switchedAt: '2026-12-01T12:00:00Z', oldDatabase: 'orders-pg18' }
    const before = db('orders', { made: true, spec: { requests: { restore: { id: 'r1', source: 'orders', at: '2026-12-01T11:00:00Z' } } }, status: { move } })
    expect(act(before)).toEqual({ do: 'refuseRequest', kind: 'restore', request: 'r1', why: "2026-12-01T11:00:00Z is before orders moved to Postgres 19 (2026-12-01T12:00:00Z): that history is its old copy orders-pg18's, which can be restored into a new database" })
    const since = db('orders', { made: true, spec: { requests: { restore: { id: 'r1', source: 'orders', at: '2026-12-01T13:00:00Z' } } }, status: { move } })
    expect(act(since)).toEqual({ do: 'restore', request: 'r1', source: 'orders', at: '2026-12-01T13:00:00Z' })
  })
  test('a restore that keeps what it replaces (preserveAs) is refused, before anything changes, for a name that cannot be a new database\'s: its own, malformed, a drill\'s, taken by a Database in any namespace or by a record', () => {
    const restore = (preserveAs: string) => db('orders', { made: true, spec: { requests: { restore: { id: 'r1', source: 'orders', at: '16/B374D848', preserveAs } } } })
    expect(act(restore('orders-old'))).toEqual({ do: 'restore', request: 'r1', source: 'orders', at: '16/B374D848', preserveAs: 'orders-old' })
    const refused = (o: DbObject, all: DbObject[] = [o], records?: Map<string, { namespace: string }>) => databaseAction(o, all, { replacementOpen: null, records })
    expect(refused(restore('orders'))).toMatchObject({ do: 'refuseRequest', kind: 'restore', request: 'r1', why: expect.stringContaining("the database's own name") })
    expect(refused(restore('Orders-Old'))).toMatchObject({ do: 'refuseRequest', why: expect.stringContaining('cannot be a database\'s name') })
    expect(refused(restore('orders-pooled'))).toMatchObject({ do: 'refuseRequest', why: expect.stringContaining('cannot be a database\'s name') })
    expect(refused(restore('drill-old'))).toMatchObject({ do: 'refuseRequest', why: expect.stringContaining('cannot be a database\'s name') })
    const target = restore('orders-old')
    expect(refused(target, [target, db('orders-old', { ns: 'other' })])).toMatchObject({ do: 'refuseRequest', why: expect.stringContaining('already a database\'s name') })
    expect(refused(target, [target], new Map([['orders-old', { namespace: 'other' }]]))).toMatchObject({ do: 'refuseRequest', why: expect.stringContaining('already a database\'s name') })
    // a restore that names none is as before
    expect(act(db('orders', { made: true, spec: { requests: { restore: { id: 'r1', source: 'orders', at: '16/B374D848' } } } }))).toEqual({ do: 'restore', request: 'r1', source: 'orders', at: '16/B374D848' })
  })
  test('the copies a database\'s own restores kept are not descendants: they do not stop its next reset or restore, and are the only other source it restores from (the way back)', () => {
    const kept = (more: Partial<DbObject['metadata']> = {}) => db('orders-old', { made: true, spec: { parent: 'orders' }, metadata: { name: 'orders-old', namespace: 'shop', annotations: { [PRESERVED]: 'orders' }, ...more } })
    const again = (source: string, at?: string) => db('orders', { made: true, spec: { requests: { restore: { id: 'r2', source, ...(at ? { at } : {}) } } } })
    // another restore to its own history, with a copy kept by the one before
    expect(act(again('orders', '16/1'), [again('orders', '16/1'), kept()])).toMatchObject({ do: 'restore', request: 'r2', source: 'orders', at: '16/1' })
    // a database made from it (a branch) still is one
    const branch = db('orders-dev', { made: true, spec: { parent: 'orders' } })
    expect(act(again('orders', '16/1'), [again('orders', '16/1'), kept(), branch])).toMatchObject({ do: 'refuseRequest', why: expect.stringContaining('orders-dev') })
    // a copy that is not the kept one (a branch that has the same name shape) is not a descendant-exempt source: only the annotated one is
    const plain = db('orders-old', { made: true, spec: { parent: 'orders' } })
    expect(act(again('orders-old'), [again('orders-old'), plain])).toMatchObject({ do: 'refuseRequest', why: expect.stringContaining('is neither') })
    // the way back: the kept copy as it stands (no moment), or at a moment of its history
    expect(act(again('orders-old'), [again('orders-old'), kept()])).toEqual({ do: 'restore', request: 'r2', source: 'orders-old', at: '' })
    expect(act(again('orders-old', '2026-12-01T09:30:00Z'), [again('orders-old', '2026-12-01T09:30:00Z'), kept()])).toMatchObject({ do: 'restore', source: 'orders-old', at: '2026-12-01T09:30:00Z' })
    // a copy of another database's restore is not this one's way back, and a copy being deleted or not made is none
    expect(act(again('orders-old'), [again('orders-old'), kept({ annotations: { [PRESERVED]: 'shop-db' } })])).toMatchObject({ do: 'refuseRequest', why: expect.stringContaining('is neither') })
    expect(act(again('orders-old'), [again('orders-old'), kept({ deletionTimestamp: '2026-12-02T00:00:00Z' })])).toMatchObject({ do: 'refuseRequest', why: expect.stringContaining('is neither') })
    // its own history needs a moment
    expect(act(again('orders'), [again('orders'), kept()])).toMatchObject({ do: 'refuseRequest', why: expect.stringContaining('needs a moment') })
    // deleting the database still waits for its kept copies to be deleted first, as for anything made from it
    const gone = db('orders', { made: true, metadata: { name: 'orders', namespace: 'shop', finalizers: [FINALIZER], deletionTimestamp: '2026-12-02T00:00:00Z' } })
    expect(act(gone, [gone, kept()])).toMatchObject({ do: 'wait', why: expect.stringContaining('orders-old') })
    // a child's reset is not stopped by the copy its own restore kept either
    const child = db('orders-dev', { made: true, spec: { parent: 'orders', requests: { reset: 'r1' } } })
    const childCopy = db('orders-dev-old', { made: true, spec: { parent: 'orders-dev' }, metadata: { name: 'orders-dev-old', namespace: 'shop', annotations: { [PRESERVED]: 'orders-dev' } } })
    expect(act(child, [db('orders', { made: true }), child, childCopy])).toEqual({ do: 'reset', request: 'r1', source: 'orders' })
  })
  test('a branch or a replica is not made of a database while it is being reset or restored in place', () => {
    const parent = db('orders', { made: true, status: { repoint: { kind: 'restore', request: 'r1', state: 'preparing' } } })
    const child = db('orders-dev', { spec: { parent: 'orders' } })
    expect(act(child, [parent, child])).toEqual({ do: 'wait', why: 'orders is being restored in place: made once that has ended' })
  })
  test('a request is answered by its value, a group by its id: what a status written again counts as answered', () => {
    expect(requestId('2026-12-01T12:00:00Z')).toBe('2026-12-01T12:00:00Z')
    expect(requestId({ id: 'r1', source: 'orders', at: '16/1' })).toBe('r1')
    expect(requestId(undefined)).toBe('')
    expect(requestId({ source: 'orders' })).toBe('')
  })
  test('a version lowered is refused; raised, the database moves; a move under way goes on before anything else', () => {
    expect(act(db('orders', { made: true, pg: 19, spec: { pgVersion: 18 } }))).toMatchObject({ do: 'refuse', why: expect.stringContaining('cannot be moved back') })
    expect(act(db('orders', { made: true, pg: 18, spec: { pgVersion: 19 } }))).toEqual({ do: 'move' })
    expect(act(db('orders', { made: true, pg: 18, spec: { pgVersion: 19, closed: true }, status: { move: { state: 'copying' } } }))).toEqual({ do: 'move' })
    expect(act(db('orders', { made: true, pg: 18, spec: { requests: { rehearseMove: '19@now' } } }))).toEqual({ do: 'move' })
    expect(act(db('orders', { made: true, pg: 18, spec: { requests: { moveBack: 'b1' } } }))).toEqual({ do: 'moveBack', request: 'b1' })
  })
  test('a replica does not move, nor a primary with replicas on its timeline', () => {
    const primary = db('orders', { made: true, pg: 18, spec: { pgVersion: 19 } }), ro = db('orders-ro', { made: true, pg: 18, spec: { replicaOf: 'orders', pgVersion: 19 } })
    expect(act(primary, [primary, ro])).toMatchObject({ do: 'refuse', why: 'orders-ro is a replica on its timeline: delete it before the move, and make it again after' })
    expect(act(ro, [primary, ro])).toMatchObject({ do: 'refuse', why: expect.stringContaining('a replica runs its primary') })
  })
  test('a restore to a moment before its parent moved is refused, naming the old copy that holds that history', () => {
    const parent = db('orders', { made: true, pg: 19, status: { move: { state: 'done', to: 19, switchedAt: '2026-12-01T12:00:00Z', oldDatabase: 'orders-pg18' } } })
    const before = db('orders-then', { spec: { parent: 'orders', at: '2026-12-01T11:00:00Z' } })
    expect(act(before, [parent, before])).toEqual({ do: 'refuse', why: '2026-12-01T11:00:00Z is before orders moved to Postgres 19 (2026-12-01T12:00:00Z): restore from its old copy orders-pg18, which holds that history' })
    const after = db('orders-later', { spec: { parent: 'orders', at: '2026-12-01T13:00:00Z' } })
    expect(act(after, [parent, after])).toMatchObject({ do: 'make', kind: 'branch' })
  })
})

describe('deleted', () => {
  const gone = (o: DbObject) => ({ ...o, metadata: { ...o.metadata, deletionTimestamp: '2026-12-01T00:00:00Z' } })
  test('its data is held; a drill\'s goes at once; one never made has nothing to hold', () => {
    expect(act(gone(db('orders', { made: true })))).toEqual({ do: 'delete', holdData: true })
    const drill = db('drill-x', { made: true, metadata: { name: 'drill-x', namespace: 'shop', finalizers: [FINALIZER], annotations: { [DRILL]: 'true' } } })
    expect(act(gone(drill))).toEqual({ do: 'delete', holdData: false })
    expect(act(gone(db('orders')))).toEqual({ do: 'delete', holdData: false })
    // the annotation alone is not a drill: a person who adds it to their own database still gets the hold
    const marked = db('orders', { made: true, metadata: { name: 'orders', namespace: 'shop', finalizers: [FINALIZER], annotations: { [DRILL]: 'true' } } })
    expect(act(gone(marked))).toEqual({ do: 'delete', holdData: true })
    // a status that lost its record, with the platform's record there: held all the same
    expect(databaseAction(gone(db('orders')), [], { replacementOpen: null, records: new Map([['orders', { namespace: 'shop' }]]) })).toEqual({ do: 'delete', holdData: true })
  })
  test('a root waits for what was made from it', () => {
    const root = gone(db('orders', { made: true })), branch = db('orders-dev', { made: true, spec: { parent: 'orders' } })
    expect(act(root, [root, branch])).toEqual({ do: 'wait', why: 'deleted, waiting for orders-dev (made from it) to be deleted first' })
    expect(act(root, [root, gone(branch)])).toEqual({ do: 'delete', holdData: true })
  })
  test('without the finalizer, nothing is left to do', () => {
    const o = gone(db('orders', { made: true }))
    o.metadata.finalizers = []
    expect(act(o)).toEqual({ do: 'none' })
  })
})

describe('the hold', () => {
  const now = new Date('2026-12-01T00:00:00Z')
  test('days, hours or never', () => {
    expect(deleteAfter('7d', now)?.toISOString()).toBe('2026-12-08T00:00:00.000Z')
    expect(deleteAfter('36h', now)?.toISOString()).toBe('2026-12-02T12:00:00.000Z')
    expect(deleteAfter('never', now)).toBeNull()
    expect(() => deleteAfter('a week', now)).toThrow('duration')
  })
  test('the data goes when its time has come, a root\'s only once nothing uses its tenant, and never when the hold is never', () => {
    expect(purgeDue({ deleteAfter: '2026-11-30T00:00:00Z', tenant: 't', root: false }, now, true)).toBe(true)
    expect(purgeDue({ deleteAfter: '2026-12-02T00:00:00Z', tenant: 't', root: false }, now, false)).toBe(false)
    expect(purgeDue({ deleteAfter: '2026-11-30T00:00:00Z', tenant: 't', root: true }, now, true)).toBe(false)
    expect(purgeDue({ deleteAfter: '2026-11-30T00:00:00Z', tenant: 't', root: true }, now, false)).toBe(true)
    expect(purgeDue({ deleteAfter: 'never', tenant: 't', root: false }, now, false)).toBe(false)
  })
})

describe('closed', () => {
  test('closed once, and closed again when a compute started as it closed (a start that read the database just before)', () => {
    expect(act(db('orders', { made: true, spec: { closed: true } }))).toEqual({ do: 'close' })
    expect(act(db('orders', { made: true, spec: { closed: true }, status: { phase: 'Closed' } }))).toEqual({ do: 'none' })
    expect(act(db('orders', { made: true, spec: { closed: true }, status: { phase: 'Closed', awake: true } }))).toEqual({ do: 'close' })
    expect(act(db('orders', { made: true, spec: { closed: false }, status: { phase: 'Closed' } }))).toEqual({ do: 'open' })
  })
})

describe('the buffer a compute starts with', () => {
  const annotated = (name: string, value: string, drill = true) => db(name, { metadata: { name, namespace: 'shop', annotations: { ...(drill ? { [DRILL]: 'true' } : {}), [DRILL_SHARED_BUFFERS]: value } } })
  test('a database names none of its own: its step\'s buffer is taken', () => {
    expect(DEFAULT_SHARED_BUFFERS).toBe('128MB')
    expect(sharedBuffersOf(db('orders'))).toBeUndefined()
    expect(sharedBuffersOf(undefined)).toBeUndefined()
  })
  test('a drill\'s database may name its own, from 128MB to 16384MB: 128MB too, which is a setting and no absence of one', () => {
    expect(sharedBuffersOf(annotated('drill-buffers', '1024MB'))).toBe('1024MB')
    expect(sharedBuffersOf(annotated('drill-buffers', '256MB'))).toBe('256MB')
    expect(sharedBuffersOf(annotated('drill-buffers', '128MB'))).toBe('128MB')
    expect(sharedBuffersOf(annotated('drill-buffers', '16384MB'))).toBe('16384MB')
    for (const bad of ['127MB', '16385MB', '1GB', '1024', '-1024MB', '1024MB; drop', '']) expect(sharedBuffersOf(annotated('drill-buffers', bad)), bad).toBeUndefined()
  })
  test('a database that is not a drill\'s never takes one, by name or by annotation alone', () => {
    expect(sharedBuffersOf(annotated('orders', '1024MB', false))).toBeUndefined()
    expect(sharedBuffersOf(annotated('orders', '1024MB'))).toBeUndefined()
    expect(sharedBuffersOf(annotated('drill-buffers', '1024MB', false))).toBeUndefined()
  })
})
