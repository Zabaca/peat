import { beforeEach, describe, expect, test } from 'bun:test'
import { checkName, parseArgs, parseAt, run } from '../src/cli/peat'
import { FakeKube } from './fake-kube'

// The command as a user types it: each verb is a change to a Database (or the Platform) through the user's own login, read back until it is
// answered. The API server is fake-kube's; the control layer's answers are written into it by the tests.

let k: FakeKube
let lines: string[]
const out = { line: (s: string) => lines.push(s) }
const peat = (...argv: string[]) => run(argv, { kube: k, out, everyMs: 5, now: () => Date.parse('2026-12-01T12:00:00Z') })
const DB = 'peat.zabaca.com/v1alpha1'
const made = (name: string, ns = 'shop', more: Record<string, unknown> = {}) => k.put({ apiVersion: DB, kind: 'Database', metadata: { name, namespace: ns }, spec: {}, status: { tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), pgVersion: 19, phase: 'Ready', host: `${name}.db.example.com`, port: 5432, serviceHost: `${name}.peat-db.svc`, loginSecret: `${name}-login`, caConfigMap: 'peat-ca', ...more } })
beforeEach(() => { k = new FakeKube(); k.namespace = 'shop'; lines = [] })

describe('the words a user types', () => {
  test('a name, a moment and options are checked before anything is asked of the cluster', () => {
    expect(() => checkName('Orders')).toThrow('lowercase')
    expect(() => checkName('drill-a')).toThrow("drills")
    expect(parseAt('2026-12-01T09:30:00Z', Date.parse('2026-12-02T00:00:00Z'))).toBe('2026-12-01T09:30:00.000Z')
    expect(parseAt('16/b374d848')).toBe('16/B374D848')
    expect(() => parseAt('2027-01-01T00:00:00Z', Date.parse('2026-12-01T00:00:00Z'))).toThrow('in the future')
    expect(() => parseAt('yesterday')).toThrow('log position')
    expect(parseArgs(['make', 'orders', '--pg', '18', '-n', 'shop', '--no-wait'])).toEqual({ words: ['make', 'orders'], opts: { pg: '18', n: 'shop', namespace: 'shop', 'no-wait': true } })
  })
  test('no verb, or one that is not a verb, prints the usage and exits 2', async () => {
    expect(await peat()).toBe(2)
    expect(await peat('frobnicate')).toBe(2)
    expect(lines[0]).toContain('usage: peat')
  })
})

describe('making databases', () => {
  test('make writes a Database in the login\'s namespace and waits until it is made', async () => {
    setTimeout(() => { const o = k.get(DB, 'databases', 'shop', 'orders'); o.status = { tenant: 'a'.repeat(32), phase: 'Ready', pgVersion: 18, host: 'orders.db.example.com', port: 5432, loginSecret: 'orders-login' } }, 30)
    expect(await peat('make', 'orders', '--pg', '18')).toBe(0)
    expect(k.get(DB, 'databases', 'shop', 'orders').spec).toEqual({ pgVersion: 18 })
    expect(lines.join('\n')).toContain('shop/orders: Ready, Postgres 18')
    expect(lines.join('\n')).toContain('connect to orders.db.example.com:5432')
  })
  test('a branch, a restore and a replica go into their parent\'s namespace, found by name', async () => {
    made('orders', 'shop')
    expect(await peat('branch', 'orders', 'orders-dev', '--no-wait')).toBe(0)
    expect(k.get(DB, 'databases', 'shop', 'orders-dev').spec).toEqual({ parent: 'orders' })
    expect(await peat('restore', 'orders', 'orders-tue', '--at', '2026-12-01T09:30:00Z', '--no-wait')).toBe(0)
    expect(k.get(DB, 'databases', 'shop', 'orders-tue').spec).toEqual({ parent: 'orders', at: '2026-12-01T09:30:00.000Z' })
    expect(await peat('replica', 'orders', 'orders-ro', '--no-wait')).toBe(0)
    expect(k.get(DB, 'databases', 'shop', 'orders-ro').spec).toEqual({ replicaOf: 'orders' })
  })
  test('a name that exists, a parent that does not, and a failed make are said plainly and exit 1', async () => {
    made('orders')
    expect(await peat('make', 'orders', '--no-wait')).toBe(1)
    expect(lines.at(-1)).toBe('peat: orders exists in shop')
    expect(await peat('branch', 'nothing', 'x')).toBe(1)
    expect(lines.at(-1)).toBe('peat: no database nothing in shop (-n names another namespace; -A looks in every one)')
    setTimeout(() => { k.get(DB, 'databases', 'shop', 'taken').status = { phase: 'Failed', message: 'the name taken is taken by the database in other: a name is unique across the platform' } }, 20)
    expect(await peat('make', 'taken')).toBe(1)
    expect(lines.at(-1)).toContain('a name is unique across the platform')
  })
})

describe('a throwaway database', () => {
  test('make and branch say it with --throwaway, and a branch is never given it unsaid', async () => {
    expect(await peat('make', 'scratch', '--throwaway', '--no-wait')).toBe(0)
    expect(k.get(DB, 'databases', 'shop', 'scratch').spec).toEqual({ throwaway: true })
    made('orders')
    expect(await peat('branch', 'orders', 'scratch-dev', '--throwaway', '--no-wait')).toBe(0)
    expect(k.get(DB, 'databases', 'shop', 'scratch-dev').spec).toEqual({ parent: 'orders', throwaway: true })
    expect(await peat('branch', 'orders', 'orders-dev', '--no-wait')).toBe(0)
    expect(k.get(DB, 'databases', 'shop', 'orders-dev').spec).toEqual({ parent: 'orders' })
  })
  test('the word on a verb that does not take it is refused, never ignored', async () => {
    made('orders')
    for (const argv of [['restore', 'orders', 'old', '--at', '16/1'], ['replica', 'orders', 'ro'], ['delete', 'orders', '--yes']]) {
      expect(await peat(...argv, '--throwaway', '--no-wait'), argv.join(' ')).toBe(1)
      expect(lines.at(-1), argv.join(' ')).toContain('--throwaway')
    }
    expect(k.all('databases').map((o) => o.metadata.name)).toEqual(['orders'])
    expect(k.get(DB, 'databases', 'shop', 'orders').metadata.deletionTimestamp).toBeUndefined()
  })
  test('delete says that a throwaway database goes for good, and speaks of the hold only where its data is held', async () => {
    const record = { mode: 'primary', root: true, parent: '', from: '', port: 1, throwaway: true }
    made('scratch', 'shop', { record })
    k.get(DB, 'databases', 'shop', 'scratch').spec = { throwaway: true }
    expect(await peat('delete', 'scratch')).toBe(1)
    expect(lines.at(-1)).toContain('for good')
    expect(lines.at(-1)).not.toContain('hold')
    expect(await peat('delete', 'scratch', '--yes')).toBe(0)
    expect(lines.at(-1)).toContain('for good')
    expect(lines.at(-1)).not.toContain('hold')
    // the two disagreeing (one that went back to an earlier release and came again): the platform holds its data, and the command says so
    made('record-alone', 'shop', { record })
    made('spec-alone', 'shop')
    k.get(DB, 'databases', 'shop', 'spec-alone').spec = { throwaway: true }
    for (const name of ['record-alone', 'spec-alone']) {
      expect(await peat('delete', name, '--yes')).toBe(0)
      expect(lines.at(-1), name).toContain('hold')
    }
  })
  test('show and list say which are, and a rollover of one is not asked', async () => {
    made('scratch', 'shop', { record: { mode: 'primary', root: true, parent: '', from: '', port: 1, throwaway: true } })
    made('orders')
    expect(await peat('show', 'scratch')).toBe(0)
    expect(lines.join('\n')).toContain('throwaway')
    lines = []
    expect(await peat('list')).toBe(0)
    expect(lines.filter((l) => l.includes('throwaway')).map((l) => l.split('  ')[0])).toEqual(['shop/scratch'])
    expect(await peat('rollover', 'scratch')).toBe(1)
    expect(lines.at(-1)).toContain('peat stop scratch')
    expect(k.get(DB, 'databases', 'shop', 'scratch').spec).toEqual({})
  })
})

describe('keeping them', () => {
  test('stop asks once and waits for the answer', async () => {
    made('orders')
    setTimeout(() => { const o = k.get(DB, 'databases', 'shop', 'orders'); o.status.answered = { stop: o.spec.requests.stop } }, 20)
    // answered is not enough: a status written again from the record marks a request answered whatever the compute does
    setTimeout(() => { k.get(DB, 'databases', 'shop', 'orders').status.awake = false }, 60)
    expect(await peat('stop', 'orders')).toBe(0)
    expect(k.get(DB, 'databases', 'shop', 'orders').spec.requests.stop).toBe('2026-12-01T12:00:00.000Z')
  })
  test('rollover asks once and reads the control layer\'s account until the rollover ends: done, or put back with its reason', async () => {
    made('orders')
    const o = () => k.get(DB, 'databases', 'shop', 'orders')
    setTimeout(() => { o().status.answered = { rollover: o().spec.requests.rollover }; o().status.rollover = { phase: 'preparing', message: 'making the standby' } }, 20)
    setTimeout(() => { o().status.rollover = { phase: 'done', message: 'rolled over to compute-orders-x: 10 of 12 pages carried', gapMs: 2300, sessionsCut: 3 } }, 60)
    expect(await peat('rollover', 'orders')).toBe(0)
    expect(o().spec.requests.rollover).toBe('2026-12-01T12:00:00.000Z')
    expect(lines.join('\n')).toContain('making the standby')
    expect(lines.at(-1)).toBe('shop/orders: rolled over; writes waited about 2.3 s; 3 session(s) were open')
    // the clock is fixed here, so the answer of the first ask is cleared before the second
    o().status.answered = {}; o().status.rollover = undefined
    setTimeout(() => { o().status.answered = { rollover: o().spec.requests.rollover }; o().status.rollover = { phase: 'failed', message: 'failed, put back: the standby was not promoted' } }, 20)
    expect(await peat('rollover', 'orders')).toBe(1)
    expect(lines.at(-1)).toContain('the rollover did not happen: failed, put back: the standby was not promoted')
    expect(await peat('rollover')).toBe(1)
  })
  test('rollover on a database with unlogged tables that hold rows says why and goes ahead only with --unlogged, which is the word after the request', async () => {
    made('orders')
    const o = () => k.get(DB, 'databases', 'shop', 'orders')
    setTimeout(() => { o().status.answered = { rollover: o().spec.requests.rollover }; o().status.rollover = { phase: 'waiting', message: '3 unlogged table(s) hold rows, which a rollover empties as any restart does: ask again with peat rollover <name> --unlogged to go ahead' } }, 20)
    expect(await peat('rollover', 'orders')).toBe(1)
    expect(o().spec.requests.rollover).toBe('2026-12-01T12:00:00.000Z')
    expect(lines.at(-1)).toContain('--unlogged')
    o().status.answered = {}; o().status.rollover = undefined
    setTimeout(() => { o().status.answered = { rollover: o().spec.requests.rollover }; o().status.rollover = { phase: 'done', message: 'rolled over' } }, 20)
    expect(await peat('rollover', 'orders', '--unlogged')).toBe(0)
    expect(o().spec.requests.rollover).toBe('2026-12-01T12:00:00.000Z unlogged')
  })
  test('reset and in-place restore are one-off requests that retain the existing restore-copy command', async () => {
    made('orders', 'shop')
    made('orders-dev', 'shop')
    const answer = (kind: 'reset' | 'restore') => setTimeout(() => {
      const o = k.get(DB, 'databases', 'shop', 'orders-dev')
      o.status.answered = { [kind]: kind === 'reset' ? o.spec.requests.reset : o.spec.requests.restore.id }
      o.status.repoint = { kind, state: 'done', source: kind === 'reset' ? 'orders' : 'orders-dev' }
    }, 20)
    answer('reset')
    expect(await peat('reset', 'orders-dev', '--parent', '--yes')).toBe(0)
    expect(k.get(DB, 'databases', 'shop', 'orders-dev').spec.requests.reset).toBe('2026-12-01T12:00:00.000Z')
    answer('restore')
    expect(await peat('restore', 'orders-dev', '--in-place', '--at', '16/b374d848', '--yes')).toBe(0)
    expect(k.get(DB, 'databases', 'shop', 'orders-dev').spec.requests.restore).toEqual({ id: '2026-12-01T12:00:00.000Z', source: 'orders-dev', at: '16/B374D848' })
    expect(await peat('restore', 'orders', 'orders-old', '--at', '2026-12-01T09:30:00Z', '--no-wait')).toBe(0)
    expect(k.get(DB, 'databases', 'shop', 'orders-old').spec).toEqual({ parent: 'orders', at: '2026-12-01T09:30:00.000Z' })
  })
  test('a reset and a restore in place discard data, so each asks for --yes as a delete does: without it nothing is asked of the database, and the line says what is kept', async () => {
    made('orders', 'shop')
    made('orders-dev', 'shop')
    k.put({ ...k.get(DB, 'databases', 'shop', 'orders-dev'), spec: { parent: 'orders' } })
    expect(await peat('reset', 'orders-dev', '--parent')).toBe(1)
    expect(await peat('restore', 'orders', '--in-place', '--at', '16/b374d848')).toBe(1)
    expect(k.get(DB, 'databases', 'shop', 'orders-dev').spec.requests).toBeUndefined()
    expect(k.get(DB, 'databases', 'shop', 'orders').spec.requests).toBeUndefined()
    const said = lines.join('\n')
    expect(said).toContain("resetting shop/orders-dev")
    expect(said).toContain("its parent orders")
    expect(said).toContain("kept in storage for the platform's delete hold (7 days unless the platform sets another), then removed: add --yes")
    expect(said).toContain('restoring shop/orders')
    expect(said).toContain('no peat command reaches them again')
    expect(said).toContain('peat restore orders <new name> --at 16/B374D848')
    // the copy into a new database discards nothing and asks for nothing
    expect(await peat('restore', 'orders', 'orders-old', '--at', '2026-12-01T09:30:00Z', '--no-wait')).toBe(0)
  })
  test('a restore in place can keep what it replaces (--keep-as) and a later one goes back to the copy (--from): both are asked as one request, and the line says what is kept and how to go back', async () => {
    made('orders', 'shop')
    const o = () => k.get(DB, 'databases', 'shop', 'orders')
    // the request id is the clock's, the same each time: the earlier answer is taken away first, so the command waits for this one
    const answer = (state: string, more: Record<string, unknown> = {}) => { o().status.answered = {}; setTimeout(() => { o().status.answered = { restore: o().spec.requests.restore.id }; o().status.repoint = { kind: 'restore', state, ...more } }, 20) }
    // without --yes: what is kept, and the way to keep the writes
    expect(await peat('restore', 'orders', '--in-place', '--at', '16/b374d848', '--keep-as', 'orders-before')).toBe(1)
    expect(lines.join('\n')).toContain('kept as a new database, orders-before, asleep (peat restore orders --in-place --from orders-before --yes brings it back')
    lines = []
    expect(await peat('restore', 'orders', '--in-place', '--at', '16/b374d848')).toBe(1)
    expect(lines.join('\n')).toContain('add --keep-as <name> to keep them as a database that a later restore --from <name> brings back')
    expect(o().spec.requests).toBeUndefined()
    // asked with a name: the request carries it, and the answer says where it is
    lines = []
    answer('done', { preservedAs: 'orders-before' })
    expect(await peat('restore', 'orders', '--in-place', '--at', '16/b374d848', '--keep-as', 'orders-before', '--yes')).toBe(0)
    expect(o().spec.requests.restore).toEqual({ id: '2026-12-01T12:00:00.000Z', source: 'orders', at: '16/B374D848', preserveAs: 'orders-before' })
    expect(lines.join('\n')).toContain('restored to 16/B374D848; what it replaced is kept as orders-before (peat restore orders --in-place --from orders-before --yes goes back)')
    // a name that was taken before the switch ended: the restore was made and no copy was
    lines = []
    answer('done')
    expect(await peat('restore', 'orders', '--in-place', '--at', '16/b374d848', '--keep-as', 'orders-before', '--yes')).toBe(0)
    expect(lines.join('\n')).toContain('no copy was made, orders-before was taken before the switch ended')
    // the way back: the copy as it stands, with no moment, or at a moment of its history
    lines = []
    answer('done')
    expect(await peat('restore', 'orders', '--in-place', '--from', 'orders-before', '--yes')).toBe(0)
    expect(o().spec.requests.restore).toEqual({ id: '2026-12-01T12:00:00.000Z', source: 'orders-before' })
    expect(lines.join('\n')).toContain('restored to orders-before as it stands')
    answer('done')
    expect(await peat('restore', 'orders', '--in-place', '--from', 'orders-before', '--at', '2026-12-01T09:30:00Z', '--yes')).toBe(0)
    expect(o().spec.requests.restore).toEqual({ id: '2026-12-01T12:00:00.000Z', source: 'orders-before', at: '2026-12-01T09:30:00.000Z' })
    // a name that cannot be a database's, the database's own, and a copy asked for a restore into a new database are refused before anything is asked
    expect(await peat('restore', 'orders', '--in-place', '--at', '16/1', '--keep-as', 'Bad Name', '--yes')).toBe(1)
    expect(await peat('restore', 'orders', '--in-place', '--at', '16/1', '--keep-as', 'orders', '--yes')).toBe(1)
    expect(await peat('restore', 'orders', 'orders-old', '--at', '16/1', '--keep-as', 'orders-before')).toBe(1)
    expect(lines.join('\n')).toContain('--from and --keep-as are for peat restore <db> --in-place')
    expect(k.get(DB, 'databases', 'shop', 'orders-old')).toBeUndefined()
    // the way back without a moment needs --from: a restore of its own history still needs one
    expect(await peat('restore', 'orders', '--in-place', '--yes')).toBe(1)
  })
  test('close and open change the spec and wait for the phase', async () => {
    made('orders')
    setTimeout(() => { k.get(DB, 'databases', 'shop', 'orders').status.phase = 'Closed' }, 20)
    expect(await peat('close', 'orders')).toBe(0)
    expect(k.get(DB, 'databases', 'shop', 'orders').spec.closed).toBe(true)
    setTimeout(() => { k.get(DB, 'databases', 'shop', 'orders').status.phase = 'Ready' }, 20)
    expect(await peat('open', 'orders')).toBe(0)
    expect(k.get(DB, 'databases', 'shop', 'orders').spec.closed).toBe(false)
  })
  test('resize changes the memory and waits for the control layer to judge this change: applied, or why not', async () => {
    made('orders')
    const o = () => k.get(DB, 'databases', 'shop', 'orders')
    o().status.awake = true
    // an older refusal left in the status is not this change's answer
    Object.assign(o().status, { resize: 'its new size was refused: no room', sizedAt: Number(o().metadata.generation ?? 0), memory: { request: '512Mi', limit: '1Gi' } })
    setTimeout(() => { Object.assign(o().status, { memory: { request: '512Mi', limit: '2048Mi' }, sizedAt: Number(o().metadata.generation ?? 0) + 1 }); delete o().status.resize }, 30)
    expect(await peat('resize', 'orders', '--memory', '2Gi')).toBe(0)
    expect(o().spec.memory).toEqual({ limit: '2Gi' })
    expect(lines.at(-1)).toBe('shop/orders: resized without a restart: it may use 2048Mi and asks for 512Mi')
    // a size its machine cannot hold: the reason, in the control layer's words
    setTimeout(() => { Object.assign(o().status, { resize: 'its new size does not fit its machine: no capacity; it keeps its size until it starts again', sizedAt: Number(o().metadata.generation ?? 0) + 1 }) }, 30)
    expect(await peat('resize', 'orders', '--memory', '900Gi', '--request', '800Gi')).toBe(0)
    expect(o().spec.memory).toEqual({ limit: '900Gi', request: '800Gi' })
    expect(lines.at(-1)).toContain('shop/orders: its new size does not fit its machine')
  })
  test('resize --min --max leaves the size to its use; a fixed size ends that; one bound alone, or a fixed size beside them, is refused', async () => {
    made('orders')
    const o = () => k.get(DB, 'databases', 'shop', 'orders')
    expect(await peat('resize', 'orders', '--min', '512Mi', '--max', '4Gi')).toBe(0)
    expect(o().spec.autoscale).toEqual({ min: '512Mi', max: '4Gi' })
    expect(lines.at(-1)).toContain('shop/orders: its size follows its use, between 512Mi and 4Gi')
    expect(await peat('resize', 'orders', '--min', '512Mi')).toBe(1)
    expect(await peat('resize', 'orders', '--min', '512Mi', '--max', '4Gi', '--memory', '2Gi')).toBe(1)
    o().status.awake = false
    expect(await peat('resize', 'orders', '--memory', '2Gi')).toBe(0)
    expect(o().spec.autoscale ?? null).toBeNull()
    expect(o().spec.memory).toEqual({ limit: '2Gi' })
  })
  test('resize of a sleeping database says when it takes effect; a size that is no size, or none, is refused', async () => {
    made('orders')
    k.get(DB, 'databases', 'shop', 'orders').status.awake = false
    expect(await peat('resize', 'orders', '--memory', '4Gi')).toBe(0)
    expect(lines.at(-1)).toBe('shop/orders: asleep; it takes the new size when it next starts')
    expect(await peat('resize', 'orders', '--memory', '4GB')).toBe(1)
    expect(lines.at(-1)).toContain('--memory is a size, like 4Gi or 512Mi')
    expect(await peat('resize', 'orders')).toBe(1)
  })
  test('delete needs --yes', async () => {
    made('orders')
    expect(await peat('delete', 'orders')).toBe(1)
    expect(k.get(DB, 'databases', 'shop', 'orders')).toBeDefined()
    expect(await peat('delete', 'orders', '--yes')).toBe(0)
    expect(k.get(DB, 'databases', 'shop', 'orders')).toBeUndefined()
  })
  test('delete takes a drill\'s name (a database a failed drill left), which making and the other verbs refuse', async () => {
    made('drill-left')
    expect(await peat('show', 'drill-left')).toBe(1)
    expect(await peat('delete', 'drill-left', '--yes')).toBe(0)
    expect(k.get(DB, 'databases', 'shop', 'drill-left')).toBeUndefined()
    expect(() => checkName('drill-a', 'the database', true)).not.toThrow()
  })
  test('move raises the version and follows the move to its end; a rehearsal names its version; a retry and the way back are requests', async () => {
    made('orders', 'shop', { pgVersion: 18 })
    const answer = (move: Record<string, unknown>, from: 'rehearseMove' | 'retryMove' | null = null) => setTimeout(() => { const o = k.get(DB, 'databases', 'shop', 'orders'); o.status.move = { ...move, ...(from ? { request: o.spec.requests?.[from] } : {}) } }, 20)
    answer({ to: 19, rehearsal: true, state: 'done', message: 'rehearsed: copied in 3 s and compared equal' }, 'rehearseMove')
    expect(await peat('move', 'orders', '--pg', '19', '--rehearse')).toBe(0)
    expect(k.get(DB, 'databases', 'shop', 'orders').spec.requests.rehearseMove).toBe('19@2026-12-01T12:00:00.000Z')
    expect(lines.at(-1)).toBe('shop/orders: done: rehearsed: copied in 3 s and compared equal')
    expect(k.get(DB, 'databases', 'shop', 'orders').spec.pgVersion).toBeUndefined()
    answer({ to: 19, state: 'done', message: 'moved to Postgres 19 under its own name' })
    expect(await peat('move', 'orders', '--pg', '19')).toBe(0)
    expect(k.get(DB, 'databases', 'shop', 'orders').spec.pgVersion).toBe(19)
    answer({ to: 19, state: 'failed', message: 'the copy is not the same' }, 'retryMove')
    expect(await peat('move', 'orders', '--retry')).toBe(1)
    expect(k.get(DB, 'databases', 'shop', 'orders').spec.requests.retryMove).toBe('2026-12-01T12:00:00.000Z')
    expect(await peat('move', 'orders', '--back', '--no-wait')).toBe(0)
    expect(k.get(DB, 'databases', 'shop', 'orders').spec.requests.moveBack).toBe('2026-12-01T12:00:00.000Z')
  })
  test('after a way back the spec still names 19: moving to 19 again asks a retry, never waits on nothing', async () => {
    made('orders', 'shop', { pgVersion: 18 })
    const o = k.get(DB, 'databases', 'shop', 'orders')
    o.spec = { pgVersion: 19 }
    o.status.move = { to: 19, state: 'back', message: 'back on Postgres 18 as of the move' }
    setTimeout(() => { const x = k.get(DB, 'databases', 'shop', 'orders'); x.status.move = { to: 19, state: 'done', request: x.spec.requests?.retryMove, message: 'moved to Postgres 19 under its own name' } }, 20)
    expect(await peat('move', 'orders', '--pg', '19', '--verify', 'full')).toBe(0)
    const spec = k.get(DB, 'databases', 'shop', 'orders').spec
    expect(spec.requests.retryMove).toBe('2026-12-01T12:00:00.000Z')
    expect(spec.moveVerify).toBe('full')
    expect(lines.at(-1)).toBe('shop/orders: done: moved to Postgres 19 under its own name')
  })
  test('a way back answered at once: a refusal prints its reason and exits 1, whatever state the move it would leave is in; a way back done exits 0', async () => {
    made('orders', 'shop', { pgVersion: 19 })
    const o = k.get(DB, 'databases', 'shop', 'orders')
    o.status.move = { to: 19, state: 'done', message: 'moved to Postgres 19 under its own name' }
    const at = '2026-12-01T12:00:00.000Z'
    setTimeout(() => { const x = k.get(DB, 'databases', 'shop', 'orders'); x.status.answered = { moveBack: at }; x.status.move.backRefused = `${at}: its old copy orders-pg18 is gone`; x.status.message = `the way back was refused: its old copy orders-pg18 is gone` }, 20)
    expect(await peat('move', 'orders', '--back')).toBe(1)
    expect(lines.at(-1)).toBe('shop/orders: the way back was refused: its old copy orders-pg18 is gone')
    // an earlier request's refusal is not this one's: the way back asked now is followed to its end
    made('items', 'shop', { pgVersion: 19 })
    const i = k.get(DB, 'databases', 'shop', 'items')
    i.status.move = { to: 19, state: 'done', backRefused: '2026-11-30T00:00:00.000Z: an older refusal', message: 'moved to Postgres 19 under its own name' }
    i.status.answered = { moveBack: '2026-11-30T00:00:00.000Z' }
    setTimeout(() => { const x = k.get(DB, 'databases', 'shop', 'items'); x.status.answered = { moveBack: at }; x.status.phase = 'Ready'; x.status.move = { ...x.status.move, state: 'back', message: 'back on Postgres 18 as of the move; what was written since is in items-pg19-2' } }, 20)
    expect(await peat('move', 'items', '--back')).toBe(0)
    expect(lines.at(-1)).toBe('shop/items: back: back on Postgres 18 as of the move; what was written since is in items-pg19-2')
  })
  test('a way back asked while a move is under way says it waits for that move', async () => {
    made('orders', 'shop', { pgVersion: 18 })
    k.get(DB, 'databases', 'shop', 'orders').status.move = { to: 19, state: 'copying', message: 'moving to Postgres 19' }
    expect(await peat('move', 'orders', '--back', '--no-wait')).toBe(0)
    expect(lines[0]).toBe('shop/orders: a move to Postgres 19 is under way (copying): the way back is taken up when it ends')
  })
  test('peat stop: asleep once answered with the compute ended; answered with a fresh compute a connection woke, it says so', async () => {
    made('orders', 'shop', { pgVersion: 19 })
    k.get(DB, 'databases', 'shop', 'orders').status.awake = true
    setTimeout(() => { const x = k.get(DB, 'databases', 'shop', 'orders'); x.status.answered = { stop: x.spec.requests.stop }; x.status.message = 'stopped, then woken again by a connection' }, 20)
    expect(await peat('stop', 'orders')).toBe(0)
    expect(lines.at(-1)).toBe('shop/orders: stopped, then woken again by a connection')
  })
  test('a move to a version not above the one it runs is refused before anything is asked', async () => {
    made('orders', 'shop', { pgVersion: 19 })
    expect(await peat('move', 'orders', '--pg', '19')).toBe(1)
    expect(lines.at(-1)).toBe('peat: orders runs Postgres 19: a move goes to a newer version')
    expect(k.get(DB, 'databases', 'shop', 'orders').spec).toEqual({})
  })

})

describe('which database a name means', () => {
  test('the context\'s namespace (or -n), as make and list use; another namespace\'s database of the name is never touched', async () => {
    made('orders', 'prod')
    expect(await peat('delete', 'orders', '--yes')).toBe(1)
    expect(lines.at(-1)).toBe('peat: no database orders in shop (-n names another namespace; -A looks in every one)')
    expect(k.get(DB, 'databases', 'prod', 'orders')).toBeDefined()
    expect(await peat('close', 'orders', '--no-wait')).toBe(1)
    expect(k.get(DB, 'databases', 'prod', 'orders').spec.closed).toBeUndefined()
    expect(await peat('show', 'orders', '-n', 'prod')).toBe(0)
  })
  test('-A finds the one of that name in any namespace, and refuses a name more than one namespace holds', async () => {
    made('orders', 'prod')
    expect(await peat('show', 'orders', '-A')).toBe(0)
    expect(lines.at(-1)).toContain('prod/orders: Ready')
    made('orders', 'staging')
    expect(await peat('delete', 'orders', '-A', '--yes')).toBe(1)
    expect(lines.at(-1)).toBe('peat: orders is in more than one namespace (prod, staging): name one with -n')
    expect(k.get(DB, 'databases', 'prod', 'orders')).toBeDefined()
  })
  test('the delete prompt and outcome, and a close, name where they act', async () => {
    made('orders')
    const here = Object.assign(k, { where: 'context staging at https://cluster.example.com' })
    const at = (...argv: string[]) => run(argv, { kube: here, out, everyMs: 5 })
    expect(await at('delete', 'orders')).toBe(1)
    expect(lines.at(-1)).toContain('deleting shop/orders (context staging at https://cluster.example.com) removes its compute')
    expect(await at('delete', 'orders', '--yes')).toBe(0)
    expect(lines.at(-1)).toBe("shop/orders (context staging at https://cluster.example.com): deleted (its compute goes now, its data after the platform's hold)")
  })
  test('--timeout needs a number; peat help prints the commands', async () => {
    expect(await peat('show', 'orders', '--timeout', 'abc')).toBe(2)
    expect(await peat('help')).toBe(0)
    expect(lines.join('\n')).toContain('peat url <db>')
  })
  test('retry asks the one Platform, or the one named; never the first of several', async () => {
    k.put({ apiVersion: DB, kind: 'Platform', metadata: { name: 'a' }, spec: {} })
    k.put({ apiVersion: DB, kind: 'Platform', metadata: { name: 'b' }, spec: {} })
    expect(await peat('retry')).toBe(1)
    expect(lines.at(-1)).toBe('peat: more than one Platform (a, b): name one')
    expect(await peat('retry', 'b')).toBe(0)
    expect(k.get(DB, 'platforms', null, 'b').spec.requests.retry).toBeDefined()
    expect(k.get(DB, 'platforms', null, 'a').spec.requests).toBeUndefined()
  })
  test('a database whose status names no certificate is shown with its login and no ConfigMap', async () => {
    made('orders', 'shop', { caConfigMap: undefined })
    expect(await peat('show', 'orders')).toBe(0)
    expect(lines.join('\n')).toContain('login: Secret orders-login')
    expect(lines.join('\n')).not.toContain('peat-ca')
  })
  test('ca <db> with no certificate named says why, whatever else the status says', async () => {
    made('orders', 'shop', { caConfigMap: undefined, message: 'ready: it sleeps until a client connects' })
    expect(await peat('ca', 'orders')).not.toBe(0)
    expect(lines.join('\n')).toContain('a ConfigMap peat-ca not of its making')
    expect(lines.join('\n')).toContain('ready: it sleeps until a client connects')
  })
  test('ca <db> reads the ConfigMap its status names, in its namespace', async () => {
    made('orders', 'shop', { caConfigMap: 'corp-ca' })
    k.put({ apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: 'corp-ca', namespace: 'shop' }, data: { 'ca.crt': 'the corp one' } })
    expect(await peat('ca', 'orders')).toBe(0)
    expect(lines.at(-1)).toBe('the corp one')
  })
})

describe('the options a user types', () => {
  test('an unknown option is refused, never ignored; -n<value> is read as kubectl reads it; an empty namespace is refused', async () => {
    made('orders', 'prod')
    expect(await peat('delete', 'orders', '--namespcae', 'prod', '--yes')).toBe(2)
    expect(lines.at(-1)).toBe('unknown option --namespcae (peat help lists them)')
    expect(await peat('delete', 'orders', '-nprod', '--yes')).toBe(0)
    expect(k.get(DB, 'databases', 'prod', 'orders')).toBeUndefined()
    expect(await peat('list', '-n', '')).toBe(2)
    expect(lines.at(-1)).toBe('-n needs a namespace, not an empty one')
    expect(await peat('show', 'x', '--yes=1')).toBe(2)
  })
  test('list -A -n prod lists prod only, as the other verbs take -n over -A', async () => {
    made('orders', 'prod'); made('lake', 'staging')
    expect(await peat('list', '-A', '-n', 'prod')).toBe(0)
    expect(lines).toEqual(['prod/orders  Ready  pg19  asleep  orders.db.example.com'])
  })
  test('a kubeconfig that cannot be read is said in one line', async () => {
    expect(await run(['list', '--kubeconfig', '/nowhere/at/all'], { out, everyMs: 5 })).toBe(1)
    expect(lines).toEqual(['peat: no kubeconfig at /nowhere/at/all: set KUBECONFIG, or log in to the cluster as kubectl would'])
  })
})

describe('reading', () => {
  test('list, show, url and ca', async () => {
    made('orders')
    k.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'orders-login', namespace: 'shop' }, data: { url: Buffer.from('postgresql://app:pw@orders.db.example.com:5432/app?sslmode=verify-full').toString('base64') } })
    k.put({ apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: 'peat-ca', namespace: 'shop' }, data: { 'ca.crt': '-----BEGIN CERTIFICATE-----\nx\n-----END CERTIFICATE-----\n' } })
    expect(await peat('list')).toBe(0)
    expect(lines.at(-1)).toBe('shop/orders  Ready  pg19  asleep  orders.db.example.com')
    expect(await peat('show', 'orders')).toBe(0)
    expect(lines.at(-1)).toContain('login: Secret orders-login')
    expect(await peat('url', 'orders')).toBe(0)
    expect(lines.at(-1)).toBe('postgresql://app:pw@orders.db.example.com:5432/app?sslmode=verify-full')
    expect(await peat('ca')).toBe(0)
    expect(lines.at(-1)).toBe('-----BEGIN CERTIFICATE-----\nx\n-----END CERTIFICATE-----')
  })
  test('show tells an awake database its memory step, and when its compute needs more than the step\'s top, what becomes of it', async () => {
    made('orders', 'shop', { awake: true, memory: { request: '512Mi', limit: '1536Mi' }, step: { bottom: '0Mi', top: '1024Mi', sharedBuffers: '128MB', maxConnections: 100, next: 'it needed 1280Mi for 15 minutes, above the top of its step (1024Mi): it steps up next; waits for the end of the platform\'s quiet hours (02:30 to 08:30 America/Los_Angeles)' } })
    expect(await peat('show', 'orders')).toBe(0)
    expect(lines.join('\n')).toContain('  memory step 0Mi to 1024Mi: buffer 128MB, 100 connections; its memory now 1536Mi')
    expect(lines.join('\n').split('\n').at(-1)).toBe('  it needed 1280Mi for 15 minutes, above the top of its step (1024Mi): it steps up next; waits for the end of the platform\'s quiet hours (02:30 to 08:30 America/Los_Angeles)')
    // asleep: nothing of a compute that is not there
    made('quiet', 'shop', { awake: false, step: { bottom: '0Mi', top: '1024Mi', sharedBuffers: '128MB', maxConnections: 100 } })
    lines = []
    expect(await peat('show', 'quiet')).toBe(0)
    expect(lines.join('\n')).not.toContain('memory step')
  })
  test('status and retry, on the Platform', async () => {
    k.put({ apiVersion: DB, kind: 'Platform', metadata: { name: 'peat' }, spec: { release: 'release-2026-12-15' }, status: { phase: 'Halted', release: 'release-2026-12-01', survives: "one machine's loss", message: 'halted', pieces: [{ kind: 'Deployment', namespace: 'peat', name: 'storage-controller', release: 'release-2026-12-15', ready: true }], upgrade: { halted: { step: 'pageserver-w1', reason: 'a secondary is not warm' } } } })
    expect(await peat('status')).toBe(0)
    expect(lines.join('\n')).toContain('peat: Halted, release release-2026-12-15 (running release-2026-12-01)')
    expect(lines.join('\n')).toContain('halted at pageserver-w1: a secondary is not warm')
    expect(await peat('retry')).toBe(0)
    expect(k.get(DB, 'platforms', null, 'peat').spec.requests.retry).toBe('2026-12-01T12:00:00.000Z')
  })
  test('status says how many ports are taken, warns of the size a platform is supported with long before the ports run out, and says each step past it', async () => {
    const said = async (used: number) => {
      lines = []
      k.put({ apiVersion: DB, kind: 'Platform', metadata: { name: 'peat' }, spec: { release: 'release-2026-12-15' }, status: { phase: 'Ready', release: 'release-2026-12-15', routePorts: { used, total: 17758 } } })
      expect(await peat('status')).toBe(0)
      return lines.slice(1).join('\n')
    }
    expect(await said(3999)).toBe('  gateway ports: 3999 of 17758 taken (one for each database, replica and branch; a platform is supported with 5000 of them)')
    expect(await said(4000)).toContain('near what a platform is supported with')
    expect(await said(5000)).toContain('near what a platform is supported with')
    expect(await said(5001)).toContain('more than a platform is supported with')
    expect(await said(9000)).toContain('more than a platform is supported with')
    expect(await said(9001)).toContain('more than 9000: the operator can stop')
    expect(await said(14206)).not.toContain('running out')
    expect(await said(14207)).toContain('the ports are running out: 3551 left')
  })
  test('status says so when the operator has not checked for minutes: a Ready that is old is the last it saw', async () => {
    const platform = (checkedAt: string) => ({ apiVersion: DB, kind: 'Platform', metadata: { name: 'peat' }, spec: { release: 'release-2026-12-15' }, status: { phase: 'Ready', release: 'release-2026-12-15', survives: "one machine's loss", message: 'every piece is ready', checkedAt } })
    k.put(platform(new Date(Date.now() - 20_000).toISOString()))
    expect(await peat('status')).toBe(0)
    expect(lines.join('\n')).not.toContain('last checked')
    lines = []
    k.put(platform(new Date(Date.now() - 12 * 60_000).toISOString()))
    expect(await peat('status')).toBe(0)
    expect(lines.join('\n')).toContain('last checked')
    expect(lines.join('\n')).toContain('12 min ago): no pass of the operator has ended since: it is not running, cannot reach the cluster, or its passes keep failing')
    // a status from before the field existed says nothing of it
    lines = []
    k.put({ ...platform('x'), status: { phase: 'Ready', release: 'release-2026-12-15', message: 'every piece is ready' } })
    expect(await peat('status')).toBe(0)
    expect(lines.join('\n')).not.toContain('last checked')
  })
})
