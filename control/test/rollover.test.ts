import { describe, expect, test } from 'bun:test'
import {
  allowsUnlogged, AUTOMATIC_EVERY_MS, conninfoOf, databasesFrom, DATABASES_SQL, psqlCommand, UNLOGGED_SQL, unloggedFrom, currentDuringRollover, DEFAULT_ROLLOVER_SETTINGS, failuresToday, faultFor, isStandbyPod, platformStop, quietFrom, ROLL_LABEL, rolloverHandles, type RolloverFacts, rolloverExecPods, rolloverOwns, rolloverSettingsOf, type RolloverStatus,
  rolloverVerdict, SETTINGS_ANNOTATION, settingsStamp, staleReason, standbyAnswer, withoutComments,
} from '../src/rollover'

const NOW = Date.parse('2026-12-12T12:00:00Z')
const facts = (over: Partial<RolloverFacts> = {}): RolloverFacts => ({
  now: NOW, settings: DEFAULT_ROLLOVER_SETTINGS, quiet: [], restartHours: [], status: undefined, command: false, stepUp: false, stale: null, busyNodes: new Set(), node: 'machine-1', ...over,
})
const standby = (id = 'r-aaaaaaaaaaaa') => ({ metadata: { name: 'compute-orders-new', labels: { [ROLL_LABEL]: id } } })
const old = { metadata: { name: 'compute-orders-old', labels: {} } }

describe('the standby of a rollover is told apart from the compute', () => {
  const under: RolloverStatus = { id: 'r-aaaaaaaaaaaa', phase: 'preparing', oldPod: 'compute-orders-old' }
  test('a pod with the rollover\'s label is a standby while the rollover is under way, never the old compute, and never once it ended', () => {
    expect(isStandbyPod(standby(), under)).toBe(true)
    expect(isStandbyPod(standby(), { ...under, phase: 'switching' })).toBe(true)
    expect(isStandbyPod(old, under)).toBe(false)
    expect(isStandbyPod(standby(), { ...under, phase: 'done', completed: 'r-aaaaaaaaaaaa' })).toBe(false)
    expect(isStandbyPod(standby(), { ...under, phase: 'failed' })).toBe(false)
    expect(isStandbyPod(standby('r-bbbbbbbbbbbb'), under)).toBe(false)
    expect(isStandbyPod(standby(), undefined)).toBe(false)
  })
  test('the compute reconciler leaves to the rollover the standby and, while it switches, the old compute', () => {
    expect(rolloverOwns(standby(), under)).toBe(true)
    expect(rolloverOwns(old, under)).toBe(false)
    expect(rolloverOwns(old, { ...under, phase: 'switching' })).toBe(true)
    expect(rolloverOwns(old, { ...under, phase: 'done' })).toBe(false)
  })
  test('the old compute is never current once the switch begins; the standby never is; everything else is', () => {
    expect(currentDuringRollover(old, under)).toBe(true)
    expect(currentDuringRollover(old, { ...under, phase: 'switching' })).toBe(false)
    expect(currentDuringRollover(standby(), under)).toBe(false)
    expect(currentDuringRollover(standby(), { ...under, phase: 'done', completed: under.id })).toBe(true)
    expect(currentDuringRollover(old, undefined)).toBe(true)
  })
})

describe('what a pod made for a rollover starts from: never the primary spec unless its rollover ended with it serving', () => {
  const r = (over: Partial<RolloverStatus>): RolloverStatus => ({ id: 'r-aaaaaaaaaaaa', phase: 'preparing', ...over })
  test('its own spec while its rollover is under way, the stored one once it served, nothing in any other case', () => {
    expect(standbyAnswer('r-aaaaaaaaaaaa', r({}))).toBe('standby')
    expect(standbyAnswer('r-aaaaaaaaaaaa', r({ phase: 'switching' }))).toBe('standby')
    expect(standbyAnswer('r-aaaaaaaaaaaa', r({ phase: 'done', completed: 'r-aaaaaaaaaaaa' }))).toBe('primary')
    // a later rollover does not make an earlier one's pod a primary again, and a rollover put back never does: two writers would follow
    expect(standbyAnswer('r-aaaaaaaaaaaa', r({ id: 'r-bbbbbbbbbbbb', completed: 'r-aaaaaaaaaaaa' }))).toBe('primary')
    expect(standbyAnswer('r-aaaaaaaaaaaa', r({ phase: 'failed' }))).toBe('hold')
    expect(standbyAnswer('r-aaaaaaaaaaaa', r({ phase: 'waiting' }))).toBe('hold')
    expect(standbyAnswer('r-aaaaaaaaaaaa', r({ id: 'r-bbbbbbbbbbbb' }))).toBe('hold')
    expect(standbyAnswer('r-aaaaaaaaaaaa', undefined)).toBe('hold')
  })
  test('a drill\'s fault holds the standby', () => {
    expect(standbyAnswer('r-aaaaaaaaaaaa', r({}), 'standby-stuck')).toBe('hold')
    expect(standbyAnswer('r-aaaaaaaaaaaa', r({}), 'promote')).toBe('standby')
  })
})

describe('when a rollover starts, and what stops it', () => {
  test('a person\'s request starts it at once', () => {
    expect(rolloverVerdict(facts({ command: true }))).toMatchObject({ kind: 'start', trigger: 'command' })
    expect(rolloverVerdict(facts({ command: true, status: { failures: 5, failuresSince: new Date(NOW - 1000).toISOString(), phase: 'stopped' } }))).toMatchObject({ kind: 'start' })
  })
  test('nothing asks: nothing happens; one under way is left to itself', () => {
    expect(rolloverVerdict(facts())).toEqual({ kind: 'none' })
    expect(rolloverVerdict(facts({ command: true, status: { phase: 'preparing', id: 'r-aaaaaaaaaaaa' } }))).toEqual({ kind: 'none' })
  })
  test('the owner\'s larger size starts one when the guards allow', () => {
    expect(rolloverVerdict(facts({ stepUp: true }))).toMatchObject({ kind: 'start', trigger: 'step' })
  })
  test('the quiet hours hold the platform\'s own doing (a stale compute) and nothing a person asked for: a request and an owner\'s resize go at once, whatever the hour', () => {
    const quiet = [{ start: '11:00', end: '13:00' }]
    expect(rolloverVerdict(facts({ command: true, quiet }))).toMatchObject({ kind: 'start', trigger: 'command' })
    expect(rolloverVerdict(facts({ stepUp: true, quiet }))).toMatchObject({ kind: 'start', trigger: 'step' })
    const v = rolloverVerdict(facts({ stale: 'its image is old', quiet, restartHours: quiet }))
    expect(v).toMatchObject({ kind: 'wait' })
    expect((v as any).message).toContain('quiet hours (11:00 to 13:00 UTC)')
    expect(rolloverVerdict(facts({ stale: 'its image is old', quiet: [{ start: '01:00', end: '02:00' }], restartHours: [{ start: '11:00', end: '13:00' }] }))).toMatchObject({ kind: 'start', trigger: 'release' })
  })
  test('one rollover on a machine at a time', () => {
    const v = rolloverVerdict(facts({ command: true, busyNodes: new Set(['machine-1']) }))
    expect(v).toMatchObject({ kind: 'wait' })
    expect((v as any).message).toContain('machine-1')
    expect(rolloverVerdict(facts({ command: true, busyNodes: new Set(['machine-2']) }))).toMatchObject({ kind: 'start' })
  })
  test('three failures in a day stop a database\'s automatic rollovers until a person asks: the stop does not age out', () => {
    const failed = (ago: number): RolloverStatus => ({ phase: 'failed', failures: 3, failuresSince: new Date(NOW - ago).toISOString() })
    const v = rolloverVerdict(facts({ stepUp: true, status: failed(3_600_000) }))
    expect(v).toMatchObject({ kind: 'stopped' })
    expect((v as any).message).toContain('until a person asks')
    expect(rolloverVerdict(facts({ stale: 'old', status: failed(3_600_000) }))).toMatchObject({ kind: 'stopped' })
    // a day later the count has aged out, but the stop is the status's own and stays
    expect(rolloverVerdict(facts({ stepUp: true, status: { phase: 'stopped', message: 'stopped: 3 rollovers failed', failures: 3, failuresSince: new Date(NOW - 25 * 3_600_000).toISOString() } }))).toMatchObject({ kind: 'stopped' })
    // a person's request is taken, and starts a rollover: only one that ends well clears the stop (the status's stoppedAt stays through a start and a put-off, and the next automatic verdict is still the stop)
    expect(rolloverVerdict(facts({ command: true, status: { phase: 'stopped' } }))).toMatchObject({ kind: 'start' })
    const afterPutOff: RolloverStatus = { phase: 'waiting', stoppedAt: new Date(NOW - 5 * 86_400_000).toISOString(), message: 'put off: no room' }
    expect(rolloverVerdict(facts({ stepUp: true, status: afterPutOff }))).toMatchObject({ kind: 'stopped' })
    expect(rolloverVerdict(facts({ stepUp: true, status: { ...afterPutOff, stoppedAt: undefined } }))).toMatchObject({ kind: 'start' })
    expect(failuresToday(failed(3_600_000), NOW)).toBe(3)
    expect(failuresToday(failed(25 * 3_600_000), NOW)).toBe(0)
    expect(failuresToday({ failures: 2 }, NOW)).toBe(0)
  })
  test('every automatic rollover on the platform stops when the switch failed on three databases, and only the operator\'s resumeAfter clears it', () => {
    const at = (min: number) => new Date(NOW - min * 60_000).toISOString()
    const db = (name: string, r: RolloverStatus) => ({ metadata: { name }, status: { rollover: r } })
    const failed = (name: string, min: number) => db(name, { phase: 'failed', kind: 'release', endedAt: at(min), switchFailedAt: at(min) })
    expect(platformStop([failed('a', 3), failed('b', 2), failed('c', 1)])).toMatchObject({ databases: ['a', 'b', 'c'] })
    expect(platformStop([failed('a', 3), failed('b', 2)])).toBeNull()
    // the same database failing again is one database
    expect(platformStop([failed('a', 3), db('a', { phase: 'failed', kind: 'release', endedAt: at(1), switchFailedAt: at(1) }), failed('b', 2)])).toBeNull()
    // a rollover that ended well after them, a person's too, on another database or on their own, clears nothing: the failure of a switch is kept
    expect(platformStop([failed('a', 4), failed('b', 3), failed('c', 2), db('d', { phase: 'done', kind: 'command', endedAt: at(1) })])).not.toBeNull()
    expect(platformStop([db('a', { phase: 'done', kind: 'command', endedAt: at(1), switchFailedAt: at(4) }), failed('b', 3), failed('c', 2)])).not.toBeNull()
    // a database whose rollover never failed at its switch (a check, a put-off, a standby that was not made) is not counted, whatever its phase
    expect(platformStop([db('a', { phase: 'failed', kind: 'release', endedAt: at(3) }), failed('b', 2), failed('c', 1)])).toBeNull()
    // the operator clears it: failures before computes.rollover.resumeAfter are not counted
    const three = [failed('a', 3), failed('b', 2), failed('c', 1)]
    expect(platformStop(three, NOW - 90_000)).toBeNull()
    expect(platformStop(three, NOW - 600_000)!.message).toContain('computes.rollover.resumeAfter')
    // three new failures after it stop the platform again
    expect(platformStop([...three, failed('d', 0.5)], NOW - 90_000)).toBeNull()
    expect(platformStop([failed('c', 1), failed('d', 0.5), failed('e', 0.4)], NOW - 90_000)).not.toBeNull()
    // it holds every automatic start; a person's goes on
    const stop = platformStop(three)!.message
    expect(rolloverVerdict(facts({ stepUp: true, platformStop: stop }))).toMatchObject({ kind: 'wait', message: stop })
    expect(rolloverVerdict(facts({ command: true, platformStop: stop }))).toMatchObject({ kind: 'start' })
  })
  test('an owner can opt a database out of automatic rollovers, and a database rolled in the last hour is not rolled again by itself', () => {
    expect(rolloverVerdict(facts({ stepUp: true, optOut: true }))).toEqual({ kind: 'none' })
    expect(rolloverVerdict(facts({ stale: 'old', optOut: true }))).toEqual({ kind: 'none' })
    expect(rolloverVerdict(facts({ command: true, optOut: true }))).toMatchObject({ kind: 'start' })
    const done = (ago: number, kind: 'step' | 'command' = 'step'): RolloverStatus => ({ phase: 'done', kind, endedAt: new Date(NOW - ago).toISOString() })
    expect(rolloverVerdict(facts({ stepUp: true, status: done(AUTOMATIC_EVERY_MS - 60_000) }))).toEqual({ kind: 'none' })
    expect(rolloverVerdict(facts({ stepUp: true, status: done(AUTOMATIC_EVERY_MS + 60_000) }))).toMatchObject({ kind: 'start' })
    expect(rolloverVerdict(facts({ command: true, status: done(1000) }))).toMatchObject({ kind: 'start' })
    // a person's own rollover an hour ago at most does not hold the one the owner's resize starts
    expect(rolloverVerdict(facts({ stepUp: true, status: done(60_000, 'command') }))).toMatchObject({ kind: 'start', trigger: 'step' })
    expect(rolloverHandles({ spec: { rollover: { automatic: false } } })).toBe(false)
    expect(rolloverHandles({ status: { rollover: { unlogged: 2 } } })).toBe(false)
    expect(rolloverHandles({ spec: {}, status: {} })).toBe(true)
  })
  test('a failed or put-off stale compute is tried again after the put-off, not a day after it was first seen again', () => {
    const first = new Date(NOW - 26 * 3_600_000).toISOString()
    const putOff = (until: number): RolloverStatus => ({ phase: 'waiting', message: 'put off: no room', staleSince: first, putOffUntil: new Date(until).toISOString() })
    expect(rolloverVerdict(facts({ stale: 'old', status: putOff(NOW + 600_000) }))).toMatchObject({ kind: 'wait', until: NOW + 600_000 })
    expect(rolloverVerdict(facts({ stale: 'old', status: putOff(NOW - 1) }))).toMatchObject({ kind: 'start', trigger: 'release' })
  })
  test('a drill\'s fault is read from the control layer\'s own setting, for a database of that name that begins drill, and a fault that is not listed is none', () => {
    expect(faultFor('drill-roll=promote', 'drill-roll')).toBe('promote')
    expect(faultFor('drill-roll=promote', 'drill-other')).toBeUndefined()
    expect(faultFor('orders=promote', 'orders')).toBeUndefined()
    expect(faultFor('drill-roll=exit', 'drill-roll')).toBeUndefined()
    expect(faultFor('', 'drill-roll')).toBeUndefined()
    expect(faultFor(undefined, 'drill-roll')).toBeUndefined()
  })
  test('the unlogged tables that hold rows are the lines of the query that end in t', () => {
    expect(unloggedFrom('public.a|t\npublic.b|f\n"my table"|t\n')).toBe(2)
    expect(unloggedFrom('')).toBe(0)
    // the check does not wait for a table a tenant holds locked: a lock wait of 2 s and a statement of 10 s, set before the first query
    expect(UNLOGGED_SQL.indexOf("lock_timeout = '2s'")).toBeGreaterThanOrEqual(0)
    expect(UNLOGGED_SQL.indexOf("lock_timeout")).toBeLessThan(UNLOGGED_SQL.indexOf('exists('))
    expect(UNLOGGED_SQL).toContain("statement_timeout = '10s'")
  })
  test('a database name is a name, never a connection string: psql is asked for it as dbname=\'...\' with the quote and the backslash escaped, and the names come back from hex whatever they hold', () => {
    expect(conninfoOf('app')).toBe("dbname='app'")
    expect(conninfoOf('a=b host=evil')).toBe("dbname='a=b host=evil'")
    expect(conninfoOf("it's")).toBe("dbname='it\\'s'")
    expect(conninfoOf('back\\slash')).toBe("dbname='back\\\\slash'")
    expect(conninfoOf('postgresql://x/y')).toBe("dbname='postgresql://x/y'")
    expect(psqlCommand('a=b')[psqlCommand('a=b').indexOf('-d') + 1]).toBe("dbname='a=b'")
    expect(DATABASES_SQL).toContain("encode(convert_to(datname, 'UTF8'), 'hex')")
    const hex = (n: string) => Buffer.from(n).toString('hex')
    expect(databasesFrom(`${hex('app')}\n${hex('two\nlines')}\n${hex("we=ird'db")}\n`)).toEqual(['app', 'two\nlines', "we=ird'db"])
    expect(databasesFrom('')).toEqual([])
  })
  test('a person says to go ahead with unlogged tables by a word after the request', () => {
    expect(allowsUnlogged('2026-12-12T12:00:00.000Z unlogged')).toBe(true)
    expect(allowsUnlogged('2026-12-12T12:00:00.000Z')).toBe(false)
    expect(allowsUnlogged(undefined)).toBe(false)
  })
  test('a put-off rollover waits for its time; a person\'s request does not', () => {
    const status: RolloverStatus = { phase: 'waiting', message: 'put off: a transaction has been open for 30 s', putOffUntil: new Date(NOW + 600_000).toISOString() }
    expect(rolloverVerdict(facts({ stepUp: true, status }))).toMatchObject({ kind: 'wait', until: NOW + 600_000 })
    expect(rolloverVerdict(facts({ stepUp: true, status: { ...status, putOffUntil: new Date(NOW - 1).toISOString() } }))).toMatchObject({ kind: 'start' })
    expect(rolloverVerdict(facts({ command: true, status }))).toMatchObject({ kind: 'start' })
  })
  test('a stale compute is rolled inside the restart hours when there are some, else a day after it was first seen', () => {
    const inside = [{ start: '11:00', end: '13:00' }], outside = [{ start: '01:00', end: '02:00' }]
    expect(rolloverVerdict(facts({ stale: 'its image is old', restartHours: inside }))).toMatchObject({ kind: 'start', trigger: 'release' })
    expect(rolloverVerdict(facts({ stale: 'its image is old', restartHours: outside }))).toMatchObject({ kind: 'wait', staleSince: NOW })
    // no hours: first seen now, so a day away; first seen a day ago, so now
    const first = rolloverVerdict(facts({ stale: 'its image is old' }))
    expect(first).toMatchObject({ kind: 'wait', staleSince: NOW })
    expect(rolloverVerdict(facts({ stale: 'its image is old', status: { staleSince: new Date(NOW - 23 * 3_600_000).toISOString() } }))).toMatchObject({ kind: 'wait' })
    expect(rolloverVerdict(facts({ stale: 'its image is old', status: { staleSince: new Date(NOW - 25 * 3_600_000).toISOString() } }))).toMatchObject({ kind: 'start', trigger: 'release' })
  })
  test('rollovers switched off: nothing starts by itself, a person\'s request still does', () => {
    const settings = { ...DEFAULT_ROLLOVER_SETTINGS, enabled: false }
    expect(rolloverVerdict(facts({ settings, stepUp: true, stale: 'x' }))).toEqual({ kind: 'none' })
    expect(rolloverVerdict(facts({ settings, command: true }))).toMatchObject({ kind: 'start' })
  })
})

describe('stale: a compute made from other settings than the platform\'s now', () => {
  const pod = (image: string, stamp?: string) => ({ spec: { containers: [{ name: 'compute', image }] }, metadata: { annotations: stamp === undefined ? {} : { [SETTINGS_ANNOTATION]: stamp } } })
  test('its image, its settings stamp, and a stamp that was never recorded', () => {
    const now = { image: 'compute:2', stamp: 'aaaa' }
    expect(staleReason(pod('compute:2', 'aaaa'), now)).toBeNull()
    expect(staleReason(pod('compute:1', 'aaaa'), now)).toContain('compute:1')
    expect(staleReason(pod('compute:2', 'bbbb'), now)).toContain('settings')
    expect(staleReason(pod('compute:2'), now)).toContain('before its settings were recorded')
  })
  test('the stamp changes with any setting it is made from and with nothing else', () => {
    expect(settingsStamp({ a: 1, b: { c: 2 } })).toBe(settingsStamp({ b: { c: 2 }, a: 1 }))
    expect(settingsStamp({ a: 1 })).not.toBe(settingsStamp({ a: 2 }))
  })
})

describe('the quiet moment, read from Postgres', () => {
  test('sessions and the age of the oldest open transaction', () => {
    expect(quietFrom('3|1200\n')).toEqual({ sessions: 3, oldestMs: 1200 })
    expect(quietFrom('0|0')).toEqual({ sessions: 0, oldestMs: 0 })
    expect(quietFrom('')).toBeNull()
    expect(quietFrom('psql: error')).toBeNull()
  })
  test('comment lines are taken out of the settings promote is given', () => {
    expect(withoutComments("a=1\n# peat: the local cache follows the memory\nb='x # y'\n")).toBe("a=1\nb='x # y'\n")
  })
})

describe('the exec the operator grants a rollover', () => {
  const pods = [
    { name: 'compute-orders-old', labels: { app: 'peat-compute', compute: 'orders' }, deleting: false },
    { name: 'compute-orders-new', labels: { app: 'peat-compute', compute: 'orders' }, deleting: false },
    { name: 'compute-other-x', labels: { app: 'peat-compute', compute: 'other' }, deleting: false },
    { name: 'compute-orders-gone', labels: { app: 'peat-compute', compute: 'orders' }, deleting: true },
  ]
  const db = (rollover: RolloverStatus) => ({ metadata: { name: 'orders' }, status: { rollover } })
  test('the old compute and its standby, while the rollover is under way; another database\'s pod and a pod on its way out never', () => {
    const r: RolloverStatus = { id: 'r-aaaaaaaaaaaa', phase: 'preparing', pods: ['compute-orders-old', 'compute-orders-new', 'compute-other-x', 'compute-orders-gone', 'nope'] }
    expect(rolloverExecPods(db(r), pods)).toEqual(['compute-orders-new', 'compute-orders-old'])
    expect(rolloverExecPods(db({ ...r, phase: 'done' }), pods)).toEqual([])
    expect(rolloverExecPods(db({ ...r, phase: 'failed' }), pods)).toEqual([])
    expect(rolloverExecPods({ metadata: { name: 'orders', deletionTimestamp: 'x' }, status: { rollover: r } }, pods)).toEqual([])
    expect(rolloverExecPods({ metadata: { name: 'orders' } }, pods)).toEqual([])
  })
})

describe('the settings, from the environment the operator hands the control layer', () => {
  test('defaults, and a value that is no duration or number is the default', () => {
    expect(rolloverSettingsOf({})).toEqual(DEFAULT_ROLLOVER_SETTINGS)
    expect(rolloverSettingsOf({ ROLLOVER_LONG_TRANSACTION: '10s', ROLLOVER_WAIT: '30s', ROLLOVER_PUT_OFF: '5m', ROLLOVER_FAILURES_PER_DAY: '5', ROLLOVER_STALE_AFTER: '48h', ROLLOVER_ENABLED: 'false', ROLLOVER_RESUME_AFTER: '2026-12-01T00:00:00Z' })).toEqual({ enabled: false, longTransactionMs: 10_000, waitMs: 30_000, putOffMs: 300_000, failuresPerDay: 5, staleAfterMs: 48 * 3_600_000, resumeAfter: Date.parse('2026-12-01T00:00:00Z') })
    expect(rolloverSettingsOf({ ROLLOVER_WAIT: 'soon', ROLLOVER_FAILURES_PER_DAY: 'many' })).toEqual(DEFAULT_ROLLOVER_SETTINGS)
  })
})
