import { describe, expect, test } from 'bun:test'
import {
  allowsUnlogged, AUTOMATIC_EVERY_MS, drainReason, PLATFORM_STOP_WINDOW_MS, resizeStuckReason, conninfoOf, databasesFrom, DATABASES_SQL, psqlCommand, UNLOGGED_SQL, unloggedFrom, currentDuringRollover, DEFAULT_ROLLOVER_SETTINGS, failuresToday, faultFor, isStandbyPod, platformStop, quietFrom, ROLL_LABEL, rolloverHandles, type RolloverFacts, rolloverExecPods, rolloverOwns, rolloverSettingsOf, type RolloverStatus,
  rolloverVerdict, waitText, SETTINGS_ANNOTATION, settingsStamp, staleReason, standbyAnswer, stepUpsToday, withoutComments,
} from '../src/rollover'
// (its own line, so that a change to the list above does not meet this one)
import { isLeftoverPod, isNotCompute } from '../src/rollover'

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

describe('a pod a rollover left behind is no compute, and never the one the loop waits for', () => {
  const under: RolloverStatus = { id: 'r-aaaaaaaaaaaa', phase: 'preparing', oldPod: 'compute-orders-old' }
  const ended = (over: Partial<RolloverStatus> = {}): RolloverStatus => ({ ...under, phase: 'waiting', ...over })
  const notReady = (id: string, name = 'compute-orders-surge') => ({ metadata: { name, labels: { [ROLL_LABEL]: id } }, status: { conditions: [{ type: 'Ready', status: 'False' }] } })
  const ready = (id: string) => ({ metadata: { name: 'compute-orders-new', labels: { [ROLL_LABEL]: id } }, status: { conditions: [{ type: 'Ready', status: 'True' }] } })
  test('the pod of a rollover that was put back, never Ready, is left behind: not a standby (its rollover is over), and the loop, the gateways and the compute reconciler treat it as no one\'s compute', () => {
    for (const r of [ended(), ended({ phase: 'failed' }), ended({ phase: 'stopped' }), ended({ id: 'r-bbbbbbbbbbbb' }), undefined]) {
      expect(isStandbyPod(notReady('r-aaaaaaaaaaaa'), r)).toBe(false)
      expect(isLeftoverPod(notReady('r-aaaaaaaaaaaa'), r)).toBe(true)
      expect(isNotCompute(notReady('r-aaaaaaaaaaaa'), r)).toBe(true)
      expect(rolloverOwns(notReady('r-aaaaaaaaaaaa'), r)).toBe(true)
      expect(currentDuringRollover(notReady('r-aaaaaaaaaaaa'), r)).toBe(false)
    }
  })
  test('never a pod that serves, one of the rollover under way, one the last finished rollover made, or one made by no rollover', () => {
    // under way: it is the standby (or the old compute), not a leftover
    expect(isLeftoverPod(notReady('r-aaaaaaaaaaaa'), under)).toBe(false)
    expect(isLeftoverPod(notReady('r-aaaaaaaaaaaa'), { ...under, phase: 'switching' })).toBe(false)
    // the last rollover that ended with its standby serving made the compute that is there now, and a pod of its template that starts again is the compute
    expect(isLeftoverPod(notReady('r-aaaaaaaaaaaa'), ended({ phase: 'done', completed: 'r-aaaaaaaaaaaa' }))).toBe(false)
    expect(isLeftoverPod(notReady('r-aaaaaaaaaaaa'), ended({ id: 'r-bbbbbbbbbbbb', completed: 'r-aaaaaaaaaaaa' }))).toBe(false)
    // Ready is serving: whatever label it carries (a status that was lost) it is never taken for a leftover
    expect(isLeftoverPod(ready('r-aaaaaaaaaaaa'), ended())).toBe(false)
    expect(isLeftoverPod(ready('r-aaaaaaaaaaaa'), undefined)).toBe(false)
    // a compute made by a start has no rollover's label
    expect(isLeftoverPod({ metadata: { name: 'compute-orders-x', labels: {} }, status: { conditions: [{ type: 'Ready', status: 'False' }] } }, ended())).toBe(false)
    expect(isLeftoverPod({ metadata: { name: 'compute-orders-x' } }, ended())).toBe(false)
  })
  test('the old compute of a rollover under way is not one, even when an earlier rollover\'s label is on it', () => {
    const olds = { metadata: { name: 'compute-orders-old', labels: { [ROLL_LABEL]: 'r-0000000000000' } }, status: { conditions: [{ type: 'Ready', status: 'True' }] } }
    expect(isNotCompute(olds, { ...under, completed: 'r-0000000000000' })).toBe(false)
    expect(isNotCompute(olds, under)).toBe(false)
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
  test('automatic rollovers that fall due together start one at a time across the platform (computes.rollover.concurrency, 1 by default): the others wait, and are not put off', () => {
    expect(DEFAULT_ROLLOVER_SETTINGS.concurrency).toBe(1)
    for (const due of [{ stepGrowth: 'it needed more than its step holds' }, { stale: 'its image is old', restartHours: [{ start: '11:00', end: '13:00' }] }, { stale: 'its image is old', status: { staleSince: new Date(NOW - 2 * 86_400_000).toISOString() } }] as Partial<RolloverFacts>[]) {
      expect(rolloverVerdict(facts({ ...due, underWay: 0 })), JSON.stringify(due)).toMatchObject({ kind: 'start' })
      const v = rolloverVerdict(facts({ ...due, underWay: 1 }))
      expect(v, JSON.stringify(due)).toMatchObject({ kind: 'wait' })
      expect((v as any).message).toContain('another rollover on the platform')
      expect((v as any).message).toContain('computes.rollover.concurrency')
      expect((v as any).until).toBeGreaterThan(NOW)
    }
    // a small concurrency a platform may set: the second runs beside the first, the third waits
    const two = { ...DEFAULT_ROLLOVER_SETTINGS, concurrency: 2 }
    expect(rolloverVerdict(facts({ stepGrowth: 'it needed more than its step holds', settings: two, underWay: 1 }))).toMatchObject({ kind: 'start' })
    expect(rolloverVerdict(facts({ stepGrowth: 'it needed more than its step holds', settings: two, underWay: 2 }))).toMatchObject({ kind: 'wait' })
    // facts that do not say how many are under way (a caller that does not count) hold nothing
    expect(rolloverVerdict(facts({ stepUp: true }))).toMatchObject({ kind: 'start' })
  })
  test('the owner\'s resize is not held by the platform\'s limit: a larger size and a size its machine cannot hold go at once, whoever is under way, as a person\'s do', () => {
    expect(rolloverVerdict(facts({ stepUp: true, underWay: 3 }))).toMatchObject({ kind: 'start', trigger: 'step' })
    expect(rolloverVerdict(facts({ resizeStuck: 'its new size does not fit its machine', underWay: 3 }))).toMatchObject({ kind: 'start', trigger: 'resize' })
    // a larger size with growth also saying it: still the owner's, not growth
    expect(rolloverVerdict(facts({ stepUp: true, stepGrowth: 'it needed more than its step holds', underWay: 3 }))).toMatchObject({ kind: 'start', trigger: 'step' })
    // but a rollover on its own machine is still waited for
    expect(rolloverVerdict(facts({ stepUp: true, underWay: 3, busyNodes: new Set(['machine-1']) }))).toMatchObject({ kind: 'wait' })
  })
  test('a person\'s request and a drain are not held by the others under way: one waits for no one but a rollover on its own machine', () => {
    expect(rolloverVerdict(facts({ command: true, underWay: 3 }))).toMatchObject({ kind: 'start', trigger: 'command' })
    expect(rolloverVerdict(facts({ drain: 'its machine machine-1 is cordoned (being emptied)', underWay: 3 }))).toMatchObject({ kind: 'start', trigger: 'drain' })
    expect(rolloverVerdict(facts({ command: true, underWay: 3, busyNodes: new Set(['machine-1']) }))).toMatchObject({ kind: 'wait' })
  })
  test('the platform\'s wait comes after the rest of the verdict, so that put-off, the stale clock and the stops keep meaning what they did', () => {
    // a put-off an earlier rollover left holds first, with its own message and time
    const putOff = { phase: 'waiting', message: 'put off: no room', putOffUntil: new Date(NOW + 600_000).toISOString() } as RolloverStatus
    expect(rolloverVerdict(facts({ stepUp: true, status: putOff, underWay: 1 }))).toMatchObject({ kind: 'wait', message: 'put off: no room', until: NOW + 600_000 })
    // a stale compute that is not yet due is told so, and its clock is kept, whoever is under way: the wait for the platform does not start it
    const aDay = { ...DEFAULT_ROLLOVER_SETTINGS, staleAfterMs: 86_400_000 }
    const early = rolloverVerdict(facts({ stale: 'its image is old', settings: aDay, underWay: 1 }))
    expect(early).toMatchObject({ kind: 'wait', staleSince: NOW })
    expect((early as any).message).toContain('rolled 24 h after it was first seen')
    // the stops are the database's and the platform's own, not a place in a queue
    expect(rolloverVerdict(facts({ stepUp: true, platformStop: 'every automatic rollover is stopped', underWay: 1 }))).toMatchObject({ kind: 'wait', message: 'every automatic rollover is stopped' })
    expect(rolloverVerdict(facts({ stepUp: true, status: { phase: 'stopped', stoppedAt: new Date(NOW - 1000).toISOString() }, underWay: 1 }))).toMatchObject({ kind: 'stopped' })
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
    expect(platformStop([failed('a', 3), failed('b', 2), failed('c', 1)], 0, NOW)).toMatchObject({ databases: ['a', 'b', 'c'] })
    expect(platformStop([failed('a', 3), failed('b', 2)], 0, NOW)).toBeNull()
    // the same database failing again is one database
    expect(platformStop([failed('a', 3), db('a', { phase: 'failed', kind: 'release', endedAt: at(1), switchFailedAt: at(1) }), failed('b', 2)], 0, NOW)).toBeNull()
    // a rollover that ended well after them, a person's too, on another database or on their own, clears nothing: the failure of a switch is kept
    expect(platformStop([failed('a', 4), failed('b', 3), failed('c', 2), db('d', { phase: 'done', kind: 'command', endedAt: at(1) })], 0, NOW)).not.toBeNull()
    expect(platformStop([db('a', { phase: 'done', kind: 'command', endedAt: at(1), switchFailedAt: at(4) }), failed('b', 3), failed('c', 2)], 0, NOW)).not.toBeNull()
    // a database whose rollover never failed at its switch (a check, a put-off, a standby that was not made) is not counted, whatever its phase
    expect(platformStop([db('a', { phase: 'failed', kind: 'release', endedAt: at(3) }), failed('b', 2), failed('c', 1)], 0, NOW)).toBeNull()
    // the operator clears it: failures before computes.rollover.resumeAfter are not counted
    const three = [failed('a', 3), failed('b', 2), failed('c', 1)]
    expect(platformStop(three, NOW - 90_000, NOW)).toBeNull()
    expect(platformStop(three, NOW - 600_000, NOW)!.message).toContain('computes.rollover.resumeAfter')
    // three new failures after it stop the platform again
    expect(platformStop([...three, failed('d', 0.5)], NOW - 90_000, NOW)).toBeNull()
    expect(platformStop([failed('c', 1), failed('d', 0.5), failed('e', 0.4)], NOW - 90_000, NOW)).not.toBeNull()
    // it holds every automatic start; a person's goes on
    const stop = platformStop(three, 0, NOW)!.message
    expect(rolloverVerdict(facts({ stepUp: true, platformStop: stop }))).toMatchObject({ kind: 'wait', message: stop })
    expect(rolloverVerdict(facts({ command: true, platformStop: stop }))).toMatchObject({ kind: 'start' })
  })
  test('the platform\'s stop ends a day after the last of its failures, so that failures months apart never stop it for ever; the operator can clear it sooner', () => {
    const db = (name: string, hours: number) => ({ metadata: { name }, status: { rollover: { phase: 'failed', kind: 'release', switchFailedAt: new Date(NOW - hours * 3_600_000).toISOString() } as RolloverStatus } })
    // three within a day stop it
    expect(platformStop([db('a', 20), db('b', 10), db('c', 1)], 0, NOW)).not.toBeNull()
    expect(platformStop([db('a', 20), db('b', 10), db('c', 1)], 0, NOW)!.message).toContain('within a day')
    // the oldest ages out of the window: two are left, and it ends
    expect(platformStop([db('a', 20), db('b', 10), db('c', 1)], 0, NOW + 5 * 3_600_000)).toBeNull()
    // three failures weeks apart were never a pattern
    expect(platformStop([db('a', 24 * 40), db('b', 24 * 20), db('c', 1)], 0, NOW)).toBeNull()
    expect(PLATFORM_STOP_WINDOW_MS).toBe(86_400_000)
  })
  test('a drain starts a rollover at once: the owner\'s opt-out, the quiet hours, the stops, the hour between two automatic rollovers and a put-off earlier than the drain\'s do not hold it', () => {
    const drain = 'its machine machine-1 is cordoned (being emptied)'
    const stopped: RolloverStatus = { phase: 'done', kind: 'release', endedAt: new Date(NOW - 60_000).toISOString(), stoppedAt: new Date(NOW - 5 * 86_400_000).toISOString(), failures: 3, failuresSince: new Date(NOW - 3_600_000).toISOString() }
    const quiet = [{ start: '11:00', end: '13:00', days: [] as string[] }]
    expect(rolloverVerdict(facts({ drain }))).toMatchObject({ kind: 'start', trigger: 'drain', why: drain })
    expect(rolloverVerdict(facts({ drain, optOut: true }))).toMatchObject({ kind: 'start', trigger: 'drain' })
    expect(rolloverVerdict(facts({ drain, platformStop: 'every automatic rollover is stopped' }))).toMatchObject({ kind: 'start', trigger: 'drain' })
    expect(rolloverVerdict(facts({ drain, status: stopped }))).toMatchObject({ kind: 'start', trigger: 'drain' })
    expect(rolloverVerdict(facts({ drain, quiet: quiet as any }))).toMatchObject({ kind: 'start', trigger: 'drain' })
    // without the drain the same facts do not start anything by themselves
    expect(rolloverVerdict(facts({ stepUp: true, status: stopped }))).toMatchObject({ kind: 'stopped' })
    // a put-off waits for its time, as for every automatic rollover (a drain is tried again after a minute), and one rollover on a machine at a time still holds
    expect(rolloverVerdict(facts({ drain, status: { phase: 'waiting', kind: 'drain', putOffUntil: new Date(NOW + 30_000).toISOString(), message: 'put off: no room' } }))).toMatchObject({ kind: 'wait', message: 'put off: no room' })
    // a put-off that another kind of rollover left (a release's, 15 minutes) is not the drain's own: it would hold the drain past its wait, and the compute would be evicted cold
    expect(rolloverVerdict(facts({ drain, status: { phase: 'waiting', kind: 'release', putOffUntil: new Date(NOW + 900_000).toISOString(), message: 'put off: a long transaction' } }))).toMatchObject({ kind: 'start', trigger: 'drain' })
    expect(rolloverVerdict(facts({ stepUp: true, status: { phase: 'waiting', kind: 'release', putOffUntil: new Date(NOW + 900_000).toISOString(), message: 'put off' } }))).toMatchObject({ kind: 'wait' })
    expect(rolloverVerdict(facts({ drain, busyNodes: new Set(['machine-1']) }))).toMatchObject({ kind: 'wait' })
    // a person's request beside a drain is the request
    expect(rolloverVerdict(facts({ drain, command: true }))).toMatchObject({ kind: 'start', trigger: 'command' })
  })
  test('a resize that does not fit the machine rolls the compute to one that does, at once and at any hour, and counts as an automatic rollover for the stops', () => {
    const resizeStuck = 'its new size does not fit its machine: Node didn\'t have enough resource: memory'
    expect(rolloverVerdict(facts({ resizeStuck }))).toMatchObject({ kind: 'start', trigger: 'resize' })
    expect(rolloverVerdict(facts({ resizeStuck, quiet: [{ start: '11:00', end: '13:00', days: [] }] as any }))).toMatchObject({ kind: 'start', trigger: 'resize' })
    expect(rolloverVerdict(facts({ resizeStuck, platformStop: 'stopped' }))).toMatchObject({ kind: 'wait', message: 'stopped' })
    expect(rolloverVerdict(facts({ resizeStuck, optOut: true }))).toEqual({ kind: 'none' })
  })
  test('what a drain is: a cordoned machine, or one tainted by a tool that is about to remove it; never a taint a person put for their own reasons, nor a condition Kubernetes put', () => {
    const node = (spec: Record<string, unknown>) => ({ metadata: { name: 'machine-1' }, spec })
    expect(drainReason(node({}))).toBeNull()
    expect(drainReason(undefined)).toBeNull()
    expect(drainReason(node({ unschedulable: true }))).toBe('its machine machine-1 is cordoned (being emptied)')
    expect(drainReason(node({ taints: [{ key: 'ToBeDeletedByClusterAutoscaler', value: '1', effect: 'NoSchedule' }] }))).toContain('is tainted ToBeDeletedByClusterAutoscaler')
    expect(drainReason(node({ taints: [{ key: 'karpenter.sh/disrupted', effect: 'NoSchedule' }] }))).toContain('karpenter.sh/disrupted')
    // a compute that tolerates the taint is not being emptied by it
    expect(drainReason(node({ taints: [{ key: 'karpenter.sh/disrupted', effect: 'NoSchedule' }] }), [{ key: 'karpenter.sh/disrupted', operator: 'Exists' }])).toBeNull()
    // "nothing new here" is not "go": a taint of a person's, the platform's own, and the conditions Kubernetes puts, leave the compute where it is
    expect(drainReason(node({ taints: [{ key: 'example.com/gpu', value: 'true', effect: 'NoSchedule' }] }))).toBeNull()
    expect(drainReason(node({ taints: [{ key: 'peat.zabaca.com/dead', effect: 'NoSchedule' }] }))).toBeNull()
    expect(drainReason(node({ taints: [{ key: 'node.kubernetes.io/not-ready', effect: 'NoExecute' }] }))).toBeNull()
    // NoExecute ends the pod at once, with no budget to wait for: nothing can be ready before it
    expect(drainReason(node({ taints: [{ key: 'ToBeDeletedByClusterAutoscaler', effect: 'NoExecute' }] }))).toBeNull()
  })
  test('a resize is stuck when the kubelet says it can never fit; one that waits for room, or went well, is not', () => {
    const pod = (c: Record<string, unknown>) => ({ status: { conditions: [{ type: 'PodResizePending', status: 'True', ...c }] } })
    expect(resizeStuckReason(pod({ reason: 'Infeasible', message: 'Node didn\'t have enough capacity: memory, requested: 9, capacity: 8' }))).toContain('does not fit its machine: Node')
    expect(resizeStuckReason(pod({ reason: 'Deferred', message: 'waits' }))).toBeNull()
    expect(resizeStuckReason({ status: { conditions: [] } })).toBeNull()
    expect(resizeStuckReason(undefined)).toBeNull()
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
  test('a stale compute is rolled inside the restart hours when there are some, else at once, or `staleAfter` after it was first seen when that is set', () => {
    const inside = [{ start: '11:00', end: '13:00' }], outside = [{ start: '01:00', end: '02:00' }]
    expect(rolloverVerdict(facts({ stale: 'its image is old', restartHours: inside }))).toMatchObject({ kind: 'start', trigger: 'release' })
    expect(rolloverVerdict(facts({ stale: 'its image is old', restartHours: outside }))).toMatchObject({ kind: 'wait', staleSince: NOW })
    // no hours and the default: first seen now, so now
    expect(DEFAULT_ROLLOVER_SETTINGS.staleAfterMs).toBe(0)
    expect(rolloverVerdict(facts({ stale: 'its image is old' }))).toMatchObject({ kind: 'start', trigger: 'release' })
    expect(rolloverVerdict(facts({ stale: 'its image is old', status: { staleSince: new Date(NOW - 5_000).toISOString() } }))).toMatchObject({ kind: 'start', trigger: 'release' })
    // no hours and a day set: first seen now, so a day away; first seen a day ago, so now
    const aDay = { ...DEFAULT_ROLLOVER_SETTINGS, staleAfterMs: 86_400_000 }
    expect(rolloverVerdict(facts({ stale: 'its image is old', settings: aDay }))).toMatchObject({ kind: 'wait', staleSince: NOW })
    expect(rolloverVerdict(facts({ stale: 'its image is old', settings: aDay, status: { staleSince: new Date(NOW - 23 * 3_600_000).toISOString() } }))).toMatchObject({ kind: 'wait' })
    expect(rolloverVerdict(facts({ stale: 'its image is old', settings: aDay, status: { staleSince: new Date(NOW - 25 * 3_600_000).toISOString() } }))).toMatchObject({ kind: 'start', trigger: 'release' })
  })
  test('an immediate rollover keeps the stops that are not about time: the quiet hours when the platform sets them, a machine another rollover uses, and one at a time across the platform', () => {
    const stale = { stale: 'its image is old' }
    expect(rolloverVerdict(facts({ ...stale, quiet: [{ start: '11:00', end: '13:00' }] }))).toMatchObject({ kind: 'wait', message: expect.stringContaining('quiet hours') })
    expect(rolloverVerdict(facts({ ...stale, quiet: [{ start: '01:00', end: '02:00' }] }))).toMatchObject({ kind: 'start' })
    expect(rolloverVerdict(facts({ ...stale, busyNodes: new Set(['machine-1']) }))).toMatchObject({ kind: 'wait' })
    expect(rolloverVerdict(facts({ ...stale, underWay: 1 }))).toMatchObject({ kind: 'wait', message: expect.stringContaining('computes.rollover.concurrency') })
  })
  test('the wait of a stale compute is told in the unit it was set in', () => {
    expect(waitText(86_400_000)).toBe('24 h')
    expect(waitText(3_600_000)).toBe('1 h')
    expect(waitText(5_400_000)).toBe('90 min')
    expect(waitText(30_000)).toBe('30 s')
    const early = (ms: number) => String((rolloverVerdict(facts({ stale: 'its image is old', settings: { ...DEFAULT_ROLLOVER_SETTINGS, staleAfterMs: ms } })) as any).message)
    expect(early(5_400_000)).toBe('stale (its image is old): rolled 90 min after it was first seen')
    expect(early(48 * 3_600_000)).toContain('rolled 48 h after')
    expect(early(0)).not.toContain('after it was first seen')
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

describe('the step-up by growth: a database whose memory need passed the top of its step', () => {
  const growth = 'it needed 1280Mi for 15 minutes, above the top of its step (1024Mi), and its most allows a higher one'
  const quiet = [{ start: '11:00', end: '13:00' }]
  test('it starts as a step, marked as a growth, outside the quiet hours', () => {
    expect(rolloverVerdict(facts({ stepGrowth: growth }))).toEqual({ kind: 'start', trigger: 'step', why: growth, growth: true })
  })
  test('the owner\'s own change of size is not a growth: it goes inside the quiet hours, as a person\'s resize does', () => {
    expect(rolloverVerdict(facts({ stepUp: true, stepGrowth: growth, quiet }))).toMatchObject({ kind: 'start', trigger: 'step' })
    expect(rolloverVerdict(facts({ stepUp: true, stepGrowth: growth, quiet }))).not.toHaveProperty('growth')
  })
  test('a growth waits out the quiet hours, as the option says', () => {
    expect(rolloverVerdict(facts({ stepGrowth: growth, quiet }))).toMatchObject({ kind: 'wait' })
    expect(rolloverVerdict(facts({ stepGrowth: growth, quiet: [{ start: '01:00', end: '02:00' }] }))).toMatchObject({ kind: 'start', growth: true })
  })
  test('one automatic rollover an hour, the stops, the platform\'s stop, the owner\'s opt-out and a machine another rollover holds all hold it', () => {
    const done = (ago: number, kind = 'release'): RolloverStatus => ({ phase: 'done', kind: kind as any, endedAt: new Date(NOW - ago).toISOString() })
    expect(rolloverVerdict(facts({ stepGrowth: growth, status: done(60_000) }))).toEqual({ kind: 'none' })
    expect(rolloverVerdict(facts({ stepGrowth: growth, status: done(AUTOMATIC_EVERY_MS + 60_000) }))).toMatchObject({ kind: 'start' })
    expect(rolloverVerdict(facts({ stepGrowth: growth, status: { phase: 'stopped', stoppedAt: new Date(NOW - 1000).toISOString(), failures: 3, failuresSince: new Date(NOW - 1000).toISOString() } }))).toMatchObject({ kind: 'stopped' })
    expect(rolloverVerdict(facts({ stepGrowth: growth, platformStop: 'every automatic rollover is stopped' }))).toMatchObject({ kind: 'wait' })
    expect(rolloverVerdict(facts({ stepGrowth: growth, optOut: true }))).toEqual({ kind: 'none' })
    expect(rolloverVerdict(facts({ stepGrowth: growth, busyNodes: new Set(['machine-1']) }))).toMatchObject({ kind: 'wait' })
    expect(rolloverVerdict(facts({ stepGrowth: growth, settings: { ...DEFAULT_ROLLOVER_SETTINGS, enabled: false } }))).toEqual({ kind: 'none' })
  })
  test('a person\'s request rolls it whatever the hour, the hour between rollovers or the day\'s step-ups', () => {
    const used: RolloverStatus = { phase: 'done', kind: 'step', endedAt: new Date(NOW - 60_000).toISOString(), stepUps: 3, stepUpsSince: new Date(NOW - 3_600_000).toISOString() }
    expect(rolloverVerdict(facts({ stepGrowth: growth, quiet, command: true, status: used }))).toMatchObject({ kind: 'start', trigger: 'command' })
  })
  test('a database that has stepped up as often as a day allows waits for the day to be over, and says why', () => {
    const since = new Date(NOW - 5 * 3_600_000).toISOString()
    const used = (n: number): RolloverStatus => ({ phase: 'done', kind: 'step', endedAt: new Date(NOW - 2 * 3_600_000).toISOString(), stepUps: n, stepUpsSince: since })
    const v = rolloverVerdict(facts({ stepGrowth: growth, status: used(3) }))
    expect(v).toMatchObject({ kind: 'wait', until: Date.parse(since) + 86_400_000 })
    expect((v as any).message).toMatch(/stepped up 3 times in a day.*stepUpsPerDay.*peat rollover/)
    expect(rolloverVerdict(facts({ stepGrowth: growth, status: used(2) }))).toMatchObject({ kind: 'start', growth: true })
    // the day is over: the count starts again
    expect(rolloverVerdict(facts({ stepGrowth: growth, status: { ...used(3), stepUpsSince: new Date(NOW - 25 * 3_600_000).toISOString() } }))).toMatchObject({ kind: 'start', growth: true })
    // the owner's own change is not counted against the day
    expect(rolloverVerdict(facts({ stepUp: true, stepGrowth: growth, status: used(3) }))).toMatchObject({ kind: 'start' })
    expect(stepUpsToday(used(3), NOW)).toBe(3)
    expect(stepUpsToday(used(3), NOW + 20 * 3_600_000)).toBe(0)
    expect(stepUpsToday(undefined, NOW)).toBe(0)
  })
  test('the day\'s step-ups are a setting', () => {
    const settings = { ...DEFAULT_ROLLOVER_SETTINGS, stepUpsPerDay: 1 }
    const status: RolloverStatus = { phase: 'done', kind: 'step', endedAt: new Date(NOW - 2 * 3_600_000).toISOString(), stepUps: 1, stepUpsSince: new Date(NOW - 3 * 3_600_000).toISOString() }
    expect(rolloverVerdict(facts({ settings, stepGrowth: growth, status }))).toMatchObject({ kind: 'wait' })
  })
})

describe('the settings, from the environment the operator hands the control layer', () => {
  test('defaults, and a value that is no duration or number is the default', () => {
    expect(rolloverSettingsOf({})).toEqual(DEFAULT_ROLLOVER_SETTINGS)
    expect(rolloverSettingsOf({ ROLLOVER_LONG_TRANSACTION: '10s', ROLLOVER_WAIT: '30s', ROLLOVER_PUT_OFF: '5m', ROLLOVER_FAILURES_PER_DAY: '5', ROLLOVER_STALE_AFTER: '48h', ROLLOVER_DRAIN_WAIT: '3m', ROLLOVER_ENABLED: 'false', ROLLOVER_RESUME_AFTER: '2026-12-01T00:00:00Z', ROLLOVER_STEP_UP: 'false', ROLLOVER_STEP_UPS_PER_DAY: '5', ROLLOVER_CONCURRENCY: '2' })).toEqual({ enabled: false, longTransactionMs: 10_000, waitMs: 30_000, putOffMs: 300_000, failuresPerDay: 5, staleAfterMs: 48 * 3_600_000, drainWaitMs: 180_000, resumeAfter: Date.parse('2026-12-01T00:00:00Z'), stepUp: false, stepUpsPerDay: 5, concurrency: 2 })
    expect(rolloverSettingsOf({ ROLLOVER_WAIT: 'soon', ROLLOVER_FAILURES_PER_DAY: 'many', ROLLOVER_CONCURRENCY: 'all' })).toEqual(DEFAULT_ROLLOVER_SETTINGS)
    // never below one (nothing would start), and a fraction is a whole number
    expect(rolloverSettingsOf({ ROLLOVER_CONCURRENCY: '0' }).concurrency).toBe(1)
    expect(rolloverSettingsOf({ ROLLOVER_CONCURRENCY: '2.9' }).concurrency).toBe(2)
  })
})
