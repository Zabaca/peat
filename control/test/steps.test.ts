import { expect, test } from 'bun:test'
import { startedTop, LEGACY_STEP_WIDTH, cacheCeilingMb, cacheRuleOf, DEFAULT_STEP_SETTINGS, heldNeed, readsCounted, stepFloor, heldSample, markOf, ownWithStep, pickStep, planStart, readBytes, readPages, scaleBounds, STEP_ANNOTATION, stepAt, stepOf, stepRequest, stepStart, wholeHeld, type StepSettings } from '../src/steps'
import { scaleStep } from '../src/usage'

const Mi = 2 ** 20, Gi = 2 ** 30
const four: StepSettings = { ...DEFAULT_STEP_SETTINGS, width: 4 }
const two: StepSettings = { ...four, width: 2 }
const platform = { request: '512Mi', limit: '1Gi' }
const noRule = { off: false, boundMb: 0 }

// ---- the step table
test('a memory sits in the step whose top it does not pass: 1 GiB is in the first, a byte more in the second', () => {
  expect(stepOf(1 * Mi, four).index).toBe(0)
  expect(stepOf(1 * Gi, four).index).toBe(0)
  expect(stepOf(1 * Gi + 1, four).index).toBe(1)
  expect(stepOf(4 * Gi, four).index).toBe(1)
  expect(stepOf(5 * Gi, four).index).toBe(2)
  expect(stepOf(16 * Gi, four).index).toBe(2)
  expect(stepOf(40 * Gi, four).index).toBe(3)
  expect(stepOf(64 * Gi, four).index).toBe(3)
  expect(stepOf(65 * Gi, four).index).toBe(4)
  expect(stepOf(2 * Gi, two).index).toBe(1)
  expect(stepOf(3 * Gi, two).index).toBe(2)
  expect(stepAt(2, four)).toEqual({ index: 2, bottom: 4 * Gi, top: 16 * Gi })
  expect(stepAt(0, four)).toEqual({ index: 0, bottom: 0, top: 1 * Gi })
})

test("the table is the one the rules give: a quarter of the step's bottom as the buffer, 100 connections for each GiB of its top (4,000 at most), twice the buffer as the request", () => {
  const row = (i: number, s = four) => { const x = stepStart(stepAt(i, s), Infinity, s); return [x.sharedBuffersMb, x.maxConnections, x.requestFloor / Mi] }
  expect(row(0)).toEqual([128, 100, 0]) // today's, and today's request
  expect(row(1)).toEqual([256, 400, 512])
  expect(row(2)).toEqual([1024, 1600, 2048])
  expect(row(3)).toEqual([4096, 4000, 8192])
  expect(row(4)).toEqual([16384, 4000, 32768])
  // at 2x: the buffer is between an eighth and a quarter of memory
  expect(row(1, two)).toEqual([256, 200, 512])
  expect(row(3, two)).toEqual([1024, 800, 2048])
})

test('a most inside a step cuts its top: the connection limit is for what the database can reach; a limit never goes below 100', () => {
  expect(stepStart(stepAt(1, four), 2 * Gi, four).maxConnections).toBe(200)
  expect(stepStart(stepAt(2, four), 9 * Gi, four).maxConnections).toBe(900)
  expect(stepStart(stepAt(0, four), 256 * Mi, four).maxConnections).toBe(100)
  // the operator's rules: a wider share of the bottom, fewer connections, a lower cap
  const own: StepSettings = { width: 4, bufferShare: 0.5, connectionsPerGiB: 50, maxConnections: 500, requestBuffers: 3 }
  expect(stepStart(stepAt(2, own), Infinity, own)).toMatchObject({ sharedBuffersMb: 2048, maxConnections: 500, requestFloor: 6144 * Mi })
  expect(stepStart(stepAt(1, own), Infinity, own)).toMatchObject({ sharedBuffersMb: 512, maxConnections: 200 })
})

test('the step a database starts in is the one holding what it held, inside its range', () => {
  const range = { min: 512 * Mi, max: 8 * Gi }
  expect(pickStep(range, undefined, four).index).toBe(0)
  expect(pickStep(range, 700 * Mi, four).index).toBe(0)
  expect(pickStep(range, 2 * Gi, four).index).toBe(1)
  expect(pickStep(range, 5 * Gi, four).index).toBe(2)
  // never past its most, never below its least
  expect(pickStep(range, 60 * Gi, four).index).toBe(2)
  expect(pickStep({ min: 5 * Gi, max: 9 * Gi }, 100 * Mi, four).index).toBe(2)
  expect(pickStep({ min: 5 * Gi, max: 9 * Gi }, undefined, four).index).toBe(2)
  // a fixed size is its own range
  expect(pickStep({ min: 6 * Gi, max: 6 * Gi }, 100 * Mi, four).index).toBe(2)
})

// ---- what a start takes from the step
const plan = (spec: any, more: Partial<Parameters<typeof planStart>[0]> = {}) => planStart({ spec, platform, settings: four, cache: noRule, now: Date.parse('2026-12-12T00:00:00Z'), ...more })

test('a database up to 1 GiB gets exactly the settings every compute had before steps: 128MB, 100 connections, its own memory and request', () => {
  for (const spec of [undefined, {}, { memory: { limit: '768Mi' } }, { memory: { request: '256Mi', limit: '1Gi' } }]) {
    const p = plan(spec)
    expect(p.sharedBuffers, JSON.stringify(spec)).toBe('128MB')
    expect(p.maxConnections).toBe(100)
    expect(p.step.requestFloor).toBe(0)
    expect(p.mark).toMatchObject({ bottom: 0, requestFloor: 0 })
  }
  expect(plan(undefined).memory).toEqual({ request: '512Mi', limit: '1Gi' })
  expect(plan({ memory: { request: '256Mi', limit: '1Gi' } }).memory).toEqual({ request: '256Mi', limit: '1Gi' })
  // an autoscaled one: its least, its request lowered to it, as before
  expect(plan({ autoscale: { min: '256Mi', max: '8Gi' } }).memory).toEqual({ request: '256Mi', limit: '256Mi' })
  expect(plan({ autoscale: { min: '512Mi', max: '8Gi' } }).memory).toEqual({ request: '512Mi', limit: '512Mi' })
  expect(plan({ autoscale: { min: '512Mi', max: '8Gi' } }).autoscaled).toBe(true)
  // a platform whose own request is under twice the first step's buffer still gets it
  expect(planStart({ spec: undefined, platform: { request: '128Mi', limit: '1Gi' }, settings: four, cache: noRule, now: 0 }).memory.request).toBe('128Mi')
})

test("an autoscaled database starts no lower than its step's bottom and asks for at least twice its buffer, never above its limit", () => {
  const p = plan({ autoscale: { min: '512Mi', max: '64Gi' } }, { held: 5 * Gi })
  expect(p.memory).toEqual({ request: '2048Mi', limit: '4096Mi' })
  expect(p.sharedBuffers).toBe('1024MB')
  expect(p.maxConnections).toBe(1600)
  expect(p.mark).toEqual({ at: '2026-12-12T00:00:00.000Z', bottom: 4 * Gi, requestFloor: 2 * Gi, top: 16 * Gi })
  // a least above the bottom is the start, and a request under the floor is raised to it but not past the limit
  expect(plan({ autoscale: { min: '6Gi', max: '9Gi' } }).memory).toEqual({ request: '2048Mi', limit: '6144Mi' })
  expect(plan({ autoscale: { min: '4Gi', max: '9Gi' }, memory: { request: '3Gi' } }, { held: 5 * Gi }).memory).toEqual({ request: '3072Mi', limit: '4096Mi' })
  const wide: StepSettings = { ...four, bufferShare: 0.5, requestBuffers: 8 }
  expect(planStart({ spec: { autoscale: { min: '1Gi', max: '8Gi' } }, platform, settings: wide, cache: noRule, now: 0, held: 3 * Gi }).memory).toEqual({ request: '1024Mi', limit: '1024Mi' })
})

test('a fixed size is in the step of that size, whatever it held; its request is raised in a step above the first', () => {
  const p = plan({ memory: { limit: '6Gi' } }, { held: 100 * Mi })
  expect(p.step.step.index).toBe(2)
  expect(p.sharedBuffers).toBe('1024MB')
  expect(p.maxConnections).toBe(600)
  expect(p.memory).toEqual({ request: '2048Mi', limit: '6Gi' })
  expect(p.autoscaled).toBe(false)
})

test("a drill's own buffer replaces the step's, and nothing else of the step", () => {
  const p = plan({ memory: { limit: '4Gi' } }, { drillBuffers: '1024MB' })
  expect(p.sharedBuffers).toBe('1024MB')
  expect(p.maxConnections).toBe(400)
  expect(p.memory.request).toBe('512Mi')
})

test("the cache's ceiling is the database's own most, within the platform's bound and none at all when the platform turns the cache off", () => {
  expect(cacheCeilingMb(8 * Gi, noRule)).toBe(8192)
  expect(cacheCeilingMb(8 * Gi, { off: false, boundMb: 2048 })).toBe(2048)
  expect(cacheCeilingMb(1 * Gi, { off: false, boundMb: 2048 })).toBe(1024)
  expect(cacheCeilingMb(8 * Gi, { off: true, boundMb: 0 })).toBe(0)
  expect(plan({ autoscale: { min: '512Mi', max: '8Gi' } }).cacheMb).toBe(8192)
  expect(plan({ autoscale: { min: '512Mi', max: '8Gi' } }, { cache: { off: false, boundMb: 4096 } }).cacheMb).toBe(4096)
  expect(plan({ autoscale: { min: '512Mi', max: '8Gi' } }, { cache: { off: true, boundMb: 0 } }).cacheMb).toBe(0)
  // a fixed size: its step's top (a resize inside the step is followed in place)
  expect(plan({ memory: { limit: '2Gi' } }).cacheMb).toBe(4096)
  expect(plan(undefined).cacheMb).toBe(1024)
  expect(plan({ memory: { limit: '2Gi' } }, { cache: { off: false, boundMb: 512 } }).cacheMb).toBe(512)
})

test("the status says what the step gave and why; it is the record of a choice, never of the spec", () => {
  const p = plan({ autoscale: { min: '512Mi', max: '64Gi' } }, { held: 5 * Gi })
  expect(p.record).toEqual({ bottom: '4096Mi', top: '16384Mi', sharedBuffers: '1024MB', maxConnections: 1600, cache: '65536Mi', request: '2048Mi', because: 'it held 5120Mi for 15 minutes in its last awake period', at: '2026-12-12T00:00:00.000Z' })
  expect(plan({ autoscale: { min: '512Mi', max: '64Gi' } }).record.because).toBe('its least: nothing held for 15 minutes in its last awake period')
  expect(plan({ memory: { limit: '2Gi' } }).record.because).toBe('its size')
  expect(plan({ memory: { limit: '2Gi' } }, { cache: { off: true, boundMb: 0 } }).record.cache).toBe('off')
})

test("a compute's pod records its step in one annotation, read back whole or not at all", () => {
  const mark = { at: '2026-12-12T00:00:00.000Z', bottom: 4 * Gi, requestFloor: 2 * Gi }
  expect(markOf({ metadata: { annotations: { [STEP_ANNOTATION]: JSON.stringify(mark) } } })).toEqual(mark)
  expect(markOf({ metadata: {} })).toBeUndefined()
  expect(markOf({ metadata: { annotations: { [STEP_ANNOTATION]: 'x' } } })).toBeUndefined()
  expect(markOf({ metadata: { annotations: { [STEP_ANNOTATION]: '{"at":"t","bottom":"a","requestFloor":1}' } } })).toBeUndefined()
})

// ---- what a compute held
const minute = 60_000
/** Readings every 30 s from `from` to `to` (minutes) of `need(minute)`, folded into one history. */
const run = (from: number, to: number, need: (m: number) => number, state?: ReturnType<typeof heldSample>) => {
  let s = state
  for (let t = from * 2; t <= to * 2; t++) s = heldSample(s, (t / 2) * minute, need(t / 2))
  return s!
}

test('what is held counts only for 15 minutes in a row: the highest, over every such run, of the lowest reading in it', () => {
  expect(run(0, 14.5, () => 3 * Gi).best).toBe(0)
  expect(run(0, 15, () => 3 * Gi).best).toBe(3 * Gi)
  // a rise held for less than 15 minutes is not held
  expect(run(0, 20, (m) => (m < 10 ? 1 * Gi : 5 * Gi)).best).toBe(1 * Gi)
  // a dip inside the window pulls the run's lowest down, and a run after it counts alone
  expect(run(0, 30, (m) => (m === 7 ? 1 * Gi : 4 * Gi)).best).toBe(4 * Gi)
  expect(run(0, 21, (m) => (m === 7 ? 1 * Gi : 4 * Gi)).best).toBe(1 * Gi)
  // it only rises: a later quiet time keeps what was held
  const high = run(0, 16, () => 4 * Gi)
  expect(run(16.5, 60, () => 1 * Gi, high).best).toBe(4 * Gi)
})

test('a gap in the readings starts the history again: a run is never read across a time nobody looked', () => {
  const a = run(0, 10, () => 3 * Gi)
  const after = heldSample(a, 30 * minute, 3 * Gi)
  expect(after.samples).toHaveLength(1)
  expect(after.best).toBe(0)
})

test('a held memory is kept in units of 64 MiB, so a reading that drifts a little is no change', () => {
  expect(wholeHeld(700 * Mi)).toBe(704 * Mi)
  expect(wholeHeld(704 * Mi)).toBe(704 * Mi)
  expect(wholeHeld(705 * Mi)).toBe(768 * Mi)
})

// ---- what a database reads
const metricsText = '# TYPE lfc_approximate_working_set_size_windows gauge\nlfc_approximate_working_set_size_windows{duration_seconds="60"} 100\nlfc_approximate_working_set_size_windows{duration_seconds="900"} 95273\nlfc_approximate_working_set_size_windows{duration_seconds="3600"} 99000\n'
test("the data a compute has read is its cache's working set estimate over 15 minutes, in pages of 8 KiB; nothing when it gives none", () => {
  expect(readPages(metricsText, 900)).toBe(95273)
  expect(readPages(metricsText, 60)).toBe(100)
  expect(readPages(metricsText, 120)).toBeUndefined()
  expect(readBytes(metricsText)).toBe(95273 * 8192)
  // the cache is off or empty: Neon says -1, or gives nothing at all
  expect(readBytes('lfc_approximate_working_set_size_windows{duration_seconds="900"} -1\n')).toBeUndefined()
  expect(readBytes('')).toBeUndefined()
  expect(readBytes('lfc_hits 5\n')).toBeUndefined()
})

test('autoscale counts what a database reads: it grows to hold the data its cache has seen, whichever is more of that and what its sessions hold', () => {
  const bounds = { min: 512 * Mi, max: 4 * Gi }
  const QUIET = 5 * 60_000
  // sessions hold little, the data read is 750 MiB: more than 85% of a 512 MiB limit
  const grown = scaleStep({ limit: 512 * Mi, working: 100 * Mi, reads: 750 * Mi, now: 0 }, bounds, {}, QUIET)
  expect(grown.limit).toBe(768 * Mi)
  expect(grown.why).toBe('the data it read in 15 minutes was 146% of its limit')
  // without the reads it stays where it is, as before
  expect(scaleStep({ limit: 512 * Mi, working: 100 * Mi, now: 0 }, bounds, {}, QUIET).limit).toBe(512 * Mi)
  // it grows again until its limit holds the data with the room an 85% share leaves
  expect(scaleStep({ limit: 768 * Mi, working: 100 * Mi, reads: 750 * Mi, now: 0 }, bounds, {}, QUIET).limit).toBe(1152 * Mi)
  expect(scaleStep({ limit: 1152 * Mi, working: 100 * Mi, reads: 750 * Mi, now: 0 }, bounds, {}, QUIET).limit).toBe(1152 * Mi)
  // sessions that hold more than the data it read decide, as before
  expect(scaleStep({ limit: 1 * Gi, working: 900 * Mi, reads: 100 * Mi, now: 0 }, bounds, {}, QUIET).why).toBe('it held 88% of its limit')
  // never past its most
  expect(scaleStep({ limit: 4 * Gi, working: 100 * Mi, reads: 8 * Gi, now: 0 }, bounds, {}, QUIET).limit).toBe(4 * Gi)
})

test("a shrink never goes below what the database reads: it lands at twice that, and waits while the data read keeps the limit busy", () => {
  const bounds = { min: 512 * Mi, max: 8 * Gi }
  const QUIET = 5 * 60_000
  const state = scaleStep({ limit: 8 * Gi, working: 100 * Mi, reads: 1 * Gi, now: 0 }, bounds, {}, QUIET).state
  expect(scaleStep({ limit: 8 * Gi, working: 100 * Mi, reads: 1 * Gi, now: QUIET }, bounds, state, QUIET).limit).toBe(2 * Gi)
  // the data read is not small against the limit: no shrink at all
  expect(scaleStep({ limit: 2 * Gi, working: 100 * Mi, reads: 1.5 * Gi, now: 2 * QUIET }, bounds, {}, QUIET).limit).toBe(2 * Gi)
})

test("a compute that started in a step is not taken below the step's bottom while it runs, and keeps the request it asked for", () => {
  const mark = { at: 't', bottom: 4 * Gi, requestFloor: 2 * Gi }
  const bounds = scaleBounds({ min: 512 * Mi, max: 64 * Gi }, mark)
  expect(bounds).toEqual({ min: 4 * Gi, max: 64 * Gi })
  const QUIET = 5 * 60_000
  const state = scaleStep({ limit: 8 * Gi, working: 100 * Mi, now: 0 }, bounds, {}, QUIET).state
  expect(scaleStep({ limit: 8 * Gi, working: 100 * Mi, now: QUIET }, bounds, state, QUIET).limit).toBe(4 * Gi)
  // with no step, as before
  expect(scaleBounds({ min: 512 * Mi, max: 64 * Gi }, undefined)).toEqual({ min: 512 * Mi, max: 64 * Gi })
  // the floor holds when the owner has since set a most below it: the buffer it started with does not fit in less, so the lowering waits for the next start
  expect(scaleBounds({ min: 512 * Mi, max: 1 * Gi }, mark).min).toBe(4 * Gi)
  expect(stepFloor(mark)).toBe(4 * Gi)
  expect(stepFloor(undefined)).toBe(0)
  expect(stepRequest('512Mi', mark)).toBe('2048Mi')
  expect(stepRequest('3Gi', mark)).toBe('3072Mi')
  expect(stepRequest('512Mi', undefined)).toBe('512Mi')
  expect(stepRequest('512Mi', { ...mark, requestFloor: 0 })).toBe('512Mi')
})

// ---- the round after the review
test('a step whose request no machine can place is never started in: the step below is taken, down to the first', () => {
  const spec = { autoscale: { min: '512Mi', max: '64Gi' } }
  // held 20 GiB would start in the step of 16 to 64 GiB: a 4096MB buffer, a request of 8192Mi, a limit of 16384Mi
  const unbounded = plan(spec, { held: 20 * Gi })
  expect(unbounded.memory).toEqual({ request: '8192Mi', limit: '16384Mi' })
  // machines under 8 GiB cannot place that request: the step of 4 to 16 GiB (a request of 2048Mi) is taken instead
  const p = plan(spec, { held: 20 * Gi, placeable: 7 * Gi })
  expect(p.memory).toEqual({ request: '2048Mi', limit: '4096Mi' })
  expect(p.sharedBuffers).toBe('1024MB')
  expect(p.maxConnections).toBe(1600)
  expect(p.record.because).toBe('it held 20480Mi for 15 minutes in its last awake period; no machine can place the step above, so this one')
  expect(p.record.bottom).toBe('4096Mi')
  // machines that can place no step's request get the first, whatever it asks
  expect(plan(spec, { held: 20 * Gi, placeable: 256 * Mi }).step.step.index).toBe(0)
  // a step that fits is the one asked for, and nothing known is no bound
  expect(plan(spec, { held: 20 * Gi, placeable: 64 * Gi }).step.step.index).toBe(3)
  expect(plan(spec, { held: 20 * Gi }).step.step.index).toBe(3)
  // a fixed size takes the buffer of a lower step too
  expect(plan({ memory: { limit: '6Gi' } }, { placeable: 256 * Mi }).sharedBuffers).toBe('128MB')
})

test('a replica takes at least its primary\'s connection limit', () => {
  expect(plan({ memory: { limit: '1Gi' } }).maxConnections).toBe(100)
  expect(plan({ memory: { limit: '1Gi' } }, { minConnections: 1600 }).maxConnections).toBe(1600)
  expect(plan({ memory: { limit: '1Gi' } }, { minConnections: 1600 }).record.maxConnections).toBe(1600)
  // its own is kept when it is the larger
  expect(plan({ memory: { limit: '6Gi' } }, { minConnections: 100 }).maxConnections).toBe(600)
})

test('a fixed size is marked with the bottom of its step, so that a running compute is never lowered below it', () => {
  expect(plan({ memory: { limit: '6Gi' } }).mark.bottom).toBe(4 * Gi)
  expect(plan({ memory: { limit: '768Mi' } }).mark.bottom).toBe(0)
  expect(plan({ autoscale: { min: '512Mi', max: '64Gi' } }, { held: 5 * Gi }).mark.bottom).toBe(4 * Gi)
})

test('the cache is off at computes.cache 0 and at computes.cacheMax 0 (a bound of nothing is no cache), bounded by a cacheMax, and on otherwise', () => {
  expect(cacheRuleOf(undefined, undefined)).toEqual({ off: false, boundMb: 0 })
  expect(cacheRuleOf(1 * Gi, undefined)).toEqual({ off: false, boundMb: 0 })
  expect(cacheRuleOf(0, undefined).off).toBe(true)
  expect(cacheRuleOf(undefined, 0).off).toBe(true)
  expect(cacheRuleOf(undefined, 8 * Gi)).toEqual({ off: false, boundMb: 8192 })
  expect(cacheCeilingMb(64 * Gi, cacheRuleOf(undefined, 0))).toBe(0)
})

test('the data a compute read counts only for a compute that started in a step, and for no more than its cache can hold; what it held is capped by the limit it had', () => {
  expect(readsCounted(20 * Gi, 8 * Gi, true)).toBe(8 * Gi)
  expect(readsCounted(2 * Gi, 8 * Gi, true)).toBe(2 * Gi)
  expect(readsCounted(2 * Gi, 8 * Gi, false)).toBeUndefined() // a compute from before steps is sized as it was
  expect(readsCounted(2 * Gi, 0, true)).toBeUndefined() // the cache is off
  expect(readsCounted(undefined, 8 * Gi, true)).toBeUndefined()
  // a scan that holds the estimate at 20 GiB on a compute with a 1 GiB limit is 1 GiB held, not 20
  expect(heldNeed(100 * Mi, 20 * Gi, 1 * Gi)).toBe(1 * Gi)
  expect(heldNeed(100 * Mi, undefined, 1 * Gi)).toBe(100 * Mi)
  expect(heldNeed(900 * Mi, 500 * Mi, 1 * Gi)).toBe(900 * Mi)
})

test('a limit above the owner\'s most comes down to it whatever the data read: only what the sessions hold keeps it up', () => {
  const bounds = { min: 512 * Mi, max: 2 * Gi }
  const QUIET = 5 * 60_000
  // the owner lowered the most to 2 GiB: sessions hold 1 GiB, the cache has read 3 GiB: the limit of 4 GiB goes to the most
  const down = scaleStep({ limit: 4 * Gi, working: 1 * Gi, reads: 3 * Gi, now: 0 }, bounds, {}, QUIET)
  expect(down.limit).toBe(2 * Gi)
  expect(down.why).toBe('above its most')
  // sessions that hold what the most could not give keep it (the kubelet refuses a lowering below it anyway)
  expect(scaleStep({ limit: 4 * Gi, working: 1900 * Mi, now: 0 }, bounds, {}, QUIET).limit).toBe(4 * Gi)
})

test('a cap lowers the step a start takes, whatever the database held, down to the first, and says so', () => {
  const spec = { autoscale: { min: '512Mi', max: '64Gi' } }
  const held = 5 * Gi
  const free = plan(spec, { held })
  expect(free.step.step.index).toBe(2)
  const capped = plan(spec, { held, maxStep: 1 })
  expect(capped.step.step.index).toBe(1)
  expect(capped.record.because).toContain('the step above could not be started for room, so this one')
  expect(plan(spec, { held, maxStep: 0 }).step.step.index).toBe(0)
  // a cap at or above the step it would take changes nothing
  expect(plan(spec, { held, maxStep: 2 })).toEqual(free)
  expect(plan(spec, { held, maxStep: 5 })).toEqual(free)
  // a fixed size is capped as well
  expect(plan({ memory: { limit: '6Gi' } }, { maxStep: 1 }).step.step.index).toBe(1)
})

test('the default step is twice the one below: up to 1 GiB, 1 to 2, 2 to 4, 4 to 8 and so on to 64 GiB, and 4 stays settable', () => {
  expect(DEFAULT_STEP_SETTINGS.width).toBe(2)
  const table = [0, 1, 2, 3, 4, 5, 6, 7].map((i) => { const s = stepAt(i, DEFAULT_STEP_SETTINGS); const x = stepStart(s, Infinity, DEFAULT_STEP_SETTINGS); return [s.bottom / Gi, s.top / Gi, x.sharedBuffersMb, x.maxConnections, x.requestFloor / Mi] })
  expect(table).toEqual([
    [0, 1, 128, 100, 0],
    [1, 2, 256, 200, 512],
    [2, 4, 512, 400, 1024],
    [4, 8, 1024, 800, 2048],
    [8, 16, 2048, 1600, 4096],
    [16, 32, 4096, 3200, 8192],
    [32, 64, 8192, 4000, 16384],
    [64, 128, 16384, 4000, 32768],
  ])
  expect(stepOf(3 * Gi, DEFAULT_STEP_SETTINGS).index).toBe(2)
  expect(stepOf(3 * Gi, four).index).toBe(1)
})

test('the step a compute started in is its own mark\'s: a mark that names its top, or an older one, which was made when every table was 4 times wide; a change of the width moves no running compute', () => {
  const at = '2026-12-12T00:00:00.000Z'
  expect(startedTop({ at, bottom: 4 * Gi, requestFloor: 2 * Gi, top: 8 * Gi })).toBe(8 * Gi)
  expect(startedTop({ at, bottom: 1 * Gi, requestFloor: Gi / 2 })).toBe(LEGACY_STEP_WIDTH * Gi)
  expect(startedTop({ at, bottom: 0, requestFloor: 0 })).toBe(1 * Gi)
  expect(startedTop(undefined)).toBe(1 * Gi)
  const p = planStart({ spec: { memory: { limit: '3Gi' } }, platform, settings: DEFAULT_STEP_SETTINGS, cache: noRule, now: Date.parse('2026-12-12T00:00:00Z') })
  expect(p.mark).toMatchObject({ bottom: 2 * Gi, top: 4 * Gi })
  expect(markOf({ metadata: { annotations: { [STEP_ANNOTATION]: JSON.stringify(p.mark) } } })).toEqual(p.mark)
})

test('a standby of a compute with no need measured of its own takes the step of the larger of what was held and what the compute it replaces has: a compute autoscale grew to 3 GiB, or one awake for less than 15 minutes, goes into the step that holds it, within the owner\'s most', () => {
  const spec = { autoscale: { min: '512Mi', max: '8Gi' } }
  // nothing held (awake for less than 15 minutes): the step of its limit
  const grown = plan(spec, { settings: two, atLeast: 3 * Gi })
  expect(grown.step.step).toMatchObject({ bottom: 2 * Gi, top: 4 * Gi })
  expect(grown.memory.limit).toBe('3072Mi')
  expect(grown.sharedBuffers).not.toBe('128MB')
  expect(grown.record.because).toContain('the compute it replaced had 3072Mi')
  // held less than the limit: the limit's step; held more: held's
  expect(plan(spec, { settings: two, held: 1280 * Mi, atLeast: 3 * Gi }).step.step).toMatchObject({ bottom: 2 * Gi, top: 4 * Gi })
  expect(plan(spec, { settings: two, held: 5 * Gi, atLeast: 3 * Gi }).step.step).toMatchObject({ bottom: 4 * Gi, top: 8 * Gi })
  expect(plan(spec, { settings: two, held: 5 * Gi, atLeast: 3 * Gi }).record.because).toBe('it held 5120Mi for 15 minutes in its last awake period')
  // never above the owner's most
  expect(plan({ autoscale: { min: '512Mi', max: '3Gi' } }, { settings: two, atLeast: 6 * Gi }).step.step).toMatchObject({ bottom: 2 * Gi, top: 4 * Gi })
  expect(plan({ autoscale: { min: '512Mi', max: '1Gi' } }, { settings: two, atLeast: 6 * Gi }).step.step).toMatchObject({ top: 1 * Gi })
  // a start that is no rollover's (no limit given) is as it was, and a fixed size is its own step
  expect(plan(spec, { settings: two }).step.step.top).toBe(1 * Gi)
  expect(plan({ memory: { limit: '2Gi' } }, { settings: two, atLeast: 6 * Gi }).step.step).toMatchObject({ top: 2 * Gi })
})

test('a standby takes the step of what its compute measured: a limit that a short spike grew is no need, so 600 Mi held in a limit of 3 GiB is the first step, not the one that holds the limit', () => {
  const spec = { autoscale: { min: '512Mi', max: '8Gi' } }
  // the spike case: the running compute wrote its held need (600 Mi); autoscale had grown its limit to 3 GiB
  const spike = plan(spec, { settings: two, held: 600 * Mi, atLeast: 3 * Gi, measured: true })
  expect(spike.step.step).toMatchObject({ bottom: 0, top: 1 * Gi })
  expect(spike.record.because).toBe('it held 600Mi for 15 minutes in its last awake period')
  // it still never starts with less memory than the compute it replaces holds: no step floor above what it needs
  expect(spike.memory.limit).toBe('3072Mi')
  expect(spike.mark.bottom).toBe(0)
  // the need above the limit's step is the need's step
  expect(plan(spec, { settings: two, held: 5 * Gi, atLeast: 3 * Gi, measured: true }).step.step).toMatchObject({ bottom: 4 * Gi, top: 8 * Gi })
  // the upgrade case (a compute of the earlier release has no need measured): only its limit says how big it is
  const upgraded = plan(spec, { settings: two, atLeast: 3264 * Mi })
  expect(upgraded.step.step).toMatchObject({ bottom: 2 * Gi, top: 4 * Gi })
  expect(upgraded.record.because).toBe('the compute it replaced had 3264Mi')
  // the early start (awake for less than 15 minutes: the status holds the last period's need, not this compute's): the larger of that and the limit
  const early = plan(spec, { settings: two, held: 600 * Mi, atLeast: 3 * Gi, measured: false })
  expect(early.step.step).toMatchObject({ bottom: 2 * Gi, top: 4 * Gi })
  expect(early.record.because).toBe('the compute it replaced had 3072Mi, more than the 600Mi it held for 15 minutes')
  expect(plan(spec, { settings: two, held: 5 * Gi, atLeast: 3 * Gi, measured: false }).step.step).toMatchObject({ bottom: 4 * Gi, top: 8 * Gi })
})

test('a standby never starts with less memory than the compute it replaces holds: an autoscaled compute grown past its step\'s bottom keeps it, inside its range; a fixed size and a first start are not touched', () => {
  const spec = { autoscale: { min: '512Mi', max: '4Gi' } }
  const base = plan(spec, { settings: two, held: 1280 * Mi })
  expect(base.memory.limit).toBe('1024Mi')
  expect(plan(spec, { settings: two, held: 1280 * Mi, atLeast: 1536 * Mi }).memory.limit).toBe('1536Mi')
  // never above the owner's most, never below the step's bottom
  expect(plan(spec, { settings: two, held: 1280 * Mi, atLeast: 9 * Gi }).memory.limit).toBe('4096Mi')
  expect(plan(spec, { settings: two, held: 1280 * Mi, atLeast: 600 * Mi }).memory.limit).toBe('1024Mi')
  // the request is the step's own, whatever the limit
  expect(plan(spec, { settings: two, held: 1280 * Mi, atLeast: 1536 * Mi }).memory.request).toBe(base.memory.request)
  expect(plan({ memory: { limit: '2Gi' } }, { settings: two, atLeast: 3 * Gi }).memory.limit).toBe('2Gi')
})

// ---- the size of /dev/shm
test('a start sizes /dev/shm from the limit it starts with: half by default, the platform\'s setting over that, the database\'s own over both', () => {
  expect(plan(undefined).shmMi).toBe(512) // the platform's 1 GiB
  expect(plan({ memory: { limit: '3Gi' } }).shmMi).toBe(1536)
  expect(plan({ memory: { limit: '3Gi' } }, { shm: '25%' }).shmMi).toBe(768)
  expect(plan({ memory: { limit: '3Gi' } }, { shm: '256Mi' }).shmMi).toBe(256)
  expect(plan({ memory: { limit: '3Gi' }, shm: '1Gi' }, { shm: '256Mi' }).shmMi).toBe(1024)
  expect(plan({ memory: { limit: '3Gi' }, shm: '50%' }, { shm: '256Mi' }).shmMi).toBe(1536)
  // a setting that is no setting is not read: the platform's, then half
  expect(plan({ shm: 'lots' }, { shm: '25%' }).shmMi).toBe(256)
  expect(plan({ memory: { limit: '2Gi' }, shm: 'lots' }).shmMi).toBe(1024)
})

test('an autoscaled database\'s /dev/shm is half of the limit it starts with, which a start takes from the memory it held, inside its step', () => {
  const Gi = 2 ** 30
  const small = plan({ autoscale: { min: '256Mi', max: '8Gi' } })
  expect(small.memory.limit).toBe('256Mi')
  expect(small.shmMi).toBe(64) // 256Mi: the buffer (128MB) and the headroom leave no room, so the container's own 64
  const held = plan({ autoscale: { min: '1Gi', max: '16Gi' } }, { held: 5 * Gi })
  const limitMi = Number(held.memory.limit.replace('Mi', ''))
  expect(held.shmMi).toBe(Math.floor(limitMi / 2))
  expect(held.shmMi).toBeGreaterThan(plan({ autoscale: { min: '1Gi', max: '16Gi' } }).shmMi)
  // a percentage follows whatever limit the start gives; a quantity stays, up to the limit
  expect(plan({ autoscale: { min: '1Gi', max: '16Gi' }, shm: '25%' }, { held: 5 * Gi }).shmMi).toBe(Math.floor(limitMi / 4))
  expect(plan({ autoscale: { min: '1Gi', max: '16Gi' }, shm: '512Mi' }, { held: 5 * Gi }).shmMi).toBe(512)
})

test('a small start has a /dev/shm of at least the container\'s own 64Mi, and above that no larger than what the limit has after the buffer and a headroom', () => {
  // autoscale min 256Mi: half of 256Mi would be 128Mi, but the buffer is 128MB: it gets the container's own 64Mi, as it always had
  const p = plan({ autoscale: { min: '256Mi', max: '8Gi' } })
  expect(p.memory.limit).toBe('256Mi')
  expect(p.sharedBuffers).toBe('128MB')
  expect(p.shmMi).toBe(64)
  // 512Mi: half is the room
  expect(plan({ autoscale: { min: '512Mi', max: '8Gi' } }).shmMi).toBe(256)
  // a fixed 384Mi: the room (128) is under half (192)
  expect(plan({ memory: { request: '256Mi', limit: '384Mi' } }).shmMi).toBe(128)
  // the owner's own setting is kept whatever the room
  expect(plan({ autoscale: { min: '256Mi', max: '8Gi' }, shm: '128Mi' }).shmMi).toBe(128)
  // a drill's own buffer takes room too
  expect(plan({ memory: { limit: '1Gi' } }, { drillBuffers: '512MB' }).shmMi).toBe(384)
})
