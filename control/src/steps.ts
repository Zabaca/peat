// Memory steps: the settings Postgres fixes at start (the buffer, the connection limit) and the cache's ceiling, taken from the step a database's
// memory sits in, inside the least and most its owner set. Pure: the control layer reads what it needs from the objects and the pods and writes what
// this says.
import { autoscaleOf, desiredMemory, type Memory, mi, quantityBytes, scaledRequest, SHM_SETTING, shmMi } from './usage'

const MI = 2 ** 20
const GI = 2 ** 30

/** The width every step table had before the default became 2: a compute whose mark does not say its step's top (the `top` of its mark) was started in a step this many times wider than the one below. */
export const LEGACY_STEP_WIDTH = 4

/** What a compute is started with that today's platform has always given: the buffer (`shared_buffers`) and the connection limit. A database up to 1 GiB keeps both. */
export const TODAY_BUFFER_MB = 128
export const TODAY_CONNECTIONS = 100

/**
 * The Platform's rules for a step (`computes.steps`). A step is `width` times as wide as the one below: up to 1 GiB, then 1 GiB to `width` GiB, and so on.
 * The buffer is `bufferShare` of the step's bottom (never below today's 128 MB), the connection limit `connectionsPerGiB` for each GiB of the step's top
 * (never below today's 100, at most `maxConnections`), and the compute asks its machine for at least `requestBuffers` times its buffer.
 */
export interface StepSettings { width: number; bufferShare: number; connectionsPerGiB: number; maxConnections: number; requestBuffers: number }
/**
 * Steps are twice as wide as the one below by default: a buffer at a quarter of memory measurably speeds reads where one at a sixteenth barely does, so narrower steps keep the buffer within an eighth of the memory
 * at worst, at the cost of twice as many rollovers as a database grows. 4 is settable. (Until 2026-12 the default was 4: `LEGACY_STEP_WIDTH`.)
 */
export const DEFAULT_STEP_SETTINGS: StepSettings = { width: 2, bufferShare: 0.25, connectionsPerGiB: 100, maxConnections: 4000, requestBuffers: 2 }

/** A step: its memory is above `bottom` and up to `top`, in bytes (the first step's bottom is 0). */
export interface Step { index: number; bottom: number; top: number }
export function stepAt(index: number, s: StepSettings): Step {
  return { index, bottom: index === 0 ? 0 : GI * s.width ** (index - 1), top: GI * s.width ** index }
}
/** The step a memory of `bytes` sits in: the first whose top it does not pass (1 GiB is in the first step, 1 GiB and a byte in the second). */
export function stepOf(bytes: number, s: StepSettings): Step {
  let i = 0
  while (i < 40 && GI * s.width ** i < bytes) i++
  return stepAt(i, s)
}

/** What a step gives the compute started in it. `requestFloor` is 0 in the first step, which keeps today's request. */
export interface StepStart { step: Step; sharedBuffersMb: number; maxConnections: number; requestFloor: number }
/**
 * `most` is the most the database may use: the step's top is cut to it, so a database whose most falls inside a step gets a connection limit for what it can
 * reach, not for the whole step.
 */
export function stepStart(step: Step, most: number, s: StepSettings): StepStart {
  const buffer = Math.max(TODAY_BUFFER_MB, Math.floor((step.bottom * s.bufferShare) / MI))
  const top = Math.min(step.top, most)
  const connections = Math.min(s.maxConnections, Math.max(TODAY_CONNECTIONS, Math.floor((top / GI) * s.connectionsPerGiB)))
  return { step, sharedBuffersMb: buffer, maxConnections: connections, requestFloor: step.index === 0 ? 0 : Math.ceil(buffer * MI * s.requestBuffers) }
}

/** The step a database starts in: the one holding the most memory it held for 15 minutes in its last awake period (none: its least), inside its range. */
export function pickStep(range: { min: number; max: number }, held: number | undefined, s: StepSettings): Step {
  const target = Math.min(range.max, Math.max(range.min, held ?? range.min))
  return stepOf(target, s)
}

/** What decides the cache a compute may have: off (the Platform's `computes.cache` at 0), and the Platform's optional upper bound in MiB (0: none). */
export interface CacheRule { off: boolean; boundMb: number }
/** The rule from the Platform's two settings (`computes.cache`, `computes.cacheMax`, as quantities of bytes or undefined): the cache is off at `cache` 0, and at `cacheMax` 0 too (a bound of nothing is no cache, not no bound). */
export const cacheRuleOf = (cache: number | undefined, cacheMax: number | undefined): CacheRule => ({ off: cache === 0 || cacheMax === 0, boundMb: Math.floor((cacheMax ?? 0) / MI) })
/** The cache's ceiling in MiB for a database whose most is `most` bytes: that most, never past the Platform's bound; 0 when the cache is off. */
export const cacheCeilingMb = (most: number, rule: CacheRule): number => {
  if (rule.off) return 0
  const mb = Math.floor(most / MI)
  return rule.boundMb > 0 ? Math.min(mb, Math.floor(rule.boundMb)) : mb
}

/** The memory floor of a step an autoscaled compute started in: it never goes below it while it runs. */
export const STEP_ANNOTATION = 'peat.zabaca.com/memory-step'
/** What a compute's pod records of the step it started in: when (the Database's `status.step.at` says the same), the step's bottom and the request it asked for at least. */
export interface StepMark { at: string; bottom: number; requestFloor: number; top?: number }
export const markOf = (pod: any): StepMark | undefined => {
  try {
    const m = JSON.parse(String(pod?.metadata?.annotations?.[STEP_ANNOTATION] ?? ''))
    return typeof m?.at === 'string' && Number.isFinite(m.bottom) && Number.isFinite(m.requestFloor) ? { at: m.at, bottom: Number(m.bottom), requestFloor: Number(m.requestFloor), ...(Number.isFinite(m.top) && m.top > 0 ? { top: Number(m.top) } : {}) } : undefined
  } catch { return undefined }
}

/** The index of the step a compute started in, from its mark: its bottom is the top of the step below. 0 for the first step and for a compute from before steps. */
export const stepIndexOf = (mark: StepMark | undefined, s: StepSettings): number => (mark && mark.bottom > 0 ? stepOf(mark.bottom + 1, s).index : 0)
/**
 * The top of the step a compute started in, in bytes: what its mark says, else (a compute started before marks held it) its bottom times the width every table had then. A change of the Platform's `width` therefore
 * never moves a running compute into another step: it is judged against the step it was started in, not against the table of now.
 */
export const startedTop = (mark: StepMark | undefined): number => (mark?.top !== undefined ? mark.top : mark && mark.bottom > 0 ? mark.bottom * LEGACY_STEP_WIDTH : GI)
/** A request raised to the floor of the step a compute started in (steps.ts): a compute in a step above the first asks its machine for at least twice its buffer. */
export const stepRequest = (request: string, mark: StepMark | undefined): string => (mark?.requestFloor ? mi(Math.max(quantityBytes(request) ?? 0, mark.requestFloor)) : request)
/**
 * The memory settings of a compute that its Database asks for, with the request raised to its step's floor, so that the loops below never lower it. A compute with no step (started
 * before steps) and one in the first step keep exactly the settings their Database gives.
 */
export function ownWithStep(own: { request?: string; limit?: string } | undefined, platform: Memory, mark: StepMark | undefined): { request?: string; limit?: string } | undefined {
  return mark?.requestFloor ? { ...own, request: stepRequest(desiredMemory(own, platform).request, mark) } : own
}
/**
 * The least an autoscaled compute's memory goes to while it runs: its Database's least, or the bottom of the step it started in when that is more. The step's bottom holds even when the
 * owner has since set a most below it: the buffer it started with does not fit in less, so the lowering waits for the next start (the compute then sits at the bottom, and its status says so).
 */
export const scaleBounds = (scale: { min: number; max: number }, mark: StepMark | undefined) => ({ min: Math.max(scale.min, mark?.bottom ?? 0), max: scale.max })
/** The smallest limit a running compute may be given: the bottom of the step it started in (0 for a compute started before steps or in the first step). */
export const stepFloor = (mark: StepMark | undefined): number => mark?.bottom ?? 0

/** Everything a start takes from the database's object and the Platform's rules. */
export interface StartPlan {
  memory: Memory
  autoscaled: boolean
  sharedBuffers: string
  maxConnections: number
  /** The cache's ceiling in MiB; 0 when the cache is off. */
  cacheMb: number
  /** The size in MiB of the compute's /dev/shm (usage.ts: shmMi), from the limit it starts with and the database's `shm`, else the platform's. */
  shmMi: number
  step: StepStart
  mark: StepMark
  /** The record for the Database's status. */
  record: StepRecord
}
/** What the Database's `status.step` holds (and `held`, with `heldAt`, which the size loop writes). */
export interface StepRecord { bottom: string; top: string; sharedBuffers: string; maxConnections: number; cache: string; request: string; because: string; at: string }

export interface PlanInput {
  spec: any
  platform: Memory
  /** The most memory the database held for 15 minutes in its last awake period (`status.step.held`), in bytes. */
  held?: number
  settings: StepSettings
  cache: CacheRule
  /** The platform's `computes.shm`; none: half of the memory limit. A database's own `shm` wins over it. */
  shm?: string
  /** A drill's own buffer (`128MB` to `16384MB`), which replaces the step's, 128MB too. */
  drillBuffers?: string
  /** A replica's primary's connection limit: a standby with a lower `max_connections` than its primary can overrun its lock table, so it takes at least this. */
  minConnections?: number
  /** The highest step this start may take (`status.step.cap`, or the one a wake that was refused for room is trying): never the one above it. Nothing: the step of what it held. */
  maxStep?: number
  /** The most memory any machine can give a compute (the largest allocatable memory of the platform's machines), in bytes; undefined when not known. A step whose request is more is not started in. */
  placeable?: number
  /** A rollover's standby never starts with less memory than the compute it replaces holds now (its limit, which autoscale may have grown past its step's bottom): a smaller one would be killed as its sessions come, or shrink what the database was using. Within the range. */
  atLeast?: number
  /** `held` was measured by the compute this start replaces (the status's `heldAt` is that compute's own start), so it is what the database needs and the step is its. When it is not (a compute made by an earlier release, or one awake for less than 15 minutes) a rollover's standby takes the step of the larger of `held` and `atLeast`: the limit then says how big the compute is. */
  measured?: boolean
  now: number
}

/**
 * What a compute is started with. An autoscaled database starts in the step of what it held last (or its least), at no less than that step's bottom, its
 * buffer and connection limit the step's, its cache's ceiling its most. A database of a fixed size is in the step of that size. A database up to 1 GiB gets
 * exactly the settings every compute had before steps. A step whose request no machine can place is never started in: the step below is taken instead,
 * so that a wake is never refused for a step.
 */
export function planStart(i: PlanInput): StartPlan {
  const scale = autoscaleOf(i.spec)
  const fixed = desiredMemory(i.spec?.memory, i.platform)
  const size = quantityBytes(fixed.limit) ?? 0
  const range = scale ?? { min: size, max: size }
  // a rollover's standby takes the step of what the compute it replaces needed (`held`, measured by that compute); only when that compute has measured no need (one made by an earlier release, or awake for
  // less than the 15 minutes that make one) its limit says how big it is, and the step is the larger of the two. A limit that a short spike grew is no need: it must not lift the database into a step it does not use.
  const fromLimit = scale && !i.measured && i.atLeast !== undefined && i.atLeast > (i.held ?? 0)
  const wanted0 = pickStep(range, fromLimit ? i.atLeast : i.held, i.settings)
  // a cap (a start refused for room, or never Ready, one step above): the step below it, down to the first, whatever the database held
  const capped = i.maxStep !== undefined && wanted0.index > i.maxStep
  const picked = capped ? stepAt(Math.max(0, i.maxStep!), i.settings) : wanted0
  const most = scale ? scale.max : size
  const build = (step: Step) => {
    const start = stepStart(step, most, i.settings)
    // an autoscaled compute starts no lower than its step's bottom (and never goes below it while it runs); the first step has none
    const floor = step.bottom
    const limit = scale ? Math.max(scale.min, floor, Math.min(scale.max, i.atLeast ?? 0)) : size
    const wanted = scale ? scaledRequest(i.spec?.memory?.request, i.platform.request, scale.min) : fixed.request
    // a request above the limit is refused by Kubernetes, so the floor is cut to it
    const request = Math.min(limit, Math.max(quantityBytes(wanted) ?? 0, start.requestFloor))
    const memory: Memory = scale ? { request: mi(request), limit: mi(limit) } : { request: start.requestFloor ? mi(request) : fixed.request, limit: fixed.limit }
    return { step, start, floor, memory, request }
  }
  let got = build(picked)
  while (i.placeable !== undefined && got.step.index > 0 && got.request > i.placeable) got = build(stepAt(got.step.index - 1, i.settings))
  const { step, start, floor, memory } = got
  const connections = Math.max(start.maxConnections, i.minConnections ?? 0)
  const buffers = i.drillBuffers ?? `${start.sharedBuffersMb}MB`
  // a fixed size's cache may grow to its step's top (a resize inside the step is followed in place); an autoscaled one's to its most
  const cacheMb = cacheCeilingMb(scale ? scale.max : step.top, i.cache)
  const base = fromLimit ? `the compute it replaced had ${mi(i.atLeast!)}${i.held !== undefined ? `, more than the ${mi(i.held)} it held for 15 minutes` : ''}` : i.held !== undefined && scale ? `it held ${mi(i.held)} for 15 minutes in its last awake period` : scale ? 'its least: nothing held for 15 minutes in its last awake period' : 'its size'
  const because = capped ? `${base}; the step above could not be started for room, so this one` : base
  const becauseFull = step.index !== picked.index ? `${because}; no machine can place the step above, so this one` : because
  const record: StepRecord = {
    bottom: mi(step.bottom), top: mi(step.top), sharedBuffers: buffers, maxConnections: connections,
    cache: cacheMb > 0 ? `${cacheMb}Mi` : 'off', request: memory.request, because: becauseFull, at: new Date(i.now).toISOString(),
  }
  return { memory, autoscaled: Boolean(scale), sharedBuffers: buffers, maxConnections: connections, cacheMb, shmMi: shmMi(quantityBytes(memory.limit), [i.spec?.shm, i.shm].find((x) => typeof x === 'string' && SHM_SETTING.test(x)), Number.parseInt(buffers, 10) || undefined), step: { ...start, maxConnections: connections }, mark: { at: record.at, bottom: floor, requestFloor: start.requestFloor, top: step.top }, record }
}

// ---- what a database held, for the step its next start takes
/** The window a memory must be held for to count (15 minutes), and the longest gap between two readings that is still one run of readings. */
export const HELD_WINDOW_MS = 15 * 60_000
const HELD_GAP_MS = 60_000
export interface HeldState { samples: { at: number; need: number }[]; best: number }
/**
 * One reading of what a compute needs (`need`, in bytes) added to its history. `best` is the most it has needed for a whole 15 minutes in a row so far:
 * the highest, over every 15-minute run of readings, of the lowest reading in that run. A gap in the readings (a control layer that was away) starts the
 * history again, so a run is never read across a time nobody looked.
 */
export function heldSample(state: HeldState | undefined, at: number, need: number): HeldState {
  let samples = state?.samples ?? []
  if (samples.length && at - samples[samples.length - 1]!.at > HELD_GAP_MS) samples = []
  samples = [...samples, { at, need }]
  // keep one reading at or before the window's start: it is what the window began with
  while (samples.length > 1 && samples[1]!.at <= at - HELD_WINDOW_MS) samples = samples.slice(1)
  let best = state?.best ?? 0
  if (samples[0]!.at <= at - HELD_WINDOW_MS) best = Math.max(best, Math.min(...samples.map((x) => x.need)))
  return { samples, best }
}

/** A quantity of bytes rounded up to 64 MiB, the unit the status and the sizes are kept in, so that a reading that drifts a little is no change. */
export const wholeHeld = (bytes: number): number => Math.ceil(bytes / (64 * MI)) * 64 * MI

// ---- what a database reads
/**
 * The data a compute has read that counts toward its size, in bytes: nothing for a compute that started before steps (it is sized as it always was, so an upgrade changes no running compute),
 * and no more than its cache can hold (`ceiling`, the cache's largest: the estimate counts every distinct page read, whatever the cache's size).
 */
export const readsCounted = (read: number | undefined, ceiling: number, started: boolean): number | undefined => (started && ceiling > 0 && read !== undefined ? Math.min(read, ceiling) : undefined)
/** What a compute needs, for the step its next start takes: what its sessions hold, or the data it read when that is more, the data counted for no more than the limit the compute had (it never held more). */
export const heldNeed = (working: number, reads: number | undefined, limit: number): number => Math.max(working, reads === undefined ? 0 : Math.min(reads, limit))
/**
 * The pages (8 KiB each) a compute's cache says its database has read in the last `seconds`, from the text its compute_ctl gives at
 * `/autoscaling_metrics`; undefined when it gives none (the cache is off, or the compute is starting).
 */
export function readPages(text: string, seconds: number): number | undefined {
  const m = new RegExp(`^lfc_approximate_working_set_size_windows\\{duration_seconds="${seconds}"\\} (-?[0-9]+(?:\\.[0-9]+)?)\\s*$`, 'm').exec(text)
  const n = m ? Number(m[1]) : NaN
  return Number.isFinite(n) && n >= 0 ? n : undefined
}
/** The size of the data a compute has read in the last 15 minutes, in bytes. */
export const readBytes = (text: string): number | undefined => {
  const pages = readPages(text, 900)
  return pages === undefined ? undefined : pages * 8192
}
