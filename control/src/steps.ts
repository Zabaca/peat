// Memory steps: the settings Postgres fixes at start (the buffer, the connection limit) and the cache's ceiling, taken from the step a database's
// memory sits in, inside the least and most its owner set. Pure: the control layer reads what it needs from the objects and the pods and writes what
// this says.
import { autoscaleOf, desiredMemory, type Memory, mi, quantityBytes, scaledRequest } from './usage'

const MI = 2 ** 20
const GI = 2 ** 30

/** What a compute is started with that today's platform has always given: the buffer (`shared_buffers`) and the connection limit. A database up to 1 GiB keeps both. */
export const TODAY_BUFFER_MB = 128
export const TODAY_CONNECTIONS = 100

/**
 * The Platform's rules for a step (`computes.steps`). A step is `width` times as wide as the one below: up to 1 GiB, then 1 GiB to `width` GiB, and so on.
 * The buffer is `bufferShare` of the step's bottom (never below today's 128 MB), the connection limit `connectionsPerGiB` for each GiB of the step's top
 * (never below today's 100, at most `maxConnections`), and the compute asks its machine for at least `requestBuffers` times its buffer.
 */
export interface StepSettings { width: number; bufferShare: number; connectionsPerGiB: number; maxConnections: number; requestBuffers: number }
export const DEFAULT_STEP_SETTINGS: StepSettings = { width: 4, bufferShare: 0.25, connectionsPerGiB: 100, maxConnections: 4000, requestBuffers: 2 }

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
/** The cache's ceiling in MiB for a database whose most is `most` bytes: that most, never past the Platform's bound; 0 when the cache is off. */
export const cacheCeilingMb = (most: number, rule: CacheRule): number => {
  if (rule.off) return 0
  const mb = Math.floor(most / MI)
  return rule.boundMb > 0 ? Math.min(mb, Math.floor(rule.boundMb)) : mb
}

/** The memory floor of a step an autoscaled compute started in: it never goes below it while it runs. */
export const STEP_ANNOTATION = 'peat.zabaca.com/memory-step'
/** What a compute's pod records of the step it started in: when (the Database's `status.step.at` says the same), the step's bottom and the request it asked for at least. */
export interface StepMark { at: string; bottom: number; requestFloor: number }
export const markOf = (pod: any): StepMark | undefined => {
  try {
    const m = JSON.parse(String(pod?.metadata?.annotations?.[STEP_ANNOTATION] ?? ''))
    return typeof m?.at === 'string' && Number.isFinite(m.bottom) && Number.isFinite(m.requestFloor) ? { at: m.at, bottom: Number(m.bottom), requestFloor: Number(m.requestFloor) } : undefined
  } catch { return undefined }
}

/** A request raised to the floor of the step a compute started in (steps.ts): a compute in a step above the first asks its machine for at least twice its buffer. */
export const stepRequest = (request: string, mark: StepMark | undefined): string => (mark?.requestFloor ? mi(Math.max(quantityBytes(request) ?? 0, mark.requestFloor)) : request)
/**
 * The memory settings of a compute that its Database asks for, with the request raised to its step's floor, so that the loops below never lower it. A compute with no step (started
 * before steps) and one in the first step keep exactly the settings their Database gives.
 */
export function ownWithStep(own: { request?: string; limit?: string } | undefined, platform: Memory, mark: StepMark | undefined): { request?: string; limit?: string } | undefined {
  return mark?.requestFloor ? { ...own, request: stepRequest(desiredMemory(own, platform).request, mark) } : own
}
/** The least an autoscaled compute's memory goes to while it runs: its Database's least, or the bottom of the step it started in when that is more (never past its most). */
export const scaleBounds = (scale: { min: number; max: number }, mark: StepMark | undefined) => ({ min: Math.max(scale.min, Math.min(mark?.bottom ?? 0, scale.max)), max: scale.max })

/** Everything a start takes from the database's object and the Platform's rules. */
export interface StartPlan {
  memory: Memory
  autoscaled: boolean
  sharedBuffers: string
  maxConnections: number
  /** The cache's ceiling in MiB; 0 when the cache is off. */
  cacheMb: number
  step: StepStart
  mark: StepMark
  /** The record for the Database's status. */
  record: StepRecord
}
/** What the Database's `status.step` holds. */
export interface StepRecord { bottom: string; top: string; sharedBuffers: string; maxConnections: number; cache: string; request: string; because: string; at: string }

export interface PlanInput {
  spec: any
  platform: Memory
  /** The most memory the database held for 15 minutes in its last awake period (`status.step.held`), in bytes. */
  held?: number
  settings: StepSettings
  cache: CacheRule
  /** A drill's own buffer (`256MB` to `16384MB`), which replaces the step's. */
  drillBuffers?: string
  now: number
}

/**
 * What a compute is started with. An autoscaled database starts in the step of what it held last (or its least), at no less than that step's bottom, its
 * buffer and connection limit the step's, its cache's ceiling its most. A database of a fixed size is in the step of that size. A database up to 1 GiB gets
 * exactly the settings every compute had before steps.
 */
export function planStart(i: PlanInput): StartPlan {
  const scale = autoscaleOf(i.spec)
  const fixed = desiredMemory(i.spec?.memory, i.platform)
  const size = quantityBytes(fixed.limit) ?? 0
  const range = scale ?? { min: size, max: size }
  const step = pickStep(range, i.held, i.settings)
  const most = scale ? scale.max : size
  const start = stepStart(step, most, i.settings)
  // an autoscaled compute starts no lower than its step's bottom (and never goes below it while it runs); the first step has none
  const floor = scale ? Math.min(step.bottom, scale.max) : 0
  const limit = scale ? Math.max(scale.min, floor) : size
  const wanted = scale ? scaledRequest(i.spec?.memory?.request, i.platform.request, scale.min) : fixed.request
  // a request above the limit is refused by Kubernetes, so the floor is cut to it
  const request = Math.min(limit, Math.max(quantityBytes(wanted) ?? 0, start.requestFloor))
  const memory: Memory = scale ? { request: mi(request), limit: mi(limit) } : { request: start.requestFloor ? mi(request) : fixed.request, limit: fixed.limit }
  const buffers = i.drillBuffers ?? `${start.sharedBuffersMb}MB`
  // a fixed size's cache may grow to its step's top (a resize inside the step is followed in place); an autoscaled one's to its most
  const cacheMb = cacheCeilingMb(scale ? scale.max : step.top, i.cache)
  const because = i.held !== undefined && scale ? `it held ${mi(i.held)} for 15 minutes in its last awake period` : scale ? 'its least: nothing held for 15 minutes in its last awake period' : 'its size'
  const record: StepRecord = {
    bottom: mi(step.bottom), top: mi(step.top), sharedBuffers: buffers, maxConnections: start.maxConnections,
    cache: cacheMb > 0 ? `${cacheMb}Mi` : 'off', request: memory.request, because, at: new Date(i.now).toISOString(),
  }
  return { memory, autoscaled: Boolean(scale), sharedBuffers: buffers, maxConnections: start.maxConnections, cacheMb, step: start, mark: { at: record.at, bottom: floor, requestFloor: start.requestFloor }, record }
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
