// The warm rollover: how a running compute is replaced by one that is already running (a standby of the same timeline, promoted), so that a planned replacement
// cuts no session of a database that is not writing at that moment, and the new compute starts with the old one's cache. This file holds the decisions and the
// shapes, with no cluster: the control layer's own loop (control/rollover.ts) reads the cluster and does what they say.
//
// How it goes, and why it never has two writers:
//   1. A standby is made: a pod of the same Deployment, started from a Replica spec on the primary's own timeline (it reads the write-ahead log from the safekeepers, as a read replica
//      does), with the settings of the step the compute is going to. It is not Ready (its probe says "writable"), so no client is ever sent to it.
//   2. The old compute's local cache is carried to it (the pages it holds, read again from the pageserver by the standby).
//   3. When no transaction has been running for a moment, the door is shut (the gateways are handed no address, so a new connection waits as it does for a database that is starting), the old
//      compute is stopped (compute_ctl's /terminate: Postgres shuts down, then the safekeepers elect at a higher term, which fences it for good, and the log position it flushed is answered),
//      and the standby is promoted at that position. The old compute is stopped before the new one writes: no moment has two writers.
//   4. A rollover that fails before the old compute is stopped puts the Deployment back and leaves the old compute serving. One that fails after it is stopped makes the next compute from the
//      stored spec, which is what every replacement did before, with the standby removed first so that two never run.
import { windowAt, type Window } from './quiet-hours'
import { durationMs } from './api/schema'

export const ROLL_LABEL = 'peat.zabaca.com/roll'
/** The annotation a compute pod carries: what its settings were made from (its image and the platform's settings that a start fixes), so that a settings change makes it stale. */
export const SETTINGS_ANNOTATION = 'peat.zabaca.com/settings'
export const standbyKey = (id: string) => `standby-${id}.json`
export const beforeKey = (id: string) => `before-${id}.json`
export const ROLL_ID = /^r-[0-9a-f]{12}$/
/** The faults a drill may inject into a rollover of its own database: the standby never starts, the promotion is asked for a position the standby cannot reach, the control layer ends in the middle. */
export const ROLLOVER_FAULTS = ['standby-stuck', 'promote', 'crash-preparing', 'crash-after-terminate'] as const
/**
 * The control layer's own environment variable that turns a fault on: `<database>=<fault>`, set by the drills' guard on the control layer's Deployment and nowhere else. A fault is never read from a
 * Database object (any owner may write one; a fault that ends the control layer, or holds a standby back, is not for a tenant to ask), and only for a database whose name begins `drill`.
 */
export const FAULT_ENV = 'ROLLOVER_DRILL_FAULT'
export function faultFor(setting: string | undefined, db: string): string | undefined {
  const m = /^(drill[a-z0-9-]*)=([a-z-]+)$/.exec(String(setting ?? '').trim())
  return m && m[1] === db && (ROLLOVER_FAULTS as readonly string[]).includes(m[2]!) ? m[2] : undefined
}

export type RolloverPhase = 'waiting' | 'preparing' | 'switching' | 'done' | 'failed' | 'stopped'
export type RolloverKind = 'command' | 'step' | 'release' | 'drain' | 'resize'
export interface RolloverStatus {
  id?: string
  kind?: RolloverKind
  why?: string
  phase?: RolloverPhase
  oldPod?: string
  standbyPod?: string
  /** The pods the control layer asks to exec into (the operator grants exec on them while a rollover needs it). */
  pods?: string[]
  /** The machines the old compute and its standby are on: no other rollover starts on them meanwhile. */
  nodes?: string[]
  message?: string
  startedAt?: string
  switchedAt?: string
  putOffUntil?: string
  /** Failures of the switch in the last day (only a rollover that ends well clears them: a person's request that is merely put off does not). */
  failures?: number
  failuresSince?: string
  /** Set when the database's own automatic rollovers were stopped by its failures; kept until a rollover of it ends well (a person's request that is put off does not clear it, and nothing ages it out). */
  stoppedAt?: string
  /** When a drain (or a taint it does not tolerate) was first seen on the machine its compute runs on: the drain waits for the rollover until `drainWait` after this, then goes on and cuts the compute. */
  drainSince?: string
  /** When the switch of an automatic rollover of this database last failed. Kept through later rollovers that end well, so the platform's stop cannot be undone by one: only the platform operator clears that stop. */
  switchFailedAt?: string
  /** The id of the last rollover that ended with the standby serving: a standby pod of this id starts as the primary when it is started again. */
  completed?: string
  /** When the last rollover ended (done or failed): the hour between two automatic rollovers of a database, read from it. */
  endedAt?: string
  /** Set just before the old compute is asked to stop: from then on a layer that finds the rollover cannot take the old compute for a writer. */
  terminateAskedAt?: string
  /** Unlogged tables with rows (their rows are in no log: a rollover empties them as any restart does) were found: an automatic rollover waits for a sleep, the restart hours or a person. */
  unlogged?: number
  /** When a release's stale compute was first seen, and when it is rolled at the latest. */
  staleSince?: string
  /** Step-ups by growth (its memory need passed the top of its step) that ended well in the last day, and when that day began: past `stepUpsPerDay` a database takes no more by itself until the day is over. */
  stepUps?: number
  stepUpsSince?: string
  /** Set while a rollover is under way: it is a step-up by growth (it counts toward the day's, and is told so), and it carries the need the size loop held to the new compute, so a layer that takes it over ends it as the first would have. */
  growth?: boolean
  carriesHeld?: boolean
  /** What the last rollover measured: how long no compute accepted a connection, how many sessions it cut, what the cache carried. */
  gapMs?: number
  sessionsCut?: number
  cache?: string
}

export interface RolloverSettings {
  enabled: boolean
  /** A transaction older than this is a long one: the moment waits for it. */
  longTransactionMs: number
  /** How long the moment is waited for before the rollover is put off. */
  waitMs: number
  /** How long a put-off rollover waits before it is tried again. */
  putOffMs: number
  /** Failures in a day after which it stops and asks a person. */
  failuresPerDay: number
  /** Without restart hours, how long a compute that runs an old release or old settings is left before it is rolled (0: at once). */
  staleAfterMs: number
  /** How long a drain waits for the rollover of the compute it holds before it goes on and cuts it (the disruption budget is lifted then), and the age at which a rollover for a drain no longer waits for a long transaction. */
  drainWaitMs: number
  /** The platform operator's clearing of the platform-wide stop: failures of a switch before this time (ms since the epoch; 0 for never) are not counted. */
  resumeAfter: number
  /** The platform's step-up switch: a database whose memory need passes the top of its step rolls over into the step it needs by itself. Off: it takes that step at its next start. Drill databases are stepped whatever it says. */
  stepUp: boolean
  /** How many times a day a database steps up by itself (growth): a database that keeps filling whatever memory it is given is not followed up the table for ever. */
  stepUpsPerDay: number
  /** How many rollovers may be under way at once across the platform when one the platform starts by itself (a stale compute, a database that outgrew its step) begins: those that fall due together start one after another, not all in one pass. A person's request, a drain, and the owner's resize (a larger size, a size its machine cannot hold) are never held by it. */
  concurrency: number
}
export const DEFAULT_ROLLOVER_SETTINGS: RolloverSettings = { enabled: true, longTransactionMs: 5000, waitMs: 120_000, putOffMs: 900_000, failuresPerDay: 3, staleAfterMs: 0, drainWaitMs: 600_000, resumeAfter: 0, stepUp: true, stepUpsPerDay: 3, concurrency: 1 }
export const rolloverSettingsOf = (env: Record<string, string | undefined>): RolloverSettings => {
  const n = (k: string, f: number) => { const v = Number(env[k]); return env[k] && Number.isFinite(v) && v >= 0 ? v : f }
  const ms = (k: string, f: number) => { try { return env[k] ? durationMs(String(env[k])) : f } catch { return f } }
  return {
    enabled: env['ROLLOVER_ENABLED'] !== 'false',
    longTransactionMs: ms('ROLLOVER_LONG_TRANSACTION', DEFAULT_ROLLOVER_SETTINGS.longTransactionMs),
    waitMs: ms('ROLLOVER_WAIT', DEFAULT_ROLLOVER_SETTINGS.waitMs),
    putOffMs: ms('ROLLOVER_PUT_OFF', DEFAULT_ROLLOVER_SETTINGS.putOffMs),
    failuresPerDay: Math.max(1, Math.floor(n('ROLLOVER_FAILURES_PER_DAY', DEFAULT_ROLLOVER_SETTINGS.failuresPerDay))),
    staleAfterMs: ms('ROLLOVER_STALE_AFTER', DEFAULT_ROLLOVER_SETTINGS.staleAfterMs),
    drainWaitMs: ms('ROLLOVER_DRAIN_WAIT', DEFAULT_ROLLOVER_SETTINGS.drainWaitMs),
    resumeAfter: Number.isFinite(Date.parse(String(env['ROLLOVER_RESUME_AFTER'] ?? ''))) ? Date.parse(String(env['ROLLOVER_RESUME_AFTER'])) : 0,
    stepUp: env['ROLLOVER_STEP_UP'] !== 'false',
    stepUpsPerDay: Math.max(1, Math.floor(n('ROLLOVER_STEP_UPS_PER_DAY', DEFAULT_ROLLOVER_SETTINGS.stepUpsPerDay))),
    concurrency: Math.max(1, Math.floor(n('ROLLOVER_CONCURRENCY', DEFAULT_ROLLOVER_SETTINGS.concurrency))),
  }
}

const ACTIVE: RolloverPhase[] = ['preparing', 'switching']
export const rolloverActive = (r: RolloverStatus | undefined): boolean => !!r?.phase && ACTIVE.includes(r.phase)

/** Whether a compute pod is a rollover's standby that has not been promoted: it has the rollover's label, the rollover is under way, and it is not the old compute. */
export function isStandbyPod(pod: any, rollover: RolloverStatus | undefined): boolean {
  const id = pod?.metadata?.labels?.[ROLL_LABEL]
  return !!id && rolloverActive(rollover) && rollover!.id === id && pod.metadata.name !== rollover!.oldPod
}

/**
 * Whether a compute pod was made for a rollover that is over without it serving, and is not Ready: it carries the label of a rollover that is neither under way nor the last that ended with its
 * standby serving (`completed`). That is what a rollover that was put back leaves when the Deployment keeps its template (the clean-up was refused, or never finished): the Deployment goes on making
 * a pod of that template, which is told to hold (`standbyAnswer`) and is never Ready. It is nobody's compute, and no rollover waits for it. A Ready pod is never one: it is serving.
 */
export function isLeftoverPod(pod: any, rollover: RolloverStatus | undefined): boolean {
  const id = pod?.metadata?.labels?.[ROLL_LABEL]
  if (!id || rollover?.completed === id || (rolloverActive(rollover) && rollover!.id === id)) return false
  return !pod.status?.conditions?.some((c: any) => c.type === 'Ready' && c.status === 'True')
}
/** Whether a compute pod is no compute of its database and never will be: a rollover's standby, or a pod a rollover left behind. The database's compute is the newest pod that is not one of these. */
export const isNotCompute = (pod: any, rollover: RolloverStatus | undefined): boolean => isStandbyPod(pod, rollover) || isLeftoverPod(pod, rollover)

/**
 * What a compute pod that was made for a rollover is told when it starts (it asks the control layer, `GET /compute/standby`): `standby` while its rollover is under way (it starts as a
 * replica on the standby spec), `primary` once its rollover ended with it serving (it starts from the stored spec, as every compute does), and `hold` otherwise (a rollover that was
 * put back, or another's: it starts nothing, and is removed). Never `primary` for a pod whose rollover did not end with it serving: that is how two writers would come.
 */
export function standbyAnswer(roll: string, rollover: RolloverStatus | undefined, fault?: string): 'standby' | 'primary' | 'hold' {
  if (!rollover) return 'hold'
  // a drill's fault: the standby never starts (the drill database's annotation, honoured for a drill database only)
  if (fault === 'standby-stuck' && rollover.id === roll && rolloverActive(rollover)) return 'hold'
  if (rollover.completed === roll) return 'primary'
  if (rollover.id === roll && rolloverActive(rollover)) return 'standby'
  return 'hold'
}

/** Whether the control layer's `/compute/current` may say yes for a pod: never for the old compute once its rollover is switching (its compute_ctl has ended or is about to, and it is never started again), nor for a standby. */
export function currentDuringRollover(pod: any, rollover: RolloverStatus | undefined): boolean {
  if (isNotCompute(pod, rollover)) return false
  if (rollover?.phase === 'switching' && pod?.metadata?.name === rollover.oldPod) return false
  return true
}

/** The settings a compute is started from, as a short stamp: when it differs from the one a pod carries, the pod is stale. */
export function settingsStamp(parts: Record<string, unknown>): string {
  const text = JSON.stringify(Object.keys(parts).sort().map((k) => [k, parts[k]]))
  let h = 0x811c9dc5
  for (let i = 0; i < text.length; i++) { h ^= text.charCodeAt(i); h = Math.imul(h, 0x01000193) >>> 0 }
  return h.toString(16).padStart(8, '0')
}
/** Why a running compute pod is stale (its image is not the one now, or it was made from other settings, or by a release that did not stamp them), or null. */
export function staleReason(pod: any, now: { image: string; stamp: string }): string | null {
  const image = pod?.spec?.containers?.find((c: any) => c.name === 'compute')?.image
  if (image && image !== now.image) return `its image is ${image}, the platform's now ${now.image}`
  const stamp = pod?.metadata?.annotations?.[SETTINGS_ANNOTATION]
  if (stamp === undefined) return 'it was made before its settings were recorded'
  if (stamp !== now.stamp) return 'it was made from settings the platform has changed'
  return null
}

/** A wait written for a person: whole hours when it is a whole number of them (24 h), else minutes (90 min), else seconds. */
export const waitText = (ms: number): string => ms % 3_600_000 === 0 ? `${ms / 3_600_000} h` : ms % 60_000 === 0 ? `${ms / 60_000} min` : `${Math.round(ms / 1000)} s`

export interface RolloverFacts {
  now: number
  settings: RolloverSettings
  /** The platform's quiet hours. */
  quiet: Window[]
  /** The platform's restart hours (a stale compute is rolled inside them; none: after `staleAfterMs`, at once by default). */
  restartHours: Window[]
  status: RolloverStatus | undefined
  /** What asks for a rollover now. */
  command: boolean
  /** The step its owner's range or size gives is above the step the compute runs in. */
  stepUp: boolean
  /** Why the compute's memory need (held for 15 minutes, counting the data it reads) passes the top of the step it runs in while its owner's most allows a higher one and a machine can place it, or null: the growth trigger. Not asked of a database the platform's step-up switch is off for. */
  stepGrowth?: string | null
  /** Why the compute is stale, or null. */
  stale: string | null
  /** The machines other rollovers hold. */
  busyNodes: Set<string>
  /** How many other rollovers are under way on the platform now, of any kind (those the control layer has just started count too). Not given: not counted, and nothing is held for them. */
  underWay?: number
  /** The machine the compute is on. */
  node: string | undefined
  /** The owner opted this database out of automatic rollovers (`spec.rollover.automatic: false`): only a person's request rolls it. */
  optOut?: boolean
  /** Why every automatic rollover on the platform is stopped (`platformStop`), or null. */
  platformStop?: string | null
  /** Why the machine the compute is on is being emptied (cordoned, or tainted so that the compute must go), or null. */
  drain?: string | null
  /** The drain is a removal tool's (the machine carries a taint such a tool puts on it): the machine is going, and a drain that waited out its time may end a long transaction and empty unlogged tables. A cordon alone is not: nothing says an eviction is coming. */
  drainRemoval?: boolean
  /** The compute asked for a size its machine cannot hold (the kubelet's resize is Infeasible there), or null. */
  resizeStuck?: string | null
}
export type RolloverVerdict =
  | { kind: 'none' }
  | { kind: 'start'; trigger: RolloverKind; why: string; /** The step-up is a growth's (its memory need passed its step's top), not its owner's change of size: it counts toward the day's step-ups. */ growth?: boolean; /** A drain that has waited as long as it will may end a long transaction and empty unlogged tables (the machine is being removed). */ force?: boolean }
  | { kind: 'wait'; message: string; until?: number; staleSince?: number }
  | { kind: 'stopped'; message: string }

/** The failures counted in the last day: the count, and when the day began. */
export function failuresToday(s: RolloverStatus | undefined, now: number): number {
  const since = Date.parse(String(s?.failuresSince ?? ''))
  return s?.failures && Number.isFinite(since) && now - since < 86_400_000 ? s.failures : 0
}
/** The step-ups by growth that ended well in the day that began at `stepUpsSince`. */
export function stepUpsToday(s: RolloverStatus | undefined, now: number): number {
  const since = Date.parse(String(s?.stepUpsSince ?? ''))
  return s?.stepUps && Number.isFinite(since) && now - since < 86_400_000 ? s.stepUps : 0
}
const windowText = (w: Window) => `${w.start} to ${w.end}${w.timeZone ? ` ${w.timeZone}` : ' UTC'}`

/** One automatic rollover of a database at most in this long (a step the compute cannot reach, a stale mark that does not clear: no rollover loop). */
export const AUTOMATIC_EVERY_MS = 3_600_000
/**
 * What a database that is awake and not being rolled does about a rollover now. Pure: the same facts give the same verdict.
 * A person's request is always taken, at any hour and on any day (it ignores the put-off, and a rollover of it that ends well clears the failures and the stop; one that is only put off clears nothing) but still waits for a free machine and for a moment with no long transaction;
 * the owner's change of step is a person's resize and goes at once too; a stale compute is rolled inside the restart hours when the platform names some, and otherwise `staleAfterMs` after it was first seen (at once by default),
 * and never inside the quiet hours (one that is under way when they begin waits for them to end: control/rollover.ts). Three failures in a day stop a database's automatic rollovers until a person
 * asks for one; `platformStop` stops every database's. A database an automatic rollover ended well on less than an hour ago is not rolled again by itself.
 */
export function rolloverVerdict(f: RolloverFacts): RolloverVerdict {
  const s = f.status
  if (!f.settings.enabled && !f.command) return { kind: 'none' }
  if (rolloverActive(s)) return { kind: 'none' }
  // a drain is a person's doing (they cordoned the machine): the owner's opt-out does not keep the compute where it must go, and the stops below do not hold it
  if (!f.command && f.optOut && !f.drain) return { kind: 'none' }
  const growth = !f.command && !f.drain && !f.resizeStuck && !f.stepUp && !!f.stepGrowth
  const trigger: { kind: RolloverKind; why: string } | null = f.command ? { kind: 'command', why: 'asked for with requests.rollover' } : f.drain ? { kind: 'drain', why: f.drain } : f.resizeStuck ? { kind: 'resize', why: f.resizeStuck } : f.stepUp ? { kind: 'step', why: "the memory its owner asks for is above the step its compute runs in" } : f.stepGrowth ? { kind: 'step', why: f.stepGrowth } : f.stale ? { kind: 'release', why: f.stale } : null
  if (!trigger) return s?.staleSince && !f.stale ? { kind: 'wait', message: '' } : { kind: 'none' }
  // a person's request and a drain go at once, at any hour, and neither is held by the stops or the hour between two automatic rollovers
  const person = f.command || trigger.kind === 'drain'
  if (!person) {
    // until a rollover of it ends well (a person's request asks for one; one that is only put off does not clear the stop): the stop does not age out
    if (s?.stoppedAt || s?.phase === 'stopped' || failuresToday(s, f.now) >= f.settings.failuresPerDay) return { kind: 'stopped', message: `stopped: ${failuresToday(s, f.now) || f.settings.failuresPerDay} rollovers failed in a day; it starts no more by itself until a person asks for one (peat rollover <name>)` }
    if (f.platformStop) return { kind: 'wait', message: f.platformStop }
    // a database that has stepped up as often as a day allows is not followed up the table for ever: whatever memory it is given, it fills (a leak, a cache that takes all it is given); a person's request still rolls it
    if (growth && stepUpsToday(s, f.now) >= f.settings.stepUpsPerDay) return { kind: 'wait', message: `it has stepped up ${stepUpsToday(s, f.now)} times in a day (the most it does by itself, computes.rollover.stepUpsPerDay) and still needs more than its step's top: ${f.stepGrowth}; it takes another step by itself after the day, or when a person asks (peat rollover <name>)`, until: Date.parse(String(s?.stepUpsSince ?? '')) + 86_400_000 }
    // an automatic rollover that ended well an hour ago at most is not followed by another automatic one (a step it cannot reach, a stale mark that does not clear: no loop); a person's request is not one of those
    const done = s?.phase === 'done' && s.kind !== 'command' ? Date.parse(String(s.endedAt ?? '')) : NaN
    if (Number.isFinite(done) && f.now - done < AUTOMATIC_EVERY_MS) return { kind: 'none' }
  }
  if (!f.command) {
    const putOff = Date.parse(String(s?.putOffUntil ?? ''))
    // a drain has its own clock (the wait of the drain): a put-off another kind of rollover left (a release's 15 minutes) does not hold it, only one a drain's own rollover left (a minute at most)
    const holds = trigger.kind !== 'drain' || s?.kind === 'drain'
    if (holds && Number.isFinite(putOff) && putOff > f.now) return { kind: 'wait', message: String(s?.message ?? 'put off'), until: putOff }
  }
  // the quiet hours hold the platform's own doing (a stale compute, a database that grew past its step); a person's request and a person's resize go at once
  const quiet = trigger.kind === 'release' || growth ? windowAt(f.quiet, new Date(f.now)) : null
  if (quiet) return { kind: 'wait', message: `waits for the end of the platform's quiet hours (${windowText(quiet)})`, until: f.now + 60_000 }
  if (f.node && f.busyNodes.has(f.node)) return { kind: 'wait', message: `waits for another rollover on its machine ${f.node} to end`, until: f.now + 10_000 }
  if (trigger.kind === 'release') {
    // a stale compute is rolled inside the restart hours when there are some, else `staleAfterMs` after it was first seen (0 by default: at once)
    const first = Date.parse(String(s?.staleSince ?? '')) || f.now
    if (f.restartHours.length) {
      if (!windowAt(f.restartHours, new Date(f.now))) return { kind: 'wait', message: `stale (${trigger.why}): rolled in the restart hours`, staleSince: first }
    } else if (f.now - first < f.settings.staleAfterMs) return { kind: 'wait', message: `stale (${trigger.why}): rolled ${waitText(f.settings.staleAfterMs)} after it was first seen`, staleSince: first }
  }
  // the rollovers the platform starts by itself (a stale compute, growth past a step) that fall due together start one after another, not all in one pass: each standby needs room beside its compute, and standbys of
  // rollovers started together land on one another's machines and are put off. The owner's larger size and a resize its machine cannot hold are the owner's doing, and go at once as a person's do. Last, so that only a
  // rollover that would start waits for its turn: the put-off, the stale clock and the stops above are as they were, and nothing here is put off or counted (it is asked again at the next pass).
  if ((trigger.kind === 'release' || growth) && (f.underWay ?? 0) >= f.settings.concurrency) return { kind: 'wait', message: `waits for another rollover on the platform to end (computes.rollover.concurrency: ${f.settings.concurrency} at a time)`, until: f.now + 10_000 }
  return { kind: 'start', trigger: trigger.kind, why: trigger.why, ...(growth ? { growth: true } : {}), ...(trigger.kind === 'drain' && f.drainRemoval ? { force: true } : {}) }
}

/** How many databases must have had the switch of an automatic rollover fail, within the window below and since the platform operator last cleared it, for every automatic rollover on the platform to stop: one database failing is its own trouble, two may be chance, three is a pattern (a release that rolls badly), and the cost of stopping early is small (a stale compute takes the settings at its next sleep or in the restart hours, as before). */
export const PLATFORM_STOP_AFTER = 3
/**
 * How recent those failures must be: a day. A release that rolls badly shows itself within a day (its stale computes are rolled inside the restart hours, or at once, or after `staleAfter`), and
 * three failures of unrelated causes months apart are not a pattern: they would stop every automatic rollover for ever with no one the wiser. The stop therefore ends by itself a day after the failure
 * that made it three, if the operator did not clear it sooner, and the operator is told when it trips (an event on the Platform, and its status).
 */
export const PLATFORM_STOP_WINDOW_MS = 86_400_000
/** The Platform's field that clears the stop: set it to the time now (`computes.rollover.resumeAfter`), and failures before it are not counted. Named in the guide and in the stop's own message. */
export const RESUME_FIELD = 'computes.rollover.resumeAfter'
/**
 * Whether automatic rollovers are stopped for the whole platform: the switch of an automatic rollover (a release's, an owner's step) failed on `after` different databases within the last day and since `resumeAfter`. Only a failure of the
 * switch itself counts (the old compute was asked to stop and the standby did not take over): a check that failed, a put-off, a standby that was not made, none of them, so that a tenant who makes a check
 * fail on purpose cannot stop the platform. A rollover that ends well, a person's too, clears nothing: `switchFailedAt` of a database is kept, and only the platform operator clears the stop, by setting
 * the Platform's `computes.rollover.resumeAfter`; otherwise it ends when the failures age out of the window. It is read from the Databases' statuses, by every layer and by the operator for the Platform's status, so it needs no record of its own.
 */
export function platformStop(databases: { metadata: { name: string }; status?: { rollover?: RolloverStatus } }[], resumeAfter = 0, now = Date.now(), after = PLATFORM_STOP_AFTER, windowMs = PLATFORM_STOP_WINDOW_MS): { message: string; databases: string[] } | null {
  const failed = databases.filter((o) => { const t = Date.parse(String(o.status?.rollover?.switchFailedAt ?? '')); return Number.isFinite(t) && t > resumeAfter && now - t < windowMs }).map((o) => o.metadata.name)
  const names = [...new Set(failed)].sort()
  if (names.length < after) return null
  return { databases: names, message: `every automatic rollover is stopped: the switch of an automatic rollover failed on ${names.length} databases (${names.slice(0, 5).join(', ')}) within a day; it ends a day after the last of them, or when the platform operator sets the Platform's ${RESUME_FIELD} to the time now` }
}

/** The taints that tools put on a machine they are about to empty (the cluster autoscaler's, Karpenter's): they come before the evictions, which the disruption budget holds. Any other taint is a person's way of saying "nothing new here", and the computes on the machine stay. */
/** The label of a disruption budget the control layer made for a compute: what a person deletes by to lift a drain's wait (guide/rollover.md). */
export const BUDGET_LABEL = 'peat-compute-budget'
/** The taint Kubernetes itself puts on a cordoned machine: a cordon, not a removal tool's doing. */
export const CORDON_TAINT = 'node.kubernetes.io/unschedulable'
export const REMOVAL_TAINTS = ['ToBeDeletedByClusterAutoscaler', 'karpenter.sh/disrupted', CORDON_TAINT]
/**
 * Why a machine is being emptied, for a compute that runs on it, or null: the machine is cordoned (`kubectl cordon`, which `kubectl drain` does first), or it carries a taint a tool puts on a machine it is about to remove (REMOVAL_TAINTS) that the compute
 * does not tolerate. The conditions Kubernetes puts on a machine itself (not ready, unreachable, pressure) and the platform's own dead-machine taint are not a drain: the reconciler replaces a compute on a dead machine at once. A NoExecute taint
 * is left out on purpose: Kubernetes ends the pods that do not tolerate it at once, with no disruption budget to wait for, so no rollover can be ready before it.
 */
export function drainReason(node: { metadata?: { name?: string }; spec?: { unschedulable?: boolean; taints?: { key: string; value?: string; effect: string }[] } } | undefined, tolerations: { key?: string; operator?: string; effect?: string }[] | undefined = []): string | null {
  if (!node) return null
  const name = node.metadata?.name ?? 'its machine'
  if (node.spec?.unschedulable) return `its machine ${name} is cordoned (being emptied)`
  const t = (node.spec?.taints ?? []).find((x) => x.effect === 'NoSchedule' && REMOVAL_TAINTS.includes(x.key) && !tolerations.some((o) => (o.operator === 'Exists' && !o.key) || (o.key === x.key && (!o.effect || o.effect === x.effect))))
  return t ? `its machine ${name} is tainted ${t.key} (being removed)` : null
}
/** Whether the drain is a removal tool's: the machine carries one of its taints that the compute does not tolerate (the removal tools' taints, not the one Kubernetes puts on a cordoned machine itself). A cordon alone, which is also what `kubectl drain` starts with, is not told apart from a cordon by a person who evicts nothing. */
export function drainIsRemoval(node: Parameters<typeof drainReason>[0], tolerations: Parameters<typeof drainReason>[1]): boolean {
  return !!node && (node.spec?.taints ?? []).some((x) => x.effect === 'NoSchedule' && REMOVAL_TAINTS.includes(x.key) && x.key !== CORDON_TAINT && !(tolerations ?? []).some((o) => (o.operator === 'Exists' && !o.key) || (o.key === x.key && (!o.effect || o.effect === x.effect))))
}
/** Why a running compute's resize does not fit its machine, or null: the kubelet says the new size is Infeasible there (it needs more than the machine has), which no wait mends. */
export function resizeStuckReason(pod: any): string | null {
  const c = (pod?.status?.conditions ?? []).find((x: any) => x.type === 'PodResizePending' && x.status === 'True' && x.reason === 'Infeasible')
  return c ? `its new size does not fit its machine: ${String(c.message ?? '').replace(/\s+/g, ' ').slice(0, 160)}` : null
}

/** The SQL that says whether the moment is quiet: how many client sessions there are, and the age in ms of the oldest open transaction (0 for none). One line: `sessions|oldest_ms`. */
export const QUIET_SQL = "select count(*) filter (where backend_type = 'client backend' and pid <> pg_backend_pid()), coalesce(round(extract(epoch from now() - min(xact_start) filter (where backend_type = 'client backend' and pid <> pg_backend_pid() and state <> 'idle')) * 1000), 0) from pg_stat_activity"
export function quietFrom(out: string): { sessions: number; oldestMs: number } | null {
  const m = /^(\d+)\|(\d+)/.exec(out.trim().split('\n').pop() ?? '')
  return m ? { sessions: Number(m[1]), oldestMs: Number(m[2]) } : null
}
/** The databases of a compute a rollover looks into for unlogged tables (an owner may make others beside `app`), each name as hex, so that a name with a newline or any other character is read back as it is. */
export const DATABASES_SQL = "select encode(convert_to(datname, 'UTF8'), 'hex') from pg_database where datallowconn and not datistemplate order by 1"
export const databasesFrom = (out: string): string[] => out.split('\n').map((l) => l.trim()).filter((l) => /^([0-9a-f]{2})+$/.test(l)).map((l) => Buffer.from(l, 'hex').toString('utf8'))
/**
 * Per unlogged table of the database it runs in: `name|t` when it holds rows, `name|f` when not (psql's \gexec runs the generated queries; query_to_xml would need a build with libxml, which Postgres here is not).
 * A table a tenant holds locked is not waited for: the lock wait ends after 2 s and the statement after 10 s, which fails the check (and a failed check puts the rollover off, it never rolls and counts nothing).
 */
export const UNLOGGED_SQL = "set lock_timeout = '2s'; set statement_timeout = '10s'; select format('select %L, exists(select 1 from %s)', c.oid::regclass::text, c.oid::regclass) from pg_class c where c.relpersistence = 'u' and c.relkind = 'r' and c.relnamespace not in (select oid from pg_namespace where nspname in ('pg_catalog', 'information_schema')) \\gexec"
/** A database name as psql's connection string, so that a name with `=`, a quote, a space or a leading `postgresql://` is a name and never read as a connection string (psql reads a `-d` value that has `=` as one). */
export const conninfoOf = (db: string): string => `dbname='${db.replace(/\\/g, '\\\\').replace(/'/g, "\\'")}'`
/** The command that runs psql as the local superuser in a compute container, the SQL on its standard input, in the database `db` (any name: it is passed as a connection string of its own). */
export const psqlCommand = (db: string): string[] => ['psql', '-h', '127.0.0.1', '-U', 'cloud_admin', '-d', conninfoOf(db), '-X', '-At', '-v', 'ON_ERROR_STOP=1', '-f', '-']
/** How many unlogged tables hold rows, from what `UNLOGGED_SQL` printed. Their rows are in no log, so any restart empties them and so does a rollover. */
export const unloggedFrom = (out: string): number => out.split('\n').filter((l) => /\|t$/.test(l.trim())).length
/** The word `peat rollover --unlogged` adds to the request: a person who knows that unlogged tables with rows come up empty and goes ahead. */
export const UNLOGGED_WORD = ' unlogged'
export const allowsUnlogged = (request: unknown): boolean => typeof request === 'string' && request.endsWith(UNLOGGED_WORD)
/**
 * Whether the owner left automatic rollovers on for the database (an opt-out is `spec.rollover.automatic: false`), none was held back for unlogged tables and it is not a throwaway one (never rolled warm: a standby is
 * a replica, which stops its cleanup): the rollover is what replaces its compute by itself, and where it is not, the restart hours do (as before rollovers).
 */
export const rolloverHandles = (o: { spec?: { rollover?: { automatic?: boolean } }; status?: { rollover?: RolloverStatus; record?: { throwaway?: boolean } } }): boolean =>
  o.spec?.rollover?.automatic !== false && !((o.status?.rollover?.unlogged ?? 0) > 0) && o.status?.record?.throwaway !== true

/** The pods (by name) a rollover asks the operator to grant exec on: the old compute and its standby, those that are this database's own and not on their way out. */
export function rolloverExecPods(db: { metadata: { name: string; deletionTimestamp?: string }; status?: { rollover?: RolloverStatus } }, pods: { name: string; labels: Record<string, string>; deleting: boolean }[]): string[] {
  const r = db.status?.rollover
  const named = Array.isArray(r?.pods) ? r!.pods! : []
  if (!r || named.length === 0 || db.metadata.deletionTimestamp || !rolloverActive(r)) return []
  const byName = new Map(pods.map((p) => [p.name, p]))
  return [...new Set(named)].filter((n) => { const p = byName.get(n); return !!p && !p.deleting && p.labels['app'] === 'peat-compute' && p.labels['compute'] === db.metadata.name }).sort().slice(0, 2)
}

/** Whether a pod is the rollover's to judge, not the compute reconciler's: the standby, the old compute while the switch stops it (neither is Ready by design), and a pod a rollover left behind (the rollover loop removes it). */
export const rolloverOwns = (pod: any, rollover: RolloverStatus | undefined): boolean => isNotCompute(pod, rollover) || (rollover?.phase === 'switching' && pod?.metadata?.name === rollover.oldPod)

/** Comment lines out of a spec's settings: compute_ctl's own parser of them (a build for testing) takes every line for `name=value`. */
export const withoutComments = (conf: string): string => conf.split('\n').filter((l) => !l.trimStart().startsWith('#')).join('\n')
