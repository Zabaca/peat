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
export type RolloverKind = 'command' | 'step' | 'release'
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
  /** Failures in the last day (a person's request clears them). */
  failures?: number
  failuresSince?: string
  /** The id of the last rollover that ended with the standby serving: a standby pod of this id starts as the primary when it is started again. */
  completed?: string
  /** When the last rollover ended (done or failed): the hour between two automatic rollovers of a database, and the platform-wide stop, read from it. */
  endedAt?: string
  /** Set just before the old compute is asked to stop: from then on a layer that finds the rollover cannot take the old compute for a writer. */
  terminateAskedAt?: string
  /** Unlogged tables with rows (their rows are in no log: a rollover empties them as any restart does) were found: an automatic rollover waits for a sleep, the restart hours or a person. */
  unlogged?: number
  /** When a release's stale compute was first seen, and when it is rolled at the latest. */
  staleSince?: string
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
  /** Without restart hours, how long a compute that runs an old release or old settings is left before it is rolled. */
  staleAfterMs: number
}
export const DEFAULT_ROLLOVER_SETTINGS: RolloverSettings = { enabled: true, longTransactionMs: 5000, waitMs: 120_000, putOffMs: 900_000, failuresPerDay: 3, staleAfterMs: 86_400_000 }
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
  if (isStandbyPod(pod, rollover)) return false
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

export interface RolloverFacts {
  now: number
  settings: RolloverSettings
  /** The platform's quiet hours. */
  quiet: Window[]
  /** The platform's restart hours (a stale compute is rolled inside them; none: after `staleAfterMs`). */
  restartHours: Window[]
  status: RolloverStatus | undefined
  /** What asks for a rollover now. */
  command: boolean
  /** The step its owner's range or size gives is above the step the compute runs in. */
  stepUp: boolean
  /** Why the compute is stale, or null. */
  stale: string | null
  /** The machines other rollovers hold. */
  busyNodes: Set<string>
  /** The machine the compute is on. */
  node: string | undefined
  /** The owner opted this database out of automatic rollovers (`spec.rollover.automatic: false`): only a person's request rolls it. */
  optOut?: boolean
  /** Why every automatic rollover on the platform is stopped (`platformStop`), or null. */
  platformStop?: string | null
}
export type RolloverVerdict =
  | { kind: 'none' }
  | { kind: 'start'; trigger: RolloverKind; why: string; resetFailures: boolean }
  | { kind: 'wait'; message: string; until?: number; staleSince?: number }
  | { kind: 'stopped'; message: string }

/** The failures counted in the last day: the count, and when the day began. */
export function failuresToday(s: RolloverStatus | undefined, now: number): number {
  const since = Date.parse(String(s?.failuresSince ?? ''))
  return s?.failures && Number.isFinite(since) && now - since < 86_400_000 ? s.failures : 0
}
const windowText = (w: Window) => `${w.start} to ${w.end}${w.timeZone ? ` ${w.timeZone}` : ' UTC'}`

/** One automatic rollover of a database at most in this long (a step the compute cannot reach, a stale mark that does not clear: no rollover loop). */
export const AUTOMATIC_EVERY_MS = 3_600_000
/**
 * What a database that is awake and not being rolled does about a rollover now. Pure: the same facts give the same verdict.
 * A person's request is always taken, at any hour and on any day (it clears the failures, the stop and a put-off) but still waits for a free machine and for a moment with no long transaction;
 * the owner's change of step is a person's resize and goes at once too; a stale compute is rolled inside the restart hours when the platform names some, and otherwise a day after it was first seen,
 * and never inside the quiet hours (one that is under way when they begin waits for them to end: control/rollover.ts). Three failures in a day stop a database's automatic rollovers until a person
 * asks for one; `platformStop` stops every database's. A database an automatic rollover ended well on less than an hour ago is not rolled again by itself.
 */
export function rolloverVerdict(f: RolloverFacts): RolloverVerdict {
  const s = f.status
  if (!f.settings.enabled && !f.command) return { kind: 'none' }
  if (rolloverActive(s)) return { kind: 'none' }
  if (!f.command && f.optOut) return { kind: 'none' }
  const trigger: { kind: RolloverKind; why: string } | null = f.command ? { kind: 'command', why: 'asked for with requests.rollover' } : f.stepUp ? { kind: 'step', why: "the memory its owner asks for is above the step its compute runs in" } : f.stale ? { kind: 'release', why: f.stale } : null
  if (!trigger) return s?.staleSince && !f.stale ? { kind: 'wait', message: '' } : { kind: 'none' }
  if (!f.command) {
    // until a person asks: the stop does not age out
    if (s?.phase === 'stopped' || failuresToday(s, f.now) >= f.settings.failuresPerDay) return { kind: 'stopped', message: `stopped: ${failuresToday(s, f.now) || f.settings.failuresPerDay} rollovers failed in a day; it starts no more by itself until a person asks for one (peat rollover <name>)` }
    if (f.platformStop) return { kind: 'wait', message: f.platformStop }
    // an automatic rollover that ended well an hour ago at most is not followed by another automatic one (a step it cannot reach, a stale mark that does not clear: no loop); a person's request is not one of those
    const done = s?.phase === 'done' && s.kind !== 'command' ? Date.parse(String(s.endedAt ?? '')) : NaN
    if (Number.isFinite(done) && f.now - done < AUTOMATIC_EVERY_MS) return { kind: 'none' }
    const putOff = Date.parse(String(s?.putOffUntil ?? ''))
    if (Number.isFinite(putOff) && putOff > f.now) return { kind: 'wait', message: String(s?.message ?? 'put off'), until: putOff }
  }
  // the quiet hours hold the platform's own doing (a stale compute); a person's request and a person's resize go at once
  const quiet = trigger.kind === 'release' ? windowAt(f.quiet, new Date(f.now)) : null
  if (quiet) return { kind: 'wait', message: `waits for the end of the platform's quiet hours (${windowText(quiet)})`, until: f.now + 60_000 }
  if (f.node && f.busyNodes.has(f.node)) return { kind: 'wait', message: `waits for another rollover on its machine ${f.node} to end`, until: f.now + 10_000 }
  if (trigger.kind === 'release') {
    // a stale compute is not urgent: inside the restart hours when there are some, else a day after it was first seen
    const first = Date.parse(String(s?.staleSince ?? '')) || f.now
    if (f.restartHours.length) {
      if (!windowAt(f.restartHours, new Date(f.now))) return { kind: 'wait', message: `stale (${trigger.why}): rolled in the restart hours`, staleSince: first }
    } else if (f.now - first < f.settings.staleAfterMs) return { kind: 'wait', message: `stale (${trigger.why}): rolled ${Math.round(f.settings.staleAfterMs / 3_600_000)} h after it was first seen`, staleSince: first }
  }
  return { kind: 'start', trigger: trigger.kind, why: trigger.why, resetFailures: f.command }
}

/** How many databases in a row must have failed an automatic rollover, with none ending well between, for every automatic rollover on the platform to stop: one database failing is its own trouble, two may be chance, three is a pattern (a release that rolls badly), and the cost of stopping early is small (a stale compute takes the settings at its next sleep or in the restart hours, as before). */
export const PLATFORM_STOP_AFTER = 3
/**
 * Whether automatic rollovers are stopped for the whole platform: the databases' last rollovers, newest first, are failures of automatic kinds (a release's, an owner's step) on `after` different databases
 * before any rollover (a person's too) that ended well. It is read from the Databases' statuses, by every layer and by the operator for the Platform's status, so it needs no record of its own; a person clears it by
 * asking for a rollover (`peat rollover <name>`) that ends well.
 */
export function platformStop(databases: { metadata: { name: string }; status?: { rollover?: RolloverStatus } }[], after = PLATFORM_STOP_AFTER): { message: string; databases: string[] } | null {
  const ended = databases.flatMap((o) => {
    const r = o.status?.rollover, t = Date.parse(String(r?.endedAt ?? ''))
    return (r?.phase === 'done' || r?.phase === 'failed' || r?.phase === 'stopped') && Number.isFinite(t) ? [{ name: o.metadata.name, t, ok: r.phase === 'done', automatic: r.kind !== 'command' }] : []
  }).sort((a, b) => b.t - a.t)
  const failed = new Set<string>()
  for (const e of ended) { if (e.ok) break; if (e.automatic) failed.add(e.name) }
  if (failed.size < after) return null
  const names = [...failed].sort()
  return { databases: names, message: `every automatic rollover is stopped: the last ${names.length} databases to try one failed (${names.slice(0, 5).join(', ')}) with none ending well since; a person asks for one (peat rollover <name>) that ends well to start them again` }
}

/** The SQL that says whether the moment is quiet: how many client sessions there are, and the age in ms of the oldest open transaction (0 for none). One line: `sessions|oldest_ms`. */
export const QUIET_SQL = "select count(*) filter (where backend_type = 'client backend' and pid <> pg_backend_pid()), coalesce(round(extract(epoch from now() - min(xact_start) filter (where backend_type = 'client backend' and pid <> pg_backend_pid() and state <> 'idle')) * 1000), 0) from pg_stat_activity"
export function quietFrom(out: string): { sessions: number; oldestMs: number } | null {
  const m = /^(\d+)\|(\d+)/.exec(out.trim().split('\n').pop() ?? '')
  return m ? { sessions: Number(m[1]), oldestMs: Number(m[2]) } : null
}
/** The databases of a compute a rollover looks into for unlogged tables (an owner may make others beside `app`). */
export const DATABASES_SQL = "select datname from pg_database where datallowconn and not datistemplate order by 1"
/** Per unlogged table of the database it runs in: `name|t` when it holds rows, `name|f` when not (psql's \gexec runs the generated queries; query_to_xml would need a build with libxml, which Postgres here is not). */
export const UNLOGGED_SQL = "select format('select %L, exists(select 1 from %s)', c.oid::regclass::text, c.oid::regclass) from pg_class c where c.relpersistence = 'u' and c.relkind = 'r' and c.relnamespace not in (select oid from pg_namespace where nspname in ('pg_catalog', 'information_schema')) \\gexec"
/** How many unlogged tables hold rows, from what `UNLOGGED_SQL` printed. Their rows are in no log, so any restart empties them and so does a rollover. */
export const unloggedFrom = (out: string): number => out.split('\n').filter((l) => /\|t$/.test(l.trim())).length
/** The word `peat rollover --unlogged` adds to the request: a person who knows that unlogged tables with rows come up empty and goes ahead. */
export const UNLOGGED_WORD = ' unlogged'
export const allowsUnlogged = (request: unknown): boolean => typeof request === 'string' && request.endsWith(UNLOGGED_WORD)
/** Whether the owner left automatic rollovers on for the database (an opt-out is `spec.rollover.automatic: false`) and none was held back for unlogged tables: the rollover is what replaces its compute by itself, and where it is not, the restart hours do (as before rollovers). */
export const rolloverHandles = (o: { spec?: { rollover?: { automatic?: boolean } }; status?: { rollover?: RolloverStatus } }): boolean => o.spec?.rollover?.automatic !== false && !((o.status?.rollover?.unlogged ?? 0) > 0)

/** The pods (by name) a rollover asks the operator to grant exec on: the old compute and its standby, those that are this database's own and not on their way out. */
export function rolloverExecPods(db: { metadata: { name: string; deletionTimestamp?: string }; status?: { rollover?: RolloverStatus } }, pods: { name: string; labels: Record<string, string>; deleting: boolean }[]): string[] {
  const r = db.status?.rollover
  const named = Array.isArray(r?.pods) ? r!.pods! : []
  if (!r || named.length === 0 || db.metadata.deletionTimestamp || !rolloverActive(r)) return []
  const byName = new Map(pods.map((p) => [p.name, p]))
  return [...new Set(named)].filter((n) => { const p = byName.get(n); return !!p && !p.deleting && p.labels['app'] === 'peat-compute' && p.labels['compute'] === db.metadata.name }).sort().slice(0, 2)
}

/** Whether a pod is the rollover's to judge, not the compute reconciler's: the standby, and the old compute while the switch stops it (neither is Ready by design). */
export const rolloverOwns = (pod: any, rollover: RolloverStatus | undefined): boolean => isStandbyPod(pod, rollover) || (rollover?.phase === 'switching' && pod?.metadata?.name === rollover.oldPod)

/** Comment lines out of a spec's settings: compute_ctl's own parser of them (a build for testing) takes every line for `name=value`. */
export const withoutComments = (conf: string): string => conf.split('\n').filter((l) => !l.trimStart().startsWith('#')).join('\n')
