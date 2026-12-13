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
/** The faults a drill may inject into a rollover of its own database (`peat.zabaca.com/drill-rollover-fault`): the standby never starts, the promotion is asked for a position the standby cannot reach, the control layer ends in the middle. */
export const ROLLOVER_FAULTS = ['standby-stuck', 'promote', 'crash-preparing', 'crash-after-terminate'] as const
export const FAULT_ANNOTATION = 'peat.zabaca.com/drill-rollover-fault'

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

/**
 * What a database that is awake and not being rolled does about a rollover now. Pure: the same facts give the same verdict.
 * A person's request is always taken (it clears the failures and a put-off) but still waits for the quiet hours and a free machine; the owner's change of step is taken as soon as the guards allow;
 * a stale compute is rolled inside the restart hours when the platform names some, and otherwise a day after it was first seen stale.
 */
export function rolloverVerdict(f: RolloverFacts): RolloverVerdict {
  const s = f.status
  if (!f.settings.enabled && !f.command) return { kind: 'none' }
  if (rolloverActive(s)) return { kind: 'none' }
  const trigger: { kind: RolloverKind; why: string } | null = f.command ? { kind: 'command', why: 'asked for with requests.rollover' } : f.stepUp ? { kind: 'step', why: "the memory its owner asks for is above the step its compute runs in" } : f.stale ? { kind: 'release', why: f.stale } : null
  if (!trigger) return s?.staleSince && !f.stale ? { kind: 'wait', message: '' } : { kind: 'none' }
  if (!f.command && failuresToday(s, f.now) >= f.settings.failuresPerDay) return { kind: 'stopped', message: `stopped: ${failuresToday(s, f.now)} rollovers failed in the last day; a person asks for the next with requests.rollover` }
  const putOff = Date.parse(String(s?.putOffUntil ?? ''))
  if (!f.command && Number.isFinite(putOff) && putOff > f.now) return { kind: 'wait', message: String(s?.message ?? 'put off'), until: putOff }
  const quiet = windowAt(f.quiet, new Date(f.now))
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

/** The SQL that says whether the moment is quiet: how many client sessions there are, and the age in ms of the oldest open transaction (0 for none). One line: `sessions|oldest_ms`. */
export const QUIET_SQL = "select count(*) filter (where backend_type = 'client backend' and pid <> pg_backend_pid()), coalesce(round(extract(epoch from now() - min(xact_start) filter (where backend_type = 'client backend' and pid <> pg_backend_pid() and state <> 'idle')) * 1000), 0) from pg_stat_activity"
export function quietFrom(out: string): { sessions: number; oldestMs: number } | null {
  const m = /^(\d+)\|(\d+)/.exec(out.trim().split('\n').pop() ?? '')
  return m ? { sessions: Number(m[1]), oldestMs: Number(m[2]) } : null
}
/** The user tables a standby cannot have the rows of: unlogged ones (their rows are in no log; any restart empties them, a rollover as well). */
export const UNLOGGED_SQL = "select count(*) from pg_class where relpersistence = 'u' and relkind = 'r' and relnamespace not in (select oid from pg_namespace where nspname in ('pg_catalog', 'information_schema'))"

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
