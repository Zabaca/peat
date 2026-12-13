// The local cache's hot set across a sleep: what is decided without the cluster. A compute that wakes from sleep starts with an empty cache file (it is on the pod's own volume),
// so its first reads each wait for the pageserver. compute_ctl can save the list of pages the cache holds (`neon.get_local_cache_state()`, a few tens of bytes per MiB of cache) to an
// "endpoint storage" and read it back at its next start (`autoprewarm`), loading those pages in the background while Postgres already serves. Peat's endpoint storage is the
// control layer itself (src/control/lfc.ts): one Secret per database. This file holds the settings, the spec lines, the path and its checks.
import { durationMs } from './api/schema'

export interface LfcSettings {
  /** False: a compute is started with no endpoint storage and no autoprewarm, as before. */
  enabled: boolean
  /** How often an awake compute saves its list (compute_ctl's own timer); it is also saved when the compute is put to sleep. */
  saveEveryS: number
  /** How long a prewarm may run before it is cancelled (the pages it has read stay). */
  prewarmMaxMs: number
}
export const DEFAULT_LFC_SETTINGS: LfcSettings = { enabled: true, saveEveryS: 300, prewarmMaxMs: 120_000 }
export const lfcSettingsOf = (env: Record<string, string | undefined>): LfcSettings => {
  const ms = (k: string, f: number) => { try { return env[k] ? durationMs(String(env[k])) : f } catch { return f } }
  return {
    enabled: env['LFC_STATE_ENABLED'] !== 'false',
    saveEveryS: Math.max(10, Math.round(ms('LFC_STATE_SAVE_EVERY', DEFAULT_LFC_SETTINGS.saveEveryS * 1000) / 1000)),
    prewarmMaxMs: Math.max(1000, ms('LFC_STATE_PREWARM_MAX', DEFAULT_LFC_SETTINGS.prewarmMaxMs)),
  }
}

/**
 * The most chunks of the cache a saved list holds and a prewarm reads (`neon.file_cache_prewarm_limit`, which bounds both). A chunk is 1 MiB of cache (128 pages) and takes about 36 bytes in the list, so the
 * list of the hottest 16 GiB is under 600 KiB before compression, which fits the Secret that keeps it (1 MiB, base64 inflates it by a third) with room to spare. A cache larger than this prewarms its hottest 16 GiB.
 */
export const LFC_PREWARM_CHUNKS = 16384
/** What a rollover asks of the old compute's cache: all of it. `neon.get_local_cache_state()` with no argument is bounded by `neon.file_cache_prewarm_limit`, which a compute with a cache now carries, so the rollover names its own maximum. */
export const CARRY_ALL_CHUNKS = 2147483647
/** The largest compressed list the control layer keeps: the Secret's own limit is 1 MiB, and the bytes are stored as base64. */
export const LFC_STATE_MAX_BYTES = 700 * 1024
/** How long a stop waits for the compute's last save before it ends the compute: the door is shut for longer than this anyway (STOP_SETTLE_MS), so a sleep is not made slower by it. */
export const LFC_SAVE_WAIT_MS = 3000
/** The whole of the save, the look at the compute included, from the moment the stop begins its settle: well inside the stopping mark's 15 s (STOPPING_STALE_MS), so a slow API server cannot make the stop late in renewing its mark. */
export const LFC_SAVE_HARD_MS = 5000

/** What compute_ctl asks for: `<tenant>/<timeline>/<endpoint>/lfc_state`, under the address the spec names (compute_ctl joins them as `http://<addr>/<tenant>/<timeline>/<endpoint>/lfc_state`). */
export const LFC_PATH = /^\/([0-9a-f]{32})\/([0-9a-f]{32})\/(peat-[a-z][a-z0-9-]{0,35})\/lfc_state$/
/** A database's endpoint id in its spec (`endpoint_id` of computeSpec) and its name back from it. */
export const endpointOf = (name: string): string => `peat-${name}`.slice(0, 40)
export const nameOfEndpoint = (endpoint: string): string => endpoint.slice('peat-'.length)

/** The Secret that keeps a database's list. */
export const lfcSecretName = (name: string): string => `lfc-${name}`

/**
 * The lines a compute's spec carries so that compute_ctl saves and reads the list: where to (the control layer), the token it presents (the database's tenant token, the one it already holds for the
 * storage: the control layer accepts it for that tenant's databases only), reading at start, and saving on a timer. None for a standby of a rollover (it takes over a running compute's cache
 * another way, rollover.ts) or a compute with no cache.
 */
export function lfcSpecLines(s: LfcSettings, o: { cacheMb: number; standbyOfPrimary: boolean; controlAddr: string; token: string | null }): Record<string, unknown> {
  if (!s.enabled || o.cacheMb <= 0 || o.standbyOfPrimary || !o.token) return {}
  return { endpoint_storage_addr: o.controlAddr, endpoint_storage_token: o.token, autoprewarm: true, offload_lfc_interval_seconds: s.saveEveryS }
}
/** The Postgres setting that bounds a saved list and a prewarm; a line for the compute's `postgresql_conf`, or none. */
export const lfcConfLine = (s: LfcSettings, o: { cacheMb: number; standbyOfPrimary: boolean }): string[] =>
  s.enabled && o.cacheMb > 0 && !o.standbyOfPrimary ? [`neon.file_cache_prewarm_limit=${LFC_PREWARM_CHUNKS}`] : []

/** The decision on a compute's prewarm, from what compute_ctl says of it and when it was first seen prewarming: leave it, or cancel it (it ran past its time). */
export function prewarmVerdict(status: string | undefined, firstSeenMs: number | undefined, nowMs: number, maxMs: number): 'cancel' | 'wait' | 'over' | 'not-started' {
  if (status === 'prewarming') return firstSeenMs !== undefined && nowMs - firstSeenMs >= maxMs ? 'cancel' : 'wait'
  if (status === undefined || status === 'not_prewarmed') return 'not-started'
  return 'over'
}

/** A bearer token's claims when its signature fits `verify`, else null. */
export const tokenClaims = (header: string | null, verify: (signed: string, sig: Buffer) => boolean): Record<string, unknown> | null => {
  const t = (header ?? '').replace(/^Bearer /, '').split('.')
  if (t.length !== 3) return null
  try {
    if (!verify(`${t[0]}.${t[1]}`, Buffer.from(t[2]!, 'base64url'))) return null
    return JSON.parse(Buffer.from(t[1]!, 'base64url').toString())
  } catch { return null }
}
/** Whether claims are a tenant's own token for `tenant` (scope `tenant`, that tenant's id): the one the compute already holds for its storage. */
export const isTenantToken = (claims: Record<string, unknown> | null, tenant: string): boolean => claims?.['scope'] === 'tenant' && claims['tenant_id'] === tenant
