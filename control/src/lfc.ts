// The local cache's hot set across a sleep: what is decided without the cluster. A compute that wakes from sleep starts with an empty cache file (it is on the pod's own volume),
// so its first reads each wait for the pageserver. compute_ctl can save the list of pages the cache holds (`neon.get_local_cache_state()`, a few tens of bytes per MiB of cache) to an
// "endpoint storage" and read it back at its next start (`autoprewarm`), loading those pages in the background while Postgres already serves. Peat's endpoint storage is the
// control layer itself (src/control/lfc.ts): it answers compute_ctl's calls and keeps one object per database in the object store (the safekeepers' bucket), never in the cluster's etcd. It
// kept a Secret per database before (`lfcSecretName`), which at thousands of large databases would fill etcd's quota; those are moved to the store by the migration in src/control/lfc.ts.
// This file holds the settings, the spec lines, the path, the object's key and shape, and their checks.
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
 * list of the hottest 16 GiB is under 600 KiB before compression, which fits LFC_STATE_MAX_BYTES with room to spare (and the Secret a list was kept in before the store, 1 MiB with base64's third on top, which the migration still has to read). A cache larger than this prewarms its hottest 16 GiB.
 */
export const LFC_PREWARM_CHUNKS = 16384
/** What a rollover asks of the old compute's cache: all of it. `neon.get_local_cache_state()` with no argument is bounded by `neon.file_cache_prewarm_limit`, which a compute with a cache now carries, so the rollover names its own maximum. */
export const CARRY_ALL_CHUNKS = 2147483647
/** The largest compressed list the control layer keeps and reads in one request: one list is held in this layer's memory while it is written to the store. The bound the Secret's 1 MiB gave (base64 adds a third) stays, so a list that was kept as a Secret is always within it. */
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

/**
 * The Secret that kept a database's list before the store did. Only src/control/lfc.ts touches it, and it does so to: give a database its list from it until it is moved (the call's GET), remove it after a save has
 * superseded it, move it (the migration), and remove it with its database. Nothing writes one.
 */
export const lfcSecretName = (name: string): string => `lfc-${name}`
/** The database a Secret of that name kept a list for, or null for a name that is not one of these. */
export const databaseOfSecret = (secret: string): string | null => (secret.startsWith(lfcSecretName('')) && secret.length > lfcSecretName('').length ? secret.slice(lfcSecretName('').length) : null)
/** The label the old Secrets carry, which the migration finds them by. */
export const LFC_SECRET_LABEL = 'peat-lfc-state'

/**
 * Where a database's list is in the store: one object under a folder of the safekeepers' prefix (`prefix` is the platform's S3_PREFIX; that is the folder the control layer's key is given, and the
 * safekeepers read only `<prefix>/<tenant>/<timeline>/`, the WAL trim lists only a timeline's own folder). Database names are unique across the platform and made of `[a-z0-9-]`, so the name alone is
 * the key and nothing in it can climb out of the folder.
 */
export const LFC_FOLDER = 'cache-state'
export const lfcObjectKey = (prefix: string, name: string): string => `${prefix}/${LFC_FOLDER}/${name}`
/** A saved list and the timeline it was taken on. */
export interface SavedList { timeline: string; state: Uint8Array }
/** A timeline id is 32 hex characters; the object begins with it and a newline. */
const TIMELINE_CHARS = 32
const HEADER_BYTES = TIMELINE_CHARS + 1
export const isTimelineId = (s: string): boolean => new RegExp(`^[0-9a-f]{${TIMELINE_CHARS}}$`).test(s)
/**
 * The object's bytes: the timeline the list was taken on (32 hex characters and a newline), then compute_ctl's list as it sent it. The list belongs to a timeline (a reset or a restore in place
 * moves the database to another), and a list of another is never given back; the timeline is kept in the object itself so that one object holds one list and one write replaces it whole.
 */
export const frameList = (timeline: string, state: Uint8Array): Uint8Array => {
  const out = new Uint8Array(HEADER_BYTES + state.length)
  out.set(new TextEncoder().encode(`${timeline}\n`), 0)
  out.set(state, HEADER_BYTES)
  return out
}
/** The timeline and the list of an object's bytes, or null for bytes that are not an object this layer wrote. */
export const unframeList = (bytes: Uint8Array): SavedList | null => {
  if (bytes.length <= HEADER_BYTES || bytes[TIMELINE_CHARS] !== 10) return null
  const timeline = new TextDecoder().decode(bytes.subarray(0, TIMELINE_CHARS))
  return isTimelineId(timeline) ? { timeline, state: bytes.subarray(HEADER_BYTES) } : null
}
export const sameBytes = (a: Uint8Array, b: Uint8Array): boolean => a.length === b.length && Buffer.compare(a, b) === 0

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
