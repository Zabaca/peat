// What the databases' computes hold right now, as numbers a monitor reads: one series for each compute that runs, with the memory
// it may use. Awake time is these series over time, so a sum over a month is the compute a database used. Pure.

const UNITS: Record<string, number> = { '': 1, m: 1e-3, k: 1e3, M: 1e6, G: 1e9, T: 1e12, Ki: 2 ** 10, Mi: 2 ** 20, Gi: 2 ** 30, Ti: 2 ** 40 }
/** A Kubernetes memory quantity in bytes (1Gi, 512Mi, 2G, a plain number of bytes, or the API server's own form of a size that is no whole number of bytes, 1181116006400m); undefined for anything else. */
export function quantityBytes(q: unknown): number | undefined {
  const m = /^([0-9]+(?:\.[0-9]+)?)(Ki|Mi|Gi|Ti|m|k|M|G|T)?$/.exec(String(q ?? ''))
  if (!m) return undefined
  return Math.round(Number(m[1]) * (UNITS[m[2] ?? ''] as number))
}

const label = (s: string) => s.replace(/\\/g, '\\\\').replace(/"/g, '\\"').replace(/\n/g, '\\n')

/**
 * The metrics lines for the compute pods given: a pod that runs (its phase Running, not on its way out) counts as its database awake.
 * `peat_database_awake` is 1 for each, and `peat_database_compute_memory_bytes` its memory limit (its request when it has no limit).
 * A database asleep has no series, so a sum over databases is what is awake and an average over time is the share of time awake.
 * Two pods of one database (a compute being replaced) count once, at the larger.
 */
export function usageLines(pods: any[]): string[] {
  const awake = new Map<string, number>()
  for (const p of pods) {
    const name = p?.metadata?.labels?.compute
    if (typeof name !== 'string' || !name || p.metadata.deletionTimestamp || p.status?.phase !== 'Running') continue
    const c = (p.spec?.containers ?? []).find((x: any) => x.name === 'compute') ?? p.spec?.containers?.[0]
    const bytes = quantityBytes(c?.resources?.limits?.memory) ?? quantityBytes(c?.resources?.requests?.memory) ?? 0
    awake.set(name, Math.max(awake.get(name) ?? 0, bytes))
  }
  const names = [...awake.keys()].sort()
  return [
    ...names.map((n) => `peat_database_awake{database="${label(n)}"} 1`),
    ...names.map((n) => `peat_database_compute_memory_bytes{database="${label(n)}"} ${awake.get(n)}`),
  ]
}

/**
 * The limit in MiB of the volume that holds a local cache of `mb` MiB: twice the cache. Postgres keeps the file within the cache's size (file_cache.c makes a chunk only below its limit and reuses the holes it
 * punches), so the limit is a tripwire for a file that runs away, not a bound a working cache meets. It was the cache and a tenth over, and the kubelet evicted a compute (the whole pod, with its sessions and its
 * cache) for passing it, twice, under a 2.8 and a 3.8 GB load of a 1 GiB compute (release-day checks of release-2026-12-13). The file cannot have been larger than the cache, so the kubelet counted more than the
 * file's size; the likeliest is blocks the node's file system gave the file ahead of its writes (the kubelet counts blocks). Not established without a real load: read the volume's used bytes as the guide's
 * sizing page says. Twice the cache is above what a file system allocates ahead.
 */
export const cacheVolumeMi = (mb: number): number => 2 * mb

/**
 * The room, in MiB, for a compute's write-ahead log in its data directory, which the scratch volume holds besides temporary files: Postgres keeps the log there until a checkpoint, up to `max_wal_size` (1 GiB in
 * the compute's settings, compute/manifest.yaml), and a write load can outrun a checkpoint, so the room is as much again. `computes.scratch` is the room for temporary files only. The same loads evicted a compute
 * once for its whole 2 GiB of scratch; the temporary files of such a load are under 1 GiB (measured 2026-12-14 on Postgres 17.11 with `maintenance_work_mem` 64MB: 25,000,000 rows, a 3.2 GB table, left a temporary
 * file of 350 MB in the `insert ... select from generate_series` and one of 501 MB in the primary key's sort), so what filled the rest was most likely the log (not observed).
 */
export const WAL_ROOM_MI = 2048
/** The limit in MiB of a compute's data-directory volume: the room for temporary files (`computes.scratch`, a quantity; the default 2 GiB when it reads as none) and the room for the log. */
export const dataVolumeMi = (scratch: unknown): number => Math.ceil((quantityBytes(scratch) ?? 2 * 2 ** 30) / 2 ** 20) + WAL_ROOM_MI
/**
 * What a compute asks of its machine's disk, in MiB (`ephemeral-storage`, a request and never a limit: the volumes' own limits are the bounds, and a limit on the pod would evict it for its logs and the container's
 * own writes too): the cache at the size it starts with, which it fills in time, and the log's `max_wal_size`, which a write-heavy compute reaches. The scheduler counts it, so that a machine is not given more
 * computes than its disk holds; temporary files and the rest of the log's room are bursts, not asked for. With no cache (`inUseMb` 0), the log's share alone.
 */
export const diskRequestMi = (inUseMb: number): number => Math.ceil(inUseMb) + 1024

// ---- a compute's /dev/shm
// Postgres keeps what parallel queries and parallel index builds share in dynamic shared memory, files under /dev/shm; a container's own /dev/shm is a fixed 64 MiB whatever the compute's memory, so a
// parallel HNSW build of pgvector with `maintenance_work_mem` above that failed with "could not resize shared memory segment ... No space left on device" (measured 2026-12-19). A compute therefore mounts a
// memory-backed volume there. The pages of a memory-backed volume are the container's own memory (charged to its limit), so the volume must leave room for what the compute always holds: the default is the
// smaller of half the limit and the limit less the step's buffer (`shared_buffers`, 128 MB at least) and a headroom for the backends and the page cache. A full volume then fails the one statement
// ("No space left on device") instead of the kubelet ending the whole compute for memory, which is what a volume as large as the room a small compute has left would do.
// The kubelet fixes a memory-backed volume's size when the pod starts, as the smaller of the volume's `sizeLimit` and the pod's memory limit at that moment, and a resize of the running pod does not
// change it (read on Kubernetes 1.34, 2026-12-19): so the size follows the limit a compute STARTS with (a wake, a warm rollover's standby, a step change), not an autoscale growth or a resize after, and a
// shrink does not shrink it.
/** What a compute's /dev/shm is made from when nobody says: this part of its memory limit, and no more than what is left of it after the buffer and the headroom. */
export const SHM_DEFAULT_PERCENT = 50
/** The container's own /dev/shm, which a default never goes under when the memory leaves room for it. */
export const SHM_FLOOR_MI = 64
/** The least a default is when the memory leaves less than the floor's room: parallel workers need a few MiB, and a smaller volume than this fails the smallest parallel query. */
export const SHM_LEAST_MI = 16
/** What the compute's backends, its session memory and the machine's page cache need beside the buffer, in MiB. */
export const SHM_HEADROOM_MI = 128
/** The least a compute's `shared_buffers` is (steps.ts: 128MB), which the default assumes when the plan does not say. */
export const SHM_BUFFER_MI = 128
/** The rule's name in the settings stamp: a compute made under another rule is stale. Change it when the default or the way the size is read changes. */
export const SHM_RULE = 'memory-backed, least of half the start limit and the limit less buffer and headroom'
/** What `computes.shm` and a Database's `shm` may hold: a percentage of the memory limit (1% to 100%) or a Kubernetes quantity. */
export const SHM_SETTING = /^(?:(?:100|[1-9][0-9]?)%|[0-9]+(?:\.[0-9]+)?(?:Ki|Mi|Gi|Ti|k|M|G|T)?)$/
/**
 * The size in MiB of a compute's /dev/shm for a compute that starts with `limitBytes` of memory and `bufferMb` of buffer, and the setting in force (the database's own, else the platform's; none: the default).
 * The default is the smaller of half the limit and what the limit leaves after the buffer and the headroom, at least the container's 64 MiB where that fits in the room and else the room itself, never under
 * 16 MiB. A setting is the owner's own choice and is not cut to the room: a percentage is of the limit, a quantity is its size, either cut to the limit (the kubelet cuts it there too) and at least 1 MiB.
 * A limit that cannot be read gives the container's 64 MiB.
 */
export function shmMi(limitBytes: number | undefined, setting?: string, bufferMb: number = SHM_BUFFER_MI): number {
  const limitMi = limitBytes && limitBytes > 0 ? Math.floor(limitBytes / 2 ** 20) : undefined
  if (limitMi === undefined) return SHM_FLOOR_MI
  const s = setting !== undefined && SHM_SETTING.test(setting) ? setting : undefined
  if (s === undefined) {
    const room = limitMi - Math.max(SHM_BUFFER_MI, Math.floor(bufferMb)) - SHM_HEADROOM_MI
    const wanted = Math.min(Math.floor(limitMi * SHM_DEFAULT_PERCENT / 100), room)
    return Math.max(1, Math.min(limitMi, wanted >= SHM_FLOOR_MI ? wanted : room >= SHM_FLOOR_MI ? SHM_FLOOR_MI : Math.max(SHM_LEAST_MI, wanted)))
  }
  const asked = s.endsWith('%') ? Math.floor(limitMi * Number(s.slice(0, -1)) / 100) : Math.ceil((quantityBytes(s) ?? 0) / 2 ** 20)
  return Math.max(1, Math.min(limitMi, asked))
}

// ---- the local cache follows a compute's memory
// A compute starts with the cache's largest size (`neon.max_file_cache_size`, read by Postgres only at start) at its database's ceiling (the most of its range, or a fixed size's step top; within the Platform's `computes.cacheMax`, steps.ts: `cacheCeilingMb`; it also sizes the cache's volume) and the size in use
// (`neon.file_cache_size_limit`, changed by a reload) at the memory it has: a compute given more memory, in place or by autoscale, gets a larger cache in use by a reload, with no restart. The cache is a file on disk
// and the machine's page cache holds as much of it as the memory leaves room for, so the size in use is the memory itself; the file is never larger than the volume made for it.
/** The cache size in use, in MiB, for a compute with `limitBytes` of memory whose cache may be as large as `ceilingMb`: the memory, whole MiB, never past the ceiling. */
export const cacheInUseMb = (limitBytes: number, ceilingMb: number): number => Math.max(0, Math.min(Math.floor(ceilingMb), Math.floor(limitBytes / MI)))
/** The memory limit a compute pod has in bytes: the one its kubelet applied (the pod's own word), else the one it asks for; undefined when it has none. */
export function appliedLimit(pod: any): number | undefined {
  const asked = (pod?.spec?.containers ?? []).find((x: any) => x.name === 'compute')?.resources?.limits?.memory
  const applied = (pod?.status?.containerStatuses ?? []).find((x: any) => x.name === 'compute')?.resources?.limits?.memory
  return quantityBytes(applied ?? asked)
}
/**
 * A line in the Postgres settings of a compute started by a release in which the cache follows the memory (its largest size is the platform's maximum, its size in use is the memory). A compute started before has
 * its largest equal to its size in use and no mark: it is never changed, whatever its memory (a lowered memory would otherwise cut its cache below the size it was made with). One with the mark may have its size in
 * use equal to its largest (it is at the platform's maximum) and still shrink with its memory.
 */
export const CACHE_FOLLOWS_MARK = '# peat: the local cache follows the memory'
/**
 * The change a running compute's cache needs to follow its memory, or null: `conf` is the compute's stored Postgres settings (what it holds now), `pod` the compute's pod. A compute started with no cache has no
 * size lines, and one from before the cache followed memory has no mark (CACHE_FOLLOWS_MARK), so each comes out null. A size may be smaller than before: the cache shrinks with the memory.
 */
export function cacheFollowStep(pod: any, conf: string): { from: number; to: number } | null {
  if (!conf.includes(CACHE_FOLLOWS_MARK)) return null
  const limit = appliedLimit(pod), ceiling = confMb(conf, 'neon.max_file_cache_size'), from = confMb(conf, 'neon.file_cache_size_limit')
  if (limit === undefined || ceiling === undefined || from === undefined) return null
  const to = cacheInUseMb(limit, ceiling)
  return to === from ? null : { from, to }
}
/** A size line of a compute's Postgres settings (`key=1024MB`), in MiB; undefined when the settings have none. */
export function confMb(conf: string, key: string): number | undefined {
  const m = new RegExp(`^${key.replace(/\./g, '\\.')}=([0-9]+)MB$`, 'm').exec(conf)
  return m ? Number(m[1]) : undefined
}
/** The settings with the size line of `key` set to `mb` MiB (the line is where it was); unchanged when the settings have no such line. */
export const withConfMb = (conf: string, key: string, mb: number): string => conf.replace(new RegExp(`^${key.replace(/\./g, '\\.')}=[0-9]+MB$`, 'm'), `${key}=${mb}MB`)

// ---- a compute's memory: what a database asks for, and what its pod has

export interface Memory { request: string; limit: string }
/**
 * The memory a database's compute should have: its own (`spec.memory` of its Database object), each part where it names one, else the
 * platform's. A request above the limit is lowered to it (Kubernetes refuses a pod whose request exceeds its limit), so a database
 * that names only a small limit still starts.
 */
export function desiredMemory(own: { request?: string; limit?: string } | undefined, platform: Memory): Memory {
  // a part that is no size, or a size of nothing, is as if it were not named
  const named = (q: unknown) => (quantityBytes(q) ?? 0) > 0
  const limit = named(own?.limit) ? (own!.limit as string) : platform.limit
  const request = named(own?.request) ? (own!.request as string) : platform.request
  return (quantityBytes(request) ?? 0) > (quantityBytes(limit) ?? Infinity) ? { request: limit, limit } : { request, limit }
}
const computeContainer = (pod: any): { index: number; c: any } | undefined => {
  const cs: any[] = pod?.spec?.containers ?? []
  const index = Math.max(0, cs.findIndex((x) => x.name === 'compute'))
  return cs[index] ? { index, c: cs[index] } : undefined
}
/**
 * The change that gives a running compute pod the memory `want`, for the pod's `resize` subresource (a JSON patch of its compute
 * container's resources, its CPU kept); null when the pod already asks for it. Sizes are compared in bytes, so 1Gi and 1024Mi are one.
 */
export function resizePatch(pod: any, want: Memory): { op: string; path: string; value: unknown }[] | null {
  const at = computeContainer(pod)
  if (!at) return null
  const r = at.c.resources ?? {}
  const same = quantityBytes(r.requests?.memory) === quantityBytes(want.request) && quantityBytes(r.limits?.memory) === quantityBytes(want.limit)
  if (same) return null
  // the change holds only for the pod as it was read: a `test` of the limit it was decided from, so that a slower writer (the size
  // loop, with a reading some seconds old) cannot undo a change made meanwhile (a compute's own ask for room); it fails, and decides again
  const path = `/spec/containers/${at.index}/resources`
  return [...(r.limits?.memory !== undefined ? [{ op: 'test', path: `${path}/limits/memory`, value: r.limits.memory }] : []), { op: 'replace', path, value: { ...r, requests: { ...(r.requests ?? {}), memory: want.request }, limits: { ...(r.limits ?? {}), memory: want.limit } } }]
}
/**
 * What a person should know about a compute pod's size, or '' when it has what it asks for: the kubelet has not applied a new size
 * yet, cannot now (no room on the machine: it retries), or never can on this machine.
 */
export function resizeNote(pod: any): string {
  const at = computeContainer(pod)
  // a size the kubelet accepted and could not apply (a limit lowered below what the compute holds): its own words, not "being applied" for ever
  const failed = (pod?.status?.conditions ?? []).find((c: any) => c.type === 'PodResizeInProgress' && c.status === 'True' && c.reason === 'Error')
  if (failed) return `its new size could not be applied: ${String(failed.message ?? '').slice(0, 200)}`
  const pending = (pod?.status?.conditions ?? []).find((c: any) => c.type === 'PodResizePending' && c.status === 'True')
  if (pending?.reason === 'Infeasible') return `its new size does not fit its machine: ${String(pending.message ?? '').slice(0, 200)}; it keeps its size until it starts again`
  if (pending) return `its new size waits for room on its machine: ${String(pending.message ?? '').slice(0, 200)}`
  const applied = (pod?.status?.containerStatuses ?? []).find((s: any) => s.name === at?.c.name)?.resources
  if (at && applied && (quantityBytes(applied.limits?.memory) !== quantityBytes(at.c.resources?.limits?.memory) || quantityBytes(applied.requests?.memory) !== quantityBytes(at.c.resources?.requests?.memory))) return 'its new size is being applied'
  return ''
}

/**
 * The change a running compute gets now, or null. As resizePatch, with one thing held back: a limit is lowered on a running compute
 * only when its own Database names that limit. A platform's size made smaller reaches each database at its next start, not every
 * awake compute at once (a limit lowered under a compute that holds more can end its Postgres, and a platform's change would do that
 * to all of them in one pass).
 */
export function liveResize(pod: any, own: { request?: string; limit?: string } | undefined, platform: Memory): { op: string; path: string; value: unknown }[] | null {
  const want = desiredMemory(own, platform)
  const at = computeContainer(pod)
  const has = quantityBytes(at?.c.resources?.limits?.memory)
  const lowers = has !== undefined && (quantityBytes(want.limit) ?? 0) < has
  if (lowers && !((quantityBytes(own?.limit) ?? 0) > 0)) return null
  return resizePatch(pod, want)
}

/** Whether a refused resize says the cluster has no such thing (a 405, or a 404 that is not about the pod itself), not that the pod is gone. */
export function resizeMissing(status: number, body: any): boolean {
  if (status === 405) return true
  if (status !== 404) return false
  return !(body?.details?.kind === 'pods' || /^pods? "/.test(String(body?.message ?? '')))
}

// ---- a compute's memory, set by its use (spec.autoscale)

/** What decides a database's size when it is left to its use: the least and the most its compute may use. */
export interface Autoscale { min: string; max: string }
export interface ScaleState { quietSince?: number }
export interface ScaleSample {
  /** The limit the compute has now, in bytes. */
  limit: number
  /** What it holds that cannot be given back at once (the kubelet's working set: its processes' memory and the cache pages in use), in bytes. */
  working: number
  /**
   * The size of the data it has read in the last 15 minutes (its cache's working set estimate), in bytes; undefined when not known. Data it reads is not memory its sessions hold,
   * but a database whose cache cannot hold what it reads goes back to the storage for it, so the memory counts as much as what the sessions hold, whichever is more.
   */
  reads?: number
  /** What its machine has free, in bytes; undefined when not known. */
  machineFree?: number
  now: number
}
/** A compute grows when it holds this share of its limit, and is quiet when it holds less than QUIET of it. */
export const SCALE_GROW_AT = 0.85
export const SCALE_QUIET_AT = 0.4
const MI = 2 ** 20
const wholeMi = (bytes: number) => Math.ceil(bytes / (64 * MI)) * 64 * MI
/**
 * The limit a compute left to its use should have now, in bytes, and the state to keep. Pure.
 * - It grows at once, by half again (at least 256 MiB), when it holds 85% of its limit: a compute that reaches its limit is killed, and
 *   more room is cheap to give. Never past `max`, and never when its machine has less free than the step and a tenth of the step over.
 * - It shrinks slowly: only after `quietMs` in a row below 40% of its limit, and then to twice what it holds, so it lands at half full.
 *   Never below `min`. (A limit lowered below what a compute holds is refused by the kubelet, so a wrong guess here costs nothing.)
 * - A limit outside min..max (the bounds changed, or it started elsewhere) is brought inside at once.
 */
export function scaleStep(s: ScaleSample, a: { min: number; max: number }, state: ScaleState, quietMs: number): { limit: number; state: ScaleState; why: string } {
  const min = wholeMi(a.min), max = Math.max(min, wholeMi(a.max))
  // what it needs: what its sessions hold, or the data it reads when that is more (the limit is then what lets its cache hold it)
  const byReads = (s.reads ?? 0) > s.working
  const need = byReads ? (s.reads as number) : s.working
  const share = `${Math.round((need / s.limit) * 100)}% of its limit`
  const held = byReads ? `the data it read in 15 minutes was ${share}` : `it held ${share}`
  if (s.limit < min) return { limit: min, state: {}, why: 'below its least' }
  // above its most: brought down unless its sessions hold what the most could not give (the data it reads is no reason to stay above the owner's cap: the cache holds what fits)
  if (s.limit > max && s.working < max * SCALE_GROW_AT) return { limit: max, state: {}, why: 'above its most' }
  if (need >= s.limit * SCALE_GROW_AT && s.limit < max) {
    const step = Math.max(256 * MI, Math.floor(s.limit / 2))
    const next = Math.min(max, wholeMi(s.limit + step))
    if (s.machineFree !== undefined && s.machineFree < (next - s.limit) * 1.1) return { limit: s.limit, state: {}, why: 'its machine has no room to grow it' }
    return { limit: next, state: {}, why: held }
  }
  if (need < s.limit * SCALE_QUIET_AT && s.limit > min) {
    const since = state.quietSince ?? s.now
    if (s.now - since < quietMs) return { limit: s.limit, state: { quietSince: since }, why: '' }
    const next = Math.max(min, wholeMi(need * 2))
    if (next < s.limit) return { limit: next, state: {}, why: `quiet for ${Math.round(quietMs / 60_000)} min at ${Math.round((need / s.limit) * 100)}% of its limit` }
  }
  return { limit: s.limit, state: {}, why: '' }
}
/** A size in bytes as a quantity of whole MiB (the unit the limits are stepped in). */
export const mi = (bytes: number): string => `${Math.round(bytes / MI)}Mi`
/** A database's autoscale bounds when both are sizes and the least is no more than the most; undefined otherwise (it then has a fixed size). */
export function autoscaleOf(spec: any): { min: number; max: number } | undefined {
  const min = quantityBytes(spec?.autoscale?.min), max = quantityBytes(spec?.autoscale?.max)
  return min !== undefined && max !== undefined && min > 0 && max >= min ? { min, max } : undefined
}
/**
 * What an autoscaled compute asks for (its request) for the whole life of its pod: its database's own, or the platform's, lowered to
 * its least where that is more. Only the limit moves with its use: a limit raised needs no room on its machine's books, where a
 * request raised can be put off by the kubelet, the limit with it, at the moment the room is needed.
 */
export function scaledRequest(own: string | undefined, platform: string, minBytes: number): string {
  const r = (quantityBytes(own) ?? 0) > 0 ? (own as string) : platform
  return (quantityBytes(r) ?? Infinity) > minBytes ? mi(minBytes) : r
}

/**
 * The limit a compute that asks for room gets at once, in bytes (its own watcher saw it hold three quarters of its limit): enough
 * that what it holds is half of it, and at least half again. Never past `max`; the limit it has when there is nothing to give, or its
 * machine has less free than the step and a tenth of the step over. Pure.
 */
export function growNow(s: { limit: number; held: number; machineFree?: number }, a: { min: number; max: number }): { limit: number; why: string } {
  const max = Math.max(wholeMi(a.min), wholeMi(a.max))
  if (s.limit >= max) return { limit: s.limit, why: 'it is at its most' }
  const next = Math.min(max, wholeMi(Math.max(s.limit * 1.5, s.held * 2)))
  if (s.machineFree !== undefined && s.machineFree < (next - s.limit) * 1.1) return { limit: s.limit, why: 'its machine has no room to grow it' }
  return { limit: next, why: `it held ${Math.round((s.held / s.limit) * 100)}% of its limit` }
}

/**
 * The watcher a compute left to its use runs beside Postgres (bash, started by the pod's shell): four times a second it reads what its
 * own cgroup holds that cannot be given back at once (memory.current less inactive_file, as the kubelet counts a working set) and, past
 * three quarters of its limit, asks the control layer for room (`POST /compute/grow`, which answers only the pod itself). The kubelet's
 * own reading is 10 to 15 s old, and a compute can pass its limit in less (measured 2026-11-29: 80 MB a second, killed before a 5 s loop
 * saw it), so the compute watches itself, as Neon's does. After an ask it waits a second (a resize takes one or two to land), or thirty
 * when the answer says nothing will be different sooner (`"wait":30`: its size is fixed, it is at its most, its machine is full).
 */
export const watcherScript = (controlHost: string): string =>
  // a machine whose cgroups are of the first version has no such file: nothing to watch, and no line a pass in the log
  `[ -r /sys/fs/cgroup/memory.max ] || exit 0; while :; do read -r max < /sys/fs/cgroup/memory.max; read -r cur < /sys/fs/cgroup/memory.current; inact=0; while read -r k v; do if [ "$k" = inactive_file ]; then inact=$v; break; fi; done < /sys/fs/cgroup/memory.stat; ` +
  `if [ "$max" != max ] && [ $(( (cur - inact) * 4 )) -gt $(( max * 3 )) ]; then ` +
  `nap=1; if exec 3<>/dev/tcp/${controlHost}/8080; then printf "POST /compute/grow?name=%s&pod=%s&held=%s&limit=%s HTTP/1.0\\r\\nHost: peat-control\\r\\nContent-Length: 0\\r\\n\\r\\n" "$COMPUTE_NAME" "$POD_NAME" "$(( cur - inact ))" "$max" >&3; while read -t 3 -r line <&3; do case "$line" in *\\"wait\\":30*) nap=30;; esac; done; exec 3>&-; fi 2>/dev/null; sleep $nap; ` +
  `fi; sleep 0.25; done`
