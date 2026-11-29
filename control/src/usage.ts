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

/** The size in MiB of the volume that holds a local cache of `mb` MiB: the cache and a little over (a tenth, at least 64 MiB), so the file's own bookkeeping never fills it. */
export const cacheVolumeMi = (mb: number): number => mb + Math.max(64, Math.ceil(mb / 10))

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
  return [{ op: 'replace', path: `/spec/containers/${at.index}/resources`, value: { ...r, requests: { ...(r.requests ?? {}), memory: want.request }, limits: { ...(r.limits ?? {}), memory: want.limit } } }]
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
