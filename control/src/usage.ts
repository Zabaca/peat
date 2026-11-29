// What the databases' computes hold right now, as numbers a monitor reads: one series for each compute that runs, with the memory
// it may use. Awake time is these series over time, so a sum over a month is the compute a database used. Pure.

const UNITS: Record<string, number> = { '': 1, k: 1e3, M: 1e6, G: 1e9, T: 1e12, Ki: 2 ** 10, Mi: 2 ** 20, Gi: 2 ** 30, Ti: 2 ** 40 }
/** A Kubernetes memory quantity in bytes (1Gi, 512Mi, 2G, a plain number of bytes); undefined for anything else. */
export function quantityBytes(q: unknown): number | undefined {
  const m = /^([0-9]+(?:\.[0-9]+)?)(Ki|Mi|Gi|Ti|k|M|G|T)?$/.exec(String(q ?? ''))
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
