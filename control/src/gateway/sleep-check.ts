// Whether this gateway may put a database to sleep now. There are two gateway pods, each passes the connections that reach it and decides sleep from the sessions IT saw, so a sleep
// decided by one would cut the other's sessions. Hence (1) only the gateway that holds the sleep lease (arbitrated by the control layer, `POST /gateway/lease`, kept 15 s after its last
// ask) may put a database to sleep, and (2) it asks the other gateway (`/activity`, main.ts) and refuses while that one has had a session on the database within the idle time, or
// cannot be asked. The idle time is the one the gateway's own decision was made at (the database's row: its own `idleAfter`, else the platform's), so the two cannot disagree.
export interface SleepCheck {
  control: string
  pod: string
  metricsPort: number
  /** The control layer's namespace: the first half of a database's name in `/activity`. */
  namespace: string
}

/** Null when this gateway may put the database to sleep now, else why not. */
export const sleepCheck = (o: SleepCheck) => async (name: string, idleMs: number): Promise<string | null> => {
  const lease = (await (await fetch(`${o.control}/gateway/lease`, { method: 'POST', body: JSON.stringify({ holder: o.pod }), signal: AbortSignal.timeout(5000) })).json()) as { leader: boolean }
  if (!lease.leader) return 'another gateway decides sleep'
  const peers = (await (await fetch(`${o.control}/gateway/peers`, { signal: AbortSignal.timeout(5000) })).json()) as { name: string; ip: string }[]
  for (const p of peers) {
    if (p.name === o.pod) continue
    try {
      const act = (await (await fetch(`http://${p.ip}:${o.metricsPort}/activity`, { signal: AbortSignal.timeout(2000) })).json()) as Record<string, number>
      const since = act[`${o.namespace}/${name}`]
      if (since !== undefined && since < idleMs) return `gateway ${p.name} had a session within the idle time` // the same words at every look: the refusal is logged once while its reason stands
    } catch { return `gateway ${p.name} cannot be asked` }
  }
  return null
}
