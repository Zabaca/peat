// The gateway ports a database's route may take: the one setting that the control layer (which hands them out), the gateways (which listen
// on them) and the operator (which counts them) share, so that no two of them can drift.
//
// Each route is a listener inside the gateway pod, on 127.0.0.1. `last` stays below 32768, where the kernel's ephemeral range begins in a
// pod's network namespace: an outbound dial (to a compute, to the control layer, to the pooler) takes its local port from that range, so it
// can never hold a port a route is about to listen on. Raising `last` past it, or widening the gateway pods' `ip_local_port_range` down
// into the routes, breaks that.
//
// `accepted` is lower than `first`: a gateway also listens on a port below the first one handed out.
export const ROUTE_PORTS = { accepted: 15000, first: 15010, last: 32767 } as const
export const ROUTE_PORT_COUNT = ROUTE_PORTS.last - ROUTE_PORTS.first + 1

/**
 * How many of the ports are taken: claimed (`port-<n>`, a deleted database's included while its data is held) or named by a database's
 * record (one made before claims has no claim), each port once.
 */
export function routePortsUsed(claims: any[], recorded: Iterable<number>): number {
  const taken = new Set<number>([...claims.map((c) => Number(String(c.metadata.name).slice(5))), ...recorded])
  return [...taken].filter((p) => p >= ROUTE_PORTS.first && p <= ROUTE_PORTS.last).length
}
