// The gateway ports a database's route may take: the one setting that the control layer (which hands them out), the gateways (which listen
// on them) and the operator (which counts them) share, so that no two of them can drift.
//
// Each route is a listener inside the gateway pod, on 127.0.0.1. `last` stays below 32768, where the kernel's ephemeral range begins in a
// pod's network namespace: an outbound dial (to a compute, to the control layer, to the pooler) takes its local port from that range, so it
// can never hold a port a route is about to listen on. Raising `last` past it, or widening the gateway pods' `ip_local_port_range` down
// into the routes, breaks that.
//
// `listenFrom` is lower than `first`: a gateway also listens on a port below the first one handed out.
//
// A port is taken by the ConfigMap `port-<n>`, its claim, in the platform's namespace (records.ts makes and releases them).
export const ROUTE_PORTS = { listenFrom: 15000, first: 15010, last: 32767 } as const
export const ROUTE_PORT_COUNT = ROUTE_PORTS.last - ROUTE_PORTS.first + 1

// The ports are not how many databases a platform takes: the operator's own objects grow with every one and the API server refuses them far sooner (guide/monitoring.md, "How many databases").
/** How many databases, replicas and branches a platform is supported with, and up to how many it should still work with the memory limits raised: above that the operator can stop. */
export const DATABASES_SUPPORTED = 5_000
export const DATABASES_SHOULD_WORK = 9_000
/** From how many ports taken `peat status` and the alert warn of those (control/examples/monitoring/alerts.yaml holds the same number). */
export const DATABASES_WARNED = 4_000

/** The part of the ports taken at which `peat status` and the alert say they are running out (control/examples/monitoring/alerts.yaml holds the same number). */
export const ROUTE_PORTS_LOW = 0.8

export const PORT_LABEL = 'peat-port'
/** The API path that lists the claims of `namespace`. */
export const portClaimsPath = (namespace: string) => `/api/v1/namespaces/${namespace}/configmaps?labelSelector=${PORT_LABEL}%3Dtrue`
export const portClaimName = (port: number) => `port-${port}`
export const claimedPort = (claim: any): number => Number(String(claim.metadata.name).slice('port-'.length))

/**
 * How many of the ports are taken: claimed (`port-<n>`, a deleted database's included while its data is held) or named by a database's
 * record (one made before claims has no claim), each port once.
 */
export function routePortsUsed(claims: any[], recorded: Iterable<number>): number {
  const taken = new Set<number>([...claims.map(claimedPort), ...recorded])
  return [...taken].filter((p) => p >= ROUTE_PORTS.first && p <= ROUTE_PORTS.last).length
}
