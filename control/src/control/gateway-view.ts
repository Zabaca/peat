// Part of the control layer's program (src/control.ts says what the program is): what the gateway reads: a database as a Cluster.
import { durationMs } from '../api/schema'
import { type Db, PORT_LABEL } from '../records'
import { ROUTE_PORT_COUNT, routePortsUsed } from '../route-ports'
import { CNS, HIBERNATION, IDLE_MINUTES, NS, ROUTE_ANNOTATION, SLEEP_ENABLED, SLEEP_IDLE_MINUTES } from './config'
import { kube, ok } from './cluster'
import { dbObject, dbObjects, getDb, listDbs, recordObjects } from './db-records'
import { computeSelector, depPath, podReady } from './compute'
import { isStopping } from './database'
import { nodeStates } from './watch'
import { usageLines } from '../usage'
import { isNotCompute, type RolloverStatus } from '../rollover'

// ---- what the gateway copy reads: a database as a CloudNativePG "Cluster" (annotations and status), so that the gateway program runs on it as it is
// A database as a CloudNativePG "Cluster" (annotations and status), built from its record, its Deployment's replicas and its compute pods.
/**
 * A database's idle time in whole minutes, as the gateways read it from its row: its own spec.idleAfter (a primary, a branch or a replica
 * alike), else the platform's (IDLE_MINUTES, the Platform's computes.idleAfter); at least one. A change to it reaches the gateways at their
 * next look at the rows, on a database that is awake too.
 */
const idleMinutesFor = (o: any): string => {
  const own = o?.spec?.idleAfter
  if (typeof own !== 'string' || !own) return IDLE_MINUTES
  try { return String(Math.max(1, Math.round(durationMs(own) / 60_000))) } catch { return IDLE_MINUTES }
}

function clusterRow(d: Db, pods: any[], replicas: number | undefined, idleMinutes: string = IDLE_MINUTES, stopping = false, rollover?: RolloverStatus) {
  // a rollover's standby is not the database's compute until it is promoted, nor is a pod a rollover left behind: neither makes the row not ready, nor the newest pod
  const mine = pods.filter((p) => p.metadata.labels?.compute === d.name && !p.metadata.deletionTimestamp && !isNotCompute(p, rollover)).sort((a, b) => (a.metadata.creationTimestamp < b.metadata.creationTimestamp ? 1 : -1))
  // a pod on a machine that stopped answering still reads Ready until Kubernetes notices (about 50 s): a machine this layer has declared dead does not count
  const pod = mine.find((p) => !nodeStates.get(p.spec?.nodeName)?.dead) ?? mine[0]
  const ready = podReady(pod) && !nodeStates.get(pod?.spec?.nodeName)?.dead ? 1 : 0
  // asleep means the Deployment is at zero (a compute being replaced is awake and not ready: the gateway holds its callers, as it holds them for a database that is starting)
  // a database being stopped reads asleep: a gateway that finds no address for it wakes it (the start waits for the stop), never holds a caller for it as awake
  const awake = (replicas ?? 0) > 0 && !stopping
  return {
    metadata: {
      name: d.name,
      // changes whenever a compute is made or removed, so that a sleep decided on an older reading is refused
      resourceVersion: `${pod ? pod.metadata.uid : 'none'}:${ready}:${awake ? 1 : 0}`,
      annotations: { [SLEEP_ENABLED]: 'true', [SLEEP_IDLE_MINUTES]: idleMinutes, [HIBERNATION]: awake ? 'off' : 'on' },
    },
    status: { readyInstances: ready, ...(pod ? { currentPrimary: pod.metadata.name } : {}) },
  }
}
// The whole list is O(databases) and each gateway asks for it every 5 s; kept for 3 s so that callers' reads do not each rebuild it.
let clustersCache: { at: number; rows: Promise<any[]> } | undefined
export async function clusters(): Promise<any[]> {
  if (clustersCache && Date.now() - clustersCache.at < 3000) return clustersCache.rows
  const rows = (async () => {
    // primaries and replicas: the gateways wake each on a connection and put it to sleep when idle
    const dbs = await listDbs()
    const pods = ok(await kube('GET', `/api/v1/namespaces/${CNS}/pods?labelSelector=app%3Dpeat-compute`), 'list pods').json.items as any[]
    const deps = new Map((ok(await kube('GET', `/apis/apps/v1/namespaces/${CNS}/deployments?labelSelector=peat-compute-deploy`), 'list deployments').json.items as any[]).map((x) => [x.metadata.labels.compute as string, x.spec.replicas as number]))
    const objects = new Map((await recordObjects()).map((o) => [String(o.metadata.name), o]))
    // each row is handed its own database's pods: going through every pod for every database is the square of the number awake
    const byCompute = new Map<string, any[]>()
    for (const p of pods) { const of = String(p.metadata.labels?.compute); const had = byCompute.get(of); if (had) had.push(p); else byCompute.set(of, [p]) }
    return dbs.map((d) => clusterRow(d, byCompute.get(d.name) ?? [], deps.get(d.name), idleMinutesFor(objects.get(d.name)), isStopping(objects.get(d.name)), objects.get(d.name)?.status?.rollover))
  })()
  clustersCache = { at: Date.now(), rows }
  rows.catch(() => { if (clustersCache?.rows === rows) clustersCache = undefined })
  return rows
}
// What the computes hold, for /metrics: one list of the compute pods, kept for 10 s (a monitor reads every 15 to 30 s).
let usageCache: { at: number; lines: Promise<string[]> } | undefined
export async function computeUsage(): Promise<string[]> {
  if (usageCache && Date.now() - usageCache.at < 10_000) return usageCache.lines
  const lines = (async () => usageLines(ok(await kube('GET', `/api/v1/namespaces/${CNS}/pods?labelSelector=app%3Dpeat-compute`), 'list pods').json.items as any[]))()
  usageCache = { at: Date.now(), lines }
  lines.catch(() => { if (usageCache?.lines === lines) usageCache = undefined })
  return lines
}
// How many of the gateway ports are taken, for /metrics: one list of the port claims, kept for 30 s.
let portsCache: { at: number; lines: Promise<string[]> } | undefined
export async function routePortUsage(): Promise<string[]> {
  if (portsCache && Date.now() - portsCache.at < 30_000) return portsCache.lines
  const lines = (async () => {
    const claims = ok(await kube('GET', `/api/v1/namespaces/${NS}/configmaps?labelSelector=${PORT_LABEL}%3Dtrue`), 'list the port claims').json.items as any[]
    return [`peat_control_route_ports_used ${routePortsUsed(claims, (await listDbs()).map((d) => d.port))}`, `peat_control_route_ports_total ${ROUTE_PORT_COUNT}`]
  })()
  portsCache = { at: Date.now(), lines }
  lines.catch(() => { if (portsCache?.lines === lines) portsCache = undefined })
  return lines
}
/** One database's row, without reading the others: what a gateway asks for each time a caller needs a wake or a look (with 1,001 databases the list took long enough under load that a replaced compute's callers waited 50 s). */
export async function clusterOne(name: string): Promise<any | null> {
  const d = await getDb(name)
  if (!d) return null
  const [pods, dep] = await Promise.all([
    kube('GET', `/api/v1/namespaces/${CNS}/pods?labelSelector=${encodeURIComponent(computeSelector(name))}`),
    kube('GET', depPath(name)),
  ])
  ok(pods, 'list pods')
  const o = await dbObject(name)
  return clusterRow(d, pods.json.items as any[], dep.status === 200 ? dep.json.spec.replicas : 0, idleMinutesFor(o), isStopping(o), o?.status?.rollover)
}

// The routes the gateways listen on, as the Service rows the gateway program reads (it reads Services; here they are built from the database records, so no Service exists per database).
let routesCache: { at: number; rows: Promise<any[]> } | undefined
export async function routeRows(): Promise<any[]> {
  if (routesCache && Date.now() - routesCache.at < 3000) return routesCache.rows
  // every database with a route port, primaries and replicas alike (a replica made before replicas had routes is given one by the loop)
  const rows = (async () => (await listDbs()).filter((d) => d.port && !d.closed).map((d) => ({ metadata: { name: d.name, annotations: { [ROUTE_ANNOTATION]: `${NS}/${d.name}` } }, spec: { ports: [{ port: 5432, targetPort: d.port }] } })))()
  routesCache = { at: Date.now(), rows }
  rows.catch(() => { if (routesCache?.rows === rows) routesCache = undefined })
  return rows
}
// Where each running compute is: database name -> pod address, for Ready pods on machines not declared dead. The gateway dials these directly (no compute Service); kept 1 s.
let addrsCache: { at: number; rows: Promise<Record<string, string>> } | undefined
// what is read here is kept for a moment: a change made elsewhere says so, and the next read asks again
export const forgetClusters = () => { clustersCache = undefined }
export const forgetRoutes = () => { routesCache = undefined }
export const forgetAddrs = () => { addrsCache = undefined }
export async function computeAddrs(): Promise<Record<string, string>> {
  if (addrsCache && Date.now() - addrsCache.at < 1000) return addrsCache.rows
  const rows = (async () => {
    const pods = ok(await kube('GET', `/api/v1/namespaces/${CNS}/pods?labelSelector=app%3Dpeat-compute`), 'list pods').json.items as any[]
    // a database being stopped (its door, stopThroughDoor) has no address: a caller is not handed a compute about to end
    // and so is a database whose rollover is switching: its old compute is about to be stopped and its standby promoted, and a caller waits at the gateway for the new one
    const stopping = new Set((await dbObjects()).filter((o) => isStopping(o) || o.status?.rollover?.phase === 'switching').map((o) => String(o.metadata.name)))
    const out: Record<string, string> = {}
    for (const p of pods) if (!p.metadata.deletionTimestamp && p.status?.podIP && podReady(p) && !nodeStates.get(p.spec?.nodeName)?.dead && p.metadata.labels?.compute && !stopping.has(p.metadata.labels.compute)) out[p.metadata.labels.compute] = p.status.podIP
    return out
  })()
  addrsCache = { at: Date.now(), rows }
  rows.catch(() => { if (addrsCache?.rows === rows) addrsCache = undefined })
  return rows
}

export const json = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } })
export const read = async (req: Request): Promise<any> => { const t = await req.text(); return t ? JSON.parse(t) : {} }
