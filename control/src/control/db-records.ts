// Part of the control layer's program (src/control.ts says what the program is): its records: the Database objects, read and kept.
import { type Db, DB_API, dbObjectPath, type Deps, type Fence, fenceOut, fromStatus, save as saveRecord } from '../records'
import { DB_DOMAIN, DB_NS, NS } from './config'
import { kube, ok, scoped, storcon } from './cluster'
import { attachedPageserverApi } from './calls'
import { forgetClusters, forgetRoutes } from './gateway-view'

// ---- records
// A database's record is its Database object (peat.zabaca.com/v1alpha1), in whatever namespace it was made: the command and the API write
// the object, this layer makes the storage behind it (reconcileDatabases, below) and keeps its record in the object's status and, as the
// durable copy, in a ConfigMap `db-<name>` of the platform namespace (records.ts says why and what else is kept beside it). The status is
// written by this layer alone (the status subresource); a name is unique across namespaces.
export const RECORDS: Deps = {
  kube, storcon: (m, p, b) => storcon(m, p, b), ns: NS, dbNs: DB_NS, domain: DB_DOMAIN, log: (l) => console.log(l),
  ancestorOf: async (tenant, timeline) => {
    const r = await fetch(`${await attachedPageserverApi(tenant)}/v1/tenant/${tenant}/timeline/${timeline}`, { headers: scoped('pageserverapi'), signal: AbortSignal.timeout(10_000) }).catch(() => null)
    return r?.ok ? (((await r.json()) as any).ancestor_timeline_id ?? null) : null
  },
}
export const recordOf = fromStatus
// Every Database of the cluster, read once a second at most: the gateways' rows, the hook and the loops all read the records
let dbCache: { at: number; items: Promise<any[]> } | undefined
export const dbObjects = (): Promise<any[]> => {
  if (dbCache && Date.now() - dbCache.at < 1000) return dbCache.items
  const items = (async () => ok(await kube('GET', `${DB_API}/databases`), 'list databases').json.items as any[])()
  dbCache = { at: Date.now(), items }
  items.catch(() => { if (dbCache?.items === items) dbCache = undefined })
  return items
}
/**
 * The Database objects that hold a database's record: the one a name belongs to. A Database made under a name another namespace already owns is refused and stays as a Failed object with no record,
 * and is listed by `dbObjects` like the rest: anything that reads a spec or a status by a database's name reads it from these, never from that object.
 */
export const recordObjects = async (): Promise<any[]> => (await dbObjects()).filter((o) => recordOf(o) !== null)
export const forgetDbs = () => { dbCache = undefined; forgetRoutes(); forgetClusters() }
export const getDb = async (name: string): Promise<Db | null> => (await dbObjects()).map(recordOf).find((d) => d?.name === name) ?? null
export const listDbs = async (): Promise<Db[]> => (await dbObjects()).map(recordOf).filter((d): d is Db => d !== null)
/** The database as its object says now, past every cache (a start reads it so that a database closed a moment ago is not woken). */
export const freshDb = async (d: Db): Promise<Db | null> => recordOf(ok(await kube('GET', dbObjectPath(d.namespace, d.name)), `read ${d.name}`, [404]).json)
/** Writes a database's record (its ConfigMap, then its object's status). With a fence (records.ts), only on the versions of the two it read: a write another control layer fenced out is refused (`Fenced`). */
export const saveDb = async (d: Db, more: Record<string, unknown> = {}, fence?: Fence) => { try { await saveRecord(RECORDS, d, more, fence) } finally { forgetDbs() } }
/** Takes an operation's records from a control layer that may still be writing them: its next write on the versions it read is refused. */
export const fenceDb = async (ns: string, name: string, why: string) => { try { await fenceOut(RECORDS, ns, name, why) } finally { forgetDbs() } }
export const patchDbStatus = async (ns: string, name: string, status: Record<string, unknown>) => {
  await kube('PATCH', `${dbObjectPath(ns, name)}/status`, { status }, 'application/merge-patch+json')
  forgetDbs()
}
/** Whether a compute runs, in the status: written as it starts or stops, never in the way of either. */
export const markAwake = (d: { namespace: string; name: string }, awake: boolean) => { void patchDbStatus(d.namespace, d.name, { awake }).catch(() => {}) }
