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
// Every Database of the cluster, read once a second at most: the gateways' rows, the hook and the loops all read the records. A wake looks its
// database up by name several times and a wake storm is one wake for every database, so what was read is indexed by name, and a status write of
// this layer's is put into it: were it thrown away instead, N wakes would list the N objects and go through them again and again.
interface Held {
  items: any[]
  /** namespace/name to the object's place in `items`. */
  places: Map<string, number>
  /** A name to the place of the object that holds the name's record, else of the first object under the name. */
  names: Map<string, number>
}
let dbCache: { at: number; held: Promise<Held> } | undefined
const placeOf = (o: any) => `${o.metadata.namespace}/${o.metadata.name}`
const readHeld = async (): Promise<Held> => {
  const items = ok(await kube('GET', `${DB_API}/databases`), 'list databases').json.items as any[]
  const places = new Map<string, number>(), names = new Map<string, number>()
  items.forEach((o, i) => {
    places.set(placeOf(o), i)
    const had = names.get(o.metadata.name)
    if (had === undefined || (recordOf(items[had]) === null && recordOf(o) !== null)) names.set(o.metadata.name, i)
  })
  return { items, places, names }
}
const hold = (at: number, held: Promise<Held>) => {
  dbCache = { at, held }
  held.catch(() => { if (dbCache?.held === held) dbCache = undefined })
  return held
}
const dbHeld = (): Promise<Held> => (dbCache && Date.now() - dbCache.at < 1000 ? dbCache.held : hold(Date.now(), readHeld()))
export const dbObjects = async (): Promise<any[]> => (await dbHeld()).items
/** A database's object by its name (where a name has more than one, the one that holds its record), without going through the others. */
export const dbObject = async (name: string): Promise<any | undefined> => {
  const h = await dbHeld(), i = h.names.get(name)
  return i === undefined ? undefined : h.items[i]
}
/** Puts an object as a write answered it into what is held. False when it cannot be: an object not held, or versions that cannot be ordered. */
const put = (h: Held, o: any): boolean => {
  const i = h.places.get(placeOf(o))
  if (i === undefined || h.items[i].metadata.uid !== o.metadata.uid) return false
  const written = Number(o.metadata.resourceVersion), had = Number(h.items[i].metadata.resourceVersion)
  if (!Number.isFinite(written) || !Number.isFinite(had)) return false
  // what is held can be later than this write: listed after another writer's. A new array, so that who is going through the old one is not changed under them
  if (written > had) {
    h.items = h.items.with(i, o)
    if (recordOf(o) !== null) h.names.set(o.metadata.name, i)
  }
  return true
}
/**
 * After a write of a Database object, with the API server's answer: what is held is brought up to it, so that the next read sees the write, and
 * is read again whole where it cannot be. A list on its way gets the write when it arrives, and keeps the list's own age. A list that fails is
 * not tried again here: the failure reaches who waits and nothing is held, so the next read lists once (were each write queued behind it to
 * list in turn, readers would wait for every one of them while the API server is refusing).
 */
export const noteDbWrite = (answer: { status: number; json: any }) => {
  const o = answer.status < 300 ? answer.json : undefined
  if (!o?.metadata) return forgetDbs()
  if (dbCache) hold(dbCache.at, dbCache.held.then((h) => (put(h, o) ? h : readHeld())))
  forgetRoutes()
  forgetClusters()
}
/**
 * The Database objects that hold a database's record: the one a name belongs to. A Database made under a name another namespace already owns is refused and stays as a Failed object with no record,
 * and is listed by `dbObjects` like the rest: anything that reads a spec or a status by a database's name reads it from these, never from that object.
 */
export const recordObjects = async (): Promise<any[]> => (await dbObjects()).filter((o) => recordOf(o) !== null)
export const forgetDbs = () => { dbCache = undefined; forgetRoutes(); forgetClusters() }
export const getDb = async (name: string): Promise<Db | null> => recordOf(await dbObject(name))
export const listDbs = async (): Promise<Db[]> => (await dbObjects()).map(recordOf).filter((d): d is Db => d !== null)
/**
 * The database as its object says now, past every cache: a start reads it so that a database closed or deleted a moment ago is not woken. Null when
 * there is none to start: no object, one under the name that holds no record (made again, its storage not yet), or one the platform is removing.
 * (A deleted database that still waits for what was made from it to be deleted first is not being removed yet, and is served until it is.)
 */
export const freshDb = async (d: Db): Promise<Db | null> => {
  const read = ok(await kube('GET', dbObjectPath(d.namespace, d.name)), `read ${d.name}`, [404])
  if (read.status === 404 || (read.json.metadata?.deletionTimestamp && read.json.status?.phase === 'Deleting')) return null
  return recordOf(read.json)
}
/** Writes a database's record (its ConfigMap, then its object's status). With a fence (records.ts), only on the versions of the two it read: a write another control layer fenced out is refused (`Fenced`). */
export const saveDb = async (d: Db, more: Record<string, unknown> = {}, fence?: Fence) => { try { await saveRecord(RECORDS, d, more, fence) } finally { forgetDbs() } }
/** Takes an operation's records from a control layer that may still be writing them: its next write on the versions it read is refused. */
export const fenceDb = async (ns: string, name: string, why: string) => { try { await fenceOut(RECORDS, ns, name, why) } finally { forgetDbs() } }
export const patchDbStatus = async (ns: string, name: string, status: Record<string, unknown>) => {
  noteDbWrite(await kube('PATCH', `${dbObjectPath(ns, name)}/status`, { status }, 'application/merge-patch+json'))
}
/** Whether a compute runs, in the status: written as it starts or stops, never in the way of either. */
export const markAwake = (d: { namespace: string; name: string }, awake: boolean) => { void patchDbStatus(d.namespace, d.name, { awake }).catch(() => {}) }
