// Part of the control layer's program (src/control.ts says what the program is): the calls that make, branch and remove a database, and the restart of a compute on an older image.
import { beginMaking, claimPort, type Db, ensureLogin, hold, orphanedTenant, purgeHeld, readRecords } from '../records'
import { DB_NAME, deleteAfter, mayBeThrowaway } from '../databases'
import { POOLED_SUFFIX } from '../pooling'
import { ancestorFor, computeImageFor, DEFAULT_CHECKPOINT_S, olderTimelineFor, THROWAWAY_TENANT, requestedPgVersion } from '../storage-spec'
import { randomBytes } from 'node:crypto'
import { windowAt } from '../quiet-hours'
import { rolloverHandles } from '../rollover'
import { CNS, COMPUTE_IMAGES, DB_NS, DEFAULT_PG, RESTART_HOURS, ROLLOVER, SECONDARIES } from './config'
import { ROUTE_PORTS } from '../route-ports'
import { apply, attachedNode, del, hex32, kube, ok, pageserverHost, scoped, storcon } from './cluster'
import { dbObject, dbObjects, forgetDbs, getDb, listDbs, recordOf, RECORDS } from './db-records'
import { depPath } from './compute'
import { applyNames, startCompute, stopCompute, stopThroughDoor, tlsSecret } from './database'
import { bump } from './watch'
import { forgetLfcState } from './lfc'
import { isLeader } from './leader'
import { recoveryMarks } from './databases-run'

// ---- calls
// A make claims its name and its ids first (`making-<name>`, records.ts), so a pass that dies half way is finished by the next with the
// same tenant and timeline, not begun again beside them; each step accepts what an earlier pass already made. The record (its ConfigMap,
// then the status) is written last, by the loop, once everything it names exists.
export async function createDb(name: string, asked: unknown, namespace: string, throwaway = false): Promise<Db> {
  if (!DB_NAME.test(name)) throw new Error(`bad name ${name}`)
  const pg = requestedPgVersion(asked, DEFAULT_PG)
  computeImageFor(pg, COMPUTE_IMAGES) // refused before anything is made when no compute could serve this version
  const ids = claimed(name, await beginMaking(RECORDS, name, namespace, { tenant: hex32(), timeline: hex32() }, { root: true, mode: 'primary', parent: '', from: '', throwaway }))
  const { tenant, timeline } = ids
  const earlier = await orphanedTenant(RECORDS, name, tenant)
  if (earlier) throw new Refused(`an earlier database named ${name} lost its record and its data is still in the store (tenant ${earlier}): its login db-${name}-login names it. Write its record again (a copy of db-${name}) and run /records/copy, or delete that login to make a new, empty database under the name`)
  ok(await storcon('POST', '/v1/tenant', { new_tenant_id: tenant, placement_policy: { Attached: SECONDARIES }, checkpoint_timeout: `${DEFAULT_CHECKPOINT_S}s`, ...(throwaway ? THROWAWAY_TENANT : {}) }), 'create tenant', [409])
  ok(await storcon('POST', `/v1/tenant/${tenant}/timeline`, { new_timeline_id: timeline, pg_version: pg }), 'create timeline', [409])
  await ensureLogin(RECORDS, name, tenant, () => randomBytes(12).toString('hex'))
  const port = await claimPort(RECORDS, name, timeline, ROUTE_PORTS.first, await usedPorts())
  await applyNames(name)
  return { name, namespace, tenant, timeline, parent: '', from: '', root: true, mode: 'primary', port, created: new Date().toISOString(), pg, closed: false, ...(throwaway ? { throwaway } : {}) }
}
/** A make that cannot go on until a person acts: the loop writes it as Failed, not tried again in silence. */
export class Refused extends Error {}
/** Whether `name`'s tenant may keep the short history, asked of its object and of the platform's record of it. */
const mayKeepShort = async (name: string): Promise<boolean> => mayBeThrowaway(await dbObject(name), (await readRecords(RECORDS)).get(name)?.db)
/** The ids a claim of the name gave, or why the make does not go on. */
function claimed(name: string, got: Awaited<ReturnType<typeof beginMaking>>) {
  if ('taken' in got) throw new Error(`the name ${name} is being made in ${got.taken}`)
  if ('otherKind' in got) throw new Refused(`a make of ${name} was begun as the other kind of database (throwaway or not) and never finished: delete this Database and make it again`)
  return got
}
/**
 * The storage controller's own 409 (a shard split under way, another change of the tenant in its way) is asked again with a growing wait, not every pass: the wait doubles from `first` to `longest`
 * and a timeline asked for `tries` times in vain is said to be given up on for now (`exhausted`: a reset or a restore ends refused, with the reason in its status; a make goes on at the longest
 * wait, its status naming the try). A pass that comes before the wait is over asks nothing. What a test replaces: the clock and the waits.
 */
export const storageBusy = { now: () => Date.now(), first: 2000, longest: 60_000, tries: 8, asked: new Map<string, { n: number; next: number }>() }
export class StorageBusy extends Error { constructor(message: string, readonly exhausted: boolean) { super(message) } }
/** Whether this timeline may be asked for now: throws StorageBusy, with the time of the next ask, when its wait is not over. */
const mayAsk = (key: string) => {
  const was = storageBusy.asked.get(key)
  if (was && storageBusy.now() < was.next) throw new StorageBusy(`the storage controller was busy (try ${Math.min(was.n, storageBusy.tries)} of ${storageBusy.tries}): the next ask is at ${new Date(was.next).toISOString()}`, false)
}
const busyAnswer = (key: string, said: string): StorageBusy => {
  const n = (storageBusy.asked.get(key)?.n ?? 0) + 1
  const wait = Math.min(storageBusy.first * 2 ** (n - 1), storageBusy.longest)
  storageBusy.asked.set(key, { n, next: storageBusy.now() + wait })
  const exhausted = n >= storageBusy.tries
  return new StorageBusy(`the storage controller cannot make the timeline now (try ${Math.min(n, storageBusy.tries)} of ${storageBusy.tries}${exhausted ? ', given up for now' : `, asked again in ${Math.round(wait / 1000)} s`}): ${said}`, exhausted)
}
/** A timeline the storage is still making (an earlier ask of the same id is under way): not made, not refused. The caller asks again later, for the same timeline. */
export class StillCreating extends Error {}
/** The ports the records and the statuses hold (a claim is the other half: claimPort). */
export const usedPorts = async () => new Set([...(await readRecords(RECORDS)).values()].map((r) => r.db.port).concat((await listDbs()).map((d) => d.port)))

export async function attachedPageserverApi(tenant: string): Promise<string> {
  return `http://${pageserverHost(await attachedNode(tenant))}:9898`
}

export async function makeBranch(from: string, name: string, at: string | undefined, namespace: string, throwaway = false): Promise<{ db: Db; lsn: string | null; kind?: string }> {
  const parent = await getDb(from)
  if (!parent) throw new Error(`no database ${from}`)
  // the history kept is the tenant's, which the branch shares: asked again here, past what the pass read
  if (throwaway && parent.throwaway !== true) throw new Refused(`${from} is not a throwaway database: a branch of it cannot be one`)
  if (!throwaway && await mayKeepShort(from)) throw new Refused(`${from} is a throwaway database: a branch of it is one too, and must say so (throwaway: true)`)
  const root = parent.root ? parent.name : parent.parent
  const ids = claimed(name, await beginMaking(RECORDS, name, namespace, { tenant: parent.tenant, timeline: hex32() }, { root: false, mode: 'primary', parent: root, from, throwaway }))
  const { timeline } = ids
  const point = await createBranchTimeline(parent, timeline, at)
  const port = await claimPort(RECORDS, name, timeline, ROUTE_PORTS.first, await usedPorts())
  await applyNames(name)
  return { db: { name, namespace, tenant: parent.tenant, timeline, parent: root, from, root: false, mode: 'primary', port, created: new Date().toISOString(), pg: parent.pg, closed: false, ...(throwaway ? { throwaway } : {}) }, ...point }
}

/** Creates a timeline from `parent`, resolving a requested timestamp or LSN first. Answers the position it branches at (null: the head) and the timeline it branches from (an older one of the database's when the point is before a recovery or an earlier restore in place). */
export async function createBranchTimeline(parent: Db, timeline: string, at?: string): Promise<{ lsn: string | null; ancestor: string; kind?: string }> {
  if (at && !/^[0-9A-F]+\/[0-9A-F]+$/i.test(at) && !Number.isFinite(Date.parse(at))) throw new Refused(`restore point ${JSON.stringify(at)} is neither a time nor a log position`)
  let lsn: string | null = null
  let kind: string | undefined
  // a database recovered under its own name (recoverDatabase), or restored in place (runRepoint), starts its timeline at that point: a moment before it is on the old timeline that was kept (the pageserver refuses a branch below a timeline's branch point)
  let ancestor = parent.timeline
  const recoveries = at ? await recoveryMarks(parent.tenant) : []
  if (at) {
    if (/^[0-9A-F]+\/[0-9A-F]+$/i.test(at)) { lsn = at; ancestor = ancestorFor(recoveries, parent.timeline, at) }
    else {
      // Neon's own answer to "what was the log position at this moment": the pageserver's get_lsn_by_timestamp
      for (;;) {
        const r = await fetch(`${await attachedPageserverApi(parent.tenant)}/v1/tenant/${parent.tenant}/timeline/${ancestor}/get_lsn_by_timestamp?timestamp=${encodeURIComponent(at)}`, { headers: scoped('pageserverapi'), signal: AbortSignal.timeout(30_000) })
        if (!r.ok) {
          const why = `get_lsn_by_timestamp: ${r.status} ${await r.text()}`
          if (r.status >= 400 && r.status < 500) throw new Refused(why)
          throw new Error(why)
        }
        const j = (await r.json()) as any
        kind = j.kind
        const older = olderTimelineFor(recoveries, ancestor, j.kind)
        if (older) { ancestor = older; continue }
        if (j.kind !== 'present') throw new Refused(`no commit at ${at}: ${JSON.stringify(j)}`)
        lsn = j.lsn
        break
      }
    }
  }
  const busyKey = `${parent.tenant}/${timeline}`
  mayAsk(busyKey)
  const created = await storcon('POST', `/v1/tenant/${parent.tenant}/timeline`, { new_timeline_id: timeline, ancestor_timeline_id: ancestor, ...(lsn ? { ancestor_start_lsn: lsn } : {}), pg_version: parent.pg })
  const said = `${created.status} ${JSON.stringify(created.json).slice(0, 300)}`
  // a pageserver that is still making this timeline (an earlier ask whose answer was lost) says 429: nothing is refused and nothing is made yet
  if (created.status === 429) throw new StillCreating(`the storage is still making timeline ${timeline}: ${said}`)
  if (created.status === 409) {
    // The storage controller answers 409 for every refusal a pageserver gives it, with the pageserver's own status in the text: 429 (still making this timeline), 406 (the point is not in the
    // history: below the branch point, or a log position that did not arrive within the pageserver's wait) and 409 (a timeline of this id exists), and for conflicts of its own. So a 409 does
    // not say the timeline exists: the pageserver is asked. A branch taken for made when it was not would be the timeline a database is switched to.
    const there = await fetch(`${await attachedPageserverApi(parent.tenant)}/v1/tenant/${parent.tenant}/timeline/${timeline}`, { headers: scoped('pageserverapi'), signal: AbortSignal.timeout(10_000) })
    if (there.ok) { storageBusy.asked.delete(busyKey); return { lsn, ancestor, ...(kind ? { kind } : {}) } }
    if (there.status !== 404) throw new Error(`create branch timeline: ${said}, and the pageserver did not say whether timeline ${timeline} exists: ${there.status} ${(await there.text()).slice(0, 200)}`)
    if (/\b429\b/.test(said.slice(4))) throw new StillCreating(`the storage is still making timeline ${timeline}: ${said}`)
    // a refusal is a pageserver's, passed on with its status in the text (`<node> 406 Not Acceptable: ...`). A 409 with none is the storage controller's own (a shard split under way, another
    // change of the tenant in its way): nothing is wrong with what was asked, and it is asked again
    if (!/\b4\d\d [A-Z][a-z]/.test(said.slice(4))) throw busyAnswer(busyKey, said)
    throw new Refused(`the restore point is unavailable: ${said}`)
  }
  if (created.status >= 400 && created.status < 500) throw new Refused(`the restore point is unavailable: ${said}`)
  ok(created, 'create branch timeline')
  storageBusy.asked.delete(busyKey)
  return { lsn, ancestor, ...(kind ? { kind } : {}) }
}

export async function makeReplica(from: string, name: string, namespace: string): Promise<Db> {
  const parent = await getDb(from)
  if (!parent) throw new Error(`no database ${from}`)
  // a running replica holds the cleanup of its whole tenant, which is what a throwaway database is for
  if (await mayKeepShort(from)) throw new Refused(`${from} is a throwaway database: it has no replicas`)
  const root = parent.root ? parent.name : parent.parent
  claimed(name, await beginMaking(RECORDS, name, namespace, { tenant: parent.tenant, timeline: parent.timeline }, { root: false, mode: 'replica', parent: root, from }))
  // a replica is a second compute on the parent's own timeline: same tenant and timeline, read only; reached like any database, through the
  // front door by its own name (its own route port and name Service), and woken and put to sleep by the gateways as a primary is
  const port = await claimPort(RECORDS, name, parent.timeline, ROUTE_PORTS.first, await usedPorts())
  await applyNames(name, true)
  return { name, namespace, tenant: parent.tenant, timeline: parent.timeline, parent: root, from, root: false, mode: 'replica', port, created: new Date().toISOString(), pg: parent.pg, closed: false }
}

// A deleted database's compute and names go at once; its data in the store stays for the Platform's hold (DELETE_HOLD: `7d` by default,
// `never` keeps it), recorded in a ConfigMap `held-<name>-<timeline>` in the platform namespace, and is removed by purgeHeld (records.ts)
// when the hold is over. A drill's database is removed at once, once its record is gone. The port claim and the login go with the data.
export const DELETE_HOLD = process.env['DELETE_HOLD'] || '7d'
export async function deleteDb(d: Db, holdData: boolean): Promise<void> {
  const name = d.name
  await stopCompute(name, true)
  await del(depPath(name))
  await del(`/api/v1/namespaces/${DB_NS}/services/${name}`)
  // a database's pooled name is its own to remove, unless another database has that name as its own (one made before names ending in -pooled were refused)
  if (!(await getDb(`${name}${POOLED_SUFFIX}`))) await del(`/api/v1/namespaces/${DB_NS}/services/${name}${POOLED_SUFFIX}`)
  await del(`/apis/cert-manager.io/v1/namespaces/${CNS}/certificates/${tlsSecret(name)}`)
  await del(`/api/v1/namespaces/${CNS}/secrets/${tlsSecret(name)}`)
  await del(`/api/v1/namespaces/${CNS}/secrets/compute-${name}`)
  await forgetLfcState(name)
  const after = holdData ? deleteAfter(DELETE_HOLD) : new Date(0)
  await hold(RECORDS, d, after)
  forgetDbs()
  console.log(`delete: ${name} (${d.namespace}): compute removed; its data ${after === null ? 'is kept (the hold is never)' : after.getTime() === 0 ? 'goes now (a drill\'s, or a throwaway database\'s)' : `is kept until ${after.toISOString()}`}`)
  if (holdData) return
  const inUse = await notDeleting()
  await purgeHeld(RECORDS, inUse)
  // a throwaway root waits for a timeline of its own that this purge has only just removed (one a reset had left): asked once more, so that it goes now and not at the next hour
  if (d.throwaway) await purgeHeld(RECORDS, inUse)
}
/** Every database whose object is not being deleted: what the purge must never take data from. */
export const notDeleting = async (): Promise<Db[]> => (await dbObjects()).filter((o) => !o.metadata.deletionTimestamp).map(recordOf).filter((d): d is Db => d !== null)

// ---- a database's own name
/**
 * Every database has its own name, the ExternalName Service its clients dial: made when a database is made, and made here for one whose Database object was made from its record (a restore of the
 * records into a new cluster, `POST /records/copy`), which has none. The acting layer, every 30 seconds; a name that is there is left as it is, and a database that is being deleted is not given one.
 */
export async function reconcileNames(): Promise<void> {
  if (!isLeader) return
  const have = new Set((ok(await kube('GET', `/api/v1/namespaces/${DB_NS}/services`), 'list the names').json.items as any[]).map((x) => String(x.metadata.name)))
  for (const d of await notDeleting()) if (!have.has(d.name)) await applyNames(d.name, d.mode === 'replica').catch((e) => console.log(`name of ${d.name}: ${e}`))
}

// ---- an awake compute on an image the platform no longer names, restarted onto the current one inside the restart hours
export async function restartStaleComputes() {
  if (!isLeader || !windowAt(RESTART_HOURS, new Date())) return
  // a primary is rolled over warm instead (rollover.ts) while the platform has rollovers on: only a replica, a database its owner opted out or one held for unlogged tables, and every database when they are off, is restarted here
  const deps = ok(await kube('GET', `/apis/apps/v1/namespaces/${CNS}/deployments?labelSelector=peat-compute-deploy`), 'list computes').json.items as any[]
  for (const dep of deps) {
    if ((dep.spec?.replicas ?? 0) < 1) continue
    const d = await getDb(String(dep.metadata.labels?.compute ?? ''))
    if (!d || d.closed) continue
    // what the rollover is not to replace (an owner's opt-out, unlogged tables with rows) is restarted here, as before rollovers
    if (ROLLOVER.enabled && d.mode === 'primary' && rolloverHandles((await dbObject(d.name)) ?? {})) continue
    if (dep.spec.template.spec.containers[0].image === computeImageFor(d.pg, COMPUTE_IMAGES)) continue
    console.log(`restart hours: ${d.name} restarted onto the current compute image`)
    bump('compute_image_restarts_total')
    await stopThroughDoor(d.name)
    await startCompute(d)
    return // one a minute
  }
}
