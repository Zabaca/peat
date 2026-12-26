// Part of the control layer's program (src/control.ts says what the program is): a database reset to its parent, or restored from its own history, in place.
//
// Both replace the timeline a database names and keep everything a client knows of it (its name, address, port and login). How it goes, and what holds when it stops half way:
//   1. preparing: the replacement timeline is made (a branch of the parent's head, or of the database's own history at the point asked for). The database serves on: nothing of it is touched, and a
//      failure here is tried again with the door open.
//   2. switching: a warm rollover of its compute is waited for, then the door is shut (the phase Resetting or Restoring: no start, no rollover), its compute is stopped and its record is written
//      with the new timeline. A failure before the record is written opens the door again on the old timeline.
//   3. after the record names the new timeline the operation only ever goes forward: the timeline it left is kept by the platform's hold (or stays as the new one's history), its compute is
//      started again if it was awake and looked at (it must be told to serve the new timeline), and the request is answered.
//      A restore that was asked to keep what it replaces (`preserveAs`) makes the timeline it left a database of its own at this step, in place of the hold: asleep, under the name asked for, from the
//      same storage (the way a move keeps its old copy). The name is checked free before anything changes; one taken since (a person's Database made meanwhile) is said in the status and the timeline
//      is held as a reset's is, so a taken name never leaves the database shut. A later restore of the database whose source is that copy is the way back (the copy is not deleted by this).
// A mark (`repoint-<name>`, a ConfigMap of the platform namespace) holds the replacement's id and how far the operation got, so a restarted control layer goes on with the same timeline, never a second.
// The mark is its request's own. Anything else that meets it (a newer request, a status written again from the record, a request with none under way) never goes on with it as its own: it ends it
// by what the database's record names. On the old timeline nothing of the database has changed, however far the mark says it got, and it is given up (its unused timeline removed); on the new
// one only its end is left, and that is carried out. A mark left over is therefore never the timeline a later request switches the database to.
// Two control layers may hold one mark for a moment (a lead lost in the middle): the mark is written and removed only on the version it was read at, a give-up claims it before it removes
// anything, and the switch writes it once more just before the record, so only one of them goes on. A record write already on its way when the other reads the mark is fenced by the versions of
// the two records: the switch reads them before it writes the mark and writes the record only on them, and a give-up writes both forward after it holds the mark and before it reads them
// or removes anything (`fenceDb`). The old one's write is then refused (`Fenced`), or was made before the give-up looked, and the give-up sees it.
import { claimPort, type Db, DB_API, dbObjectPath, Fenced, hold, purgeHeld, readFence, readRecords, writeRecord } from '../records'
import { COPYING, deleteAfter, FINALIZER, isThrowaway, PRESERVED, repointPending } from '../databases'
import { GROUP } from '../names'
import { rolloverActive } from '../rollover'
import { NS } from './config'
import { ROUTE_PORTS } from '../route-ports'
import { hex32, kube, ok, storcon } from './cluster'
import { createBranchTimeline, DELETE_HOLD, notDeleting, Refused, StillCreating, StorageBusy, usedPorts } from './calls'
import { depPath, storedTimeline } from './compute'
import { dbObjects, fenceDb, forgetDbs, getDb, listDbs, patchDbStatus, recordOf, RECORDS, saveDb } from './db-records'
import { applyNames, startCompute, stopCompute } from './database'
import { leading, NotLeading } from './leader'

/** The operations this pod runs, as the moves and the stops are kept: one at a time for a database, and the database loop leaves it alone meanwhile. */
export const repointsRunning = new Map<string, Promise<void>>()

export type RepointRequest =
  | { kind: 'reset'; request: string; source: string }
  | { kind: 'restore'; request: string; source: string; at: string; preserveAs?: string }

type Mark = {
  kind: 'reset' | 'restore'
  request: string
  source: string
  at: string
  /** A restore's `preserveAs`: the name the timeline it leaves is kept under, as a database. Read from the request once, here, so the spec changing meanwhile changes nothing. */
  preserveAs?: string
  oldTimeline: string
  newTimeline: string
  oldRecord: string
  awake: string
  phase: 'preparing' | 'switching' | 'switched' | 'retained'
  startedAt: string
  /** Written with `switching`, once the replacement exists: the position it branches at (a restore), the timeline it branches from, and the Postgres version it was made with (its source's). */
  lsn?: string
  ancestor?: string
  pg?: string
  /** Written (on the mark as it was read) just before the record is switched: a control layer that has since given the operation up, or one that is about to, and this one cannot both go on. */
  switchAt?: string
  /** The reason, once the operation is given up: written (on the mark as it was read) before anything of it is removed, so a give-up that stopped half way is finished and never gone on with. `quiet`: its request is not written to the answers. */
  givenUp?: string
  quiet?: string
}

/** How long the door stays shut before the compute is stopped: longer than any control layer pod's cache of the records (1 s), so no start still holds a record that reads open and names the old timeline. */
const SHUT_SETTLE_MS = 1500
/** How long one pass waits for a rollover of the database's compute to end before it says so and leaves the wait to the next pass. */
const ROLLOVER_WAIT_MS = 60_000
/**
 * What a test replaces: the waits, and the stop and the start of the compute. The stop is a close's and a move's: the database is shut by its phase first, then its compute is stopped and waited for
 * until it is gone. It is not the stop through a door (stopThroughDoor): that one joins a stop another pod began and stops nothing itself, so after a control layer that ended in the middle of its
 * stop the record would be switched under a compute still running on the old timeline, and the start below would take that compute for the new one.
 * A compute that has not gone when the stop's wait is over is an error, said: the record is not switched under a pod that may still write to the timeline the database is leaving.
 */
export const repointIo = {
  sleep: (ms: number) => new Promise<void>((res) => setTimeout(res, ms)),
  now: () => Date.now(),
  stop: async (name: string): Promise<void> => {
    // not marked asleep here: that write is not awaited and can land after the record versions are read (the switch would fence itself); the switch's own save writes `awake: false`
    if (!(await stopCompute(name, true, false))) throw new Error(`${name}'s compute had not gone when the wait for it was over: its timeline is not switched while a pod of it may still write`)
  },
  start: (d: Db) => startCompute(d, { evenClosed: true }),
}
/** The switch waits (for a rollover to end): nothing failed, and the next pass goes on. */
class Waiting extends Error {}

const path = (name: string) => `/api/v1/namespaces/${NS}/configmaps/repoint-${name}`
const shutPhase = (kind: Mark['kind']) => kind === 'reset' ? 'Resetting' : 'Restoring'
const doing = (mark: Mark) => mark.kind === 'reset' ? `resetting from ${mark.source}` : mark.at ? `restoring to ${mark.at}` : `restoring from ${mark.source} as it stands`
/** What the status says of the operation, whole: a field the last operation wrote and this one has not (its point, its position, the copy it kept) is cleared, not kept (the status is merged). */
const about = (mark: Mark) => ({ kind: mark.kind, request: mark.request, source: mark.source, at: mark.at || null, fromTimeline: mark.oldTimeline, toTimeline: mark.newTimeline, lsn: mark.lsn || null, preservedAs: null as string | null })
const doorOf = (object: any) => object.spec?.closed === true ? 'Closed' : 'Ready'
/**
 * `awake` as the compute's Deployment has it now (one replica). The switch's stop does not write the database asleep (see `repointIo.stop`), so a switch that ends after its stop, failed or given up,
 * writes it itself, in the status write that says so: else the status keeps `awake: true` with no compute running. Nothing when the Deployment cannot be read (the status is left as it was).
 */
const awakeOf = async (name: string): Promise<{ awake?: boolean }> => {
  const dep = await kube('GET', depPath(name)).catch(() => null)
  return dep && (dep.status === 200 || dep.status === 404) ? { awake: dep.status === 200 && dep.json.spec?.replicas === 1 } : {}
}

/** The mark's version as this control layer last read or wrote it: its next write is refused when another wrote the mark since (a leader change in the middle of an operation). */
const versions = new WeakMap<Mark, string>()
const versionOf = (mark: Mark, written: any): void => { const rv = written?.metadata?.resourceVersion; if (rv) versions.set(mark, String(rv)) }
async function readMark(name: string): Promise<Mark | null> {
  const r = ok(await kube('GET', path(name)), `read the mark of ${name}`, [404])
  if (r.status === 404) return null
  const mark = { ...(r.json.data ?? {}) } as Mark
  versionOf(mark, r.json)
  return mark
}
/** The mark of a new operation. Another pod's (made in the same moment) decides: no two replacement timelines are made for one request. */
async function beginMark(name: string, old: Db, request: RepointRequest, awake: boolean): Promise<Mark> {
  const wanted: Mark = {
    kind: request.kind, request: request.request, source: request.source, at: request.kind === 'restore' ? request.at : '',
    ...(request.kind === 'restore' && request.preserveAs ? { preserveAs: request.preserveAs } : {}),
    oldTimeline: old.timeline, newTimeline: hex32(), oldRecord: JSON.stringify(old), awake: String(awake), phase: 'preparing', startedAt: new Date().toISOString(),
  }
  const made = await kube('POST', `/api/v1/namespaces/${NS}/configmaps`, { apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: `repoint-${name}`, namespace: NS }, data: { ...wanted } })
  if (made.status === 409) {
    const found = await readMark(name)
    if (found && found.kind === wanted.kind && found.request === wanted.request) return found
    throw new Error(`another ${found?.kind ?? 'operation'} (${found?.request ?? 'unknown'}) was begun in the same moment: read again on the next pass`)
  }
  ok(made, `mark the ${request.kind}`)
  versionOf(wanted, made.json)
  return wanted
}
async function advance(name: string, mark: Mark, more: Partial<Mark>): Promise<void> {
  const rv = versions.get(mark)
  const written = ok(await kube('PATCH', path(name), { ...(rv ? { metadata: { resourceVersion: rv } } : {}), data: more }, 'application/merge-patch+json'), `advance the ${mark.kind} of ${name} (refused when its mark was written by another control layer since it was read)`)
  versionOf(mark, written.json)
  Object.assign(mark, more)
}
/** Removes the mark, as this control layer read it: one another wrote since is left for the next pass to read. */
async function forgetMark(name: string, mark?: Mark): Promise<void> {
  const rv = mark && versions.get(mark)
  ok(await kube('DELETE', path(name), rv ? { preconditions: { resourceVersion: rv } } : undefined), `finish the timeline switch for ${name}`, [404])
}
/**
 * The platform's stored record is written before the status (`saveDb`), and the status is the one read. A switch whose status write failed leaves the stored record on the replacement and the
 * database, by its status, on the timeline it had: a status written again from the record would then put it on the replacement, with nothing said. So the stored record is written again from
 * the status, read now. Answers the database as its status has it (null when the object is gone).
 */
async function mendRecord(ns: string, name: string, mark: Mark): Promise<Db | null> {
  const fresh = ok(await kube('GET', dbObjectPath(ns, name)), `read ${name}`, [404])
  const now = fresh.status === 200 ? recordOf(fresh.json) : null
  if (!now || now.timeline === mark.newTimeline) return now
  if ((await readRecords(RECORDS)).get(name)?.db.timeline === mark.newTimeline) {
    await writeRecord(RECORDS, now)
    console.log(`repoint ${ns}/${name}: its stored record named the replacement ${mark.newTimeline} and its status the timeline it has, ${now.timeline} (a switch whose second write failed): the stored record is written again from the status`)
  }
  return now
}
/** The operation ended and said so (its status and its answer are written): only its mark is left. */
const ended = (mark: Mark, object: any): boolean =>
  ['done', 'refused'].includes(String(object.status?.repoint?.state)) && object.status?.repoint?.request === mark.request && object.status?.answered?.[mark.kind] === mark.request

/** Whether the timeline a restore leaves is the new one's own history, on a root: nothing to hold (see where it is read). */
const isHistory = (mark: Mark, old: Db): boolean => mark.kind === 'restore' && old.root && (mark.ancestor ?? mark.oldTimeline) === mark.oldTimeline
/** The name a restore was to keep what it replaces under is held by a Database that is not that copy (made since the request was read). */
class NameTaken extends Error {}
/**
 * The timeline a restore left, kept as a database of its own under `copy` (`preserveAs`): asleep, with the root's login, its own address and port, on the replaced timeline as it stands. Made as a
 * move's old copy is, and as safe to repeat: the object first, marked as being copied so the loop leaves it alone, then its record, then the mark taken off. Without a delete time of its own: the
 * platform never deletes it, a person does (its data is then held for the platform's hold, as any database's).
 */
async function keepAsBranch(ns: string, name: string, old: Db, copy: string): Promise<void> {
  forgetDbs()
  const named = (await dbObjects()).filter((o) => o.metadata?.name === copy)
  if (named.some((o) => !(o.metadata.namespace === ns && o.metadata.annotations?.[PRESERVED] === name))) throw new NameTaken(`${copy} is held by another database`)
  const record = (await readRecords(RECORDS)).get(copy)?.db
  if (record && record.timeline !== old.timeline) throw new NameTaken(`${copy} is the name of another database's record`)
  const made = await kube('POST', `${DB_API}/namespaces/${ns}/databases`, { apiVersion: `${GROUP}/v1alpha1`, kind: 'Database', metadata: { name: copy, namespace: ns, finalizers: [FINALIZER], annotations: { [COPYING]: 'true', [PRESERVED]: name } }, spec: { pgVersion: old.pg, parent: name } })
  if (made.status !== 409) ok(made, `keep what ${name} replaced as ${copy}`)
  const kept: Db = { name: copy, namespace: ns, tenant: old.tenant, timeline: old.timeline, parent: old.root ? old.name : old.parent, from: name, root: false, mode: 'primary', port: await claimPort(RECORDS, copy, old.timeline, ROUTE_PORTS.first, await usedPorts()), created: old.created, pg: old.pg, closed: false }
  await saveDb(kept, { phase: 'Ready', awake: false, message: `what ${name} held before it was restored, asleep: it has no compute until a client connects; restore ${name} from it to go back, or delete it when it is not wanted` })
  ok(await kube('PATCH', dbObjectPath(ns, copy), { metadata: { annotations: { [COPYING]: null } } }, 'application/merge-patch+json'), `release ${copy}`)
  await applyNames(copy)
}

/** The replacement timeline of an operation that never switched is removed: no record ever named it. Left alone when any record does (a leak is mended later; a database's timeline is not). */
async function dropReplacement(mark: Mark): Promise<void> {
  const old = JSON.parse(mark.oldRecord) as Db
  if ((await listDbs()).some((d) => d.timeline === mark.newTimeline) || [...(await readRecords(RECORDS)).values()].some((r) => r.db.timeline === mark.newTimeline)) return
  ok(await storcon('DELETE', `/v1/tenant/${old.tenant}/timeline/${mark.newTimeline}`), `remove the unused replacement timeline ${mark.newTimeline}`, [404])
}
/**
 * An operation given up before its switch: its replacement removed, its request answered as refused with the reason, the door as the spec has it, its mark gone. Only its own answer is written, here
 * and at the end (the status is merged): an operation may run for minutes, and writing back the other answers as they were read at its start would take back one given meanwhile (a rollover's).
 */
async function giveUp(ns: string, name: string, object: any, mark: Mark, why: string, answer = true): Promise<void> {
  leading(`repoint ${ns}/${name}: give up`)
  // the mark is claimed first, on the version it was read at, and says so from here on: a control layer that lost the lead in the middle of this operation cannot switch the record after it
  // (its own write of the mark, just before the record, is refused), and a give-up that stops half way is finished by the next pass, never gone on with as an operation
  if (!mark.givenUp) await advance(name, mark, { givenUp: why, quiet: String(!answer) })
  // a control layer that is writing the record on versions it read before this claim is refused from here on; one that wrote first is seen by the read below
  // (the status says nothing of a give-up yet: the read below may find the switch was made, and then it was not given up. The fence needs only a write that changes the status' version)
  await fenceDb(ns, name, `${mark.kind} is being settled by this control layer`)
  // the database as it is now, not as it was read when this was decided: one that names the replacement was switched, and is not given up
  const now = await mendRecord(ns, name, mark)
  if (now?.timeline === mark.newTimeline) {
    // switched after all, by a control layer that wrote the mark before this one read it and the record after: the claim is taken back, and the next pass carries out its end
    await advance(name, mark, { givenUp: '', quiet: '' })
    throw new Error(`${name} names the replacement timeline ${mark.newTimeline}: its ${mark.kind} is not given up, and its end is carried out on the next pass`)
  }
  await dropReplacement(mark)
  await patchDbStatus(ns, name, {
    phase: doorOf(object), message: `${mark.kind} given up: ${why}`, ...await awakeOf(name),
    ...(answer ? { answered: { [mark.kind]: mark.request } } : {}),
    repoint: { ...about(mark), state: 'refused', message: `given up: ${why}` },
  })
  await forgetMark(name, mark)
  console.log(`repoint ${ns}/${name}: ${mark.kind} ${mark.request} given up: ${why}`)
}
/**
 * Where a restored timeline begins, kept as a recovery under its own name keeps it (a ConfigMap with the label `peat-recovered`, read by `recoveryMarks`): a later restore, in place or into a new
 * database, to a point before this one is then found on the timeline this restore left (`ancestorFor`, `olderTimelineFor`). Without it the history before a restore in place could not be reached again.
 */
async function rememberRestore(name: string, old: Db, mark: Mark): Promise<void> {
  ok(await kube('POST', `/api/v1/namespaces/${NS}/configmaps`, {
    apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: `restored-${mark.newTimeline}`, namespace: NS, labels: { 'peat-recovered': 'true' } },
    data: { database: name, tenant: old.tenant, from: mark.ancestor ?? mark.oldTimeline, to: mark.newTimeline, lsn: mark.lsn!, at: new Date().toISOString(), state: 'done' },
  }), `remember where ${name}'s restored timeline begins`, [409])
}
/** Waits until no warm rollover of the database's compute is under way: a rollover holds its own view of the database (the timeline its standby is on) to its end. */
async function rolloverEnded(ns: string, name: string, mark: Mark): Promise<void> {
  for (const until = repointIo.now() + ROLLOVER_WAIT_MS; ;) {
    const o = ok(await kube('GET', dbObjectPath(ns, name)), `read ${name}`).json
    if (!rolloverActive(o.status?.rollover)) return
    if (repointIo.now() >= until) throw new Waiting(`${doing(mark)}: waiting for the rollover of its compute to end`)
    await repointIo.sleep(2000)
  }
}

/** The timeline the database's compute is told to serve (its stored spec) when one is up (its Deployment at one replica), `''` when it is up with no spec to read, null when none is up. */
async function computeServes(name: string): Promise<string | null> {
  const dep = await kube('GET', depPath(name))
  if (dep.status !== 200 || dep.json.spec?.replicas !== 1) return null
  return (await storedTimeline(name)) ?? ''
}
/**
 * The compute after the switch: started if the database served before, and then looked at, started here or not. A wake that read the database before its door was shut can write its compute's spec
 * and bring its compute up after the stop: that compute is told to serve the timeline the database left, its start is taken for this one's, and what it writes is lost at its next start. So whatever
 * is up must be told the new timeline: one that is not is stopped and (if the database served) started once more; found a second time it is stopped and the operation fails, said, with the door
 * shut, and is tried again on the next pass.
 */
async function startOnNew(next: Db, serve: boolean, mark: Mark): Promise<void> {
  if (serve) await repointIo.start(next)
  for (let found = 1; ; found++) {
    const serves = await computeServes(next.name)
    if (serves === null || serves === next.timeline) return
    console.log(`repoint ${next.namespace}/${next.name}: its compute is told to serve timeline ${serves || '(none)'} and not ${next.timeline}, the one the ${mark.kind} switched it to (a wake from before the door was shut): stopped`)
    await repointIo.stop(next.name)
    if (found === 2) throw new Error(`${next.name}'s compute was twice found on timeline ${serves || '(none)'}, which the ${mark.kind} left: it is stopped and ${next.name} stays shut until a start takes its new timeline ${next.timeline}`)
    if (serve) await repointIo.start(next)
  }
}

/**
 * Resets or restores an existing Database without changing its Kubernetes name, route, port or login, or (with no request) settles one left under way.
 * An operation under way is settled before a newer request is looked at, so no request ever waits behind a mark for good, and none ever goes on with a mark it did not write (the head of this
 * file says how a mark met by anything but its own request is ended: by what the record names).
 */
export async function runRepoint(ns: string, name: string, request: RepointRequest | null): Promise<void> {
  const object = ok(await kube('GET', dbObjectPath(ns, name)), `read ${name}`).json
  const current = recordOf(object)
  if (!current) throw new Error(`no record for ${name}`)
  let mark = await readMark(name)
  // a give-up that stopped half way (its replacement may be gone) is finished, whatever is asked now
  if (mark?.givenUp) return giveUp(ns, name, object, mark, mark.givenUp, mark.quiet !== 'true')
  if (mark && (!request || mark.kind !== request.kind || mark.request !== request.request)) {
    if (ended(mark, object)) { await forgetMark(name, mark); mark = null }
    // the record names the mark's new timeline: the switch was made, and its end (the hold of the timeline left, the compute, the answer) is carried out before anything newer
    else if (current.timeline === mark.newTimeline) { await carry(ns, name, object, current, mark); return }
    // it does not: nothing of the database changed, whatever the mark says of how far it got (a switch that waited, or stopped before its record was written, days ago or now). To go on with it
    // would switch the database to a replacement made when the mark was, and drop every write since
    else { await giveUp(ns, name, object, mark, current.timeline === mark.oldTimeline ? 'a later request took its place before the database was switched' : `${name}'s timeline changed while it was under way`); return }
  }
  if (!request) {
    // the status says an operation is under way and no mark holds one (the mark was removed by hand, or a give-up ended between its two writes): the status is closed, the door as the spec has it
    const left = repointPending(object.status?.repoint)
    if (!mark && left) await patchDbStatus(ns, name, { phase: doorOf(object), message: `${left.kind} given up: its mark was gone`, answered: { [left.kind!]: left.request }, repoint: { state: 'refused', message: 'given up: its mark was gone' } })
    return
  }
  mark ??= await beginMark(name, current, request, object.status?.awake === true)
  await carry(ns, name, object, current, mark)
}

/** One operation, from wherever its mark says it got. */
async function carry(ns: string, name: string, object: any, current: Db, mark: Mark): Promise<void> {
  const key = `${ns}/${name}`
  const old = JSON.parse(mark.oldRecord) as Db
  // a write of the status that fails stops the operation there (patchDbStatus does not say): the switch must not go on past a door that was not shut
  const say = async (state: string, message: string, more: Record<string, unknown> = {}) => {
    ok(await kube('PATCH', `${dbObjectPath(ns, name)}/status`, { status: { message: `${doing(mark)}: ${message}`, repoint: { ...about(mark), state, message }, ...more } }, 'application/merge-patch+json'), `write the status of ${name}`)
    forgetDbs()
  }
  let published = false
  try {
    leading(`repoint ${key}`)
    // the record names neither timeline: something else moved the database meanwhile (a recovery under its own name). What was asked no longer describes it
    if (current.timeline !== mark.oldTimeline && current.timeline !== mark.newTimeline) return void (await giveUp(ns, name, object, mark, `${name}'s timeline changed while it was under way: ask again`))
    // the record was written and the mark was not (the layer ended between the two): the switch is done
    if (current.timeline === mark.newTimeline && mark.phase !== 'retained') mark.phase = 'switched'

    if (mark.phase === 'preparing') {
      // the door stays open: the database serves on its old timeline until the replacement exists
      await say('preparing', 'preparing the replacement timeline')
      const source = await getDb(mark.source)
      if (!source) throw new Refused(`the source database ${mark.source} no longer exists`)
      if (source.tenant !== old.tenant) throw new Refused(`${mark.source} no longer shares its storage with ${name}: make a new branch of it instead (peat branch ${mark.source} <name>)`)
      // a branch is of its parent's version: a reset from a parent that moved to another Postgres version takes that version with the parent's data. One whose own spec names a version is not changed behind it
      const asked = Number(object.spec?.pgVersion)
      if (source.pg !== old.pg && asked && asked !== source.pg) throw new Refused(`${name}'s spec names Postgres ${asked} and ${mark.kind === 'reset' ? 'its parent' : 'the copy'} ${mark.source} is on ${source.pg}: ${mark.kind === 'reset' ? "a reset takes the parent's version" : "a restore takes its source's version"}, so set its pgVersion to ${source.pg} (or remove it) and ask again`)
      leading(`repoint ${key}: the replacement`)
      // the storage controller's own refusal is asked again with a growing wait, a few times: then the operation ends refused, with the reason (and its replacement removed), for a person to ask again
      const point = await createBranchTimeline(source, mark.newTimeline, mark.at || undefined).catch((e) => { throw e instanceof StorageBusy && e.exhausted ? new Refused(`${e.message}; ask again once its shards are settled`) : e })
      await advance(name, mark, { ...(point.lsn ? { lsn: point.lsn } : {}), ancestor: point.ancestor, pg: String(source.pg), phase: 'switching' })
    }

    if (mark.phase === 'switching') {
      // a rollover of its compute ends first, with the door still open
      await rolloverEnded(ns, name, mark)
      // the door: from here no start is given the database and no rollover begins on it (fromStatus reads these phases as closed)
      await say('switching', 'the replacement is ready: its compute is stopped and its timeline switched', { phase: shutPhase(mark.kind) })
      await repointIo.sleep(SHUT_SETTLE_MS)
      // a rollover that began from a read older than the door
      await rolloverEnded(ns, name, mark)
      leading(`repoint ${key}: the switch`)
      // a database that has woken since the request (the door was open) is started again too. Never the other way: a compute that is not there now may be one an earlier pass of this switch stopped
      const dep = await kube('GET', depPath(name))
      if (mark.awake !== 'true' && dep.status === 200 && dep.json.spec?.replicas === 1) await advance(name, mark, { awake: 'true' })
      await repointIo.stop(name)
      const pg = Number(mark.pg) || old.pg
      // another version's compute is made anew at its next start (its image, its version label), as a move's is
      if (pg !== old.pg) ok(await kube('DELETE', depPath(name)), `remove compute-${name}, of Postgres ${old.pg}`, [404])
      const next: Db = { ...old, timeline: mark.newTimeline, pg, closed: false }
      leading(`repoint ${key}: the switch`)
      // the mark is written, on the version read, just before the record: a control layer that took the lead meanwhile and gave this operation up (its replacement removed) wrote the mark
      // first, so this write is refused and the record is never switched to a timeline that is gone
      // the versions of the two records are read before it, and the record is written only on them: a give-up that claims the mark after this write moves both forward before it reads or removes anything
      const fence = await readFence(RECORDS, ns, name)
      await advance(name, mark, { switchAt: new Date().toISOString() })
      await saveDb(next, { phase: shutPhase(mark.kind), awake: false, repoint: { ...about(mark), state: 'switching', message: 'the database now names the replacement timeline' } }, fence)
      await advance(name, mark, { phase: 'switched' })
    }

    forgetDbs()
    const next = await getDb(name)
    if (!next || next.timeline !== mark.newTimeline) throw new Error(`${name} did not retain replacement timeline ${mark.newTimeline}`)
    // a restored root's earlier timeline is the new one's own history (the replacement branches from it): it cannot go before the database does, and goes with it. Held, it would wait for the new
    // timeline and the deleted root's data would wait for it, each for the other, for good
    const history = isHistory(mark, old)
    // a throwaway database's old timeline goes now, with no hold: by the same two records as its delete
    const goes = object.spec?.throwaway === true && isThrowaway(object, (await readRecords(RECORDS)).get(name)?.db, { tenant: old.tenant })
    if (mark.phase === 'switched') {
      if (mark.kind === 'restore' && mark.lsn) await rememberRestore(name, old, mark)
      // the timeline it left is kept as the database it was asked to be kept as; with no such request, or a name taken since, it is held (unless it is the new one's own history)
      const copy = mark.preserveAs ? await keepAsBranch(ns, name, old, mark.preserveAs).then(() => true, (e) => {
        if (!(e instanceof NameTaken)) throw e
        console.log(`repoint ${key}: the copy of what the restore replaced is not made: ${e.message}`)
        return false
      }) : false
      if (!copy && !history) await hold(RECORDS, { ...old, root: false }, goes ? new Date(0) : deleteAfter(DELETE_HOLD))
      await advance(name, mark, { phase: 'retained' })
    }
    await startOnNew(next, mark.awake === 'true' && object.spec?.closed !== true, mark)
    // not waited for by the switch: one that fails is left to the hourly purge
    if (goes) await purgeHeld(RECORDS, await notDeleting()).catch((e) => console.log(`repoint ${key}: the timeline it left is removed later: ${e}`))

    const deployment = await kube('GET', depPath(name)).catch(() => null)
    const awakeNow = deployment?.status === 200 && deployment.json.spec?.replicas === 1
    // what became of the timeline it left, read from what exists (a pass that ends the operation after a restart did not make the copy itself)
    forgetDbs()
    const copied = mark.preserveAs ? await getDb(mark.preserveAs) : null
    const preserved = copied && copied.timeline === old.timeline ? copied.name : null
    const kept = preserved ? `what it replaced is kept as the database ${preserved}, asleep: restore ${name} from it to go back`
      : `${mark.preserveAs ? `${mark.preserveAs} was taken before the switch ended, so no copy was made; ` : ''}${history ? 'the timeline it left stays as its history' : goes ? 'the timeline it left is removed (a throwaway database)' : "the timeline it left is kept for the platform's delete hold"}`
    await saveDb(next, {
      phase: doorOf(object), awake: awakeNow,
      message: mark.kind === 'reset' ? `reset from ${mark.source}'s head; ${kept}` : `restored to ${mark.at || `${mark.source} as it stands`}; ${kept}`,
      answered: { [mark.kind]: mark.request },
      repoint: { ...about(mark), preservedAs: preserved, state: 'done', message: 'the existing database is now on the replacement timeline' },
    })
    published = true
    console.log(`repoint ${key}: ${mark.kind} ${mark.request} done: timeline ${mark.oldTimeline} -> ${mark.newTimeline}${next.pg !== old.pg ? `, Postgres ${old.pg} -> ${next.pg}` : ''}`)
    await forgetMark(name, mark)
  } catch (e) {
    // a pod that lost the lease touches nothing more: the acting one goes on from the mark
    if (e instanceof NotLeading) { console.log(`repoint ${key}: ${e.message}`); return }
    // the record was written by another control layer since this one read it (one that took the operation and gave it up, or any other write of it): nothing of this operation is written from here; a stored
    // record that was written before the refusal is written again from the status, and the next pass reads the mark again
    if (e instanceof Fenced) {
      console.log(`repoint ${key}: ${e.message}: this switch is not made; the mark is read again on the next pass`)
      await mendRecord(ns, name, mark).catch((mend) => console.log(`repoint ${key}: its stored record is looked at again on the next pass: ${mend}`))
      return
    }
    if (published) {
      await forgetMark(name, mark).catch((remove) => console.log(`repoint ${key}: the completed operation's mark is removed on the next request: ${remove}`))
      return
    }
    // a switch that failed between its two writes (the stored record, then the status) is put back to one: the stored record is written again from the status (the next try writes both)
    if (mark.phase === 'switching') await mendRecord(ns, name, mark).catch((mend) => console.log(`repoint ${key}: its stored record is looked at again on the next pass: ${mend}`))
    // a door this operation shut is opened again while the record still names the old timeline: the database serves on it while the operation waits or is tried again
    const door = mark.phase === 'switching' ? { phase: doorOf(object) } : {}
    // past the preparing step the compute may have been stopped by an earlier pass or this one: the status says what the Deployment says, in the same write
    const awake = mark.phase === 'preparing' ? {} : await awakeOf(name)
    // a refusal ends the operation, and its replacement timeline with it: one may exist from an earlier try whose answer was lost. Not removed, the refusal is not written and the mark stays, so
    // the next pass refuses again and removes it then: the mark is the only thing that names the timeline
    if (e instanceof Refused && mark.phase === 'preparing' && await dropReplacement(mark).then(() => true, (drop) => { console.log(`repoint ${key}: the unused replacement timeline of a refused ${mark.kind} is not removed yet: ${drop}`); return false })) {
      await patchDbStatus(ns, name, { ...door, message: `${mark.kind} refused: ${e.message}`, answered: { [mark.kind]: mark.request }, repoint: { ...about(mark), state: 'refused', message: e.message } }).catch((patch) => console.log(`repoint ${key}: record refusal: ${patch}`))
      await forgetMark(name, mark).catch((remove) => console.log(`repoint ${key}: remove refused mark: ${remove}`))
      return
    }
    // the storage is still making the replacement (an earlier try's creation that outlived its answer): nothing failed, and the next pass asks again for the same timeline
    if (e instanceof StillCreating) e = new Waiting(`${doing(mark)}: the storage is still making the replacement timeline`)
    if (e instanceof Waiting) {
      await patchDbStatus(ns, name, { ...door, ...awake, message: e.message, repoint: { ...about(mark), state: mark.phase === 'preparing' ? 'preparing' : 'switching', message: e.message } }).catch((patch) => console.log(`repoint ${key}: record the wait: ${patch}`))
      return
    }
    await patchDbStatus(ns, name, {
      ...door, ...awake,
      message: `${mark.kind} is recoverable and will be retried: ${String(e).slice(0, 300)}`,
      repoint: { ...about(mark), state: 'recoverable-failure', message: String(e).slice(0, 500) },
    }).catch((patch) => console.log(`repoint ${key}: record failure: ${patch}`))
    throw e
  }
}

/**
 * A status written again from the platform's record ends the operation its mark holds, by what the record names. The rebuilt status counts the request answered, so the request would never go on
 * with its mark, and the mark would wait for whatever came next. On the new timeline the switch was made: its end is carried out. On the old one it is given up, with nothing written to the
 * answers (the rebuild wrote them).
 */
export async function settleRebuilt(ns: string, name: string): Promise<void> {
  const mark = await readMark(name)
  if (!mark) return
  const object = ok(await kube('GET', dbObjectPath(ns, name)), `read ${name}`).json
  const current = recordOf(object)
  if (!current) return
  if (mark.givenUp) return giveUp(ns, name, object, mark, mark.givenUp, false)
  if (current.timeline === mark.newTimeline) return carry(ns, name, object, current, mark)
  await giveUp(ns, name, object, mark, "its status was written again from the platform's record before the database was switched: ask again", false)
}

/**
 * A database being deleted takes its unfinished reset or restore with it: a replacement that never served is removed, a timeline the switch had already left is held as the step would have held it,
 * and the mark goes, so that nothing of the operation outlives the database and a later database of the name finds no mark. `atOnce`: the database goes with no hold (a throwaway one), so that timeline does too.
 */
export async function dropRepoint(name: string, d: Db | null, atOnce = false): Promise<void> {
  const mark = await readMark(name)
  if (!mark) return
  const old = JSON.parse(mark.oldRecord) as Db
  // by what the record names, not by how far the mark got: the record is written before the mark is
  if (d?.timeline !== mark.newTimeline) {
    // a stored record a failed switch left on the replacement would keep the replacement from being removed (see mendRecord)
    if (d) await mendRecord(d.namespace, name, mark)
    await dropReplacement(mark)
  }
  else if (mark.phase !== 'retained' && !isHistory(mark, old)) await hold(RECORDS, { ...old, root: false }, atOnce ? new Date(0) : deleteAfter(DELETE_HOLD))
  await forgetMark(name, mark)
}
