// What the control layer does about one Database object, decided from the object and the others: pure, so a test can judge it; control.ts
// does what it says. A Database is the database's one record: the command and the API write the object, and the control layer makes the
// storage behind it, keeps its record in the object's status, and takes it apart when the object is deleted.
import { durationMs } from './api/schema'
import { GROUP } from './names'
import { moveAction, type MoveStatus } from './move'
import { PG_VERSIONS } from './storage-spec'

/** The finalizer that keeps a deleted Database until its compute is gone and its data's hold is recorded. */
export const FINALIZER = `${GROUP}/storage`
/** On a Database the copy of older records writes: the control layer leaves it alone until the copy has written its record. */
export const COPYING = `${GROUP}/copying`
/**
 * On a copy a way back keeps (the version it left): when it is deleted. The copy carries its own time, so a second way back, which names
 * another copy in the database's status, never leaves the first one kept for good.
 */
export const DELETE_AFTER = `${GROUP}/delete-after`
/**
 * On a Database a restore in place kept (`requests.restore.preserveAs`): the name of the database whose restore made it. It is the state that restore replaced, as a database of its own, asleep, and is
 * never deleted by the platform: a person deletes it (its data is then held as any deleted database's). It is not a descendant that stops the database's next reset or restore, and it is the one source
 * another database's restore in place takes (the way back).
 */
export const PRESERVED = `${GROUP}/preserved-by`
/** On a drill's Database: the control layer gives it a name beginning `drill`, and deletes its data at once (no hold). */
export const DRILL = `${GROUP}/drill`
/** On a drill's Database: the buffer its compute starts with (`1024MB`, 128MB too), for the drill that measures what a larger buffer buys. A database that is not a drill's is never given one (`sharedBuffersOf`). */
export const DRILL_SHARED_BUFFERS = `${GROUP}/drill-shared-buffers`
/** The buffer every compute starts with (Postgres's `shared_buffers`, read only at start). */
export const DEFAULT_SHARED_BUFFERS = '128MB'
/** A database's name as it may be read, in a path or a record. */
export const DB_NAME = /^[a-z][a-z0-9-]{0,30}$/
// A name that ends in `-pooled` is the pooled address of the database before it (gateway/pooled.ts), and `pgbouncer` is the pooler's admin console's: a database may not be made with either.
// Databases made before that keep their names and their direct addresses, and have no pooled address.
export const NEW_DB_NAME = /^(?!.*-pooled$)(?!pgbouncer$)[a-z][a-z0-9-]{0,30}$/
/**
 * The message of a database that is made and not yet Ready: its record is written, and its login is still to be published in its own namespace (the operator's, which the control layer cannot read). The
 * database stays `Creating` with this message until the operator has published the login, and then makes it Ready (reconcile.ts): `Ready` therefore means a client can read its login.
 */
export const LOGIN_WAIT = 'made: its login is being published to its namespace'
/** What a database's status says once it is Ready after a make: it sleeps until a client connects. */
export const READY_ASLEEP = 'ready: it sleeps until a client connects'

export interface DbObject {
  metadata: { name: string; namespace: string; creationTimestamp?: string; deletionTimestamp?: string; finalizers?: string[]; annotations?: Record<string, string> }
  spec?: { pgVersion?: number; throwaway?: boolean; parent?: string; at?: string; replicaOf?: string; closed?: boolean; pooled?: boolean; requests?: { stop?: string; rehearseMove?: string; retryMove?: string; moveBack?: string; reset?: string; restore?: { id: string; source: string; at?: string; preserveAs?: string } } }
  status?: { tenant?: string; timeline?: string; pgVersion?: number; phase?: string; message?: string; awake?: boolean; answered?: { stop?: string; rehearseMove?: string; retryMove?: string; moveBack?: string; reset?: string; restore?: string }; repoint?: RepointStatus; move?: MoveStatus; record?: { throwaway?: boolean } }
}

/** A reset or a restore in place, as the status tells it (control/repoint-run.ts does it). */
export interface RepointStatus { kind?: 'reset' | 'restore'; request?: string; state?: string }
/** The reset or restore the status says is under way (begun and neither done nor refused), or null. While there is one, no other is begun and no rollover starts on the database. */
export const repointPending = (r: RepointStatus | undefined | null): RepointStatus | null => r?.state && r.request && !['done', 'refused'].includes(r.state) ? r : null
/** The value a request is answered by: itself, or the id of one that is a group (`requests.restore`). */
export const requestId = (v: unknown): string => typeof v === 'string' ? v : typeof (v as { id?: unknown } | null)?.id === 'string' ? (v as { id: string }).id : ''

export type Action =
  | { do: 'finalize' }
  | { do: 'make'; kind: 'root' | 'branch' | 'replica'; from?: string; at?: string; pg?: number; throwaway?: boolean }
  | { do: 'rebuild' }
  | { do: 'move' }
  | { do: 'moveBack'; request: string }
  | { do: 'reset'; request: string; source: string }
  | { do: 'restore'; request: string; source: string; at: string; preserveAs?: string }
  | { do: 'refuseRequest'; request: string; kind: 'reset' | 'restore'; why: string }
  | { do: 'settleRepoint' }
  | { do: 'delete'; holdData: boolean }
  | { do: 'close' }
  | { do: 'open' }
  | { do: 'stop'; request: string }
  | { do: 'wait'; why: string }
  | { do: 'refuse'; why: string }
  | { do: 'none' }

const made = (o: DbObject) => Boolean(o.status?.tenant)
const older = (a: DbObject, b: DbObject) => String(a.metadata.creationTimestamp ?? '') < String(b.metadata.creationTimestamp ?? '') || (a.metadata.creationTimestamp === b.metadata.creationTimestamp && a.metadata.namespace < b.metadata.namespace)

/** A database a restore in place of `of` kept (see PRESERVED). */
export const isBackupOf = (o: DbObject, of: string) => o.metadata.annotations?.[PRESERVED] === of && o.spec?.parent === of

/**
 * Why a name cannot be the one a restore keeps what it replaces under (`preserveAs`), or null: it is a database's name as a new database takes it, not the database's own, not a drill's, and no Database
 * in any namespace and no record has it (names are unique across the platform). Asked before anything changes, so a restore that could not keep its copy never begins.
 */
export function preserveAsRefusal(o: DbObject, others: DbObject[], preserveAs: string, records?: Map<string, { namespace: string }>): string | null {
  if (preserveAs === o.metadata.name) return `preserveAs ${preserveAs} is the database's own name: name the copy of what the restore replaces something else`
  if (!NEW_DB_NAME.test(preserveAs) || preserveAs.startsWith('drill')) return `preserveAs ${JSON.stringify(preserveAs)} cannot be a database's name: 1 to 31 lowercase letters, digits or hyphens, starting with a letter, not ending in -pooled, not pgbouncer and not beginning drill`
  if (others.some((x) => x.metadata.name === preserveAs) || records?.has(preserveAs)) return `preserveAs ${preserveAs} is already a database's name (names are unique across the platform): name the copy something else`
  return null
}

/** A drill's database: the platform's drills alone make one (the annotation and a name beginning `drill`, which a person's call is refused). */
export const isDrill = (o: DbObject) => o.metadata.annotations?.[DRILL] === 'true' && o.metadata.name.startsWith('drill')

/** What the platform namespace's record of a database says, as far as the rules here read it. */
export interface PlatformRecord { namespace: string; tenant?: string; timeline?: string; throwaway?: boolean }

/**
 * Whether `o` is a throwaway database beyond doubt. Two records must agree: the object's spec, which the API never lets change, and the platform's own record of it, which the control layer alone writes, of the
 * database `of` names (by default, the tenant and timeline the object's status holds). With either saying otherwise, or none to read, it is not: its data is held on delete, and nothing is made from it as a
 * throwaway database. This is the only thing that lets data leave the store with no hold.
 */
export const isThrowaway = (o: DbObject, r: PlatformRecord | undefined, of: { tenant?: string; timeline?: string } | undefined = o.status) =>
  o.spec?.throwaway === true && r?.throwaway === true && r.namespace === o.metadata.namespace && (!of?.tenant || r.tenant === of.tenant) && (!of?.timeline || r.timeline === of.timeline)

/**
 * Whether `o`'s tenant may keep the short history: its spec, its status or the platform's record says so. Any one is enough to keep a normal database off that tenant, and to refuse what needs history
 * (a release from before throwaway databases drops the two marks it does not know as it writes them, and the spec may be what is left).
 */
export const mayBeThrowaway = (o: DbObject, r: PlatformRecord | undefined) => o.spec?.throwaway === true || o.status?.record?.throwaway === true || r?.throwaway === true

/** The buffer a drill's database names, when it names one (128MB to 16384MB, whole MB; the step's own is taken when it names none): on a drill's database alone, never on another's. */
export function sharedBuffersOf(o: Pick<DbObject, 'metadata'> | undefined): string | undefined {
  const v = o?.metadata?.annotations?.[DRILL_SHARED_BUFFERS]
  const mb = /^([0-9]{3,5})MB$/.exec(String(v ?? ''))
  return o && isDrill(o as DbObject) && mb && Number(mb[1]) >= 128 && Number(mb[1]) <= 16384 ? String(v) : undefined
}

/**
 * The next thing to do about `o`, given every Database (`all`), the records the platform namespace keeps (`records`: by name) and whether a safekeeper replacement is open (no database is made while one is: the controller could put a new timeline on the
 * member being replaced). In order: a deleted object is taken apart (a root waits for its branches and replicas to go first); an object
 * without the finalizer gets it; an object whose status lost its record while the platform's record of it is there has its status written
 * again from it; an object not made yet is made, unless its name is taken (names are unique across namespaces: the oldest object, or a
 * record, keeps it), malformed, a drill's, or its parent is not made yet; a made one is closed (again, if a compute started as it closed),
 * opened or stopped as its spec asks. A version raised or lowered is refused here (the move to a newer version is its own step).
 */
export function databaseAction(o: DbObject, all: DbObject[], ctx: { replacementOpen: string | null; records?: Map<string, PlatformRecord> }): Action {
  const name = o.metadata.name
  /** The platform's record of a database: of its name, in its namespace. */
  const recordFor = (x: DbObject) => { const r = ctx.records?.get(x.metadata.name); return r?.namespace === x.metadata.namespace ? r : undefined }
  // gathered only where the answer needs them: the loop asks this of every object at every pass, so going through all the others for each is the square of their number
  let rest: DbObject[] | undefined
  const others = () => (rest ??= all.filter((x) => x !== o && !(x.metadata.name === name && x.metadata.namespace === o.metadata.namespace)))
  if (o.metadata.deletionTimestamp) {
    if (!(o.metadata.finalizers ?? []).includes(FINALIZER)) return { do: 'none' }
    const recorded = made(o) || ctx.records?.get(name)?.namespace === o.metadata.namespace
    if (recorded) {
      const children = others().filter((x) => (x.spec?.parent === name || x.spec?.replicaOf === name) && x.metadata.namespace === o.metadata.namespace && !x.metadata.deletionTimestamp)
      if (children.length) return { do: 'wait', why: `deleted, waiting for ${children.map((x) => x.metadata.name).join(', ')} (made from it) to be deleted first` }
    }
    return { do: 'delete', holdData: recorded && !isDrill(o) && !isThrowaway(o, recordFor(o)) }
  }
  if (o.metadata.annotations?.[COPYING]) return { do: 'none' }
  if (!(o.metadata.finalizers ?? []).includes(FINALIZER)) return { do: 'finalize' }
  if (!made(o)) {
    const rec = ctx.records?.get(name)
    if (rec && rec.namespace === o.metadata.namespace) {
      // a throwaway database is never taken over by a normal one of its name, nor the other way: the tenant keeps the history it was made with
      if ((o.spec?.throwaway === true) !== (rec.throwaway === true)) return { do: 'refuse', why: `the platform's record of ${name} is of a ${rec.throwaway ? 'throwaway' : 'normal'} database, and a Database of its name must say the same (spec.throwaway)` }
      return { do: 'rebuild' }
    }
    if (rec) return { do: 'refuse', why: `the name ${name} is taken by the database in ${rec.namespace}: a name is unique across the platform` }
    if (!NEW_DB_NAME.test(name)) return { do: 'refuse', why: `a database's name is 1 to 31 lowercase letters, digits or hyphens, starting with a letter, not ending in -pooled (that is the pooled address's) and not pgbouncer, not ${JSON.stringify(name)}` }
    if (name.startsWith('drill') && o.metadata.annotations?.[DRILL] !== 'true') return { do: 'refuse', why: 'names that begin with drill belong to the platform\'s drills' }
    const holder = others().find((x) => x.metadata.name === name && (made(x) || older(x, o)))
    if (holder) return { do: 'refuse', why: `the name ${name} is taken by the database in ${holder.metadata.namespace}: a name is unique across the platform` }
    if (o.spec?.parent && o.spec?.replicaOf) return { do: 'refuse', why: 'a database is made from a parent or is a replica of one, not both' }
    if (o.spec?.throwaway && (o.spec.at || o.spec.replicaOf)) return { do: 'refuse', why: 'a throwaway database has no history to be made from a moment of (at) and has no replicas (replicaOf)' }
    const from = o.spec?.parent ?? o.spec?.replicaOf
    if (from) {
      const p = others().find((x) => x.metadata.name === from && x.metadata.namespace === o.metadata.namespace)
      if (!p) return { do: 'wait', why: `no database ${from} in ${o.metadata.namespace} to make it from` }
      if (!made(p)) return { do: 'wait', why: `${from} is not made yet` }
      // a branch or a replica made now would be of the timeline a reset or a restore in place is leaving
      if (repointPending(p.status?.repoint)) return { do: 'wait', why: `${from} is being ${p.status?.repoint?.kind === 'reset' ? 'reset' : 'restored'} in place: made once that has ended` }
      // the history kept is the tenant's, which a branch shares with its parent: neither can be throwaway without the other, and a branch says so itself, so that nobody makes one unknowingly
      const short = mayBeThrowaway(p, recordFor(p))
      if (short && (o.spec?.at || o.spec?.replicaOf)) return { do: 'refuse', why: `${from} is a throwaway database: it has no history to restore from and no replicas` }
      if (o.spec?.throwaway && !isThrowaway(p, recordFor(p))) return { do: 'refuse', why: `${from} is not a throwaway database: a branch of it cannot be one` }
      if (!o.spec?.throwaway && short) return { do: 'refuse', why: `${from} is a throwaway database: a branch of it is one too, and must say so (throwaway: true)` }
      // a replica's data is its primary's: a branch, a restore or a replica is made from the primary, never from a replica
      if (p.spec?.replicaOf) return { do: 'refuse', why: `${from} is a replica of ${p.spec.replicaOf}: make ${o.spec?.replicaOf ? 'a replica' : o.spec?.at ? 'a restore' : 'a branch'} of ${p.spec.replicaOf} instead` }
      if (o.spec?.pgVersion && p.status?.pgVersion && o.spec.pgVersion !== p.status.pgVersion) return { do: 'refuse', why: `a branch or a replica is of its parent's version (${p.status.pgVersion}), not ${o.spec.pgVersion}` }
      // a restore to a moment before the parent moved to a newer version: the parent's timeline then was the old copy's
      const mv = p.status?.move
      if (o.spec?.at && mv?.state === 'done' && !mv.rehearsal && mv.switchedAt && !/^[0-9A-F]+\/[0-9A-F]+$/i.test(o.spec.at) && Date.parse(o.spec.at) < Date.parse(mv.switchedAt)) {
        return { do: 'refuse', why: `${o.spec.at} is before ${from} moved to Postgres ${mv.to} (${mv.switchedAt}): restore from its old copy ${mv.oldDatabase ?? ''}, which holds that history` }
      }
    }
    if (o.spec?.at && !o.spec.parent) return { do: 'refuse', why: 'at is the moment of a parent: name the parent' }
    if (ctx.replacementOpen) return { do: 'wait', why: `new databases wait while a safekeeper replacement is open: ${ctx.replacementOpen}` }
    if (o.spec?.replicaOf) return { do: 'make', kind: 'replica', from: o.spec.replicaOf }
    if (o.spec?.parent) return { do: 'make', kind: 'branch', from: o.spec.parent, ...(o.spec.at ? { at: o.spec.at } : {}), ...(o.spec.throwaway ? { throwaway: true } : {}) }
    return { do: 'make', kind: 'root', ...(o.spec?.pgVersion ? { pg: o.spec.pgVersion } : {}), ...(o.spec?.throwaway ? { throwaway: true } : {}) }
  }
  const reset = o.spec?.requests?.reset
  const restore = o.spec?.requests?.restore
  // a reset or a restore under way is settled before anything else about the database is read: the same request goes on with it, and any other (a new value, the other kind, none) waits until the
  // one under way has ended or been given up (runRepoint). Otherwise the newer request would wait behind the older one's mark for good, with the database shut
  const pending = repointPending(o.status?.repoint)
  if (pending) {
    if (pending.kind === 'reset' && reset && reset === pending.request && o.spec?.parent && reset !== o.status?.answered?.reset) return { do: 'reset', request: reset, source: o.spec.parent }
    if (pending.kind === 'restore' && restore && restore.id === pending.request && restore.id !== o.status?.answered?.restore) return { do: 'restore', request: restore.id, source: restore.source, at: restore.at ?? '', ...(restore.preserveAs ? { preserveAs: restore.preserveAs } : {}) }
    return { do: 'settleRepoint' }
  }
  // a move under way runs to its end first (it shuts and opens the door itself)
  const mv = moveAction(o, PG_VERSIONS)
  if (mv.do === 'resume') return { do: 'move' }
  if (reset && restore && reset !== o.status?.answered?.reset && restore.id !== o.status?.answered?.restore) return { do: 'refuseRequest', request: reset, kind: 'reset', why: 'a reset and a restore cannot be requested at once' }
  // the copies its own restores kept are what it was, not what was made from it: they do not stop its next reset or restore
  const descendants = () => others().filter((x) => (x.spec?.parent === name || x.spec?.replicaOf === name) && x.metadata.namespace === o.metadata.namespace && !x.metadata.deletionTimestamp && !isBackupOf(x, name))
  if (reset && reset !== o.status?.answered?.reset) {
    if (!o.spec?.parent) return { do: 'refuseRequest', request: reset, kind: 'reset', why: `${name} has no parent; only a child database can be reset` }
    if (descendants().length) return { do: 'refuseRequest', request: reset, kind: 'reset', why: `${name} has descendants (${descendants().map((x) => x.metadata.name).join(', ')}): delete them before the reset` }
    if (mv.do !== 'none') return { do: 'refuseRequest', request: reset, kind: 'reset', why: 'a Postgres version move is in progress; try the reset after it finishes' }
    const parent = others().find((x) => x.metadata.name === o.spec?.parent && x.metadata.namespace === o.metadata.namespace)
    if (!parent || !made(parent)) return { do: 'refuseRequest', request: reset, kind: 'reset', why: `its parent ${o.spec.parent} is not in ${o.metadata.namespace}` }
    // a branch is of its parent's version: a reset from a parent that has moved to another version takes that version, and is not done behind a spec that names one
    if (o.spec.pgVersion && parent.status?.pgVersion && o.spec.pgVersion !== parent.status.pgVersion) return { do: 'refuseRequest', request: reset, kind: 'reset', why: `${name}'s spec names Postgres ${o.spec.pgVersion} and its parent ${o.spec.parent} is on ${parent.status.pgVersion}: a reset takes the parent's version, so set its pgVersion to ${parent.status.pgVersion} (or remove it) and ask again` }
    return { do: 'reset', request: reset, source: o.spec.parent }
  }
  if (restore && restore.id !== o.status?.answered?.restore) {
    const refuse = (why: string): Action => ({ do: 'refuseRequest', request: restore.id, kind: 'restore', why })
    // its own history, or a copy one of its own restores kept (the way back from that restore: it is restored to as it stands, or to a moment of its history)
    const own = restore.source === name
    if (!own && !others().some((x) => x.metadata.name === restore.source && x.metadata.namespace === o.metadata.namespace && !x.metadata.deletionTimestamp && made(x) && isBackupOf(x, name))) {
      return refuse(`in-place restore takes the database's own history or a copy that one of its own restores kept (preserveAs), and ${restore.source} is neither`)
    }
    if (mayBeThrowaway(o, recordFor(o))) return refuse(`${name} is a throwaway database: it keeps no history to restore`)
    if (own && !restore.at) return refuse(`restoring ${name} to its own history needs a moment (at: a time or a log position)`)
    if (restore.preserveAs) {
      const why = preserveAsRefusal(o, others(), restore.preserveAs, ctx.records)
      if (why) return refuse(why)
    }
    if (o.spec?.replicaOf) return { do: 'refuseRequest', request: restore.id, kind: 'restore', why: `${name} is a replica; restore its primary instead` }
    if (descendants().length) return { do: 'refuseRequest', request: restore.id, kind: 'restore', why: `${name} has descendants (${descendants().map((x) => x.metadata.name).join(', ')}): delete them before the restore` }
    if (mv.do !== 'none') return { do: 'refuseRequest', request: restore.id, kind: 'restore', why: 'a Postgres version move is in progress; try the restore after it finishes' }
    // a moment before the database moved to a newer version is in its old copy's history, not its own (as for a restore into a new database, above)
    const moved = o.status?.move
    if (own && restore.at && moved?.state === 'done' && !moved.rehearsal && moved.switchedAt && !/^[0-9A-F]+\/[0-9A-F]+$/i.test(restore.at) && Date.parse(restore.at) < Date.parse(moved.switchedAt)) {
      return { do: 'refuseRequest', request: restore.id, kind: 'restore', why: `${restore.at} is before ${name} moved to Postgres ${moved.to} (${moved.switchedAt}): that history is its old copy ${moved.oldDatabase ?? ''}'s, which can be restored into a new database` }
    }
    return { do: 'restore', request: restore.id, source: restore.source, at: restore.at ?? '', ...(restore.preserveAs ? { preserveAs: restore.preserveAs } : {}) }
  }
  if (o.spec?.closed && (o.status?.phase !== 'Closed' || o.status?.awake)) return { do: 'close' }
  if (!o.spec?.closed && o.status?.phase === 'Closed') return { do: 'open' }
  const stop = o.spec?.requests?.stop
  if (stop && stop !== o.status?.answered?.stop) return { do: 'stop', request: stop }
  if (o.spec?.pgVersion && o.status?.pgVersion && o.spec.pgVersion < o.status.pgVersion) return { do: 'refuse', why: `Postgres ${o.status.pgVersion} cannot be moved back to ${o.spec.pgVersion} (requests.moveBack goes back while the last move's old copy is kept)` }
  const back = o.spec?.requests?.moveBack
  if (back && back !== o.status?.answered?.moveBack) return { do: 'moveBack', request: back }
  if (mv.do === 'refuse') return { do: 'refuse', why: mv.why }
  if (mv.do === 'start') {
    if (mayBeThrowaway(o, recordFor(o))) return { do: 'refuse', why: `${name} is a throwaway database: it is not moved to a newer Postgres, make a new one` }
    // a replica is a second compute on its primary's timeline: it cannot move apart from it, and a primary cannot move from under it
    if (o.spec?.replicaOf) return { do: 'refuse', why: 'a replica runs its primary\'s version: move the primary (after deleting its replicas)' }
    const replicas = others().filter((x) => x.spec?.replicaOf === name && x.metadata.namespace === o.metadata.namespace)
    if (replicas.length) return { do: 'refuse', why: `${replicas.map((x) => x.metadata.name).join(', ')} ${replicas.length === 1 ? 'is a replica' : 'are replicas'} on its timeline: delete ${replicas.length === 1 ? 'it' : 'them'} before the move, and make ${replicas.length === 1 ? 'it' : 'them'} again after` }
    return { do: 'move' }
  }
  return { do: 'none' }
}

/** When a deleted database's data goes: `hold` is the Platform's deleteHold (`7d`, `36h`, `never`); null is never. */
export function deleteAfter(hold: string, now: Date = new Date()): Date | null {
  if (hold === 'never') return null
  return new Date(now.getTime() + durationMs(hold)) // a duration, as every one of the kinds (7d, 36h)
}

/** A held deletion's data may be removed now: its time has come, and no database still uses its tenant (a root's data goes with its last timeline). */
export function purgeDue(t: { deleteAfter: string; tenant: string; root: boolean }, now: Date, tenantInUse: boolean): boolean {
  if (t.deleteAfter === 'never') return false
  if (Date.parse(t.deleteAfter) > now.getTime()) return false
  return !(t.root && tenantInUse)
}
