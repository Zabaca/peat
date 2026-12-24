// Part of the control layer's program (src/control.ts says what the program is): the move to a newer Postgres version under the database's own name.
import { exec, type ExecDeps } from '../exec'
import { readFileSync } from 'node:fs'
import { backSteps, compareSides, COMPUTE_DATABASES, DATABASES_SQL, dropRolesSql, endOutsideSessionsSql, filterGlobals, fingerprintSql, freeCopyName, isCopyOf, makeRoleSql, MOVE_ROLE_PREFIX, MOVE_ROLES_SQL, MOVE_SCRIPT_PATH, moveAction, moveFailure, type MoveStatus, newerNamesOf, oldNameOf, outsideSessionsSql, renewRoleSql, ROLES_SQL, SETTINGS_COPY_SQL, type Sides, targetNameOf, WRITES_SQL, writtenSince } from '../move'
import { claimPort, type Db, DB_API, dbObjectPath, readRecords } from '../records'
import { computeImageFor, PG_VERSIONS } from '../storage-spec'
import { randomBytes } from 'node:crypto'
import { durationMs } from '../api/schema'
import { COPYING, DELETE_AFTER, FINALIZER, READY_ASLEEP } from '../databases'
import { GROUP } from '../names'
import { CNS, COMPUTE_IMAGES, DB_NS, NS } from './config'
import { ROUTE_PORTS, portClaimName } from '../route-ports'
import { API, apply, del, hex32, kube, ok, SA, storcon } from './cluster'
import { dbObjects, getDb, patchDbStatus, recordOf, RECORDS, saveDb } from './db-records'
import { depPath, livePod, podReady, scram } from './compute'
import { POOLED_SUFFIX } from '../pooling'
import { applyNames, startCompute, stopCompute, tlsSecret } from './database'
import { leading, NotLeading } from './leader'
import { forgetLfcState } from './lfc'
import { usedPorts } from './calls'
import { MOVE_SETTLE_MS } from './databases-run'

// ---- the move to a newer Postgres version under the database's own name (move.ts says what and why)
// One procedure per database, run in the background of the acting layer and checkpointed in status.move, so a long copy blocks nothing
// and a layer that restarts goes on: a move found under way starts its copy again from a fresh timeline (or, past the switch, finishes
// it). Every exit takes back what it made for the copy: the temporary role, the target compute, the target timeline when it was not
// switched to, the exec it asked for (status.move.pods).
export const MOVE_STATES_DONE = ['done', 'failed', 'back', 'refused']
export const movesRunning = new Map<string, Promise<void>>()
/** What a stop's status says when a connection woke a fresh compute once the stop had ended (what `peat stop` reads as done, awake). */
export const WOKEN_AFTER_STOP = 'stopped, then woken again by a connection'
/** A person's stops under way, one at a time for a database, in the background of the database loop. */
export const stopsRunning = new Map<string, Promise<void>>()
const execDeps = (): ExecDeps => ({ server: API, token: () => readFileSync(`${SA}/token`, 'utf8').trim(), ca: readFileSync(`${SA}/ca.crt`, 'utf8') })
const lines = (s: string) => s.split('\n').map((l) => l.trim()).filter(Boolean)
/** An exec in a move's compute; a failure is said with its stderr (the move never passes a secret in a command or prints its stdin). */
async function inCompute(pod: string, command: string[], stdin: string, what: string, timeoutMs = 3_600_000): Promise<string> {
  // an exec refused before it starts (the guard's list read a moment before it was written) answers with no status: asked again, a few times
  let r = await exec(execDeps(), CNS, pod, 'compute', command, stdin, timeoutMs)
  for (let i = 0; i < 5 && r.code === -1 && !r.status; i++) { await new Promise((res) => setTimeout(res, 1000)); r = await exec(execDeps(), CNS, pod, 'compute', command, stdin, timeoutMs) }
  if (r.code !== 0) throw new Error(`${what}: ${(r.stderr || r.stdout).trim().slice(-400)}`)
  return r.stdout
}
const localPsql = (pod: string, db: string, sql: string, what: string) => inCompute(pod, ['psql', '-h', '127.0.0.1', '-U', 'cloud_admin', '-d', db, '-X', '-At', '-v', 'ON_ERROR_STOP=1', '-f', '-'], sql, what)
/** How long a move waits for the operator to grant it exec on its pods (the operator reacts to the status at once; this bounds an operator that is not there). */
const GRANT_WAIT_MS = 60_000
/** Whether this account may exec into a pod of the compute namespace now (its own access review). */
async function mayExec(pod: string): Promise<boolean> {
  const r = await kube('POST', '/apis/authorization.k8s.io/v1/selfsubjectaccessreviews', { apiVersion: 'authorization.k8s.io/v1', kind: 'SelfSubjectAccessReview', spec: { resourceAttributes: { namespace: CNS, verb: 'create', resource: 'pods', subresource: 'exec', name: pod } } })
  return r.status < 300 && r.json?.status?.allowed === true
}
/**
 * The pods a step of a move asks to exec into, named in the database's status.move.pods (none: the ask taken back). The control layer's
 * account holds no exec of its own: the operator grants it, by a Role naming exactly these pods, those of them that are this database's own
 * while it is in a step that execs (move.ts, moveExecPods). A grant not there within GRANT_WAIT_MS fails the step.
 */
async function grantExecs(ns: string, name: string, pods: string[] | null): Promise<void> {
  await patchDbStatus(ns, name, { move: { pods } })
  if (!pods) return
  const t0 = Date.now()
  for (;;) {
    if ((await Promise.all(pods.map(mayExec))).every(Boolean)) { console.log(`move ${ns}/${name}: exec on ${pods.join(', ')} granted in ${Date.now() - t0} ms`); return }
    if (Date.now() - t0 > GRANT_WAIT_MS) throw new Error(`the operator did not grant exec on ${pods.join(', ')} in ${GRANT_WAIT_MS / 1000} s (it grants only this database's own pods, while the move needs them; is the operator running?): ask again with requests.retryMove`)
    await new Promise((res) => setTimeout(res, 300))
  }
}
/** A move's status as the control layer writes it, without the pods it asks to exec into (written by grantExecs alone, so an older copy never names them again). */
const withoutPods = (m: MoveStatus): MoveStatus => { const { pods: _, ...rest } = m; return rest }
/** The ready compute pod of a database, waited for (a start may pull the image first). */
async function readyPod(name: string, waitS = 300): Promise<any> {
  for (let i = 0; i < waitS; i += 2) {
    const p = await livePod(name)
    if (p && podReady(p) && p.status?.podIP) return p
    await new Promise((res) => setTimeout(res, 2000))
  }
  throw new Error(`the compute of ${name} was not ready in ${waitS} s`)
}
/** A move's own compute, as a record: on its new timeline in the database's tenant, with the database's login. */
const targetOf = (d: Db, mv: MoveStatus): Db => ({ name: mv.target!, namespace: d.namespace, tenant: d.tenant, timeline: mv.toTimeline!, parent: d.root ? d.name : d.parent, from: d.name, root: false, mode: 'primary', port: 0, created: new Date().toISOString(), pg: mv.to!, closed: false })
/** Every move under way's own compute, by name: the compute reconciler knows them as it knows a database. */
export const moveTargets = (objects: any[]): Map<string, Db> => new Map(objects.flatMap((o) => {
  const mv: MoveStatus | undefined = o.status?.move, d = recordOf(o)
  return d && mv?.target && mv.toTimeline && mv.state && !MOVE_STATES_DONE.includes(mv.state) ? [[mv.target, targetOf(d, mv)] as [string, Db]] : []
}))
/** Drops every move role left on a compute (an attempt that ended without its own cleanup); exec on the pod must be granted first (grantExecs). */
async function dropMoveRoles(pod: string): Promise<void> {
  const roles = lines(await localPsql(pod, 'postgres', MOVE_ROLES_SQL, 'list the move roles'))
  if (roles.length) await localPsql(pod, 'postgres', dropRolesSql(roles), 'drop the move roles')
}
/** What a move made for its copy taken back: the target compute and its objects, its timeline unless the database runs on it now, the roles. */
export async function cleanupMove(ns: string, name: string, mv: MoveStatus, key: string): Promise<void> {
  if (mv.target) {
    await stopCompute(mv.target, true).catch(() => {})
    for (const path of [depPath(mv.target), `/api/v1/namespaces/${CNS}/secrets/compute-${mv.target}`, `/api/v1/namespaces/${CNS}/secrets/${tlsSecret(mv.target)}`, `/apis/cert-manager.io/v1/namespaces/${CNS}/certificates/${tlsSecret(mv.target)}`]) await del(path)
  }
  const obj = ok(await kube('GET', dbObjectPath(ns, name)), `read ${name}`, [404])
  const d = recordOf(obj.json)
  if (d && mv.toTimeline && d.timeline !== mv.toTimeline) ok(await storcon('DELETE', `/v1/tenant/${d.tenant}/timeline/${mv.toTimeline}`), 'remove the copy\'s timeline', [404])
  // A role left on the source (an attempt the layer's restart cut short) is dropped there: it is a superuser login. Not for a Database
  // being deleted (or gone): its compute goes with it, role and all, and the operator grants no exec to one, so asking would only wait out
  // GRANT_WAIT_MS in the database loop, which serves every other database meanwhile.
  const going = obj.status === 404 || Boolean(obj.json?.metadata?.deletionTimestamp)
  const src = going ? null : await livePod(name)
  if (src && podReady(src)) { await grantExecs(ns, name, [src.metadata.name]); await dropMoveRoles(src.metadata.name).catch((e) => console.log(`move ${ns}/${name}: drop the move roles: ${e}`)) }
  if (obj.status !== 404) await grantExecs(ns, name, null)
}

/** Runs (or goes on with) the move of one database. */
export async function runMove(ns: string, name: string): Promise<void> {
  const key = `${ns}.${name}`
  const read = async () => ok(await kube('GET', dbObjectPath(ns, name)), `read ${name}`).json
  let o = await read()
  let mv: MoveStatus = o.status?.move ?? {}
  const write = async (m: Partial<MoveStatus>, more: Record<string, unknown> = {}) => {
    leading(`move ${key}`)
    mv = { ...mv, ...m }
    await patchDbStatus(ns, name, { move: withoutPods(mv), ...more })
  }
  const doorBack = () => (o.spec?.closed ? { phase: 'Closed', message: 'closed: every connection is refused until it is opened' } : { phase: 'Ready', message: READY_ASLEEP })
  if (!mv.state || MOVE_STATES_DONE.includes(mv.state)) {
    const a = moveAction(o, PG_VERSIONS)
    if (a.do !== 'start') return
    const d = recordOf(o)!
    const answered = { ...(o.status?.answered ?? {}), ...(a.rehearsal ? { rehearseMove: a.request } : {}), ...(o.spec?.requests?.retryMove ? { retryMove: o.spec.requests.retryMove } : {}) }
    // a rehearsal compares every row; a real move its row counts, unless the Database asks for every row (moveVerify: full)
    const verify = a.rehearsal || o.spec?.moveVerify === 'full' ? 'full' : 'counts'
    const fresh: MoveStatus = { verify, from: d.pg, to: a.to, rehearsal: a.rehearsal, request: a.request, state: 'preparing', startedAt: new Date().toISOString(), message: `${a.rehearsal ? 'rehearsing the move' : 'moving'} to Postgres ${a.to}` }
    try { computeImageFor(a.to, COMPUTE_IMAGES) } catch (e) { return void (await write({ ...fresh, state: 'refused', message: String(e) }, { answered })) }
    const old = oldNameOf(name, d.pg)
    if (!a.rehearsal && !freeCopyName([old], await dbObjects(), await readRecords(RECORDS))) return void (await write({ ...fresh, state: 'refused', message: `the old copy's name ${old} is taken: delete that database, then ask again (requests.retryMove)` }, { answered }))
    let target = targetNameOf(hex32())
    while ((await getDb(target)) || (await readRecords(RECORDS)).has(target)) target = targetNameOf(hex32())
    // a fresh status.move: what an earlier one said is cleared, not merged with it
    mv = {}
    await write({ verify: null, from: null, to: null, rehearsal: null, request: null, state: null, target: null, toTimeline: null, oldDatabase: null, startedAt: null, switchedAt: null, deleteOldAfter: null, seconds: null, equal: null, message: null } as any)
    await write({ ...fresh, target, ...(a.rehearsal ? {} : { oldDatabase: old }) }, { answered })
  }
  if (mv.state === 'switching') return finishSwitch(ns, name)
  if (mv.state === 'going-back') return finishMoveBack(ns, name)
  // the copy, from the start (again, after a restart): a fresh timeline for it, so nothing on the target is ever cleared
  await cleanupMove(ns, name, mv, key)
  await write({ state: 'preparing', toTimeline: hex32() })
  o = await read()
  const d = recordOf(o)!
  let role = '', srcPod = ''
  try {
    if (!mv.rehearsal) {
      // the door: new connections refused (the routes and the starts read Moving as closed), open sessions ended by the stop
      await patchDbStatus(ns, name, { phase: 'Moving', message: `moving to Postgres ${mv.to}: every connection is refused until the copy is compared and switched` })
      await new Promise((res) => setTimeout(res, MOVE_SETTLE_MS))
      await stopCompute(name, true)
    }
    await startCompute(d, { evenClosed: true })
    srcPod = (await readyPod(name)).metadata.name
    const src = await livePod(name)
    // the new version's root timeline, in the same tenant: a branch cannot change version
    ok(await storcon('POST', `/v1/tenant/${d.tenant}/timeline`, { new_timeline_id: mv.toTimeline, pg_version: mv.to }), `make a Postgres ${mv.to} timeline`, [409])
    const t = targetOf(d, mv)
    await startCompute(t, { evenClosed: true, moveTarget: true })
    const tgtPod = (await readyPod(t.name)).metadata.name
    await grantExecs(ns, name, [srcPod, tgtPod])
    // the temporary role on the source: a superuser login of four connections, valid for minutes and renewed
    role = `${MOVE_ROLE_PREFIX}${randomBytes(6).toString('hex')}`
    const password = randomBytes(32).toString('hex')
    const leftovers = lines(await localPsql(srcPod, 'postgres', MOVE_ROLES_SQL, 'list the move roles'))
    await localPsql(srcPod, 'postgres', makeRoleSql(role, scram(password), 10, leftovers), 'make the move role')
    const renew = setInterval(() => { void localPsql(srcPod, 'postgres', renewRoleSql(role, 10), 'renew the move role').catch(() => {}) }, 180_000)
    const script = (mode: string, args: string[], more = '') => inCompute(tgtPod, ['bash', MOVE_SCRIPT_PATH, mode, String(src.status.podIP), role, ...args], `${password}\n${more}`, `${mode}${args.length ? ` ${args[0]}` : ''}`)
    let seconds = 0, dropped = false
    try {
      await write({ state: 'copying' })
      const t0 = Date.now()
      // the roles (their verifiers, attributes, memberships), then every database: those the compute makes are loaded into, the rest made first
      const globals = filterGlobals(await script('globals', []))
      await localPsql(tgtPod, 'postgres', globals.sql, 'make the roles on the new version')
      const dbs = lines(await localPsql(srcPod, 'postgres', DATABASES_SQL, 'list the databases'))
      for (const db of dbs) {
        if (!(COMPUTE_DATABASES as readonly string[]).includes(db)) await script('shell', [db])
        await script('load', [db])
      }
      // the settings the dumps leave out (the compute's own databases', and the platform login's), made on the new version as the source holds them
      const settings = await localPsql(srcPod, 'postgres', SETTINGS_COPY_SQL, 'read the settings')
      if (settings.trim()) await localPsql(tgtPod, 'postgres', settings, 'make the settings on the new version')
      seconds = Math.round((Date.now() - t0) / 1000)
      // the copy is done, and its role goes now: nothing the move does on the source from here writes to it (the write counts below)
      clearInterval(renew)
      await localPsql(srcPod, 'postgres', dropRolesSql([role]), 'drop the move role')
      dropped = true
      await write({ state: 'comparing', seconds })
      // A session that got in after the door shut (a gateway whose read of the routes failed keeps the old route; a pooled client
      // reconnects once the source is started for the copy) is ended before the comparison, so what it wrote is compared, and the
      // source's write counts are read. After the comparison a session still open, or a count that grew (a client that came, wrote and
      // left), fails the move, and the source is stopped at once. What it wrote is then on the old side, never lost under an "equal".
      let writes = ''
      if (!mv.rehearsal) {
        const ended = Number(lines(await localPsql(srcPod, 'postgres', endOutsideSessionsSql(role), 'end the sessions that got in after the door shut'))[0] ?? 0)
        if (ended) console.log(`move ${ns}/${name}: ${ended} session(s) that got in after the door shut ended before the comparison`)
        writes = await localPsql(srcPod, 'postgres', WRITES_SQL, 'count the writes on the old version')
      }
      // each side read on its own compute, by its own superuser: what the copy made against what it was made from
      const both = async (db: string, sql: string): Promise<[string, string]> => [await localPsql(srcPod, db, sql, `read ${db} on the old version`), await localPsql(tgtPod, db, sql, `read ${db} on the new version`)]
      const sides: Sides = { databases: await both('postgres', DATABASES_SQL), roles: await both('postgres', ROLES_SQL), fingerprints: {} }
      const verify = mv.rehearsal || mv.verify === 'full' ? 'full' : 'counts'
      for (const db of dbs) sides.fingerprints[db] = await both(db, fingerprintSql(db, verify))
      const c = compareSides(sides)
      if (!c.same) throw new Error(`the copy is not the same: ${c.why}`)
      // a replication slot is no part of a dump: the old version's logical ones are counted (while it still runs), so their loss is said
      // in the move's message and not found out later; a failed count says nothing and stops nothing
      const slots = Number(lines(await localPsql(srcPod, 'postgres', "select count(*) from pg_replication_slots where slot_type = 'logical';\n", 'count the logical replication slots').catch(() => ''))[0] ?? 0)
      if (!mv.rehearsal) {
        // the sessions first, then the counts: a session that ends before the look has its counts in them by then
        const again = lines(await localPsql(srcPod, 'postgres', outsideSessionsSql(role), 'look for sessions on the old version'))
        if (again.length) throw new Error(`a session got in after the door shut (${again.slice(0, 3).join(', ')}): what it wrote may not be in the copy`)
        const written = writtenSince(writes, await localPsql(srcPod, 'postgres', WRITES_SQL, 'count the writes on the old version'))
        if (written.length) throw new Error(`the old version was written during the comparison (${written.slice(0, 3).join(', ')}), by a client that got in after the door shut: what it wrote may not be in the copy`)
        const looked = Date.now()
        await stopCompute(name)
        console.log(`move ${ns}/${name}: the old version stopped ${Date.now() - looked} ms after the last look at it`)
      }
      await write({ equal: true, message: `copied in ${seconds} s and compared equal (${verify === 'full' ? 'every row' : 'every table\'s row count'}): ${c.databases} databases, ${c.roles} roles, ${c.tables} tables, ${c.rows} rows${slots ? `; ${slots} logical replication slot(s) of the old version are not carried over, make them again` : ''}` })
    } finally {
      clearInterval(renew)
      if (!dropped) await localPsql(srcPod, 'postgres', dropRolesSql([role]), 'drop the move role').catch((e) => console.log(`move ${ns}/${name}: drop ${role}: ${e}`))
    }
    if (mv.rehearsal) {
      await cleanupMove(ns, name, mv, key)
      await write({ state: 'done', message: `rehearsed: ${mv.message}; nothing was switched` })
      return
    }
    await write({ state: 'switching' })
    await finishSwitch(ns, name)
  } catch (e) {
    console.log(`move ${ns}/${name}: ${e}`)
    // the acting pod's move now: its target, its timeline and its status are not this pod's to clear
    if (e instanceof NotLeading) return
    await cleanupMove(ns, name, mv, key).catch((e2) => console.log(`move ${ns}/${name}: clean up: ${e2}`))
    await write({ state: 'failed', message: `${moveFailure(e).slice(0, 500)}; nothing was switched (requests.retryMove asks again)` }, mv.rehearsal ? {} : doorBack())
  }
}

/** The switch: the database's record to the new timeline and version (its ConfigMap first), its old timeline kept as a stopped database. */
async function finishSwitch(ns: string, name: string): Promise<void> {
  const key = `${ns}.${name}`
  const o = ok(await kube('GET', dbObjectPath(ns, name)), `read ${name}`).json
  const mv: MoveStatus = o.status.move
  const d = recordOf(o)!
  leading(`move ${key}: the switch`)
  if (d.timeline !== mv.toTimeline) {
    // the source first: nothing it takes after the comparison is on the copy
    await stopCompute(name, true)
    await stopCompute(mv.target!, true)
    const old = mv.oldDatabase!
    const oldRec: Db = { name: old, namespace: ns, tenant: d.tenant, timeline: d.timeline, parent: d.root ? d.name : d.parent, from: name, root: false, mode: 'primary', port: await claimPort(RECORDS, old, d.timeline, ROUTE_PORTS.first, await usedPorts()), created: d.created, pg: d.pg, closed: false }
    // the old copy's object first, marked as being copied so the loop leaves it alone until its record is written, with its delete time
    await makeCopyObject(ns, old, name, d.pg, new Date(Date.now() + durationMs(String(o.spec?.keepOldFor ?? '30d'))).toISOString())
    await saveDb(oldRec, { phase: 'Ready', message: `the copy of ${name} on Postgres ${d.pg} its move left, asleep: deleted after keepOldFor` })
    ok(await kube('PATCH', dbObjectPath(ns, old), { metadata: { annotations: { [COPYING]: null } } }, 'application/merge-patch+json'), `release ${old}`)
    await applyNames(old)
    leading(`move ${key}: the switch`)
    await saveDb({ ...d, timeline: mv.toTimeline!, pg: mv.to! })
    // the next start makes the compute again on the new version's image, its spec written afresh
    await del(depPath(name))
  }
  await cleanupMove(ns, name, { ...mv, toTimeline: undefined }, key)
  const keep = durationMs(String(o.spec?.keepOldFor ?? '30d'))
  const at = new Date()
  await patchDbStatus(ns, name, { move: { ...withoutPods(mv), state: 'done', switchedAt: at.toISOString(), deleteOldAfter: new Date(at.getTime() + keep).toISOString(), message: `moved to Postgres ${mv.to} under its own name: ${mv.message ?? ''}; the old copy is ${mv.oldDatabase}` }, ...(o.spec?.closed ? { phase: 'Closed', message: 'closed: every connection is refused until it is opened' } : { phase: 'Ready', message: `ready on Postgres ${mv.to}: it sleeps until a client connects` }) })
  console.log(`move ${ns}/${name}: on Postgres ${mv.to}; the old copy is ${mv.oldDatabase}`)
}

/**
 * A copy's Database object (a move's old copy, a way back's newer one): made marked as being copied, with its own delete time; or, on a
 * resume, the one this database began making (isCopyOf). Another object of that name (a person's, made since the name was chosen) is never
 * made into the copy: the step stops with why, and goes on at the next pass once it is gone.
 */
async function makeCopyObject(ns: string, copy: string, parent: string, pg: number, deleteAfter: string | undefined): Promise<void> {
  const made = await kube('POST', `${DB_API}/namespaces/${ns}/databases`, { apiVersion: `${GROUP}/v1alpha1`, kind: 'Database', metadata: { name: copy, namespace: ns, finalizers: [FINALIZER], annotations: { [COPYING]: 'true', ...(deleteAfter ? { [DELETE_AFTER]: deleteAfter } : {}) } }, spec: { pgVersion: pg, parent } })
  if (made.status !== 409) { ok(made, `keep ${copy}`); return }
  const live = ok(await kube('GET', dbObjectPath(ns, copy)), `read ${copy}`, [404])
  if (!isCopyOf(live.status === 200 ? live.json : null, parent, [COPYING, DELETE_AFTER])) throw new Error(`the copy's name ${copy} is held by a Database that is not ${parent}'s copy: delete or rename it, and this goes on at the next pass`)
}

/**
 * The way back from the last move, while its old copy is kept: a return to the frozen copy the move left. The door is shut and the
 * database's compute stopped (its sessions ended); the version being left is kept as a database of its own, `<name>-pg<newer>`, for
 * keepOldFor, as the move kept the old one, so nothing written since the move is destroyed; and the name is pointed at the old copy's
 * timeline and version, as they were at the move. Nothing is read or compared, and writes since the move never stop it: it costs what was
 * written since, which stays in the kept newer copy. A second way back (moved, back, forward again, back again) keeps the version it
 * leaves under the next free name (`-2`, newerNamesOf), each copy deleted at its own time (its DELETE_AFTER). It is refused only when it
 * cannot be done: no move to go back from, its old copy or the old copy's timeline gone, or every name for the newer copy taken; the
 * refusal is the status's message and its move's backRefused (what `peat move --back` prints), and the log's.
 */
export async function runMoveBack(ns: string, name: string, request: string): Promise<void> {
  const o = ok(await kube('GET', dbObjectPath(ns, name)), `read ${name}`).json
  const mv: MoveStatus = o.status?.move ?? {}
  const answered = { ...(o.status?.answered ?? {}), moveBack: request }
  const refuse = async (why: string) => {
    console.log(`move back ${ns}/${name}: refused: ${why}`)
    await patchDbStatus(ns, name, { answered, message: `the way back was refused: ${why}`, move: { backRefused: `${request}: ${why}` } })
  }
  if (mv.state !== 'done' || mv.rehearsal || !mv.oldDatabase || !mv.from || !mv.to) return refuse(mv.state && !MOVE_STATES_DONE.includes(mv.state) ? 'a move is under way' : 'there is no move to go back from')
  const oldDb = (await dbObjects()).find((x) => x.metadata.name === mv.oldDatabase && x.metadata.namespace === ns)
  const oldRec = oldDb ? recordOf(oldDb) : null
  if (!oldRec) return refuse(`its old copy ${mv.oldDatabase} is gone`)
  const d = recordOf(o)!
  if (ok(await storcon('GET', `/v1/tenant/${oldRec.tenant}/timeline/${oldRec.timeline}`), 'read the old copy\'s timeline', [404]).status === 404) return refuse(`the old copy's timeline is gone`)
  // an earlier way back's copy, named in this status until now, carries its own delete time before the status names the next one
  if (mv.newerDatabase && mv.deleteNewerAfter) {
    const earlier = ok(await kube('GET', dbObjectPath(ns, mv.newerDatabase)), `read ${mv.newerDatabase}`, [404])
    if (earlier.status === 200 && !earlier.json.metadata?.annotations?.[DELETE_AFTER]) ok(await kube('PATCH', dbObjectPath(ns, mv.newerDatabase), { metadata: { annotations: { [DELETE_AFTER]: mv.deleteNewerAfter } } }, 'application/merge-patch+json'), `keep ${mv.newerDatabase}'s delete time`)
  }
  // any Database of the name holds it, made or not (a person's object waiting to be made, or refused, has no record yet but is theirs)
  const newer = freeCopyName(newerNamesOf(name, mv.to), await dbObjects(), await readRecords(RECORDS))
  if (!newer) return refuse(`every name for the version being left (${newerNamesOf(name, mv.to).join(', ')}) is taken by an earlier way back's copy: delete one, then ask again`)
  const until = new Date(Date.now() + durationMs(String(o.spec?.keepOldFor ?? '30d'))).toISOString()
  // the door shut (starts and routes read Moving as closed), and what the way back needs to finish written first, so a control layer that
  // restarts goes on with it (state going-back) from wherever it was
  await patchDbStatus(ns, name, { answered, phase: 'Moving', message: `going back to Postgres ${mv.from}: every connection is refused until it is back`, move: { ...withoutPods(mv), state: 'going-back', oldTimeline: oldRec.timeline, newerDatabase: newer, newerTimeline: d.timeline, deleteNewerAfter: until } })
  await finishMoveBack(ns, name)
}

/** Goes on with a way back (state going-back) from what it finds done: each step of backSteps, each safe to repeat. */
async function finishMoveBack(ns: string, name: string): Promise<void> {
  const t0 = Date.now()
  const o = ok(await kube('GET', dbObjectPath(ns, name)), `read ${name}`).json
  const mv: MoveStatus = o.status?.move ?? {}
  const d = recordOf(o)!
  const old = mv.oldDatabase!, newer = mv.newerDatabase!
  const doorBack = o.spec?.closed ? { phase: 'Closed' } : { phase: 'Ready' }
  try {
    const oldObj = ok(await kube('GET', dbObjectPath(ns, old)), `read ${old}`, [404])
    const newerObj = ok(await kube('GET', dbObjectPath(ns, newer)), `read ${newer}`, [404])
    const steps = backSteps({ newerObject: newerObj.status === 200, newerRecord: (await readRecords(RECORDS)).has(newer), repointed: d.timeline === mv.oldTimeline, oldCopy: oldObj.status === 200 })
    for (const step of steps) {
      leading(`move back ${ns}/${name}: ${step}`)
      if (step === 'stop') {
        // no session goes on on either side
        await stopCompute(name, true)
        await stopCompute(old, true)
      } else if (step === 'keep-newer') {
        // the version being left, kept as a database of its own, as the move kept the old one (its object first, marked as being copied)
        await makeCopyObject(ns, newer, name, mv.to!, mv.deleteNewerAfter)
        const newerRec: Db = { name: newer, namespace: ns, tenant: d.tenant, timeline: mv.newerTimeline!, parent: d.root ? d.name : d.parent, from: name, root: false, mode: 'primary', port: await claimPort(RECORDS, newer, mv.newerTimeline!, ROUTE_PORTS.first, await usedPorts()), created: new Date().toISOString(), pg: mv.to!, closed: false }
        await saveDb(newerRec, { phase: 'Ready', message: `what ${name} held on Postgres ${mv.to} when it went back to ${mv.from}, asleep: deleted after keepOldFor` })
        ok(await kube('PATCH', dbObjectPath(ns, newer), { metadata: { annotations: { [COPYING]: null } } }, 'application/merge-patch+json'), `release ${newer}`)
        await applyNames(newer)
      } else if (step === 'repoint') {
        await saveDb({ ...d, timeline: mv.oldTimeline!, pg: mv.from! })
      } else if (step === 'drop-old') {
        // the old copy's object goes without its data: its record first, so its deletion takes nothing (its timeline is the database's)
        await kube('DELETE', `/api/v1/namespaces/${NS}/configmaps/db-${old}`)
        const port = oldObj.json?.status?.record?.port
        ok(await kube('PATCH', dbObjectPath(ns, old), { metadata: { finalizers: null } }, 'application/merge-patch+json'), `release ${old}`, [404])
        ok(await kube('DELETE', dbObjectPath(ns, old)), `remove ${old}`, [404])
        await del(`/api/v1/namespaces/${DB_NS}/services/${old}`)
        // a database's pooled name is its own to remove, unless another database has that name as its own (one made before names ending in -pooled were refused)
        if (!(await getDb(`${old}${POOLED_SUFFIX}`))) await del(`/api/v1/namespaces/${DB_NS}/services/${old}${POOLED_SUFFIX}`)
        if (port) await del(`/api/v1/namespaces/${NS}/configmaps/${portClaimName(port)}`)
        for (const path of [depPath(old), `/api/v1/namespaces/${CNS}/secrets/compute-${old}`]) await del(path)
        await forgetLfcState(old)
      } else {
        // the next start makes the compute again on the old version's image, its spec written afresh
        await del(depPath(name))
        const message = `back on Postgres ${mv.from} as of the move (${mv.switchedAt ?? 'its switch'}); what was written since is in ${newer} until ${mv.deleteNewerAfter}`
        await patchDbStatus(ns, name, { ...doorBack, move: { ...withoutPods(mv), state: 'back', seconds: Math.round((Date.now() - t0) / 1000), message }, message })
        console.log(`move back ${ns}/${name}: ${message}`)
      }
    }
  } catch (e) {
    if (e instanceof NotLeading) return void console.log(String(e.message))
    // the door stays shut and the state going-back: the next pass goes on from where it stopped
    await patchDbStatus(ns, name, { message: `going back to Postgres ${mv.from}, not finished (goes on at the next pass): ${moveFailure(e).slice(0, 400)}` }).catch(() => {})
  }
}
/** Old copies whose keepOldFor is over are deleted (their data then held, as any deleted database's). */
export async function deleteOldCopies(all: any[]): Promise<void> {
  for (const o of all) {
    const mv: MoveStatus | undefined = o.status?.move
    // after a move its old copy; after a way back the version it left (kept through a later move too, until its own time)
    const kept: [string | undefined, string | undefined][] = [mv?.state === 'done' ? [mv.oldDatabase, mv.deleteOldAfter] : [undefined, undefined], [mv?.newerDatabase, mv?.deleteNewerAfter]]
    for (const [copy, after] of kept) {
      if (!copy || !after || Date.parse(after) > Date.now()) continue
      const old = all.find((x) => x.metadata.name === copy && x.metadata.namespace === o.metadata.namespace && !x.metadata.deletionTimestamp)
      if (old) { console.log(`move: ${old.metadata.namespace}/${old.metadata.name}: kept for ${o.spec?.keepOldFor ?? '30d'}, deleted`); await kube('DELETE', dbObjectPath(old.metadata.namespace, old.metadata.name)) }
    }
  }
  // a way back's copy that carries its own time (an earlier one, no longer named in its database's status): a copy is made from its
  // database (spec.parent), so a Database no way back made is never read as one
  for (const o of all) {
    const after = o.metadata.annotations?.[DELETE_AFTER]
    if (!after || !o.spec?.parent || o.metadata.deletionTimestamp || !(Date.parse(after) <= Date.now())) continue
    console.log(`move: ${o.metadata.namespace}/${o.metadata.name}: kept until ${after}, deleted`)
    await kube('DELETE', dbObjectPath(o.metadata.namespace, o.metadata.name))
  }
}
