// Part of the control layer's program (src/control.ts says what the program is): the Database objects acted on, and a database recovered under its own name.
import { claimPort, dbObjectPath, endMaking, hold, purgeHeld, readRecords, unfinishedMake, writeRecord } from '../records'
import { COPYING, databaseAction, FINALIZER, LOGIN_WAIT, READY_ASLEEP, requestId } from '../databases'
import { MOVE_TARGET_LABEL, type MoveStatus } from '../move'
import { rolloverOwns } from '../rollover'
import { autoscaleOf, desiredMemory, growNow, scaledRequest, liveResize, mi, quantityBytes, resizeMissing, resizeNote, type ScaleState, scaleStep } from '../usage'
import { cacheCeilingMb, type HeldState, heldNeed, heldSample, markOf, ownWithStep, readBytes, readsCounted, scaleBounds, stepFloor, stepIndexOf, stepRequest, wholeHeld } from '../steps'
import { bytesPast, CONTROLLER_ASK_MS, controllerWait, type MemberProbe, ownMemberProbe, readReachesAt, refusedForMemory, recoverDecision, recoverStep, type RecoveryMark, recoveryLoss, recoveryPoint, recoveryScope, timelineOwnMembers, unfinishedRepoint } from '../storage-spec'
import { CACHE_RULE, CNS, COMPUTE_MEMORY_LIMIT, COMPUTE_MEMORY_REQUEST, DB_NS, NS, STEP_SETTINGS } from './config'
import { ROUTE_PORTS } from '../route-ports'
import { apply, hex32, kube, kubeletSummary, ok, scoped, storcon } from './cluster'
import { dbObject, dbObjects, forgetDbs, getDb, listDbs, patchDbStatus, recordObjects, recordOf, RECORDS, saveDb } from './db-records'
import { depPath, followCacheToMemory, livePod, notReadyFor, podReady } from './compute'
import { applyNames, lowerStep, startCompute, stopCompute, stopThroughDoor } from './database'
import { bump } from './watch'
import { forgetPrewarmsExcept, limitPrewarm } from './lfc'
import { recoveryWaiting, replacementOpen } from './safekeepers'
import { isLeader } from './leader'
import { attachedPageserverApi, createDb, deleteDb, makeBranch, makeReplica, notDeleting, Refused, usedPorts } from './calls'
import { cleanupMove, deleteOldCopies, MOVE_STATES_DONE, movesRunning, runMove, runMoveBack, stopsRunning, WOKEN_AFTER_STOP } from './move-run'
import { dropRepoint, repointsRunning, runRepoint, settleRebuilt } from './repoint-run'

// ---- the Database objects: made, closed, opened, stopped and deleted as they ask (databaseAction, databases.ts, decides)
const finalize = (o: any) => kube('PATCH', dbObjectPath(o.metadata.namespace, o.metadata.name), { metadata: { finalizers: [...(o.metadata.finalizers ?? []), FINALIZER] } }, 'application/merge-patch+json')
const unfinalize = (o: any) => kube('PATCH', dbObjectPath(o.metadata.namespace, o.metadata.name), { metadata: { finalizers: (o.metadata.finalizers ?? []).filter((f: string) => f !== FINALIZER) } }, 'application/merge-patch+json')
const working = new Set<string>()
/** How long a close waits between refusing new starts and stopping the compute: longer than any control layer pod's cache of the records. */
const CLOSE_SETTLE_MS = 1500
/** How long a move's door waits before the source is stopped and started for the copy: longer than two of a gateway's reads of the routes (every 5 s), so every gateway whose reads go right has dropped the route. */
export const MOVE_SETTLE_MS = 12_000
export async function reconcileDatabases() {
  if (!isLeader) return
  forgetDbs()
  const all = await dbObjects()
  const recs = await readRecords(RECORDS)
  const records = new Map([...recs].map(([n, r]) => [n, r.db]))
  const busy = await replacementOpen()
  await deleteOldCopies(all).catch((e) => console.log(`move: delete old copies: ${e}`))
  for (const o of all) {
    const key = `${o.metadata.namespace}/${o.metadata.name}`
    if (working.has(key) || movesRunning.has(key) || stopsRunning.has(key) || repointsRunning.has(key)) continue
    const ns = o.metadata.namespace, name = o.metadata.name
    // a record the status holds and the platform's ConfigMaps lost is written again from the status
    const s = recordOf(o)
    if (s && !o.metadata.deletionTimestamp && !o.metadata.annotations?.[COPYING] && !recs.has(name)) await writeRecord(RECORDS, s).then(() => console.log(`database: ${key}: its record written again from its status`), (e) => console.log(`database ${key}: write its record: ${e}`))
    // a replica made before replicas had routes: its port and name Service now, so the front door reaches it by its name
    if (s && s.mode === 'replica' && !s.port && !o.metadata.deletionTimestamp && recs.has(name)) {
      await (async () => {
        const port = await claimPort(RECORDS, name, s.timeline, ROUTE_PORTS.first, await usedPorts())
        await applyNames(name, true)
        await saveDb({ ...s, port })
        console.log(`database: ${key}: a replica given its route (port ${port})`)
      })().catch((e) => console.log(`database ${key}: give the replica its route: ${e}`))
    }
    const act = databaseAction(o, all, { replacementOpen: busy, records })
    if (act.do === 'none') continue
    // a move and its way back run in the background (a copy may take long), one at a time for a database
    if (act.do === 'move' || act.do === 'moveBack') {
      const run = (act.do === 'move' ? runMove(ns, name) : runMoveBack(ns, name, act.request)).catch((e) => console.log(`move ${key}: ${e}`)).finally(() => movesRunning.delete(key))
      movesRunning.set(key, run)
      continue
    }
    // a person's stop runs in the background, as a move does (its door's settle and the pod's going take seconds the loop does not wait for);
    // answered once the compute has ended: `peat stop` returns to a database that is asleep, and a connection then wakes a fresh one
    if (act.do === 'stop') {
      const run = (async () => {
        await stopThroughDoor(name)
        // a caller that woke a fresh compute once the door opened keeps it: answered, and asleep only when no compute was started meanwhile
        const dep = await kube('GET', depPath(name)).catch(() => null)
        const woken = dep?.status === 200 && dep.json.spec?.replicas === 1
        await patchDbStatus(ns, name, { answered: { ...(o.status?.answered ?? {}), stop: act.request }, ...(woken ? { message: WOKEN_AFTER_STOP } : { awake: false, message: 'asleep: the next connection wakes it' }) })
      })().catch((e) => console.log(`database ${key}: stop: ${e}`)).finally(() => stopsRunning.delete(key))
      stopsRunning.set(key, run)
      continue
    }
    // a reset or a restore in place runs in the background too (its door's settle, a rollover it waits for); `settleRepoint` ends one a newer request met under way
    if (act.do === 'reset' || act.do === 'restore' || act.do === 'settleRepoint') {
      const request = act.do === 'reset' ? { kind: 'reset' as const, request: act.request, source: act.source } : act.do === 'restore' ? { kind: 'restore' as const, request: act.request, source: act.source, at: act.at, ...(act.preserveAs ? { preserveAs: act.preserveAs } : {}) } : null
      const run = runRepoint(ns, name, request).catch((e) => console.log(`repoint ${key}: ${e}`)).finally(() => repointsRunning.delete(key))
      repointsRunning.set(key, run)
      continue
    }
    working.add(key)
    try {
      if (act.do === 'finalize') ok(await finalize(o), `finalize ${key}`)
      else if (act.do === 'refuseRequest') await patchDbStatus(ns, name, {
        phase: o.spec?.closed ? 'Closed' : 'Ready',
        message: `${act.kind} refused: ${act.why}`,
        answered: { ...(o.status?.answered ?? {}), [act.kind]: act.request },
        repoint: { kind: act.kind, request: act.request, state: 'refused', message: act.why, source: null, at: null, fromTimeline: null, toTimeline: null, lsn: null },
      })
      else if (act.do === 'refuse') { if (o.status?.message !== act.why) await patchDbStatus(ns, name, s ? { message: act.why } : { phase: 'Failed', message: act.why }) }
      else if (act.do === 'wait') { if (o.status?.message !== act.why) await patchDbStatus(ns, name, { ...(s ? {} : { phase: 'Creating' }), message: act.why }) }
      else if (act.do === 'rebuild') {
        // the requests its spec holds now count as answered: the status that said so is gone, and a stop answered before the wipe is not
        // run again on a database a client may be using (a request not yet answered when the status went is dropped: ask again)
        // (a restore in place is answered by its id: left unanswered, the rebuilt database would be restored to that point a second time)
        const answered = Object.fromEntries(Object.entries(o.spec?.requests ?? {}).map(([k, v]) => [k, requestId(v)]).filter(([, v]) => v))
        await saveDb(recs.get(name)!.db, { ...(o.spec?.closed ? { phase: 'Closed', message: "closed: its status was written again from the platform's record of it" } : { phase: 'Ready', message: "ready: its status was written again from the platform's record of it" }), ...(Object.keys(answered).length ? { answered } : {}) })
        await endMaking(RECORDS, name).catch((e) => console.log(`database ${key}: release its claim: ${e}`))
        console.log(`database: ${key}: its status written again from its record`)
        // a reset or a restore in place that was under way when the status went is ended now, by what the record names: its request reads answered from here on, so nothing would go on with
        // its mark, and a mark left behind is a timeline switch waiting for whatever comes next
        const run = settleRebuilt(ns, name).catch((e) => console.log(`repoint ${key}: ended after its status was written again: ${e}`)).finally(() => repointsRunning.delete(key))
        repointsRunning.set(key, run)
      } else if (act.do === 'make') {
        if (o.status?.phase !== 'Failed') await patchDbStatus(ns, name, { phase: 'Creating', message: `making a ${act.kind === 'root' ? 'new database' : act.kind === 'branch' ? (act.at ? `restore of ${act.from} at ${act.at}` : `branch of ${act.from}`) : `replica of ${act.from}`}` })
        const d = act.kind === 'root' ? await createDb(name, act.pg, ns, act.throwaway) : act.kind === 'branch' ? (await makeBranch(act.from!, name, act.at, ns, act.throwaway)).db : await makeReplica(act.from!, name, ns)
        // not Ready until its login is published in its own namespace (the operator makes it Ready then, reconcile.ts): a client reads the login the moment the database says Ready
        await saveDb(d, { phase: 'Creating', message: LOGIN_WAIT, awake: false })
        await endMaking(RECORDS, name).catch((e) => console.log(`database ${key}: release its claim: ${e}`)) // the database works: a claim left behind goes with its delete
        console.log(`database: ${key} made (${act.kind}${act.from ? ` of ${act.from}` : ''})`)
      } else if (act.do === 'delete') {
        // a move under way is taken back first: its target compute, its timeline, its role
        const mv: MoveStatus | undefined = o.status?.move
        if (mv?.state && !MOVE_STATES_DONE.includes(mv.state) && mv.state !== 'going-back') await cleanupMove(ns, name, mv, `${ns}.${name}`).catch((e) => console.log(`database ${key}: clean up its move: ${e}`))
        const rec = recs.get(name)?.db
        const d = s ?? (rec && rec.namespace === ns ? rec : null)
        // a reset or a restore left under way goes with it: its unused replacement timeline, or the hold of the timeline it had already left
        // (a throwaway database that goes with no hold takes a timeline its reset had left the same way)
        await dropRepoint(name, d, !act.holdData && o.spec?.throwaway === true).catch((e) => console.log(`database ${key}: end its reset or restore: ${e}`))
        await patchDbStatus(ns, name, { phase: 'Deleting', message: 'deleting' }).catch(() => {})
        if (d) await deleteDb(d, act.holdData)
        else {
          // a make that never finished: what it made of the storage goes at once (no client had it)
          const u = await unfinishedMake(RECORDS, name, ns)
          if (u) { await hold(RECORDS, u, new Date(0)); await purgeHeld(RECORDS, await notDeleting()) }
        }
        ok(await unfinalize(o), `let ${key} go`, [404])
      } else if (act.do === 'close') {
        // closed first, so that a start from here on refuses it (a start reads the object past every cache), then the compute stops: a
        // pooled client that reconnects the moment its session ends finds the database closed, not woken
        await patchDbStatus(ns, name, { phase: 'Closed', message: 'closed: every connection is refused until it is opened' })
        await new Promise((res) => setTimeout(res, CLOSE_SETTLE_MS))
        await stopCompute(name)
        await patchDbStatus(ns, name, { awake: false })
      } else if (act.do === 'open') {
        await patchDbStatus(ns, name, { phase: 'Ready', message: READY_ASLEEP })
      }
    } catch (e) {
      console.log(`database ${key}: ${act.do}: ${e}`)
      if (act.do === 'make' && e instanceof Refused) { if (o.status?.message !== e.message) await patchDbStatus(ns, name, { phase: 'Failed', message: e.message }).catch(() => {}) }
      else if (act.do === 'make') await patchDbStatus(ns, name, { phase: 'Creating', message: `making it failed, tried again: ${String(e).slice(0, 300)}` }).catch(() => {})
    } finally { working.delete(key) }
  }
}

// ---- a database whose safekeepers no longer know its timeline, recovered under its own name (`POST /db/<name>/recover`, operator only: no caller class lists it, so only the pod's own loopback reaches it)
// After a total loss of the safekeepers the pageserver's copy is intact and no safekeeper holds the timeline. The database's record is repointed at a NEW timeline that is a branch of the old one at the pageserver's last uploaded
// record: its name, route, port, certificate and login are the same, so a client sees an outage and reconnects. The old timeline stays as the new one's ancestor and nothing in the object store is deleted (not by this code:
// the branch is made by the storage controller's ordinary create, and the old timeline is never deleted). Decisions: `recoverDecision`, `recoveryPoint`, `recoveryScope`, `recoverStep` (storage-spec.ts).
const recovering = new Set<string>()
/** The recoveries' marks of one tenant (`recovered-<old timeline>`, label `peat-recovered`), and those of its restores in place (`restored-<new timeline>`, the same label and fields: runRepoint): what a restore from before a recovery or an earlier restore, and a recovery left half way, read. */
export async function recoveryMarks(tenant: string): Promise<RecoveryMark[]> {
  const r = ok(await kube('GET', `/api/v1/namespaces/${NS}/configmaps?labelSelector=peat-recovered`), 'list recoveries')
  return (r.json.items as any[]).filter((i) => i.data?.tenant === tenant).map((i) => ({ name: i.metadata.name as string, tenant: i.data.tenant, from: i.data.from, to: i.data.to, lsn: i.data.lsn, state: i.data.state ?? '' }))
}
export async function recoverDatabase(name: string, dry: boolean): Promise<{ status: number; body: any }> {
  const refuse = (status: number, error: string, more: object = {}) => ({ status, body: { error, ...more } })
  const d = await getDb(name)
  if (!d) return refuse(404, `no database ${name}`)
  if (recovering.has(name)) return refuse(409, `a recovery of ${name} is already running on this pod`)
  recovering.add(name)
  try {
    // a call that stopped half way through the records (the primary is repointed first) is finished before anything is decided: its new timeline is known to the safekeepers, so the decision below would refuse it
    const half = unfinishedRepoint(await recoveryMarks(d.tenant), (await listDbs()).map((r) => ({ name: r.name, tenant: r.tenant, timeline: r.timeline, mode: r.mode })), { name: d.name, tenant: d.tenant, timeline: d.timeline, mode: d.mode })
    if (half) {
      if (dry) return { status: 200, body: { dry: true, finishing: half.mark.name, to: half.mark.to, repoint: half.names } }
      const all = await listDbs()
      for (const n of half.names) { await stopCompute(n, true); const r = all.find((x) => x.name === n); if (r) await saveDb({ ...r, timeline: half.mark.to }) }
      await kube('PATCH', `/api/v1/namespaces/${NS}/configmaps/${half.mark.name}`, { data: { state: 'done' } }, 'application/merge-patch+json')
      console.log(`recover: finished ${half.mark.name} for ${d.name}: ${half.names.join(', ')} repointed to ${half.mark.to}`)
      return { status: 200, body: { finished: half.mark.name, to: half.mark.to, repointed: half.names, compute: 'left asleep: the first client wakes it' } }
    }
    const list = await storcon('GET', '/control/v1/safekeeper', undefined, CONTROLLER_ASK_MS).catch(() => null)
    const back = controllerWait(list)
    if (!back.allow) return refuse(409, `${name} is not recovered: ${back.why}`, { waitingFor: back.waitingFor, retryAfterS: back.retryAfterS })
    const members = (list!.json as any[]).filter((x) => !/^decom/i.test(String(x.scheduling_policy)))
    const probes: MemberProbe[] = await Promise.all(members.map(async (x) => {
      const r = await fetch(`http://${x.host}:${x.http_port}/v1/tenant/${d.tenant}/timeline/${d.timeline}`, { headers: scoped('safekeeperdata'), signal: AbortSignal.timeout(3000) }).catch(() => null)
      return { id: x.id as number, active: x.scheduling_policy === 'Active', probe: r?.ok ? 'knows' as const : r?.status === 404 ? 'unknown' as const : 'silent' as const }
    }))
    // the timeline's own members too (the hosts its compute spec names), whatever their policy: one retired while it still held the timeline is asked if it can be (a pod that is gone cannot be)
    const spec = await kube('GET', `/api/v1/namespaces/${CNS}/secrets/compute-${d.name}`)
    const named: string[] = spec.status === 200 ? (JSON.parse(Buffer.from(spec.json.data['config.json'], 'base64').toString()).spec?.safekeeper_connstrings ?? []) : []
    for (const m of timelineOwnMembers(named, members.map((x) => String(x.host)))) {
      const r = await fetch(`http://${m.host}:7676/v1/tenant/${d.tenant}/timeline/${d.timeline}`, { headers: scoped('safekeeperdata'), signal: AbortSignal.timeout(3000) }).catch(() => null)
      const podExists = r ? true : (await kube('GET', `/api/v1/namespaces/${NS}/pods/safekeeper-w${m.id}-0`)).status === 200
      probes.push({ id: m.id, active: false, retired: true, probe: ownMemberProbe({ status: r ? r.status : null, podExists }) })
    }
    const verdict = recoverDecision({ mode: d.mode, probes, replacementOpen: await replacementOpen(), waitingFor: await recoveryWaiting(probes.filter((p) => members.some((x) => x.id === p.id)).map((p) => ({ id: p.id, active: p.active, answers: p.probe !== 'silent' }))).catch(() => undefined) })
    if (!verdict.allow) return refuse(409, `${name} is not recovered: ${verdict.why}`, { probes, ...(verdict.retryAfterS ? { retryAfterS: verdict.retryAfterS } : {}) })
    const scope = recoveryScope((await listDbs()).map((r) => ({ name: r.name, tenant: r.tenant, timeline: r.timeline, mode: r.mode })), { name: d.name, tenant: d.tenant, timeline: d.timeline, mode: d.mode })
    // an earlier call that stopped half way recorded the new timeline and the point it branches at: both are reused (the new timeline already holds that point)
    const markName = `recovered-${d.timeline}`
    const mark = await kube('GET', `/api/v1/namespaces/${NS}/configmaps/${markName}`)
    const api = await attachedPageserverApi(d.tenant)
    const psGet = (tl: string, more = '') => fetch(`${api}/v1/tenant/${d.tenant}/timeline/${tl}${more}`, { headers: scoped('pageserverapi'), signal: AbortSignal.timeout(10_000) })
    const oldInfo = await psGet(d.timeline)
    if (!oldInfo.ok) return refuse(502, `the attached pageserver does not give the timeline: ${oldInfo.status} ${(await oldInfo.text()).slice(0, 200)}`)
    const info = (await oldInfo.json()) as any
    const point = recoveryPoint(info)
    if (!point.ok) return refuse(409, `${name} is not recovered: ${point.why}`)
    let lsn = mark.status === 200 ? String(mark.json.data.lsn) : point.lsn
    let newTimeline = mark.status === 200 ? String(mark.json.data.to) : hex32()
    // the moment of the position the data reaches, when the pageserver can tell it (the commit times in its copy of the timeline); never an error: a recovery is not held up by it
    const reachesAt = await psGet(d.timeline, `/get_timestamp_of_lsn?lsn=${encodeURIComponent(lsn)}`).then(async (r) => (r.ok ? readReachesAt(await r.json().catch(() => null)) : null)).catch(() => null)
    // a recovery that resumes from its mark has its position fixed there: what the pageserver holds past THAT position is what could be lost, and a later upload would not move it
    const heldBytes = mark.status === 200 ? bytesPast(info.last_record_lsn, lsn) : point.heldBytes
    const loss = recoveryLoss({ lsn, heldBytes }, reachesAt, dry && mark.status !== 200)
    const preview = { database: name, from: d.timeline, to: newTimeline, lsn, reachesAt, loss, repoint: scope.repoint, othersOfTheTenant: scope.others, resumed: mark.status === 200 }
    if (dry) return { status: 200, body: { dry: true, ...preview } }
    const dep = await kube('GET', depPath(name))
    const awake = dep.status === 200 && dep.json.spec.replicas === 1
    for (const n of scope.repoint) await stopCompute(n, true) // a compute on the old timeline cannot be used again, and its spec must be written afresh
    if (mark.status !== 200) {
      const made = await kube('POST', `/api/v1/namespaces/${NS}/configmaps`, { apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: markName, namespace: NS, labels: { 'peat-recovered': 'true' } }, data: { database: name, tenant: d.tenant, from: d.timeline, to: newTimeline, lsn, at: new Date().toISOString(), state: 'started' } })
      // a mark already there is another call's (a second pod's, a rerun's): its timeline and position decide, so that no two timelines are made for one recovery
      if (made.status === 409) { const other = ok(await kube('GET', `/api/v1/namespaces/${NS}/configmaps/${markName}`), 'read the recovery mark').json.data; newTimeline = String(other.to); lsn = String(other.lsn) } else ok(made, 'mark the recovery')
    }
    const there = await psGet(newTimeline)
    const state: 'absent' | 'ours' | 'foreign' = there.status === 404 ? 'absent' : there.ok && ((await there.json()) as any).ancestor_timeline_id === d.timeline ? 'ours' : 'foreign'
    if (there.status !== 404 && !there.ok) return refuse(502, `the attached pageserver does not give the new timeline: ${there.status}`)
    const step = recoverStep(state)
    if (step.do === 'refuse') return refuse(409, `${name} is not recovered: ${step.why}`)
    if (step.do === 'create') ok(await storcon('POST', `/v1/tenant/${d.tenant}/timeline`, { new_timeline_id: newTimeline, ancestor_timeline_id: d.timeline, ancestor_start_lsn: lsn, pg_version: d.pg }), 'create the recovered timeline')
    // the records move only now that the new timeline exists: until then a failure leaves the name as it was
    const all = await listDbs()
    for (const n of scope.repoint) { const r = all.find((x) => x.name === n); if (r) await saveDb({ ...r, timeline: newTimeline }) }
    await kube('PATCH', `/api/v1/namespaces/${NS}/configmaps/${markName}`, { data: { state: 'done' } }, 'application/merge-patch+json')
    bump('db_recoveries_total')
    console.log(`recover: ${name} (tenant ${d.tenant}) timeline ${d.timeline} -> ${newTimeline} at ${lsn} (${reachesAt ? `the last commit at ${reachesAt}` : 'no moment known'}; everything after it is lost, how much is unknown${heldBytes > 0 ? `, at least ${heldBytes} bytes` : ''}); ${scope.repoint.join(', ')} repointed`)
    let ready = false
    if (awake) {
      await startCompute({ ...d, timeline: newTimeline })
      for (let i = 0; i < 60 && !ready; i++) { ready = podReady(await livePod(name)); if (!ready) await new Promise((res) => setTimeout(res, 1000)) }
    }
    return { status: 200, body: { ...preview, resumed: mark.status === 200, compute: awake ? (ready ? 'started and Ready' : 'started, not Ready after 60 s') : 'left asleep: the first client wakes it' } }
  } finally { recovering.delete(name) }
}

// ---- a running compute's memory, brought to what its database asks for without a restart
// A change of a Database's spec.memory, or of the platform's, reaches a compute that is awake through the pod's `resize` subresource
// (Kubernetes 1.33 or newer; stable in 1.35): the kubelet changes the container's limits where it runs, and Postgres and its sessions go
// on. The Deployment's template is left as it is (a change to it would replace the pod); it is brought current at the next wake from
// sleep (startCompute), and a pod the Deployment makes again meanwhile is resized again here. The local cache needs no word: its file is
// on disk, and its pages in memory are page cache, which the kernel gives back as the limit falls (measured 2026-11-29: a limit lowered
// to 512Mi under a 529 MB cache file, no kill). Where the cluster cannot resize a running pod the status says so, and the size is taken
// at the next start.
export const RESIZE_UNSUPPORTED = 'this cluster cannot resize a running pod (it needs Kubernetes 1.33 or newer): the new size is taken at its next start'
let resizeUnsupported = false
const resizeTried = new Map<string, number>()
// A size left to a database's use (spec.autoscale): what its compute holds is read from its machine's kubelet, and the limit follows
// it (scaleStep, usage.ts). The limit in force is the pod's own, so a control layer that restarts, or another pod that takes the
// lease, goes on from where the compute is; only the quiet time is kept here, and starts again.
export const AUTOSCALE_QUIET_MS = Number(process.env['AUTOSCALE_QUIET_S'] ?? '300') * 1000
const scaleStates = new Map<string, ScaleState>()
const nodeAddress = new Map<string, { at: number; address?: string }>()
async function addressOf(node: string): Promise<string | undefined> {
  const had = nodeAddress.get(node)
  if (had && Date.now() - had.at < 60_000) return had.address
  const n = await kube('GET', `/api/v1/nodes/${node}`)
  const address = n.status === 200 ? (n.json.status?.addresses ?? []).find((a: any) => a.type === 'InternalIP')?.address : undefined
  nodeAddress.set(node, { at: Date.now(), address })
  return address
}
// ---- what a database reads, counted by autoscale
// Each awake compute's cache says how much distinct data it has read in the last 15 minutes (Neon's working set estimate, from compute_ctl's /autoscaling_metrics); it is asked once a
// minute, in the background, and the last answer is the one the next passes use. An answer older than READS_STALE_MS (the compute stopped answering, or says none) counts for nothing: a reading
// outlives neither a cache that was turned off nor a compute that cannot be asked.
const readsSeen = new Map<string, { at: number; asking: boolean; bytes?: number; okAt?: number }>()
export const READS_EVERY_MS = 60_000
export const READS_STALE_MS = 3 * 60_000
export function readsOf(p: any): number | undefined {
  const uid = String(p.metadata?.uid ?? ''), ip = p.status?.podIP
  if (!uid || !ip || !podReady(p)) return undefined
  const had = readsSeen.get(uid)
  if (!had || (!had.asking && Date.now() - had.at >= READS_EVERY_MS)) {
    readsSeen.set(uid, { ...had, at: had?.at ?? 0, asking: true })
    void fetch(`http://${ip}:3080/autoscaling_metrics`, { signal: AbortSignal.timeout(5000) })
      .then(async (r) => (r.ok ? readBytes(await r.text()) : undefined), () => undefined)
      .then((bytes) => { const now = Date.now(); readsSeen.set(uid, bytes === undefined ? { ...readsSeen.get(uid), at: now, asking: false } : { at: now, asking: false, bytes, okAt: now }) })
  }
  const seen = readsSeen.get(uid)
  return seen?.okAt !== undefined && Date.now() - seen.okAt < READS_STALE_MS ? seen.bytes : undefined
}
// ---- what a database held, for the step its next start takes
// The most memory a compute needs for 15 minutes in a row (heldSample, steps.ts), kept in memory per pod and, once it rises, in its Database's status (`status.step.held`, with `heldAt`, the start it was
// written in), where a start reads it. Only for a compute that started in a step (its pod carries the mark) and whose status still describes that start. The `held` the status carries when a compute is Ready
// is the last awake period's, which that start has read: it is cleared then (never at the start itself: a start that fails, or a pod no machine places, would lose it), and this period's takes its place.
const heldStates = new Map<string, HeldState>()
async function noteHeld(p: any, o: any, need: number): Promise<void> {
  const mark = markOf(p), uid = String(p.metadata.uid)
  if (!mark || o.status?.step?.at !== mark.at) return
  let recorded = quantityBytes(o.status?.step?.held) ?? 0
  if (recorded > 0 && o.status.step.heldAt !== mark.at && podReady(p)) {
    await patchDbStatus(o.metadata.namespace, o.metadata.name, { step: { held: null, heldAt: null } })
    recorded = 0
  }
  const state = heldSample(heldStates.get(uid), Date.now(), need)
  heldStates.set(uid, state)
  if (!state.best) return
  const best = wholeHeld(state.best)
  if (best <= recorded || !podReady(p)) return
  await patchDbStatus(o.metadata.namespace, o.metadata.name, { step: { held: mi(best), heldAt: mark.at } })
  console.log(`database: ${o.metadata.namespace}/${o.metadata.name}: it has held ${mi(best)} for 15 minutes: its next start takes the step of that`)
}
/** The limit an autoscaled compute should have now, as its own memory setting; and what to say when it changed or could not. Null when its machine gives no reading (it keeps what it has). */
async function scaledMemory(p: any, o: any, scale: { min: number; max: number }): Promise<{ own: { request?: string; limit: string }; said?: string } | null> {
  const address = p.spec?.nodeName ? await addressOf(p.spec.nodeName) : undefined
  if (!address) return null
  const sum = await kubeletSummary(address)
  const c = (sum.pods ?? []).find((x: any) => x.podRef?.name === p.metadata.name && x.podRef?.namespace === p.metadata.namespace)?.containers?.find((x: any) => x.name === 'compute')
  const working = Number(c?.memory?.workingSetBytes)
  const limit = quantityBytes(p.spec.containers?.find((x: any) => x.name === 'compute')?.resources?.limits?.memory)
  if (!Number.isFinite(working) || limit === undefined) return null
  const free = Number(sum.node?.memory?.availableBytes)
  const mark = markOf(p)
  // the data it reads counts for a compute that started in a step (an older one is sized as it always was, so an upgrade changes no running compute), and for no more than its cache can hold:
  // its ceiling (the most of its range, within the Platform's bound), and, for what it held, no more than the limit it had
  const reads = readsCounted(mark ? readsOf(p) : undefined, cacheCeilingMb(scale.max, CACHE_RULE) * 2 ** 20, Boolean(mark))
  // the compute needs what its sessions hold or the data it reads, whichever is more: that is what the step its next start takes is taken from
  await noteHeld(p, o, heldNeed(working, reads, limit)).catch((e) => console.log(`database ${o.metadata.namespace}/${o.metadata.name}: what it held was not recorded: ${e}`))
  const step = scaleStep({ limit, working, reads, machineFree: Number.isFinite(free) ? free : undefined, now: Date.now() }, scaleBounds(scale, mark), scaleStates.get(p.metadata.uid) ?? {}, AUTOSCALE_QUIET_MS)
  scaleStates.set(p.metadata.uid, step.state)
  const own = { request: stepRequest(scaledRequest(o.spec?.memory?.request, COMPUTE_MEMORY_REQUEST, scale.min), mark), limit: mi(step.limit) }
  if (step.limit !== limit) return { own, said: `${step.limit > limit ? 'grown' : 'shrunk'} from ${mi(limit)} to ${mi(step.limit)}: ${step.why}` }
  return { own, ...(step.why ? { said: step.why } : {}) }
}
// ---- a start that no machine has the memory for: the step below
// A start the wake itself could not step down in time (`look`, control/database.ts) is taken up here: a pod that stays Pending for want of memory (the scheduler's own word, `refusedForMemory`) for
// 30 s, in a step above the first, is stopped and started again in the step below (its pod never served, so no session is lost): `status.step.cap` is one step under the one that could not be started, and
// is cleared once the compute started with it is Ready. A pod that is not Ready for any other cause (an image being pulled, a pageserver out of reach, an OOM kill) is not stepped down: a smaller step
// cannot mend it, and would keep its smaller buffer and connection limit until the database's next start.
export const STEP_DOWN_UNSCHEDULED_S = Number(process.env['STEP_DOWN_UNSCHEDULED_S'] ?? '30')
const steppingDown = new Set<string>()
/** A pod that never became Ready: it is as old as it has been not Ready (a compute that served and lost Ready is not this case). */
export const neverReady = (p: any, nowMs = Date.now()): boolean => !podReady(p) && (nowMs - Date.parse(String(p?.metadata?.creationTimestamp ?? ''))) / 1000 - notReadyFor(p, nowMs) < 15
/**
 * Starts the step-down of each pod that needs one and resolves when they are all done. The size loop does not wait for it (a stop and a start of a database take seconds, and a pass that waited would stall the
 * autoscale and the cache follow of every other database): a pod is marked as being stepped down first, so the next pass does not start it again.
 */
export function stepDownStuck(pods: any[], objects: Map<string, any>): Promise<void> {
  const work: Promise<void>[] = []
  for (const p of pods) {
    if (p.metadata.deletionTimestamp || p.metadata.labels?.[MOVE_TARGET_LABEL] === 'target') continue
    const uid = String(p.metadata.uid)
    if (steppingDown.has(uid) || stepIndexOf(markOf(p), STEP_SETTINGS) <= 0 || !neverReady(p) || !refusedForMemory(p) || notReadyFor(p) <= STEP_DOWN_UNSCHEDULED_S) continue
    const o = objects.get(String(p.metadata.labels?.compute))
    if (!o || o.metadata.deletionTimestamp || (o.status?.move?.state && !MOVE_STATES_DONE.includes(o.status.move.state))) continue
    // a rollover's standby is not a start that failed to place: it is the rollover's to judge (a standby with no room is put off there), and a step down would stop the compute that serves
    if (rolloverOwns(p, o.status?.rollover)) continue
    steppingDown.add(uid)
    work.push(stepDown(p, o).catch((e) => console.log(`database ${o.metadata.namespace}/${o.metadata.name}: its step down: ${e}`)))
  }
  for (const uid of steppingDown) if (!pods.some((p) => p.metadata.uid === uid)) steppingDown.delete(uid)
  return Promise.all(work).then(() => undefined)
}
async function stepDown(p: any, o: any): Promise<void> {
  const d = await getDb(String(o.metadata.name))
  if (!d) return
  // as the wake does: a step whose request is no smaller would not be placed either (a fixed size whose own request is larger than the step's), so it is not tried
  const lower = await lowerStep(d, [p], true)
  if (!lower) return
  await patchDbStatus(o.metadata.namespace, o.metadata.name, { step: { cap: lower.cap } })
  await stopCompute(d.name, true, false)
  await startCompute(d, { maxStep: lower.cap })
  bump('start_stepped_down_total')
  console.log(`database: ${o.metadata.namespace}/${o.metadata.name}: its compute was not placed for want of memory in ${Math.round(notReadyFor(p))} s in the memory step it started in: started again one step down (asking ${lower.request})`)
}
/** The cap a start was given is spent once the compute started with it is Ready: the next start takes the step of what the database held again. */
export async function clearSpentCap(p: any, o: any): Promise<void> {
  const mark = markOf(p)
  if (!mark || o.status?.step?.at !== mark.at || o.status.step.cap === undefined || !podReady(p)) return
  await patchDbStatus(o.metadata.namespace, o.metadata.name, { step: { cap: null } })
}
export async function reconcileSizes() {
  if (!isLeader) return
  const objects = new Map((await recordObjects()).map((o) => [String(o.metadata.name), o]))
  const allPods = ok(await kube('GET', `/api/v1/namespaces/${CNS}/pods?labelSelector=app%3Dpeat-compute`), 'list pods').json.items as any[]
  const pods = allPods
    .filter((p) => !p.metadata.deletionTimestamp && p.status?.phase === 'Running' && p.metadata.labels?.[MOVE_TARGET_LABEL] !== 'target' && !rolloverOwns(p, objects.get(String(p.metadata.labels?.compute))?.status?.rollover))
  for (const k of resizeTried.keys()) if (!pods.some((p) => k.startsWith(`${p.metadata.uid}:`))) resizeTried.delete(k)
  for (const k of scaleStates.keys()) if (!pods.some((p) => p.metadata.uid === k)) scaleStates.delete(k)
  for (const m of [heldStates, readsSeen] as Map<string, unknown>[]) for (const k of m.keys()) if (!pods.some((p) => p.metadata.uid === k)) m.delete(k)
  // a young pod's prewarm of its cache's list is held to its time (lfc.ts); in the background, and the uid of a pod that is gone is let go
  forgetPrewarmsExcept(new Set(pods.map((p) => String(p.metadata.uid))))
  for (const p of pods) void limitPrewarm(p).catch((e) => console.log(`lfc: ${p.metadata?.labels?.compute}: the prewarm look: ${e}`))
  for (const p of pods) {
    const o = objects.get(String(p.metadata.labels?.compute))
    if (!o || o.metadata.deletionTimestamp) continue
    const ns = o.metadata.namespace, name = o.metadata.name
    try {
      await clearSpentCap(p, o).catch((e) => console.log(`database ${ns}/${name}: its step cap was not cleared: ${e}`))
      const platform = { request: COMPUTE_MEMORY_REQUEST, limit: COMPUTE_MEMORY_LIMIT }
      // left to its use: the limit is the loop's own, from what the compute holds; without a reading it keeps what it has
      const scale = autoscaleOf(o.spec)
      const scaled = scale && !resizeUnsupported ? await scaledMemory(p, o, scale).catch((e) => { console.log(`database ${ns}/${name}: its use was not read: ${e}`); return null }) : null
      // its cache follows the memory it has (the kubelet's word, not the ask): a reload, in the background, so a compute that is slow to answer holds up no other. Also for an autoscaled compute with no reading this pass
      const follow = () => void followCacheToMemory(p).then((r) => {
        if (!r) return
        if (r.did === 'reloaded') { bump('cache_resizes_total'); console.log(`database: ${ns}/${name}: its cache followed its memory: ${r.from} MB to ${r.to} MB in use, by a reload`) }
        else { bump('cache_resize_failures_total'); console.log(`database: ${ns}/${name}: its cache could not follow its memory to ${r.to} MB (${r.why}): tried again within a minute`) }
      }, (e) => console.log(`database: ${ns}/${name}: its cache and its memory: ${e}`))
      if (scale && !scaled && !resizeUnsupported) { follow(); continue }
      const mark = markOf(p)
      const own = scaled ? scaled.own : scale ? { request: stepRequest(scaledRequest(o.spec?.memory?.request, COMPUTE_MEMORY_REQUEST, scale.min), mark), limit: mi(scaleBounds(scale, mark).min) } : ownWithStep(o.spec?.memory, platform, mark)
      const want = desiredMemory(own, platform)
      // a compute never goes below the step it started in while it runs: the buffer it was given does not fit in less, and a lowered size waits for the next start (an autoscaled one sits at the
      // step's bottom, whatever most the owner has set since)
      const floor = stepFloor(mark)
      const held = floor > 0 && !scale && (quantityBytes(want.limit) ?? Infinity) < floor
        ? `its new size (${want.limit}) is below the memory step it started in (${mi(floor)}, where its buffer would not fit): it takes the size at its next start (peat stop puts a database that never idles to sleep now)`
        : floor > 0 && scale && scale.max < floor ? `its most (${mi(scale.max)}) is below the memory step it started in: it stays at least ${mi(floor)} until its next start (peat stop puts a database that never idles to sleep now)` : ''
      const patch = floor > 0 && !scale && held ? null : liveResize(p, own, platform)
      if (scaled?.said && scaled.said !== o.status?.scaled) { console.log(`database: ${ns}/${name}: ${scaled.said}`); await patchDbStatus(ns, name, { scaled: scaled.said }) }
      let note = resizeNote(p)
      // one ask for a size, then the kubelet's own retries; asked again only for another size, or after a minute (a patch that failed)
      const key = `${p.metadata.uid}`, asked = `${want.request}/${want.limit}`
      if (patch && !resizeUnsupported && (resizeTried.get(`${key}:${asked}`) ?? 0) < Date.now() - 60_000) {
        resizeTried.set(`${key}:${asked}`, Date.now())
        const res = await kube('PATCH', `/api/v1/namespaces/${CNS}/pods/${p.metadata.name}/resize`, patch, 'application/json-patch+json')
        if (resizeMissing(res.status, res.json)) resizeUnsupported = true
        else if (res.status === 404) continue // the pod went between the list and the ask: nothing to say about it
        // 409/422 on the `test` of the limit: the pod's size changed since it was read (its own ask for room): decided again next pass
        else if (res.status === 422 && /testing value .* failed/i.test(String(res.json?.message ?? ''))) { resizeTried.delete(`${key}:${asked}`); continue }
        else if (res.status >= 300) note = `its new size was refused: ${String(res.json?.message ?? res.status).slice(0, 200)}`
        else { console.log(`database: ${ns}/${name}: its running compute resized to ${asked}`); note = 'its new size is being applied' }
      }
      if (patch && resizeUnsupported) note = RESIZE_UNSUPPORTED
      if (held) note = held
      follow()
      // what the pod has now (the kubelet's own word where it gives one), and why it is not what was asked
      const has = (p.status?.containerStatuses ?? []).find((c: any) => c.name === 'compute')?.resources ?? p.spec.containers?.[0]?.resources ?? {}
      const memory = { request: String(has.requests?.memory ?? ''), limit: String(has.limits?.memory ?? '') }
      const was = o.status?.memory ?? {}
      // sizedAt: the generation judged here, so that a reader who changed the spec knows this answer is about its change and not an older one
      const sizedAt = Number(o.metadata.generation ?? 0)
      if (quantityBytes(was.request) !== quantityBytes(memory.request) || quantityBytes(was.limit) !== quantityBytes(memory.limit) || (o.status?.resize ?? '') !== note || o.status?.sizedAt !== sizedAt) await patchDbStatus(ns, name, { memory, resize: note || null, sizedAt })
    } catch (e) { console.log(`database ${ns}/${name}: its size: ${e}`) }
  }
  void stepDownStuck(allPods, objects) // not waited for: see stepDownStuck
}

// ---- a compute that asks for room (`POST /compute/grow`, from its own watcher: watcherScript, usage.ts)
// Answered only to the pod itself (the caller's address is that pod's), and only for a database whose size is left to its use; the
// limit it gets is growNow's, given at once through the same resize the loop above uses. What it says it holds is its own reading, a
// moment old; the pod's limit is read here, not taken from the ask.
const growAsked = new Map<string, number>()
export async function growCompute(name: string, podName: string, held: number, callerIp: string | undefined): Promise<{ status: number; body: any }> {
  // one ask a second from an address, judged before anything is read: a compute that asks faster (a broken watcher, or a tenant's
  // code that got out of Postgres) costs the API server nothing
  const from = String(callerIp ?? '')
  if ((growAsked.get(from) ?? 0) > Date.now() - 1000) return { status: 429, body: { grown: false, why: 'asked a moment ago' } }
  growAsked.set(from, Date.now())
  if (growAsked.size > 5000) growAsked.clear()
  if (resizeUnsupported) return { status: 200, body: { grown: false, why: RESIZE_UNSUPPORTED, wait: 30 } }
  // either control pod answers (the ask comes through the Service): the change is one patch of the pod, the same from both
  const pod = await kube('GET', `/api/v1/namespaces/${CNS}/pods/${podName}`)
  if (pod.status !== 200 || pod.json.metadata?.labels?.compute !== name || pod.json.metadata?.deletionTimestamp) return { status: 404, body: { grown: false, why: 'no such compute' } }
  if (!callerIp || pod.json.status?.podIP !== callerIp.replace(/^::ffff:/, '')) return { status: 403, body: { grown: false, why: 'a compute asks for itself only' } }
  const o = await dbObject(name)
  const scale = o && !o.metadata.deletionTimestamp ? autoscaleOf(o.spec) : undefined
  // `wait`: an answer that will not be another a second from now (its size is fixed, it is at its most, its machine is full): the watcher asks again after that many seconds
  if (!o || !scale) return { status: 200, body: { grown: false, why: 'its size is fixed', wait: 30 } }
  const limit = quantityBytes(pod.json.spec.containers?.find((x: any) => x.name === 'compute')?.resources?.limits?.memory)
  if (limit === undefined || !(held > 0)) return { status: 400, body: { grown: false, why: 'no size to judge' } }
  const address = pod.json.spec?.nodeName ? await addressOf(pod.json.spec.nodeName).catch(() => undefined) : undefined
  const free = address ? Number((await kubeletSummary(address).catch(() => null))?.node?.memory?.availableBytes) : NaN
  const mark = markOf(pod.json)
  const step = growNow({ limit, held, machineFree: Number.isFinite(free) ? free : undefined }, scaleBounds(scale, mark))
  const ns = o.metadata.namespace
  if (step.limit === limit) { if (o.status?.scaled !== step.why) await patchDbStatus(ns, name, { scaled: step.why }).catch(() => {}); return { status: 200, body: { grown: false, why: step.why, wait: 30 } } }
  const patch = liveResize(pod.json, { request: stepRequest(scaledRequest(o.spec?.memory?.request, COMPUTE_MEMORY_REQUEST, scale.min), mark), limit: mi(step.limit) }, { request: COMPUTE_MEMORY_REQUEST, limit: COMPUTE_MEMORY_LIMIT })
  if (!patch) return { status: 200, body: { grown: false, why: 'it has that size' } }
  const res = await kube('PATCH', `/api/v1/namespaces/${CNS}/pods/${podName}/resize`, patch, 'application/json-patch+json')
  if (res.status >= 300) return { status: 200, body: { grown: false, why: `refused: ${String(res.json?.message ?? res.status).slice(0, 160)}` } }
  const said = `grown from ${mi(limit)} to ${mi(step.limit)} at its own asking: ${step.why}`
  console.log(`database: ${ns}/${name}: ${said}`)
  scaleStates.delete(pod.json.metadata.uid)
  void patchDbStatus(ns, name, { scaled: said }).catch(() => {})
  return { status: 200, body: { grown: true, limit: mi(step.limit) } }
}
