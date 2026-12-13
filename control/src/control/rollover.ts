// Part of the control layer's program (src/control.ts says what the program is): the warm rollover. src/rollover.ts says what it is and why it never has two writers; this file does it.
// One procedure per database, run in the background of the acting layer and checkpointed in status.rollover, so a long one blocks nothing and a layer that restarts goes on (or puts it back).
import { randomBytes } from 'node:crypto'
import { readFileSync } from 'node:fs'
import { exec, type ExecDeps } from '../exec'
import { isDrill } from '../databases'
import { type Db } from '../records'
import { markOf, planStart, type StartPlan, stepIndexOf } from '../steps'
import { beforeKey, withoutComments, FAULT_ANNOTATION, isStandbyPod, quietFrom, QUIET_SQL, ROLL_LABEL, type RolloverStatus, rolloverActive, rolloverVerdict, type RolloverVerdict, staleReason, standbyKey, UNLOGGED_SQL } from '../rollover'
import { COMPUTE_IMAGES, COMPUTE_MEMORY_LIMIT, COMPUTE_MEMORY_REQUEST, COMPUTE_SETTINGS_STAMP, CACHE_RULE, CNS, QUIET_HOURS, RESTART_HOURS, ROLLOVER, STEP_SETTINGS } from './config'
import { API, kube, ok, SA } from './cluster'
import { dbObjects, forgetDbs, patchDbStatus, recordOf } from './db-records'
import { adminToken, buildSpec, commitLsnOf, computePodTemplate, depPath, livePod, podReady, podsOf, sizeFor, startOf, storeSpec, withComputeLock } from './compute'
import { isStopping, recordStep, stopThroughDoor } from './database'
import { forgetAddrs, forgetClusters } from './gateway-view'
import { isLeader } from './leader'
import { bump, nodeStates } from './watch'
import { computeImageFor } from '../storage-spec'

/** The seams a test replaces: time, a psql in a pod, a call to a compute_ctl. Nothing else in this file reaches outside the cluster's API. */
export const io = {
  sleep: (ms: number) => new Promise<void>((res) => setTimeout(res, ms)),
  /** A drill's fault that ends this layer in the middle of a rollover: the other replica takes the lease and goes on from the status. */
  crash: (): void => { console.log('rollover: the drill ends this control layer here'); process.exit(1) },
  now: () => Date.now(),
  /** psql as the local superuser in a pod's compute container, the SQL on stdin: what it printed. */
  async psql(pod: string, sql: string, timeoutMs = 30_000, db = 'postgres'): Promise<string> {
    const deps: ExecDeps = { server: API, token: () => readFileSync(`${SA}/token`, 'utf8').trim(), ca: readFileSync(`${SA}/ca.crt`, 'utf8') }
    const command = ['psql', '-h', '127.0.0.1', '-U', 'cloud_admin', '-d', db, '-X', '-At', '-v', 'ON_ERROR_STOP=1', '-f', '-']
    // an exec refused before it starts is asked again for up to a minute: the operator grants exec on a standby only when it next passes over the Database, which is a few seconds after the pod exists
    let r = await exec(deps, CNS, pod, 'compute', command, sql, timeoutMs)
    for (let i = 0; i < 60 && r.code === -1 && !r.status; i++) { await io.sleep(1000); r = await exec(deps, CNS, pod, 'compute', command, sql, timeoutMs) }
    if (r.code !== 0) throw new Error((r.stderr || r.stdout).trim().slice(-300) || `psql exited ${r.code}`)
    return r.stdout
  },
  /** A call to a pod's compute_ctl, with the admin token. */
  async ctl(ip: string, method: 'GET' | 'POST', path: string, body?: unknown, timeoutMs = 30_000): Promise<{ status: number; json: any }> {
    const r = await fetch(`http://${ip}:3080${path}`, { method, headers: { authorization: `Bearer ${await adminToken()}`, ...(body === undefined ? {} : { 'content-type': 'application/json' }) }, body: body === undefined ? undefined : JSON.stringify(body), signal: AbortSignal.timeout(timeoutMs) })
    const text = await r.text()
    let json: any = {}
    try { json = text ? JSON.parse(text) : {} } catch { json = { raw: text.slice(0, 200) } }
    return { status: r.status, json }
  },
}

/** How long the door is shut before the old compute is stopped: longer than the gateways' and this layer's caches of the addresses (1 s each), so that no connection is handed the old compute after it. */
export const ROLLOVER_SETTLE_MS = Number(process.env['ROLLOVER_SETTLE_MS'] ?? '2000')
/** How long the standby may take to be running and caught up (an image to pull, a machine to place it on) before the rollover is put back. */
const STANDBY_WAIT_MS = Number(process.env['ROLLOVER_STANDBY_WAIT_MS'] ?? '300000')
/** How long the standby may take, once promoted, to be Ready. */
const PROMOTED_WAIT_MS = Number(process.env['ROLLOVER_PROMOTED_WAIT_MS'] ?? '60000')
/** How far behind the safekeepers' commit position a standby may be at the switch: its promotion waits for the log up to the old compute's last position, 20 s at most. */
const MAX_LAG_BYTES = 8 * 1024 * 1024
const MOVE_DONE = ['done', 'failed', 'back', 'refused']
export const rolloversRunning = new Map<string, Promise<void>>()
/** The machines the rollovers this layer runs hold now (a second line of the guard: status.rollover.nodes is the one every layer reads). */
const holding = new Map<string, string[]>()
const keyOf = (ns: string, name: string) => `${ns}/${name}`
const lsnNum = (l: string): bigint => { const [a, b] = l.split('/'); return BigInt(`0x${a}`) * 2n ** 32n + BigInt(`0x${b}`) }
const lsnText = (n: bigint): string => `${(n >> 32n).toString(16).toUpperCase()}/${(n & 0xffffffffn).toString(16).toUpperCase()}`
const isoNow = () => new Date(io.now()).toISOString()
class PutOff extends Error { constructor(msg: string, readonly failure = false) { super(msg) } }
/** The rollover took the stop of its own database: the compute it was making is gone. */
class Gone extends Error {}

/** The machines other rollovers hold: every Database's status (read by every layer) and what this layer is running. */
export function busyNodes(objects: any[], except?: string): Set<string> {
  const out = new Set<string>()
  for (const o of objects) { if (o.metadata.name !== except && rolloverActive(o.status?.rollover)) for (const n of o.status.rollover.nodes ?? []) out.add(String(n)) }
  for (const [k, nodes] of holding) if (!except || !k.endsWith(`/${except}`)) for (const n of nodes) out.add(n)
  return out
}

/** The step the owner's range or size gives, by the rules of a start that held nothing: the floor of what the compute should run in. */
export function ownersStepIndex(o: any): number {
  const plan = planStart({ spec: o.spec, platform: { request: COMPUTE_MEMORY_REQUEST, limit: COMPUTE_MEMORY_LIMIT }, settings: STEP_SETTINGS, cache: CACHE_RULE, now: 0 })
  return stepIndexOf(plan.mark, STEP_SETTINGS)
}

/** What a database that is awake asks of a rollover now (its verdict), from what is in its object and its pod. */
export function verdictFor(o: any, pod: any, objects: any[], now = io.now()): RolloverVerdict {
  const d = recordOf(o)
  const stamp = { image: d ? computeImageFor(d.pg, COMPUTE_IMAGES) : '', stamp: COMPUTE_SETTINGS_STAMP }
  const asked = typeof o.spec?.requests?.rollover === 'string' && o.spec.requests.rollover !== (o.status?.answered?.rollover ?? '')
  return rolloverVerdict({
    now, settings: ROLLOVER, quiet: QUIET_HOURS, restartHours: RESTART_HOURS, status: o.status?.rollover, command: asked,
    stepUp: ownersStepIndex(o) > stepIndexOf(markOf(pod), STEP_SETTINGS),
    stale: stamp.image ? staleReason(pod, stamp) : null,
    busyNodes: busyNodes(objects, String(o.metadata.name)), node: pod?.spec?.nodeName,
  })
}

/** Whether a database is one a rollover is for: a primary that is awake and serving, not closed, not deleted, not stopping, not being moved. */
function rollable(o: any, pod: any): boolean {
  const d = recordOf(o)
  if (!d || d.mode !== 'primary' || d.closed || o.metadata.deletionTimestamp || isStopping(o)) return false
  const mv = o.status?.move?.state
  if (mv && !MOVE_DONE.includes(mv)) return false
  return !!pod && podReady(pod) && !!pod.status?.podIP && !pod.metadata.deletionTimestamp && !nodeStates.get(pod.spec?.nodeName)?.dead
}

const patchStatus = (o: { metadata: { namespace: string; name: string } }, r: Record<string, unknown>) => patchDbStatus(o.metadata.namespace, o.metadata.name, { rollover: r })
const hex = () => randomBytes(6).toString('hex')

/** The loop: for each database, its rollover goes on if one is under way, or starts if the facts say so. Only the acting layer. */
export async function reconcileRollovers(): Promise<void> {
  if (!isLeader) return
  const objects = await dbObjects()
  const pods = await listPods()
  for (const o of objects) {
    const name = String(o.metadata.name), key = keyOf(o.metadata.namespace, name)
    if (rolloversRunning.has(key)) continue
    const r: RolloverStatus | undefined = o.status?.rollover
    if (rolloverActive(r)) { start(key, resumeRollover(o).catch((e) => console.log(`rollover ${key}: ${e}`))); continue }
    const mine = pods.filter((p) => p.metadata.labels?.compute === name && !p.metadata.deletionTimestamp && !isStandbyPod(p, r)).sort((a, b) => (a.metadata.creationTimestamp < b.metadata.creationTimestamp ? 1 : -1))
    const pod = mine[0]
    if (!rollable(o, pod)) continue
    const v = verdictFor(o, pod, objects)
    try {
      if (v.kind === 'start') start(key, rollOver(o, pod, v).catch((e) => console.log(`rollover ${key}: ${e}`)))
      else if (v.kind === 'wait' || v.kind === 'stopped') await noteWaiting(o, v)
    } catch (e) { console.log(`rollover ${key}: ${e}`) }
  }
}
const listPods = async () => ok(await kube('GET', `/api/v1/namespaces/${CNS}/pods?labelSelector=app%3Dpeat-compute`), 'list pods').json.items as any[]
function start(key: string, p: Promise<void>) { rolloversRunning.set(key, p); void p.finally(() => rolloversRunning.delete(key)) }
/** Says in the status that a rollover waits (and why), once per change of reason. */
async function noteWaiting(o: any, v: Extract<RolloverVerdict, { kind: 'wait' | 'stopped' }>): Promise<void> {
  const r: RolloverStatus = o.status?.rollover ?? {}
  if (v.kind === 'stopped') { if (r.phase !== 'stopped' || r.message !== v.message) await patchStatus(o, { phase: 'stopped', message: v.message }); return }
  if (!v.message) { if (r.staleSince) await patchStatus(o, { staleSince: null }); return }
  const phase = r.phase === 'failed' || r.phase === 'stopped' ? r.phase : 'waiting'
  if (r.message === v.message && r.phase === phase && (v.staleSince === undefined || r.staleSince)) return
  await patchStatus(o, { phase, message: v.message, ...(v.staleSince !== undefined ? { staleSince: new Date(v.staleSince).toISOString() } : {}) })
}

// ---- the rollover itself
interface Ctx { ns: string; name: string; id: string; d: Db; old: string; oldIP: string; plan: StartPlan; oldStopped: boolean; standby?: string; standbyIP?: string; sessions: number; oldMax: number; cache?: string; note?: string; fault?: string; doorAt?: number; cfg?: { spec: any; compute_ctl_config: any }; unlogged?: number }

/** The Deployment of a compute, with what it was before the rollover patched it (kept in the compute's Secret so that a restart of this layer can put it back). */
async function patchDeployment(name: string, ops: object[]): Promise<void> { ok(await kube('PATCH', depPath(name), ops, 'application/json-patch+json'), `patch compute-${name}`) }

export async function rollOver(o: any, pod: any, v: Extract<RolloverVerdict, { kind: 'start' }>): Promise<void> {
  const ns = String(o.metadata.namespace), name = String(o.metadata.name), key = keyOf(ns, name)
  const d = recordOf(o)
  if (!d) return
  // a release's stale compute with no session is left: it takes the new settings when it wakes (no cache to lose, no session to cut)
  const id = `r-${hex()}`
  const oldPod = String(pod.metadata.name), node = String(pod.spec.nodeName)
  const fails = v.resetFailures ? 0 : (o.status?.rollover?.failures ?? 0)
  const since = v.resetFailures ? undefined : o.status?.rollover?.failuresSince
  holding.set(key, [node])
  const ctx: Ctx = { ns, name, id, d, old: oldPod, oldIP: String(pod.status.podIP), plan: undefined as unknown as StartPlan, oldStopped: false, sessions: 0, oldMax: Number(o.status?.step?.maxConnections) || 0, fault: isDrill(o) ? o.metadata.annotations?.[FAULT_ANNOTATION] : undefined }
  try {
    await patchDbStatus(ns, name, {
      rollover: { id, kind: v.trigger, why: v.why, phase: 'preparing', oldPod, standbyPod: null, pods: [oldPod], nodes: [node], message: 'making the standby', startedAt: isoNow(), switchedAt: null, putOffUntil: null, failures: fails || null, failuresSince: since ?? null, staleSince: null },
      ...(v.trigger === 'command' ? { answered: { rollover: o.spec.requests.rollover } } : {}),
    })
    forgetDbs()
    if (v.trigger === 'release' && quietFrom(await io.psql(oldPod, QUIET_SQL).catch(() => ''))?.sessions === 0) throw new PutOff('no session is open: it takes the new settings when it next wakes')
    await prepare(ctx, pod)
    await switchOver(ctx)
    await finish(ctx)
  } catch (e) {
    await putBack(ctx, e)
  } finally {
    holding.delete(key)
  }
}

/** The standby: its spec, its pod (a pod of the same Deployment, made from a template with the rollover's label), and its cache. */
async function prepare(c: Ctx, oldPod: any): Promise<void> {
  const { ns, name, id, d } = c
  // the step it goes to: the one a start takes now (its owner's size, what it held), never below the step it runs in (a rollover does not shrink a running compute)
  const plan = await sizeFor(d)
  c.plan = plan
  const standbySpec = await buildSpec(d, startOf(plan), 'replica', true)
  const dep = ok(await kube('GET', depPath(name)), `read compute-${name}`).json
  if (dep.spec.replicas !== 1) throw new Gone('its compute was stopped')
  const before = { template: dep.spec.template, strategy: dep.spec.strategy }
  // both are kept before the Deployment is touched: the standby's spec under its own key (the hooks and the cache follow write the key `config.json` alone, so the primary is never handed it), and the Deployment as it was
  ok(await kube('PATCH', `/api/v1/namespaces/${CNS}/secrets/compute-${name}`, { stringData: { [standbyKey(id)]: JSON.stringify(standbySpec), [beforeKey(id)]: JSON.stringify(before) } }, 'application/merge-patch+json'), 'store the standby spec')
  await patchDeployment(name, [
    { op: 'replace', path: '/spec/template', value: computePodTemplate(d, plan, false, id) },
    { op: 'replace', path: '/spec/strategy', value: { type: 'RollingUpdate', rollingUpdate: { maxSurge: 1, maxUnavailable: 0 } } },
  ])
  // the standby's pod
  const t0 = io.now()
  // a drill's standby that is held back is given up on sooner, so that the drill does not wait five minutes for what it knows will not come
  const waitMs = c.fault === 'standby-stuck' ? Math.min(STANDBY_WAIT_MS, 40_000) : STANDBY_WAIT_MS
  let standby: any
  for (;;) {
    await assertServing(c)
    standby = (await podsOf(name)).find((p) => p.metadata.labels?.[ROLL_LABEL] === id && !p.metadata.deletionTimestamp)
    if (standby?.status?.podIP && standby.status.phase === 'Running') {
      const st = await io.ctl(standby.status.podIP, 'GET', '/status', undefined, 5000).catch(() => null)
      if (st?.status === 200 && st.json.status === 'running') break
    }
    if (io.now() - t0 > waitMs) throw new PutOff(`the standby was not running in ${Math.round(waitMs / 1000)} s${standby?.status?.conditions?.some((x: any) => x.reason === 'Unschedulable') ? ' (no machine has room for it beside the compute)' : ''}`, true)
    await io.sleep(1000)
  }
  c.standby = String(standby.metadata.name)
  c.standbyIP = String(standby.status.podIP)
  const node = String(standby.spec.nodeName)
  const others = busyNodes(await dbObjects(), name)
  if (others.has(node)) throw new PutOff(`the standby was placed on ${node}, which another rollover is using`)
  holding.set(keyOf(ns, name), [String(oldPod.spec.nodeName), node])
  if (c.fault === 'crash-preparing') io.crash()
  await patchStatus({ metadata: { namespace: ns, name } }, { standbyPod: c.standby, pods: [c.old, c.standby], nodes: [String(oldPod.spec.nodeName), node], message: 'the standby is running: carrying the cache and waiting for a quiet moment' })
  forgetDbs()
  // promote wants a prewarm tried first (compute_ctl refuses a standby that has not tried it): with no endpoint storage in the spec it fails at once, which promote accepts
  await io.ctl(standby.status.podIP, 'POST', '/lfc/prewarm', undefined, 10_000).catch(() => undefined)
  c.cache = await carryCache(c.old, c.standby).catch((e) => `the cache was not carried: ${String(e.message ?? e).slice(0, 160)}`)
}
/** The pages the old compute's local cache holds, read again by the standby from the pageserver, so that the new compute does not start cold. Best effort: a cache that cannot be carried is said, and the rollover goes on. */
async function carryCache(old: string, standby: string): Promise<string> {
  const state = (await io.psql(old, "select translate(encode(neon.get_local_cache_state(), 'base64'), E'\\n', '')", 60_000)).trim()
  if (!state) return 'the old compute had no cache to carry'
  if (state.length > 24 * 1024 * 1024) return 'its cache list was too large to carry'
  await io.psql(standby, `select neon.prewarm_local_cache(decode('${state}', 'base64'), 4)`, 60_000)
  // the pages are read by workers in the background: waited for, a minute at most
  const t0 = io.now()
  let info = ''
  while (io.now() - t0 < 60_000) {
    info = (await io.psql(standby, 'select total_pages, prewarmed_pages, skipped_pages, active_workers from neon.get_prewarm_info()').catch(() => '')).trim()
    const [total, warmed, skipped, workers] = info.split('|').map(Number)
    if (info && (workers === 0 || (total !== undefined && warmed !== undefined && skipped !== undefined && warmed + skipped >= total))) return `${warmed} of ${total} pages carried (${skipped} skipped) in ${Math.round((io.now() - t0) / 100) / 10} s`
    await io.sleep(500)
  }
  return `still carrying after 60 s (${info})`
}

/** The rollover goes on only while its database's compute is there: a stop (a person's, the gateways' idle sleep) ends it, and so does the loss of the lease. */
async function assertServing(c: Ctx): Promise<void> {
  const dep = await kube('GET', depPath(c.name))
  if (dep.status !== 200 || dep.json.spec.replicas !== 1) throw new Gone('its compute was stopped meanwhile')
  if (!isLeader) throw new Gone('this layer is no longer the acting one: the acting layer goes on')
}
/** How far the standby's log is behind the safekeepers' commit position, in bytes; null when either is not known. */
async function lagOf(c: Ctx): Promise<number | null> {
  const commit = await commitLsnOf(c.d).catch(() => null)
  const replay = (await io.psql(c.standby!, 'select pg_last_wal_replay_lsn()').catch(() => '')).trim()
  if (!commit || !/^[0-9A-F]+\/[0-9A-F]+$/i.test(replay)) return null
  const behind = lsnNum(commit) - lsnNum(replay)
  return behind > 0n ? Number(behind) : 0
}

/** The switch: wait for a quiet moment, shut the door, stop the old compute, promote the standby at the position the old one stopped at, and wait for it to be Ready. */
async function switchOver(c: Ctx): Promise<void> {
  const { ns, name, d } = c
  const t0 = io.now()
  let q: { sessions: number; oldestMs: number } | null = null
  let lag: number | null = null
  for (;;) {
    await assertServing(c)
    q = quietFrom(await io.psql(c.old, QUIET_SQL).catch(() => ''))
    lag = await lagOf(c)
    if (q && q.oldestMs <= ROLLOVER.longTransactionMs && lag !== null && lag <= MAX_LAG_BYTES) break
    if (io.now() - t0 > ROLLOVER.waitMs) throw new PutOff(q && q.oldestMs > ROLLOVER.longTransactionMs ? `a transaction has been open for ${Math.round(q.oldestMs / 1000)} s: no moment to switch in ${Math.round(ROLLOVER.waitMs / 1000)} s` : `the standby is not caught up (${lag === null ? 'unknown' : `${lag} bytes behind`})`)
    await io.sleep(1000)
  }
  c.sessions = q.sessions
  c.unlogged = Number((await io.psql(c.old, UNLOGGED_SQL, 15_000, 'app').catch(() => '0')).trim()) || 0
  // the door: no address is handed for the database while it switches (a connection waits at the gateway, as for a database that starts), and no hook touches its computes
  await patchStatus({ metadata: { namespace: ns, name } }, { phase: 'switching', switchedAt: isoNow(), message: 'switching: the old compute is being stopped and the standby promoted' })
  forgetDbs(); forgetAddrs(); forgetClusters()
  c.doorAt = io.now()
  await io.sleep(ROLLOVER_SETTLE_MS)
  // the old compute is stopped before the new one writes: Postgres shuts down, then the safekeepers elect at a higher term (which fences it for good) and the position it flushed is answered
  let term = await io.ctl(c.oldIP, 'POST', '/terminate', undefined, 60_000).catch((e) => ({ status: 0, json: { error: String(e) } }))
  if (term.status !== 200 && term.status !== 201) {
    const st = await io.ctl(c.oldIP, 'GET', '/status', undefined, 5000).catch(() => null)
    if (st?.status === 200 && st.json.status === 'running') throw new PutOff(`the old compute would not stop: ${JSON.stringify(term.json).slice(0, 120)}`, true)
    // it is stopping or gone: asked again for the position (a stopped compute answers it again)
    term = await io.ctl(c.oldIP, 'POST', '/terminate', undefined, 60_000).catch((e) => ({ status: 0, json: { error: String(e) } }))
  }
  c.oldStopped = true
  if (c.fault === 'crash-after-terminate') io.crash()
  const lsn: string | null = typeof term.json?.lsn === 'string' && /^[0-9A-F]+\/[0-9A-F]+$/i.test(term.json.lsn) ? term.json.lsn : await commitLsnOf(d).catch(() => null)
  if (!lsn) throw new Error(`the old compute stopped, but no log position of it is known (terminate answered ${term.status} ${JSON.stringify(term.json).slice(0, 120)})`)
  const cfg = await buildSpec(d, startOf(c.plan), 'primary')
  c.cfg = cfg
  const promoted = { ...cfg.spec, cluster: { ...cfg.spec.cluster, postgresql_conf: withoutComments(String(cfg.spec.cluster.postgresql_conf)) } }
  // a drill's fault: a position far past what the standby can reach, so that its promotion gives up (after the 20 s it waits)
  const asked = c.fault === 'promote' ? lsnText(lsnNum(lsn) + 2n ** 40n) : lsn
  const pr = await io.ctl(c.standbyIP!, 'POST', '/promote', { spec: promoted, wal_flush_lsn: asked }, 60_000).catch((e) => ({ status: 0, json: { error: String(e) } }))
  if (pr.status !== 200) {
    // compute_ctl's promotion ends by applying the new spec, and that last step has panicked in every build read (it blocks on the async runtime it runs in) AFTER Postgres was promoted and elected at its new
    // term. So a failed answer is not taken for a failed promotion: the standby is asked whether it is now a writable primary, and when it is, the spec is applied by /configure, which runs that step where it can.
    const up = (await io.psql(c.standby!, "select (not pg_is_in_recovery() and current_setting('transaction_read_only') = 'off')::int", 15_000).catch(() => '')).trim() === '1'
    if (!up) throw new Error(`the standby was not promoted: ${pr.status} ${JSON.stringify(pr.json).slice(0, 200)}`)
    const conf = await io.ctl(c.standbyIP!, 'POST', '/configure', { ...cfg, spec: { ...cfg.spec, skip_pg_catalog_updates: true } }, 30_000).catch((e) => ({ status: 0, json: { error: String(e) } }))
    if (conf.status !== 200) throw new Error(`the standby was promoted but its spec was not applied: ${conf.status} ${JSON.stringify(conf.json).slice(0, 200)}`)
    c.note = `compute_ctl's promotion ended in its reconfigure step (${JSON.stringify(pr.json).slice(0, 80)}): the spec was applied by /configure`
  }
  const t1 = io.now()
  for (;;) {
    const p = (await podsOf(name)).find((x) => x.metadata.name === c.standby)
    if (p && podReady(p)) return
    if (io.now() - t1 > PROMOTED_WAIT_MS) throw new Error(`the promoted standby was not Ready in ${Math.round(PROMOTED_WAIT_MS / 1000)} s`)
    await io.sleep(250)
  }
}

/** The standby serves: its spec is the stored one, the status says so, the Deployment is as it was but for the template, and the replicas a higher connection limit leaves below their primary's are woken on it. */
async function finish(c: Ctx): Promise<void> {
  const { ns, name, d } = c
  // the stored spec is the new compute's (a pod of this template that starts again reads it, a hook posts it), written before the status that opens the door
  await withComputeLock(name, async () => { if (!(await storeSpec(name, c.cfg))) throw new Error('the promoted compute serves, but its spec could not be stored') })
  const gap = c.doorAt ? io.now() - c.doorAt : undefined
  await patchStatus({ metadata: { namespace: ns, name } }, {
    phase: 'done', completed: c.id, message: `rolled over to ${c.standby}: ${c.cache ?? 'its cache was not carried'}${c.note ? `; ${c.note}` : ''}${c.unlogged ? `; ${c.unlogged} unlogged table(s) came up empty, as they do after any restart` : ''}`,
    pods: null, nodes: null, ...(gap !== undefined ? { gapMs: gap } : {}), sessionsCut: c.sessions, ...(c.cache ? { cache: c.cache } : {}), failures: null, failuresSince: null, putOffUntil: null, staleSince: null,
  })
  forgetDbs(); forgetAddrs(); forgetClusters()
  // the Deployment as every compute has it (one pod may go before another comes), and the Secret without the rollover's keys
  await patchDeployment(name, [{ op: 'replace', path: '/spec/strategy', value: { type: 'RollingUpdate', rollingUpdate: { maxSurge: 1, maxUnavailable: 1 } } }]).catch((e) => console.log(`rollover ${ns}/${name}: strategy: ${e}`))
  await kube('PATCH', `/api/v1/namespaces/${CNS}/secrets/compute-${name}`, { data: { [standbyKey(c.id)]: null, [beforeKey(c.id)]: null } }, 'application/merge-patch+json').catch(() => undefined)
  await recordStep(d, c.plan)
  bump('rollovers_total')
  console.log(`rollover ${ns}/${name}: ${c.old} replaced by ${c.standby} in ${gap ?? '?'} ms behind the door; ${c.sessions} session(s) cut; ${c.cache ?? 'no cache note'}`)
  // a replica below its primary's connection limit stops replaying: the replicas of a primary whose limit rose are put to sleep and wake on it
  if (c.plan.maxConnections > c.oldMax && c.oldMax > 0) {
    for (const r of (await dbObjects()).filter((x) => x.spec?.replicaOf === name && x.status?.awake)) {
      console.log(`rollover ${ns}/${name}: its replica ${r.metadata.name} would sit below the new connection limit ${c.plan.maxConnections}: put to sleep, it wakes on it`)
      await stopThroughDoor(String(r.metadata.name)).catch((e) => console.log(`rollover: stop ${r.metadata.name}: ${e}`))
    }
  }
}

/** A rollover that did not end with its standby serving: the standby is removed (never to write), the Deployment is put back, and the old compute serves on or, when it had been stopped, is made again from the stored spec. */
async function putBack(c: Ctx, e: unknown): Promise<void> {
  const { ns, name, id } = c
  const msg = String((e as any)?.message ?? e).slice(0, 300)
  const gone = e instanceof Gone, putOff = e instanceof PutOff && !e.failure
  console.log(`rollover ${ns}/${name}: ${gone ? 'ended' : 'put back'}: ${msg}${c.oldStopped ? ' (the old compute had been stopped: a new one is made from the stored spec)' : ''}`)
  await cleanup(c).catch((x) => console.log(`rollover ${ns}/${name}: cleanup: ${x}`))
  const obj = (await dbObjects()).find((o) => o.metadata.name === name)
  const r: RolloverStatus = obj?.status?.rollover ?? {}
  const failed = !gone && !putOff
  const day = Date.parse(String(r.failuresSince ?? ''))
  const fresh = !Number.isFinite(day) || io.now() - day >= 86_400_000
  const failures = (failed ? ((fresh ? 0 : r.failures ?? 0) + 1) : (fresh ? 0 : r.failures ?? 0))
  if (failed) bump('rollover_failures_total')
  await patchStatus({ metadata: { namespace: ns, name } }, {
    phase: failed ? 'failed' : gone ? 'failed' : 'waiting', message: failed ? (c.oldStopped ? `failed after the old compute was stopped, so a new one was made from the stored spec (a cold start): ${msg}` : `failed, put back: ${msg}`) : gone ? `ended: ${msg}` : `put off: ${msg}`, pods: null, nodes: null, standbyPod: null,
    ...(putOff ? { putOffUntil: new Date(io.now() + ROLLOVER.putOffMs).toISOString() } : failed ? { putOffUntil: new Date(io.now() + ROLLOVER.putOffMs).toISOString() } : {}),
    failures: failures || null, failuresSince: failures ? (fresh ? isoNow() : r.failuresSince ?? isoNow()) : null,
  }).catch(() => undefined)
  forgetDbs(); forgetAddrs(); forgetClusters()
  void id
}
/** Takes back what a rollover made: its standby, the Deployment's template and strategy (kept in the Secret before they were patched), the old compute when it had been stopped, the keys. Every step tolerates being done already. */
async function cleanup(c: Ctx): Promise<void> {
  const { name, id } = c
  const sec = await kube('GET', `/api/v1/namespaces/${CNS}/secrets/compute-${name}`)
  const raw = sec.status === 200 ? sec.json.data?.[beforeKey(id)] : undefined
  const dep = await kube('GET', depPath(name))
  // the Deployment as it was: the standby's ReplicaSet is scaled down by the Deployment's own controller
  if (raw && dep.status === 200 && dep.json.spec?.template?.metadata?.labels?.[ROLL_LABEL] === id) {
    const before = JSON.parse(Buffer.from(raw, 'base64').toString())
    await patchDeployment(name, [{ op: 'replace', path: '/spec/template', value: before.template }, { op: 'replace', path: '/spec/strategy', value: before.strategy }])
  }
  // the standby never serves: removed at once, and waited for before a new compute is made, so that two never run
  for (const p of (await podsOf(name)).filter((x) => x.metadata.labels?.[ROLL_LABEL] === id && x.metadata.name !== c.old)) await kube('DELETE', `/api/v1/namespaces/${CNS}/pods/${p.metadata.name}`, { gracePeriodSeconds: 0 })
  for (let i = 0; i < 20; i++) { if (!(await podsOf(name)).some((x) => x.metadata.labels?.[ROLL_LABEL] === id && x.metadata.name !== c.old)) break; await io.sleep(1000) }
  // the old compute was stopped: its pod ends and the Deployment makes the next one from the stored spec (what every replacement did before)
  if (c.oldStopped) await kube('DELETE', `/api/v1/namespaces/${CNS}/pods/${c.old}`, { gracePeriodSeconds: 0 })
  if (sec.status === 200) await kube('PATCH', `/api/v1/namespaces/${CNS}/secrets/compute-${name}`, { data: { [standbyKey(id)]: null, [beforeKey(id)]: null } }, 'application/merge-patch+json')
}

/**
 * A rollover found under way by a layer that did not start it (the acting layer restarted, or another took the lease). Before the switch it is put back (the old compute serves, nothing was touched). In the switch: if the
 * standby serves, it is finished; if the old compute still runs it is put back; else the old compute had been stopped and a new one is made from the stored spec.
 */
export async function resumeRollover(o: any): Promise<void> {
  const ns = String(o.metadata.namespace), name = String(o.metadata.name), r: RolloverStatus = o.status.rollover
  const d = recordOf(o)
  if (!d || !r.id || !r.oldPod) return
  const key = keyOf(ns, name)
  holding.set(key, r.nodes ?? [])
  const ctx: Ctx = { ns, name, id: r.id, d, old: r.oldPod, oldIP: '', plan: undefined as unknown as StartPlan, oldStopped: false, sessions: 0, oldMax: 0, standby: r.standbyPod }
  try {
    const pods = await podsOf(name)
    const standby = pods.find((p) => p.metadata.labels?.[ROLL_LABEL] === r.id && p.metadata.name !== r.oldPod && !p.metadata.deletionTimestamp)
    const oldPod = pods.find((p) => p.metadata.name === r.oldPod && !p.metadata.deletionTimestamp)
    ctx.oldIP = String(oldPod?.status?.podIP ?? '')
    if (r.phase === 'preparing') throw new PutOff('the control layer was restarted while the standby was being made: put back')
    // switching
    const old = ctx.oldIP ? await io.ctl(ctx.oldIP, 'GET', '/status', undefined, 5000).catch(() => null) : null
    const oldRuns = old?.status === 200 && old.json.status === 'running'
    if (oldRuns) throw new PutOff('the control layer was restarted during the switch, before the old compute was stopped: put back')
    ctx.oldStopped = true
    if (standby && podReady(standby)) {
      // the standby serves (promoted): its spec is the stored one
      ctx.standby = String(standby.metadata.name)
      ctx.plan = await sizeFor(d)
      ctx.cfg = await buildSpec(d, startOf(ctx.plan), 'primary')
      ctx.oldMax = 0
      await finish(ctx)
      return
    }
    throw new Error('the control layer was restarted during the switch, after the old compute was stopped and before the standby served')
  } catch (e) {
    await putBack(ctx, e)
  } finally { holding.delete(key) }
}
