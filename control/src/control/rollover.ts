// Part of the control layer's program (src/control.ts says what the program is): the warm rollover. src/rollover.ts says what it is and why it never has two writers; this file does it.
// One procedure per database, run in the background of the acting layer and checkpointed in status.rollover, so a long one blocks nothing and a layer that restarts goes on (or puts it back).
import { randomBytes } from 'node:crypto'
import { readFileSync } from 'node:fs'
import { exec, type ExecDeps } from '../exec'
import { type Db, dbObjectPath } from '../records'
import { isDrill, repointPending } from '../databases'
import { markOf, planStart, type StartPlan, startedTop } from '../steps'
import { autoscaleOf, mi, quantityBytes } from '../usage'
import { allowsUnlogged, beforeKey, stepUpsToday, DATABASES_SQL, databasesFrom, BUDGET_LABEL, drainIsRemoval, drainReason, resizeStuckReason, FAULT_ENV, faultFor, isLeftoverPod, isNotCompute, platformStop, psqlCommand, quietFrom, QUIET_SQL, ROLL_LABEL, type RolloverStatus, rolloverActive, rolloverVerdict, type RolloverVerdict, staleReason, standbyKey, UNLOGGED_SQL, unloggedFrom, withoutComments } from '../rollover'
import { windowAt } from '../quiet-hours'
import { PEAT_LABEL, PEAT_LABEL_VALUE, COMPUTE_IMAGES, COMPUTE_MEMORY_LIMIT, COMPUTE_MEMORY_REQUEST, COMPUTE_SETTINGS_STAMP, CACHE_RULE, CNS, QUIET_HOURS, RESTART_HOURS, ROLLOVER, STEP_SETTINGS } from './config'
import { API, kube, ok, SA } from './cluster'
import { GROUP } from '../names'
import { dbObject, dbObjects, forgetDbs, getDb, patchDbStatus, recordOf } from './db-records'
import { adminToken, buildSpec, commitLsnOf, computePodTemplate, depPath, notReadyFor, placeableBytes, podReady, podsOf, sizeFor, startOf, storeSpec, STUCK_S, withComputeLock } from './compute'
import { isStopping, recordStep, startCompute, stopCompute, stopThroughDoor } from './database'
import { forgetAddrs, forgetClusters } from './gateway-view'
import { isLeader, leading, NotLeading } from './leader'
import { bump, nodeStates } from './watch'
import { type PauseResult, pausePools, resumePools } from './pooling'
import { computeImageFor } from '../storage-spec'
import { CARRY_ALL_CHUNKS } from '../lfc'

/** The seams a test replaces: time, a psql in a pod, a call to a compute_ctl. Nothing else in this file reaches outside the cluster's API. */
export const io = {
  sleep: (ms: number) => new Promise<void>((res) => setTimeout(res, ms)),
  /** A drill's fault that ends this layer in the middle of a rollover: the other replica takes the lease and goes on from the status. */
  crash: (): void => { console.log('rollover: the drill ends this control layer here'); process.exit(1) },
  now: () => Date.now(),
  /** How often a call made while the door is shut looks at whether the compute was stopped under it (see `unlessStopped`). */
  watchMs: 1000,
  /** psql as the local superuser in a pod's compute container, the SQL on stdin: what it printed. */
  async psql(pod: string, sql: string, timeoutMs = 30_000, db = 'postgres'): Promise<string> {
    const deps: ExecDeps = { server: API, token: () => readFileSync(`${SA}/token`, 'utf8').trim(), ca: readFileSync(`${SA}/ca.crt`, 'utf8') }
    const command = psqlCommand(db)
    // an exec refused before it starts is asked again for up to a minute: the operator grants exec on a standby only when it next passes over the Database, which is a few seconds after the pod exists
    let r = await exec(deps, CNS, pod, 'compute', command, sql, timeoutMs)
    for (let i = 0; i < 60 && r.code === -1 && !r.status; i++) { await io.sleep(1000); r = await exec(deps, CNS, pod, 'compute', command, sql, timeoutMs) }
    if (r.code !== 0) throw new Error((r.stderr || r.stdout).trim().slice(-300) || `psql exited ${r.code}`)
    return r.stdout
  },
  /** The pooled address's hold (pooling.ts): new transactions of the database wait at every gateway's pooler, running ones finish and those still running after `maxMs` are ended; and the release. Neither throws. */
  pausePool: (name: string, maxMs: number): Promise<PauseResult | null> => pausePools(name, maxMs).catch((e) => { console.log(`rollover: pause of the pooled address of ${name}: ${e}`); return null }),
  resumePool: (name: string): Promise<void> => resumePools(name).catch((e) => console.log(`rollover: resume of the pooled address of ${name}: ${e}`)),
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
/** How long the door is shut before the old compute is stopped: longer than the gateways' and this layer's caches of the addresses (1 s each), so that no connection is handed the old compute after it. */
export const ROLLOVER_SETTLE_MS = Number(process.env['ROLLOVER_SETTLE_MS'] ?? '2000')
/** How long the standby may take to be running and caught up (an image to pull, a machine to place it on) before the rollover is put back. */
const STANDBY_WAIT_MS = Number(process.env['ROLLOVER_STANDBY_WAIT_MS'] ?? '300000')
/** How long a standby the scheduler cannot place (no machine has the memory for it beside the compute) is waited for before the rollover is put off, with no failure counted. */
const UNPLACED_MS = Number(process.env['ROLLOVER_UNPLACED_MS'] ?? '30000')
/** How long the pooled address holds a database's new transactions for running ones to finish, once the moment is chosen: a transaction still running then is ended with an error (the same cut a direct connection gets). */
export const POOL_HOLD_MS = Number(process.env['ROLLOVER_POOL_HOLD_MS'] ?? '5000')
/** How long the standby may take, once promoted, to be Ready. */
const PROMOTED_WAIT_MS = Number(process.env['ROLLOVER_PROMOTED_WAIT_MS'] ?? '60000')
/** How far behind the safekeepers' commit position a standby may be at the switch: its promotion waits for the log up to the old compute's last position, 20 s at most (compute_ctl's own limit). */
const MAX_LAG_BYTES = 8 * 1024 * 1024
/** How long, with the door shut, the standby is given to come within `MAX_LAG_BYTES` before the switch is put off. */
const CATCH_UP_MS = 10_000
/** How soon a drain's rollover that was put off is tried again. */
const DRAIN_RETRY_MS = 60_000
const MOVE_DONE = ['done', 'failed', 'back', 'refused']
export const rolloversRunning = new Map<string, Promise<void>>()
/** The machines the rollovers this layer runs hold now (a second line of the guard: status.rollover.nodes is the one every layer reads). */
const holding = new Map<string, string[]>()
const keyOf = (ns: string, name: string) => `${ns}/${name}`
const lsnNum = (l: string): bigint => { const [a, b] = l.split('/'); return BigInt(`0x${a}`) * 2n ** 32n + BigInt(`0x${b}`) }
const lsnText = (n: bigint): string => `${(n >> 32n).toString(16).toUpperCase()}/${(n & 0xffffffffn).toString(16).toUpperCase()}`
const isoNow = () => new Date(io.now()).toISOString()
const LSN = /^[0-9A-F]+\/[0-9A-F]+$/i
/** A rollover that does not go on, and is tried again after the put-off (no room, no quiet moment, a check that failed, unlogged rows): it counts against nothing, and the old compute is as it was. */
class PutOff extends Error { constructor(msg: string, readonly unlogged?: number) { super(msg) } }
/** The standby was made and never ran (an image that cannot be pulled, a compute that crashes at its start): a put-off like any other, except that it counts toward the database's own stop, and never toward the platform's. */
class StandbyNeverRan extends PutOff {}
/** The rollover took the stop of its own database: the compute it was making is gone. */
class Gone extends Error {}
/** The cluster's API could not be asked whether the compute is still wanted (a 5xx, a refusal to answer too fast, no network): nothing is known, and it is never taken for a stop. A put-off where one is asked for, and nothing at all in the watch of a call under way. */
class Unreadable extends PutOff {}

/** A rollover under way that is not `except`'s: the machines it holds, when its status says it began, and whether a run of this layer is behind it. */
interface Other { nodes: Set<string>; began?: number; run: boolean }
/** When this layer's runs began: a run that never settles is seen (`warnStuck`). */
const runsBegan = new Map<string, number>()
/** The rollovers under way other than `except`'s, by `namespace/name`: every Database's status (read by every layer) and what this layer is running (which counts before any status shows it). One walk for what holds a machine and what counts toward the platform's limit. */
function othersUnderWay(objects: any[], except?: string): Map<string, Other> {
  const out = new Map<string, Other>()
  const of = (k: string): Other => { let e = out.get(k); if (!e) { e = { nodes: new Set(), run: false }; out.set(k, e) } return e }
  for (const o of objects) {
    const r: RolloverStatus | undefined = o.status?.rollover
    if (o.metadata.name === except || !rolloverActive(r)) continue
    const e = of(keyOf(o.metadata.namespace, String(o.metadata.name))), began = Date.parse(String(r?.startedAt ?? ''))
    for (const n of r!.nodes ?? []) e.nodes.add(String(n))
    if (Number.isFinite(began)) e.began = began
  }
  for (const [k, nodes] of holding) if (!except || !k.endsWith(`/${except}`)) { const e = of(k); e.run = true; for (const n of nodes) e.nodes.add(n) }
  for (const k of rolloversRunning.keys()) if (!except || !k.endsWith(`/${except}`)) of(k).run = true
  return out
}

/** The machines other rollovers hold: every Database's status (read by every layer) and what this layer is running. */
export function busyNodes(objects: any[], except?: string): Set<string> {
  return new Set([...othersUnderWay(objects, except).values()].flatMap((e) => [...e.nodes]))
}

/**
 * How many rollovers other than `except`'s are under way on the platform: every Database's status says one is (read by every layer), and this layer's own runs count at once, before any status shows them (the loop
 * starts a rollover and goes on to the next database in the same pass, with the list it read before). One rollover is one, whether its status, its run or both say so. A status that says under way for longer than a rollover can take
 * (`UNDER_WAY_MAX_MS`) and that no run of this layer is behind is a record left by a layer that is gone: it holds no one else back (one run that is behind it counts as long as it runs).
 */
export const UNDER_WAY_MAX_MS = 3_600_000
export function rolloversUnderWay(objects: any[], except?: string, now = io.now()): number {
  return [...othersUnderWay(objects, except).values()].filter((e) => e.run || e.began === undefined || now - e.began <= UNDER_WAY_MAX_MS).length
}
/** The rollovers already told as stuck: told once each, until they end. */
const stuckRunsTold = new Set<string>()
/**
 * Says, once, in the log and in the `rollover_stuck_total` counter, a run of this layer that has gone on longer than a rollover can take (it counts toward the platform's limit as long as it runs, so a run that never settles would hold
 * every automatic rollover back, unseen), and a status that says under way that no run is behind (which holds no one back past that age). Called once a pass.
 */
export function warnStuck(objects: any[], now = io.now()): void {
  const stuck = new Map<string, string>()
  for (const [k, began] of runsBegan) if (now - began > UNDER_WAY_MAX_MS) stuck.set(k, `its rollover has run for ${Math.round((now - began) / 60_000)} min, longer than one takes: it holds back every other automatic rollover on the platform until it ends (computes.rollover.concurrency)`)
  for (const [k, e] of othersUnderWay(objects)) if (!e.run && e.began !== undefined && now - e.began > UNDER_WAY_MAX_MS) stuck.set(k, `its status has said a rollover is under way for ${Math.round((now - e.began) / 60_000)} min and no run of this layer is behind it: it is no longer counted toward computes.rollover.concurrency`)
  for (const k of stuckRunsTold) if (!stuck.has(k)) stuckRunsTold.delete(k)
  for (const [k, why] of stuck) if (!stuckRunsTold.has(k)) { stuckRunsTold.add(k); bump('rollover_stuck_total'); console.log(`rollover ${k}: ${why}`) }
}

/**
 * The bottom of the step the owner's range or size gives, by the rules of a start that held nothing: the floor of what the compute should run in. It is the step a start would take (`sizeFor`): a step no machine can place is
 * not the owner's step (`placeable`, the most memory any machine gives), nor is one a start was capped below (`status.step.cap`), or a database whose size no machine holds would be rolled again and again.
 */
export function ownersStepBottom(o: any, placeable?: number, held?: number): number {
  const cap = Number.isInteger(o.status?.step?.cap) ? Number(o.status.step.cap) : undefined
  const plan = planStart({ spec: o.spec, platform: { request: COMPUTE_MEMORY_REQUEST, limit: COMPUTE_MEMORY_LIMIT }, settings: STEP_SETTINGS, cache: CACHE_RULE, now: 0, placeable, maxStep: cap, held })
  return plan.mark.bottom
}

/**
 * What the compute needed for 15 minutes in a row (the size loop's `held`, counting the data it reads) in the awake period it is running, in bytes: only what the status says was written by this compute's own start
 * (`heldAt` is its mark's `at`), never the last period's, which its start already took its step from.
 */
export function heldNow(o: any, pod: any): number | undefined {
  const mark = markOf(pod)
  return mark && o.status?.step?.heldAt === mark.at ? quantityBytes(o.status.step.held) : undefined
}
/** The growth trigger: what a database's compute needed, above the top of its step, when its owner's most allows a higher step that a machine can hold; null otherwise (the owner's own change of size is `stepUp`, not this). */
export function growthWhy(o: any, pod: any, placeable?: number): string | null {
  const mark = markOf(pod), held = heldNow(o, pod)
  if (!mark || held === undefined || !autoscaleOf(o.spec)) return null
  const top = startedTop(mark)
  if (held <= top || ownersStepBottom(o, placeable, held) < top) return null
  return `it needed ${mi(held)} for 15 minutes, above the top of its step (${mi(top)}), and its most allows a higher one`
}

/** What a database that is awake asks of a rollover now (its verdict), from what is in its object and its pod. `placeable` is the most memory a machine gives; `stop` the platform-wide stop. */
export function verdictFor(o: any, pod: any, objects: any[], now = io.now(), more: { placeable?: number; stop?: string | null; nodes?: Map<string, any> } = {}): RolloverVerdict {
  const d = recordOf(o)
  const stamp = { image: d ? computeImageFor(d.pg, COMPUTE_IMAGES) : '', stamp: COMPUTE_SETTINGS_STAMP }
  const asked = typeof o.spec?.requests?.rollover === 'string' && o.spec.requests.rollover !== (o.status?.answered?.rollover ?? '')
  return rolloverVerdict({
    now, settings: ROLLOVER, quiet: QUIET_HOURS, restartHours: RESTART_HOURS, status: o.status?.rollover, command: asked,
    // above the step the compute was started in, judged by that step's own top (its mark), never by the table of now: a change of the Platform's step width moves no running compute
    // a compute with no mark (made before marks were kept: a release older than the memory steps) has no step to be judged against: it is never rolled for one, and the stale path (the restart hours) replaces it,
    // after which it has a mark. Judged as the first step it would be rolled, at any hour, as soon as its owner's size is above 1 GiB: an upgrade would replace every such database at once
    stepUp: !!markOf(pod) && ownersStepBottom(o, more.placeable) >= startedTop(markOf(pod)),
    // a database whose need passed its step's top: the platform's switch (a drill database is stepped whatever it says)
    stepGrowth: ROLLOVER.stepUp || isDrill(o) ? growthWhy(o, pod, more.placeable) : null,
    stale: stamp.image ? staleReason(pod, stamp) : null,
    busyNodes: busyNodes(objects, String(o.metadata.name)), underWay: rolloversUnderWay(objects, String(o.metadata.name), now), node: pod?.spec?.nodeName,
    optOut: o.spec?.rollover?.automatic === false, platformStop: more.stop ?? null,
    drain: drainReason(more.nodes?.get(String(pod?.spec?.nodeName)), pod?.spec?.tolerations), drainRemoval: drainIsRemoval(more.nodes?.get(String(pod?.spec?.nodeName)), pod?.spec?.tolerations), resizeStuck: resizeStuckReason(pod),
  })
}

/**
 * What an owner reads in the `next` field of `status.step` (and `peat show`): the memory its compute needed for 15 minutes, above the top of the step it runs in, and what becomes of it: the step-up that is coming, or why none is
 * (a platform switch, its owner's opt-out, no machine that can hold the step above, its most, the hour between two automatic rollovers, quiet hours, no room for the standby, a day's step-ups used). Null when it needs no
 * more than its step's top (nothing is held back). `verdict` is the rollover verdict of the same pass.
 */
export function stepNote(o: any, pod: any, verdict: RolloverVerdict | null, placeable?: number): string | null {
  const mark = markOf(pod), held = heldNow(o, pod), scale = autoscaleOf(o.spec)
  if (!mark || held === undefined || !scale) return null
  const top = startedTop(mark)
  if (held <= top) return null
  const head = `it needed ${mi(held)} for 15 minutes, above the top of its step (${mi(top)})`
  if (scale.max <= top) return `${head}, and its most (${mi(scale.max)}) is within the step: it is at its most`
  if (ownersStepBottom(o, placeable, held) < top) return `${head}, but no step above can be started: ${placeable !== undefined ? `no machine can hold it (the largest gives ${mi(placeable)}), or a start was refused for room and is held below it` : 'a start was refused for room and is held below it'}`
  if (o.spec?.rollover?.automatic === false) return `${head}; its owner turned automatic rollovers off for it (spec.rollover.automatic), so it takes the next step at its next start (peat rollover <name> does it now)`
  if (!ROLLOVER.stepUp && !String(o.metadata?.name ?? '').startsWith('drill')) return `${head}; the platform's step-up switch is off (computes.rollover.stepUp), so it takes the next step at its next start (peat rollover <name> does it now)`
  if (verdict?.kind === 'start') return `${head}: it is stepping up now`
  if (verdict?.kind === 'wait') return `${head}: it steps up next; ${verdict.message}`
  if (verdict?.kind === 'stopped') return `${head}; ${verdict.message}`
  if (rolloverActive(o.status?.rollover)) return `${head}: it is stepping up now`
  return `${head}: it steps up next (at most one automatic rollover an hour)`
}
async function noteStep(o: any, pod: any, verdict: RolloverVerdict | null, placeable?: number): Promise<void> {
  const note = stepNote(o, pod, verdict, placeable)
  if ((o.status?.step?.next ?? null) !== note && (note !== null || o.status?.step?.next !== undefined)) await patchDbStatus(o.metadata.namespace, o.metadata.name, { step: { next: note } })
}

/** Whether a database is one a rollover is for: a primary that is awake and serving, not closed, not deleted, not stopping, not being moved, reset or restored. */
function rollable(o: any, pod: any, flicker = false): boolean {
  const d = recordOf(o)
  if (!d || d.mode !== 'primary' || d.closed || o.metadata.deletionTimestamp || isStopping(o)) return false
  // a throwaway database is never rolled warm: a standby is a replica, which stops its cleanup. It takes what is new at its next start (and nothing holds a drain for it)
  if (d.throwaway) return false
  const mv = o.status?.move?.state
  if (mv && !MOVE_DONE.includes(mv)) return false
  // a reset or a restore in place is about to stop its compute and change its timeline: a standby made now would be of the timeline it leaves
  if (repointPending(o.status?.repoint)) return false
  // `flicker`: a compute that lost its Ready a moment ago (a readiness query that failed once) is still the database's compute: judged for its budget as one that is Ready, until the reconciler would call it stuck
  const ready = !!pod && (podReady(pod) || (flicker && pod.status?.phase === 'Running' && notReadyFor(pod) < STUCK_S))
  return ready && !!pod.status?.podIP && !pod.metadata.deletionTimestamp && !nodeStates.get(pod.spec?.nodeName)?.dead
}

const patchStatus = (o: { metadata: { namespace: string; name: string } }, r: Record<string, unknown>) => patchDbStatus(o.metadata.namespace, o.metadata.name, { rollover: r })
const hex = () => randomBytes(6).toString('hex')

/** The platform's machines as the cluster has them now (their cordons and taints); empty when they cannot be read, and then nothing is a drain. */
async function machines(): Promise<Map<string, any>> {
  const r = await kube('GET', `/api/v1/nodes?labelSelector=${encodeURIComponent(`${PEAT_LABEL}=${PEAT_LABEL_VALUE}`)}`).catch(() => null)
  return new Map(r && r.status === 200 ? (r.json.items as any[]).map((n) => [String(n.metadata.name), n] as [string, any]) : [])
}
/** The loop: for each database, its rollover goes on if one is under way, or starts if the facts say so. Only the acting layer. */
export async function reconcileRollovers(): Promise<void> {
  if (!isLeader) return
  const objects = await dbObjects()
  const pods = await listPods()
  const placeable = await placeableBytes().catch(() => undefined)
  const nodes = await machines()
  const budgets = await listBudgets()
  const stop = platformStop(objects, ROLLOVER.resumeAfter, io.now())?.message ?? null
  warnStuck(objects)
  for (const o of objects) {
    const name = String(o.metadata.name), key = keyOf(o.metadata.namespace, name)
    const r: RolloverStatus | undefined = o.status?.rollover
    // the database's compute is the newest pod that is not a standby and not a pod a rollover left behind: a pod that is never Ready must not stand for it (`rollable` would never pass)
    const mine = pods.filter((p) => p.metadata.labels?.compute === name && !p.metadata.deletionTimestamp && !isNotCompute(p, r)).sort((a, b) => (a.metadata.creationTimestamp < b.metadata.creationTimestamp ? 1 : -1))
    const pod = mine[0]
    // a drain: the machine the compute is on is being emptied. The time it was first seen is kept, the disruption budget that holds the drain is made, and lifted when the drain has waited as long as it will
    // a budget holds a drain only for a compute the rollover handles: with rollovers off for the platform, or for a replica, a database being moved, a closed one, one with a reset or a restore pending, or a compute that is not Ready, nothing would roll it, and a drain would wait for nothing
    // (a rollover under way keeps its budget whatever the platform's switch says: a person's own request with rollovers off must not meet an eviction halfway)
    const handled = rolloverActive(r) || (ROLLOVER.enabled && rollable(o, pod, true))
    try { await watchDrain(o, r, pod, drainReason(nodes.get(String(pod?.spec?.nodeName)), pod?.spec?.tolerations), budgets, handled, drainIsRemoval(nodes.get(String(pod?.spec?.nodeName)), pod?.spec?.tolerations)) } catch (e) { console.log(`rollover ${key}: the drain: ${e}`) }
    if (rolloversRunning.has(key)) continue
    if (rolloverActive(r)) {
      // the list was read before this database's turn came: a rollover that ended in the meantime (its run left `rolloversRunning` after the list was read) is not one to resume, so the object is read again
      const now = ok(await kube('GET', dbObjectPath(String(o.metadata.namespace), name)), `read ${name}`, [404]).json
      if (!now || !rolloverActive(now.status?.rollover)) continue
      stopTold.delete(key); start(key, resumeRollover(now).catch((e) => console.log(`rollover ${key}: ${e}`))); continue
    }
    // a rollover that was put back and left its template in the Deployment (its clean-up was refused or never finished): the Deployment goes on making a pod of it that is never Ready. It is taken back before anything starts,
    // since a rollover keeps the Deployment's template as the one to put back, and it must be the compute's own
    const left = pods.some((p) => p.metadata.labels?.compute === name && !p.metadata.deletionTimestamp && isLeftoverPod(p, r))
    if (left && !(await clearLeftover(o))) continue
    if (!rollable(o, pod)) { if (o.status?.step?.next) await noteStep(o, undefined, null).catch(() => undefined); continue }
    const v = verdictFor(o, pod, objects, io.now(), { placeable, stop, nodes })
    await noteStep(o, pod, v, placeable).catch((e) => console.log(`rollover ${key}: its step note: ${e}`))
    try {
      if (v.kind === 'start') start(key, rollOver(o, pod, v).catch((e) => console.log(`rollover ${key}: ${e}`)))
      else if (v.kind === 'wait' || v.kind === 'stopped') await noteWaiting(o, v)
      if (v.kind !== 'stopped') stopTold.delete(key)
    } catch (e) { console.log(`rollover ${key}: ${e}`) }
  }
  // a budget of a database that is gone is gone with it
  const known = new Set(objects.map((o) => String(o.metadata.name)))
  for (const n of budgets) if (!known.has(n)) await kube('DELETE', budgetPath(n)).catch(() => undefined)
}

// ---- a drain: a machine that is cordoned (kubectl drain does it first) or tainted for removal is being emptied
// Each awake compute has a disruption budget (minAvailable 1) that refuses its eviction, so a drain waits at the compute's door. The control layer sees the cordon, rolls the compute warm to another machine (the
// rollover's own trigger, `drain`, which goes at once whatever the hour and is held by no stop), and the compute is gone from the machine by the end of it, so the drain goes on by itself. A drain is never
// held for ever: `computes.rollover.drainWait` (10 minutes) after the machine was first seen emptied the budget is lifted (once the rollover under way ends, and at twice the wait whatever it does), and the
// drain evicts the compute as it would any pod: its sessions are cut and it starts again cold on another machine. A drain that has waited that long also no longer waits for a long transaction.
const budgetPath = (name: string) => `/apis/policy/v1/namespaces/${CNS}/poddisruptionbudgets/compute-${name}`
let budgetsRefusedUntil = 0
/** The names of the databases whose compute has a budget now. */
async function listBudgets(): Promise<Set<string>> {
  const r = await kube('GET', `/apis/policy/v1/namespaces/${CNS}/poddisruptionbudgets?labelSelector=${BUDGET_LABEL}%3Dtrue`).catch(() => null)
  return new Set(r && r.status === 200 ? (r.json.items as any[]).map((b) => String(b.metadata.name).replace(/^compute-/, '')) : [])
}
async function watchDrain(o: any, r: RolloverStatus | undefined, pod: any, draining: string | null, budgets: Set<string>, handled: boolean, removal: boolean): Promise<void> {
  const name = String(o.metadata.name), now = io.now()
  const since = Date.parse(String(r?.drainSince ?? ''))
  if (draining && !Number.isFinite(since)) await patchStatus(o, { drainSince: isoNow() })
  if (!draining && r?.drainSince && !rolloverActive(r)) await patchStatus(o, { drainSince: null })
  const waited = draining && Number.isFinite(since) && now >= since + ROLLOVER.drainWaitMs
  // nothing rolls this compute: no budget holds a drain for it (one made while it was handled is taken back)
  if (!handled) {
    if (budgets.has(name)) { await kube('DELETE', budgetPath(name)).catch(() => undefined); budgets.delete(name) }
    return
  }
  // lifted at the end of the wait once no rollover of it is under way (one that is gets to finish: lifting it mid-switch would evict the old compute while the standby is promoted), and at twice the wait whatever
  const lift = waited && (!rolloverActive(r) || now >= since + 2 * ROLLOVER.drainWaitMs)
  if (lift) {
    if (budgets.has(name)) {
      await kube('DELETE', budgetPath(name)).catch(() => undefined)
      budgets.delete(name)
      console.log(`rollover ${name}: its machine has been emptied for ${Math.round((now - since) / 1000)} s and the compute is still on it: the disruption budget is lifted and the drain goes on`)
      bump('drain_budgets_lifted_total')
      await raiseEvent(o, 'DrainGoesOn', `${draining}; the compute is still there ${Math.round((now - since) / 60_000)} min after the machine was cordoned or marked for removal, and its disruption budget is lifted. ${removal ? 'The machine is being removed: its rollover now ends a long transaction and empties unlogged tables if it must, and an eviction cuts its sessions and starts it again on another machine' : 'An eviction now cuts its sessions and starts it again on another machine; a cordon with no eviction leaves it where it is, and its rollover goes on only as far as a rollover goes (it waits for a long transaction and does not empty unlogged tables)'}`)
    }
    return
  }
  if (pod && !budgets.has(name) && !waited && now >= budgetsRefusedUntil) {
    // made before any drain, so that the first eviction already meets it. Owned by the compute's Deployment: it goes when the compute does (a namespace taken away, a database deleted)
    const dep = await kube('GET', depPath(name)).catch(() => null)
    const owner = dep && dep.status === 200 && dep.json.metadata?.uid ? [{ apiVersion: 'apps/v1', kind: 'Deployment', name: `compute-${name}`, uid: String(dep.json.metadata.uid) }] : undefined
    const r2 = await kube('POST', `/apis/policy/v1/namespaces/${CNS}/poddisruptionbudgets`, {
      apiVersion: 'policy/v1', kind: 'PodDisruptionBudget', metadata: { name: `compute-${name}`, namespace: CNS, labels: { [BUDGET_LABEL]: 'true' }, ...(owner ? { ownerReferences: owner } : {}) },
      spec: { minAvailable: 1, selector: { matchLabels: { app: 'peat-compute', compute: name } } },
    })
    // an install that has not been given the permission (its install file is older than this program) is told once, and asked again in five minutes, not by every database on every pass
    if (r2.status === 403) { budgetsRefusedUntil = now + 300_000; console.log(`rollover: the disruption budgets are not made (${JSON.stringify(r2.json?.message ?? r2.status).slice(0, 160)}): the install file of the platform's release gives the control layer the right to make them; a drain cuts computes until it does`) }
    else if (r2.status !== 201 && r2.status !== 409) console.log(`rollover ${name}: its disruption budget was not made: ${r2.status} ${JSON.stringify(r2.json).slice(0, 160)}`)
    budgets.add(name)
  }
}
/** The Database objects whose `RolloverStopped` was raised and not yet shown in their status: the loop reads a list a moment old, so a second look before the status shows the stop must not tell it again. */
const stopTold = new Set<string>()
const listPods = async () => ok(await kube('GET', `/api/v1/namespaces/${CNS}/pods?labelSelector=app%3Dpeat-compute`), 'list pods').json.items as any[]
function start(key: string, p: Promise<void>) { rolloversRunning.set(key, p); runsBegan.set(key, io.now()); void p.finally(() => { rolloversRunning.delete(key); runsBegan.delete(key) }) }
/** Says in the status that a rollover waits (and why), once per change of reason. */
export async function noteWaiting(o: any, v: Extract<RolloverVerdict, { kind: 'wait' | 'stopped' }>): Promise<void> {
  const r: RolloverStatus = o.status?.rollover ?? {}
  if (v.kind === 'stopped') {
    // kept until a rollover of it ends well (a person's request that is put off does not clear it), and told once as an event
    const key = keyOf(o.metadata.namespace, String(o.metadata.name))
    if (r.phase !== 'stopped' || r.message !== v.message || !r.stoppedAt) await patchStatus(o, { phase: 'stopped', message: v.message, stoppedAt: r.stoppedAt ?? isoNow() })
    // the list this loop reads is a moment old: a stop written a second ago does not show in it yet, and is not told twice
    if (!r.stoppedAt && !stopTold.has(key)) { stopTold.add(key); await raiseEvent(o, 'RolloverStopped', v.message) }
    return
  }
  if (!v.message) { if (r.staleSince) await patchStatus(o, { staleSince: null }); return }
  const phase = r.phase === 'failed' || r.phase === 'stopped' ? r.phase : 'waiting'
  if (r.message === v.message && r.phase === phase && (v.staleSince === undefined || r.staleSince)) return
  await patchStatus(o, { phase, message: v.message, ...(v.staleSince !== undefined ? { staleSince: new Date(v.staleSince).toISOString() } : {}) })
}

// ---- the rollover itself
interface Ctx {
  ns: string; name: string; id: string; d: Db; trigger: string; old: string; oldIP: string; plan: StartPlan
  /** The old compute was asked to stop: from then on it may have stopped, or be writing still, and the rollover ends with a new compute made after every pod of the database is gone. */
  terminateAsked: boolean
  /** The old compute answered the stop with the log position it stopped at: the only proof that it wrote no more. */
  oldStopped: boolean
  /** The database's compute was scaled to none under the rollover (a person's stop, the gateways' idle sleep): the end of the rollover then makes no compute, it only takes back what the rollover made. */
  stopped?: boolean
  /** The status says `done`: what fails after it is told and not undone (the promoted compute serves). */
  done: boolean
  /** The door was shut (status `switching`): from then on a failure is a failure of the switch, the only kind that counts against a database and against the platform. */
  switching: boolean
  standby?: string; standbyIP?: string; sessions: number; oldMax: number; cache?: string; note?: string; fault?: string; doorAt?: number; pooled?: boolean; cfg?: { spec: any; compute_ctl_config: any }
  /** Unlogged tables with rows, as last counted (undefined: not counted), and whether a person said to go ahead with them. */
  unlogged?: number; allowUnlogged: boolean
  /** The standby's machine is in the status. */
  placed?: boolean
  /** A drain's rollover: when the drain stops waiting for it (the time the machine was first seen emptied plus the drain wait). From then on a long transaction does not hold it and unlogged rows do not stop it: the compute is cut at the end of the wait whatever this does. */
  drainDeadline?: number
  /** The drain is a removal tool's: after the wait it may end a long transaction and empty unlogged tables. A cordon alone never does. */
  drainForce?: boolean
  /** The step-up is a growth's: the platform's own doing (it waits out the quiet hours as a release does), and one of the day's step-ups when it ends well. */
  growth?: boolean
  /** The step-ups of the day so far, as the status held them when the rollover began. */
  stepUps0?: { n: number; since?: string }
  /** What the old compute's own period had held (the status's `held`, written by its start), carried to the compute that takes over: a rollover goes on with the awake period, it does not begin another. */
  carriesHeld?: boolean
}
/** Whether a drain has waited as long as it will: its rollover goes on at once, ending a long transaction. */
const forced = (c: Ctx): boolean => c.drainForce === true && c.drainDeadline !== undefined && io.now() >= c.drainDeadline

/** The Deployment of a compute, with what it was before the rollover patched it (kept in the compute's Secret so that a restart of this layer can put it back). */
async function patchDeployment(name: string, ops: object[]): Promise<void> { ok(await kube('PATCH', depPath(name), ops, 'application/json-patch+json'), `patch compute-${name}`) }

export async function rollOver(o: any, pod: any, v: Extract<RolloverVerdict, { kind: 'start' }>): Promise<void> {
  const ns = String(o.metadata.namespace), name = String(o.metadata.name), key = keyOf(ns, name)
  const d = recordOf(o)
  if (!d) return
  const id = `r-${hex()}`
  const oldPod = String(pod.metadata.name), node = String(pod.spec.nodeName)
  // the failures and the stop are the database's until a rollover of it ends well: a start (a person's too) keeps them
  const fails = o.status?.rollover?.failures ?? 0
  const since = o.status?.rollover?.failuresSince
  holding.set(key, [node])
  // a fault is read from the control layer's own environment, never from the object (an owner can write that)
  const ctx: Ctx = { ns, name, id, d, trigger: v.trigger, old: oldPod, oldIP: String(pod.status.podIP), plan: undefined as unknown as StartPlan, terminateAsked: false, oldStopped: false, done: false, switching: false, sessions: 0, oldMax: Number(o.status?.step?.maxConnections) || 0, fault: faultFor(process.env[FAULT_ENV], name), allowUnlogged: v.trigger === 'command' && allowsUnlogged(o.spec?.requests?.rollover),
    ...(v.growth ? { growth: true } : {}), stepUps0: { n: stepUpsToday(o.status?.rollover, io.now()), since: o.status?.rollover?.stepUpsSince }, carriesHeld: heldNow(o, pod) !== undefined,
    ...(v.trigger === 'drain' ? { drainDeadline: (Date.parse(String(o.status?.rollover?.drainSince ?? '')) || io.now()) + ROLLOVER.drainWaitMs, drainForce: v.force === true } : {}) }
  try {
    leading(`rollover ${key}`)
    await patchDbStatus(ns, name, {
      // staleSince stays: a release rollover that is put off is tried again after the put-off, not `staleAfter` after it was first seen again
      rollover: { id, kind: v.trigger, why: v.why, phase: 'preparing', oldPod, standbyPod: null, pods: [oldPod], nodes: [node], message: 'making the standby', startedAt: isoNow(), switchedAt: null, terminateAskedAt: null, putOffUntil: null, failures: fails || null, failuresSince: since ?? null, growth: v.growth ? true : null, carriesHeld: ctx.carriesHeld ? true : null },
      ...(v.trigger === 'command' ? { answered: { rollover: o.spec.requests.rollover } } : {}),
    })
    forgetDbs()
    // a release's stale compute with no session is left: it takes the new settings when it wakes (no cache to lose, no session to cut)
    if (v.trigger === 'release' && quietFrom(await io.psql(oldPod, QUIET_SQL).catch(() => ''))?.sessions === 0) throw new PutOff('no session is open: it takes the new settings when it next wakes')
    await refuseUnlogged(ctx)
    await prepare(ctx, pod)
    await switchOver(ctx)
    await finish(ctx)
  } catch (e) {
    // a rollover put off with the old compute untouched releases the pooled transactions at once; one that stopped it holds them until its cold start is made (the poolers release themselves after a minute)
    if (!ctx.terminateAsked) await resumePooled(ctx)
    await putBack(ctx, e)
  } finally {
    await resumePooled(ctx)
    holding.delete(key)
  }
}

/** Unlogged tables that hold rows, summed over the compute's databases: their rows are in no log, so a rollover empties them as any restart does. */
async function unloggedRows(pod: string): Promise<number> {
  const names = databasesFrom(await io.psql(pod, DATABASES_SQL))
  let n = 0
  for (const db of names) n += unloggedFrom(await io.psql(pod, UNLOGGED_SQL, 30_000, db))
  return n
}
/** A rollover that would empty unlogged tables does not run unless a person said so (`peat rollover --unlogged`): an automatic one waits for a sleep, the restart hours or a person; a person's is told why it did not run. */
async function refuseUnlogged(c: Ctx): Promise<void> {
  // a check that cannot be made (a table a tenant holds locked, a database that does not answer) is not a reason to roll and not a failure: the rollover is put off
  c.unlogged = await unloggedRows(c.old).catch((e) => { if (e instanceof NotLeading) throw e; throw new PutOff(`whether unlogged tables hold rows could not be read (${String((e as any)?.message ?? e).replace(/\s+/g, ' ').slice(0, 120)}): it is not rolled, and tried again after the put-off`) })
  if (c.unlogged > 0 && !c.allowUnlogged && !forced(c)) throw new PutOff(`${c.unlogged} unlogged table(s) hold rows, which a rollover empties as any restart does: ${c.trigger === 'command' ? 'ask again with peat rollover <name> --unlogged to go ahead' : 'it waits for a sleep, the restart hours or a person (peat rollover <name> --unlogged)'}`, c.unlogged)
}

/** The standby: its spec, its pod (a pod of the same Deployment, made from a template with the rollover's label), and its cache. */
async function prepare(c: Ctx, oldPod: any): Promise<void> {
  const { ns, name, id, d } = c
  // the step it goes to: the one a start takes now (its owner's size, what it held). It may be a smaller one than the compute runs in (its buffer and memory may shrink), but its connection limit is never lower than the
  // old compute's: a running database whose apps hold more connections than a smaller step allows would have them refused when they reconnect (a wake from sleep may still go lower: nothing is connected then)
  // (never with less memory than the compute it replaces holds: autoscale may have grown it past the bottom of its step, and a standby that starts below what the sessions hold is killed as they come)
  const plan = await sizeFor(d, { atLeast: quantityBytes(oldPod.spec?.containers?.find((x: any) => x.name === 'compute')?.resources?.limits?.memory), measured: c.carriesHeld, minConnections: c.oldMax || undefined })
  c.plan = plan
  const standbySpec = await buildSpec(d, startOf(plan), 'replica', true)
  const dep = ok(await kube('GET', depPath(name)), `read compute-${name}`).json
  if (dep.spec.replicas !== 1) throw new Gone('its compute was stopped')
  const before = { template: dep.spec.template, strategy: dep.spec.strategy }
  leading(`rollover ${ns}/${name}`)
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
  let unplacedSince: number | undefined
  for (;;) {
    await assertServing(c)
    standby = (await podsOf(name)).find((p) => p.metadata.labels?.[ROLL_LABEL] === id && !p.metadata.deletionTimestamp)
    // the machine it is placed on is in the status as soon as the scheduler names it, before any other rollover's check can pass for that machine
    if (standby?.spec?.nodeName && !c.placed) await claimMachine(c, oldPod, String(standby.spec.nodeName))
    // no machine has room for it beside the compute (the scheduler's own word): nothing is wrong, the rollover is tried again after the put-off
    if (standby && !standby.spec?.nodeName && standby.status?.conditions?.some((x: any) => x.type === 'PodScheduled' && x.status === 'False' && x.reason === 'Unschedulable')) {
      unplacedSince ??= io.now()
      if (io.now() - unplacedSince >= UNPLACED_MS) {
        const why = `no machine has room for the standby beside the compute (${String(standby.status.conditions.find((x: any) => x.reason === 'Unschedulable')?.message ?? 'unschedulable').slice(0, 100)})`
        // a resize that no machine can hold is not mended by waiting: counted toward this database's own stop (and told as an event), so that it does not try a standby every put-off for ever
        if (c.trigger === 'resize') throw new StandbyNeverRan(`${why}: the size it asks for needs a larger machine or a smaller ask`)
        throw new PutOff(`${why}: tried again after the put-off`)
      }
    } else unplacedSince = undefined
    if (standby?.status?.podIP && standby.status.phase === 'Running') {
      const st = await io.ctl(standby.status.podIP, 'GET', '/status', undefined, 5000).catch(() => null)
      if (st?.status === 200 && st.json.status === 'running') break
    }
    if (io.now() - t0 > waitMs) throw new StandbyNeverRan(`the standby was not running in ${Math.round(waitMs / 1000)} s`)
    await io.sleep(1000)
  }
  c.standby = String(standby.metadata.name)
  c.standbyIP = String(standby.status.podIP)
  if (c.fault === 'crash-preparing') io.crash()
  await patchStatus({ metadata: { namespace: ns, name } }, { standbyPod: c.standby, pods: [c.old, c.standby], message: 'the standby is running: carrying the cache and waiting for a quiet moment' })
  forgetDbs()
  // promote wants a prewarm tried first (compute_ctl refuses a standby that has not tried it): with no endpoint storage in the spec it fails at once, which promote accepts
  await unlessStopped(c, io.ctl(standby.status.podIP, 'POST', '/lfc/prewarm', undefined, 10_000).catch(() => undefined))
  // a cache that cannot be carried is said and the rollover goes on; a stop of the database meanwhile, or the loss of the lease, is the rollover's end
  c.cache = await unlessStopped(c, carryCache(c.old, c.standby)).catch((e) => {
    if (e instanceof Gone || e instanceof PutOff || e instanceof NotLeading) throw e
    return `the cache was not carried: ${String(e.message ?? e).slice(0, 160)}`
  })
}
/** The standby's machine goes into the status (which every layer reads for the one-rollover-a-machine rule) before the check against the machines others hold: the rollover that was there first keeps its machines. */
async function claimMachine(c: Ctx, oldPod: any, node: string): Promise<void> {
  const nodes = [String(oldPod.spec.nodeName), node]
  holding.set(keyOf(c.ns, c.name), nodes)
  await patchStatus({ metadata: { namespace: c.ns, name: c.name } }, { nodes })
  forgetDbs()
  c.placed = true
  if (busyNodes(await dbObjects(), c.name).has(node)) throw new PutOff(`the standby was placed on ${node}, which another rollover is using`)
}
/** The pages the old compute's local cache holds, read again by the standby from the pageserver, so that the new compute does not start cold. Best effort: a cache that cannot be carried is said, and the rollover goes on. */
async function carryCache(old: string, standby: string): Promise<string> {
  const state = (await io.psql(old, `select translate(encode(neon.get_local_cache_state(${CARRY_ALL_CHUNKS}), 'base64'), E'\\n', '')`, 60_000)).trim()
  if (!state) return 'the old compute had no cache to carry'
  if (state.length > 24 * 1024 * 1024) return 'its cache list was too large to carry'
  await io.psql(standby, `select neon.prewarm_local_cache(decode('${state}', 'base64'), 4)`, 60_000)
  // the pages are read by workers in the background: waited for, a minute at most
  const t0 = io.now()
  let info = ''
  while (io.now() - t0 < 60_000) {
    leading('rollover: the cache')
    info = (await io.psql(standby, 'select total_pages, prewarmed_pages, skipped_pages, active_workers from neon.get_prewarm_info()').catch(() => '')).trim()
    const [total, warmed, skipped, workers] = info.split('|').map(Number)
    if (info && (workers === 0 || (total !== undefined && warmed !== undefined && skipped !== undefined && warmed + skipped >= total))) return `${warmed} of ${total} pages carried (${skipped} skipped) in ${Math.round((io.now() - t0) / 100) / 10} s`
    await io.sleep(500)
  }
  return `still carrying after 60 s (${info})`
}

/**
 * The rollover goes on only while this layer is the acting one (a lost lease ends it at once and touches nothing: the acting layer goes on from the status), its database's compute is there (a stop, the gateways'
 * idle sleep, ends it) and the old compute's pod is: a pod replaced meanwhile (a machine lost) would be made again by the Deployment from the rollover's template, as a replica, and the database would have no writer.
 */
async function assertServing(c: Ctx): Promise<void> {
  await assertRunning(c)
  const pods = await podsOf(c.name).catch((e) => { if (e instanceof NotLeading) throw e; throw new Unreadable(`the pods of its compute could not be read (${String(e?.message ?? e).slice(0, 120)}): the rollover is put off and tried again after the put-off`) })
  const old = pods.find((p) => p.metadata.name === c.old)
  if (!old || old.metadata.deletionTimestamp) throw new PutOff(`the compute being replaced (${c.old}) was replaced meanwhile: the rollover is put back so that the Deployment makes the next compute as a primary`)
}
/**
 * The database's compute is still wanted: the Deployment is there and asks for one pod. A stop (a person's, the gateways' idle sleep) takes that away: the Deployment is gone (404) or asks for none, and it is said on the
 * rollover (`stopped`). Any other answer (a 5xx, a refusal to answer too fast, no connection) says nothing of the compute: it is `Unreadable`, never a stop.
 */
async function assertRunning(c: Ctx): Promise<void> {
  leading(`rollover ${c.ns}/${c.name}`)
  const dep = await kube('GET', depPath(c.name)).catch((e) => { throw new Unreadable(`its compute's Deployment could not be read (${String(e?.message ?? e).slice(0, 120)}): the rollover is put off and tried again after the put-off`) })
  if (dep.status === 404 || (dep.status === 200 && dep.json.spec?.replicas !== 1)) { c.stopped = true; throw new Gone('its compute was stopped meanwhile') }
  if (dep.status !== 200) throw new Unreadable(`its compute's Deployment could not be read (${dep.status}): the rollover is put off and tried again after the put-off`)
}
/**
 * A call made while the door is shut (the standby's catch-up, the old compute's stop, the standby's promotion), ended the moment the database's compute is stopped under it. A pod that a stop has removed does not
 * answer, and a call to it waits for its own timeout (a minute) with the door shut and every connection held at the gateway: a client that woke the database after its stop waited the whole minute for a door that
 * kept nothing. Before the old compute was asked to stop, the pod's own loss ends it too (as everywhere else in the rollover). The call goes on in the background and its answer is dropped.
 */
async function unlessStopped<T>(c: Ctx, call: Promise<T>): Promise<T> {
  let over = false
  let timer: ReturnType<typeof setTimeout> | undefined
  const watch = new Promise<never>((_, reject) => {
    const look = () => {
      if (over) return
      ;(c.terminateAsked ? assertRunning(c) : assertServing(c)).then(() => { if (!over) timer = setTimeout(look, io.watchMs) }, (e) => { if (over) return; if (e instanceof Gone || e instanceof NotLeading || (e instanceof PutOff && !(e instanceof Unreadable))) reject(e); else timer = setTimeout(look, io.watchMs) })
    }
    timer = setTimeout(look, io.watchMs)
  })
  watch.catch(() => undefined)
  call.catch(() => undefined)
  try { return await Promise.race([call, watch]) } finally { over = true; if (timer) clearTimeout(timer) }
}
/** The standby's log against the safekeepers' commit position, in bytes: how far behind it is, and where its replay is; null where either is not known. */
async function measure(c: Ctx): Promise<{ lag: number | null; replay: bigint | null }> {
  const commit = await commitLsnOf(c.d).catch(() => null)
  const replay = (await io.psql(c.standby!, 'select pg_last_wal_replay_lsn()').catch(() => '')).trim()
  if (!commit || !LSN.test(replay)) return { lag: null, replay: LSN.test(replay) ? lsnNum(replay) : null }
  const behind = lsnNum(commit) - lsnNum(replay)
  return { lag: behind > 0n ? Number(behind) : 0, replay: lsnNum(replay) }
}
const lagOf = async (c: Ctx): Promise<number | null> => (await measure(c)).lag

/** The switch: wait for a quiet moment, shut the door, stop the old compute, promote the standby at the position the old one stopped at, and wait for it to be Ready. */
async function switchOver(c: Ctx): Promise<void> {
  const { ns, name, d } = c
  const t0 = io.now()
  let q: { sessions: number; oldestMs: number } | null = null
  let lag: number | null = null
  for (;;) {
    await assertServing(c)
    // the platform's own doing (a release's stale compute) never switches inside the quiet hours, and one that is under way when they begin waits for them to end; a person's request and a person's resize go at once
    const quiet = c.trigger === 'release' || c.growth ? windowAt(QUIET_HOURS, new Date(io.now())) : null
    // quiet hours that begin while the standby waits put the rollover off and remove the standby (it is not kept running, holding a machine's memory, for hours): it starts again after they end
    if (quiet) throw new PutOff(`the platform's quiet hours began (${quiet.start} to ${quiet.end}): the standby is removed and the old compute serves on; it is tried again after they end`)
    q = quietFrom(await io.psql(c.old, QUIET_SQL).catch(() => ''))
    lag = await lagOf(c)
    if (q && (q.oldestMs <= ROLLOVER.longTransactionMs || forced(c)) && lag !== null && lag <= MAX_LAG_BYTES) break
    if (io.now() - t0 > ROLLOVER.waitMs) throw new PutOff(q && q.oldestMs > ROLLOVER.longTransactionMs ? `a transaction has been open for ${Math.round(q.oldestMs / 1000)} s: no moment to switch in ${Math.round(ROLLOVER.waitMs / 1000)} s` : `the standby is not caught up (${lag === null ? 'unknown' : `${lag} bytes behind`})`)
    await io.sleep(1000)
  }
  c.sessions = q.sessions
  // unlogged tables that got rows since the start are not emptied by an automatic rollover either
  await refuseUnlogged(c)
  // a drain that went on past what a rollover waits for (a long transaction, unlogged rows) says so on the Database: its owner finds out what was cut without reading the status
  const cut = [...(q.oldestMs > ROLLOVER.longTransactionMs && forced(c) ? [`a transaction open for ${Math.round(q.oldestMs / 1000)} s was ended`] : []), ...(c.unlogged && c.unlogged > 0 && !c.allowUnlogged && forced(c) ? [`${c.unlogged} unlogged table(s) holding rows were emptied`] : [])]
  if (cut.length) { const obj = await dbObject(name); if (obj) await raiseEvent(obj, 'DrainForced', `the machine is being removed and the drain waited ${Math.round(ROLLOVER.drainWaitMs / 60_000)} min for the compute: ${cut.join('; ')} by its rollover to another machine`) }
  leading(`rollover ${ns}/${name}: the door`)
  c.switching = true
  // the door: no address is handed for the database while it switches (a connection waits at the gateway, as for a database that starts), and no hook touches its computes
  await patchStatus({ metadata: { namespace: ns, name } }, { phase: 'switching', switchedAt: isoNow(), message: 'switching: the old compute is being stopped and the standby promoted' })
  forgetDbs(); forgetAddrs(); forgetClusters()
  c.doorAt = io.now()
  await io.sleep(ROLLOVER_SETTLE_MS)
  // the standby's lag is measured again, with the door shut, right before the old compute is asked to stop: the writes that went on while the door was being shut may have outrun the standby, and compute_ctl's promotion
  // waits for the old compute's last position only 20 s. A standby that cannot catch up in a moment is not asked to take over: the old compute has not been touched, and the rollover is put off (no failure).
  // it must be within reach and moving: a standby that is a few bytes behind but not replaying (a stalled replay) would not reach the position the old compute stops at, however small the gap looks
  let seen = await unlessStopped(c, measure(c))
  for (const until = io.now() + CATCH_UP_MS; ;) {
    await io.sleep(500)
    leading(`rollover ${ns}/${name}: catching up`)
    const now = await unlessStopped(c, measure(c))
    const moving = seen.replay !== null && now.replay !== null && now.replay > seen.replay
    if (now.lag !== null && now.lag <= MAX_LAG_BYTES && (now.lag === 0 || moving)) break
    if (io.now() > until) throw new PutOff(`the standby could not catch up with the old compute's writes before the switch (${now.lag === null ? 'its position is unknown' : `${now.lag} bytes behind${moving ? '' : ', and its replay is not moving'}`}): the old compute was not stopped`)
    seen = now
  }
  // the pooled address: the poolers hold the database's new transactions now that the moment is chosen, the standby is warm and caught up, and the door has been shut (a pooled client works as a direct one does
  // through the door's settling time, and waits only from here to the promotion). Running transactions finish; those still running after POOL_HOLD_MS are ended. They are released when the route moves, or whatever
  // ends the rollover (the poolers release it themselves after a minute). A pooler that cannot be reached is not waited for: the rollover goes on.
  c.pooled = true
  const held = await io.pausePool(name, POOL_HOLD_MS)
  if (held && held.paused > 0) c.note = `${c.note ? `${c.note}; ` : ''}the pooled address held its transactions ${held.ms} ms${held.ended ? ` (${held.ended} still running after ${Math.round(POOL_HOLD_MS / 1000)} s ended)` : ''}`
  await assertServing(c)
  // from here the old compute may be stopped or stopping, and nothing that is not proven may be taken for it: written before the ask, so that a layer that finds this rollover knows
  c.terminateAsked = true
  await patchStatus({ metadata: { namespace: ns, name } }, { terminateAskedAt: isoNow() })
  // the old compute is stopped before the new one writes: Postgres shuts down, then the safekeepers elect at a higher term (which fences it for good) and the position it flushed is answered
  const term = await unlessStopped(c, io.ctl(c.oldIP, 'POST', '/terminate', undefined, 60_000).catch((e) => ({ status: 0, json: { error: String(e) } })))
  const lsn: string | undefined = (term.status === 200 || term.status === 201) && typeof term.json?.lsn === 'string' && LSN.test(term.json.lsn) ? term.json.lsn : undefined
  // only that answer proves that the old compute wrote no more, at the position the standby must reach: any other (no answer, a refusal, an answer with no position) takes the cold way, as every replacement did:
  // the standby is not promoted, every pod of the database is removed, and the next compute's own start settles the log with the safekeepers
  if (!lsn) throw new Error(`the old compute did not answer its stop with the log position it stopped at (${term.status} ${JSON.stringify(term.json).slice(0, 120)}): the standby is not promoted`)
  c.oldStopped = true
  if (c.fault === 'crash-after-terminate') io.crash()
  leading(`rollover ${ns}/${name}: the promotion`)
  const cfg = await buildSpec(d, startOf(c.plan), 'primary')
  c.cfg = cfg
  const promoted = { ...cfg.spec, cluster: { ...cfg.spec.cluster, postgresql_conf: withoutComments(String(cfg.spec.cluster.postgresql_conf)) } }
  // a drill's fault: a position far past what the standby can reach, so that its promotion gives up (after the 20 s it waits)
  const asked = c.fault === 'promote' ? lsnText(lsnNum(lsn) + 2n ** 40n) : lsn
  const pr = await unlessStopped(c, io.ctl(c.standbyIP!, 'POST', '/promote', { spec: promoted, wal_flush_lsn: asked }, 60_000).catch((e) => ({ status: 0, json: { error: String(e) } })))
  if (pr.status !== 200) {
    // compute_ctl's promotion ends by applying the new spec, and that last step has panicked in every build read (it blocks on the async runtime it runs in) AFTER Postgres was promoted and elected at its new
    // term. So a failed answer is not taken for a failed promotion: the standby is asked whether it is now a writable primary, and when it is, the spec is applied by /configure, which runs that step where it can.
    if (!(await unlessStopped(c, writable(c)))) throw new Error(`the standby was not promoted: ${pr.status} ${JSON.stringify(pr.json).slice(0, 200)}`)
    await unlessStopped(c, applySpec(c))
    c.note = `${c.note ? `${c.note}; ` : ''}compute_ctl's promotion ended in its reconfigure step (${JSON.stringify(pr.json).slice(0, 80)}): the spec was applied by /configure`
  }
  // The standby is promoted and writes: from here the cold way would take down a compute that serves. A read of the Deployment or the pods that fails (the API server blinking) says nothing of it, so it is read again
  // until the wait runs out; a stop of the database (the Deployment gone) or the loss of the lease still ends it. When the wait runs out and the cluster never answered, the standby itself is asked.
  const t1 = io.now()
  let unread = ''
  for (;;) {
    try {
      await assertRunning(c)
      leading(`rollover ${ns}/${name}: the promoted standby`)
      const p = (await podsOf(name)).find((x) => x.metadata.name === c.standby)
      unread = ''
      if (p && podReady(p)) return
    } catch (e) {
      if (e instanceof Gone || e instanceof NotLeading) throw e
      unread = String((e as any)?.message ?? e).replace(/: the rollover is put off.*$/, '').slice(0, 160)
    }
    if (io.now() - t1 > PROMOTED_WAIT_MS) {
      // the cluster's API could not be read for the whole wait: the standby's own compute_ctl says whether it runs, and when it does it serves (its readiness is the kubelet's, which needs no reading of ours)
      if (unread && (await io.ctl(c.standbyIP!, 'GET', '/status', undefined, 5000).catch(() => null))?.json?.status === 'running') { c.note = `${c.note ? `${c.note}; ` : ''}the cluster could not be read for ${Math.round(PROMOTED_WAIT_MS / 1000)} s (${unread}): the promoted standby answers as running`; return }
      throw new Error(`the promoted standby was not Ready in ${Math.round(PROMOTED_WAIT_MS / 1000)} s${unread ? ` (the cluster could not be read: ${unread})` : ''}`)
    }
    await io.sleep(250)
  }
}
/** The pooled address's hold released (once: after the route moved, or whatever ended the rollover). */
async function resumePooled(c: Ctx): Promise<void> {
  if (!c.pooled) return
  c.pooled = false
  await io.resumePool(c.name)
}
/** Whether the standby is a writable primary now (promoted and out of recovery). */
async function writable(c: Ctx): Promise<boolean> {
  return (await io.psql(c.standby!, "select (not pg_is_in_recovery() and current_setting('transaction_read_only') = 'off')::int", 15_000).catch(() => '')).trim() === '1'
}
/** The primary's spec applied to a promoted standby by /configure: the roles, the databases and the settings a running primary has (the step compute_ctl's own promotion ends with). */
async function applySpec(c: Ctx): Promise<void> {
  const conf = await io.ctl(c.standbyIP!, 'POST', '/configure', { ...c.cfg, spec: { ...c.cfg!.spec, skip_pg_catalog_updates: true } }, 30_000).catch((e) => ({ status: 0, json: { error: String(e) } }))
  if (conf.status !== 200) throw new Error(`the standby was promoted but its spec was not applied: ${conf.status} ${JSON.stringify(conf.json).slice(0, 200)}`)
}

/** The standby serves: its spec is the stored one, the status says so, the Deployment is as it was but for the template, and the replicas a higher connection limit leaves below their primary's are woken on it. */
async function finish(c: Ctx): Promise<void> {
  const { ns, name, d } = c
  leading(`rollover ${ns}/${name}: the end`)
  // the stored spec is the new compute's (a pod of this template that starts again reads it, a hook posts it), written before the status that opens the door; it is tried again, and when it cannot be stored the rollover still
  // ends (the promoted compute serves: it is never taken down for a spec that could not be written, and the next start reads the previous one, which is a valid primary's)
  let stored = false
  for (let i = 0; i < 3 && !stored; i++) stored = await withComputeLock(name, async () => storeSpec(name, c.cfg)).catch(() => false)
  if (!stored) c.note = `${c.note ? `${c.note}; ` : ''}its spec could not be stored (the next start reads the previous one)`
  const gap = c.doorAt ? io.now() - c.doorAt : undefined
  await patchStatus({ metadata: { namespace: ns, name } }, {
    phase: 'done', completed: c.id, endedAt: isoNow(), message: `rolled over to ${c.standby}: ${c.cache ?? 'its cache was not carried'}${c.note ? `; ${c.note}` : ''}${c.unlogged ? `; ${c.unlogged} unlogged table(s) came up empty, as they do after any restart` : ''}`,
    pods: null, nodes: null, ...(gap !== undefined ? { gapMs: gap } : {}), sessionsCut: c.sessions, ...(c.cache ? { cache: c.cache } : {}), failures: null, failuresSince: null, stoppedAt: null, putOffUntil: null, staleSince: null, unlogged: null, growth: null, carriesHeld: null,
    // a step-up by growth is one of the day's: the day began at the first of them
    ...(c.growth ? { stepUps: (c.stepUps0?.n ?? 0) + 1, stepUpsSince: c.stepUps0?.n ? c.stepUps0.since : isoNow() } : {}),
  })
  // from here the standby serves and the status says so: nothing below puts anything back (a failure is told, never undone: undoing it would take down the compute that serves)
  c.done = true
  forgetDbs(); forgetAddrs(); forgetClusters()
  await resumePooled(c)
  const tell = (what: string) => (e: unknown) => console.log(`rollover ${ns}/${name}: after the end, ${what}: ${e}`)
  // the Deployment as every compute has it (one pod may go before another comes), and the Secret without the rollover's keys
  await patchDeployment(name, [{ op: 'replace', path: '/spec/strategy', value: { type: 'RollingUpdate', rollingUpdate: { maxSurge: 1, maxUnavailable: 1 } } }]).catch(tell('its strategy'))
  await kube('PATCH', `/api/v1/namespaces/${CNS}/secrets/compute-${name}`, { data: { [standbyKey(c.id)]: null, [beforeKey(c.id)]: null } }, 'application/merge-patch+json').catch(tell('its keys'))
  await recordStep(d, c.plan, c.carriesHeld).catch(tell('its step'))
  bump('rollovers_total')
  console.log(`rollover ${ns}/${name}: ${c.old} replaced by ${c.standby} in ${gap ?? '?'} ms behind the door; ${c.sessions} session(s) cut; ${c.cache ?? 'no cache note'}`)
  // a replica below its primary's connection limit stops replaying: the replicas of a primary whose limit rose are put to sleep and wake on it
  if (c.plan.maxConnections > c.oldMax && c.oldMax > 0) {
    for (const r of (await dbObjects().catch(() => [])).filter((x) => x.spec?.replicaOf === name && x.status?.awake)) {
      console.log(`rollover ${ns}/${name}: its replica ${r.metadata.name} would sit below the new connection limit ${c.plan.maxConnections}: put to sleep, it wakes on it`)
      await stopThroughDoor(String(r.metadata.name)).catch((e) => console.log(`rollover: stop ${r.metadata.name}: ${e}`))
    }
  }
}

/**
 * A rollover that did not end with its standby serving: the standby is removed (never to write), the Deployment is put back, and the old compute serves on or, when it had been asked to stop, is made again once every
 * pod of the database is gone. A lost lease ends it with nothing done and nothing written (the acting layer goes on from the status), and what fails after the status said `done` is not put back at all.
 */
async function putBack(c: Ctx, e: unknown): Promise<void> {
  const { ns, name } = c
  if (e instanceof NotLeading) { console.log(`rollover ${ns}/${name}: ${e.message}`); return }
  const msg = String((e as any)?.message ?? e).slice(0, 300)
  if (c.done) { console.log(`rollover ${ns}/${name}: after the end: ${msg}`); return }
  // only a failure of the switch itself counts, against the database and against the platform: the door was shut and the rollover did not end with the standby serving. A check that failed, a standby that
  // was not made, no room, a long transaction, a catch-up that did not come: each is a put-off, the old compute untouched, and counts nothing (a tenant can make a check fail; it must not stop anyone's rollovers).
  const gone = e instanceof Gone, putOff = e instanceof PutOff || (!gone && !c.switching)
  console.log(`rollover ${ns}/${name}: ${gone ? 'ended' : putOff ? 'put off' : 'put back'}: ${msg}${c.terminateAsked && !c.stopped ? ' (the old compute had been asked to stop: a new one is started at once)' : ''}`)
  let cleanupFailed = ''
  try { await cleanup(c) } catch (x) {
    if (x instanceof NotLeading) { console.log(`rollover ${ns}/${name}: ${x.message}`); return }
    cleanupFailed = String((x as any)?.message ?? x).slice(0, 200)
    console.log(`rollover ${ns}/${name}: cleanup: ${x}`)
  }
  const obj = await dbObject(name)
  const r: RolloverStatus = obj?.status?.rollover ?? {}
  const failed = !gone && !putOff
  // a standby that never ran (a compute image that cannot start) is no failure of a switch, so it is never the platform's, but it is this database's own: after `failuresPerDay` of them in a day it starts no more by itself
  const neverRan = e instanceof StandbyNeverRan
  const day = Date.parse(String(r.failuresSince ?? ''))
  const fresh = !Number.isFinite(day) || io.now() - day >= 86_400_000
  const failures = (failed || neverRan ? ((fresh ? 0 : r.failures ?? 0) + 1) : (fresh ? 0 : r.failures ?? 0))
  if (failed || neverRan) bump('rollover_failures_total')
  const why = c.terminateAsked ? `failed after the old compute was asked to stop, so a new one was started at once (a cold start): ${msg}` : `failed, put back: ${msg}`
  // (a drain that has waited as long as it will and is not forced (a cordon that nothing evicts, a long transaction that stays) is tried at the normal put-off, not every minute: each try makes a standby)
  const pastWait = c.trigger === 'drain' && c.drainDeadline !== undefined && io.now() >= c.drainDeadline && !c.drainForce
  const held = c.trigger === 'drain' && c.drainDeadline !== undefined && c.drainDeadline > io.now() ? `; the drain of its machine waits for it until ${new Date(c.drainDeadline).toISOString()}, and then goes on` : ''
  // a put-off after the old compute was asked to stop is no put-off: the compute that serves now was made cold (the cleanup did it), and the status says that, not "tried again after the put-off"
  const coldAfter = putOff && !gone && c.terminateAsked && !c.stopped
  const message = `${coldAfter ? `ended after the old compute was asked to stop, so a new one was started at once (a cold start): ${msg.replace(/: the rollover is put off.*$/, '')}` : failed ? why : neverRan ? `failed, put back: ${msg}; it counts toward this database's own stop (${failures} of ${ROLLOVER.failuresPerDay} in a day), not the platform's` : gone ? `ended: ${msg}` : `put off: ${msg}`}${held}${cleanupFailed ? `; the cleanup did not finish: ${cleanupFailed}` : ''}`
  await patchStatus({ metadata: { namespace: ns, name } }, {
    phase: failed || neverRan ? 'failed' : 'waiting', message, pods: null, nodes: null, standbyPod: null,
    // every end of an automatic rollover that is not a success is put off: the next loop does not start at once. A person's request is answered and not asked again by itself, so it leaves no put-off
    // behind to hold the rollover an owner's resize starts next
    // (a drain is tried again within a minute: it waits for it, and a compute that finds room a minute later is rolled before the wait ends)
    putOffUntil: c.trigger === 'command' ? null : new Date(io.now() + (c.trigger === 'drain' && !pastWait ? Math.min(ROLLOVER.putOffMs, DRAIN_RETRY_MS) : ROLLOVER.putOffMs)).toISOString(),
    ...(failed || neverRan ? { endedAt: isoNow() } : {}), ...(c.unlogged !== undefined ? { unlogged: c.unlogged || null } : {}),
    // what the platform's stop reads: kept through later rollovers that end well
    ...(failed && c.trigger !== 'command' ? { switchFailedAt: isoNow() } : {}),
    failures: failures || null, failuresSince: failures ? (fresh ? isoNow() : r.failuresSince ?? isoNow()) : null,
  }).catch(() => undefined)
  forgetDbs(); forgetAddrs(); forgetClusters()
  // a person finds out without reading the status: an event on the Database
  if ((failed || neverRan) && obj) await raiseEvent(obj, 'RolloverFailed', `${message}${failures >= ROLLOVER.failuresPerDay ? '; it starts no more rollovers by itself until one of it ends well' : ''}`)
}
/** An event on the Database (`kubectl describe database <name>` and `kubectl get events` show it): best effort, never a reason for anything else to fail. */
async function raiseEvent(o: any, reason: string, message: string): Promise<void> {
  const ns = String(o.metadata.namespace), now = isoNow()
  await kube('POST', `/api/v1/namespaces/${ns}/events`, {
    apiVersion: 'v1', kind: 'Event', metadata: { generateName: `${o.metadata.name}.`, namespace: ns },
    involvedObject: { apiVersion: `${GROUP}/v1alpha1`, kind: 'Database', name: o.metadata.name, namespace: ns, uid: o.metadata.uid },
    reason, message: message.slice(0, 1000), type: 'Warning', source: { component: 'peat-control' }, firstTimestamp: now, lastTimestamp: now, count: 1,
  }).catch(() => undefined)
}
/**
 * The Deployment as it was before the rollover (kept in the Secret before it was patched). Whether it no longer holds the rollover's template: it was put back, or was never the rollover's (a wake made its own);
 * false when it still does and the copy of what it was is not there to put back (a Secret that lost the key): it is left as it is. A read that is neither a 200 nor a 404 (a 500, a 429: the API server
 * failing for a moment) says nothing of the Deployment, so it throws, and nothing that follows (the pods, the copy's keys) is done: only a 404 says the Deployment is gone, and a Deployment that is gone has no template to put back.
 */
async function putDeploymentBack(c: { name: string; id: string }, sec: { status: number; json: any }): Promise<boolean> {
  // the copy is read the same way: a Secret that is gone has no copy (404), one that could not be read may have it
  if (sec.status !== 200 && sec.status !== 404) throw new Error(`read the compute's Secret: HTTP ${sec.status}`)
  const raw = sec.status === 200 ? sec.json.data?.[beforeKey(c.id)] : undefined
  const dep = await kube('GET', depPath(c.name))
  if (dep.status === 404) return true
  if (dep.status !== 200) throw new Error(`read compute-${c.name}: HTTP ${dep.status}`)
  // the template only while it is still the rollover's (a compute started meanwhile, by a wake, has its own template, which is left); the strategy is the compute's own either way
  const mine = dep.json.spec?.template?.metadata?.labels?.[ROLL_LABEL] === c.id
  if (!raw) return !mine
  const before = JSON.parse(Buffer.from(raw, 'base64').toString())
  // the template is replaced only if it is still the rollover's when the patch is made (a `test` of its label, which the API server judges with the replace): a wake that made its own since the read is not overwritten
  await patchDeployment(c.name, [...(mine ? [{ op: 'test', path: `/spec/template/metadata/labels/${ROLL_LABEL.replace(/~/g, '~0').replace(/\//g, '~1')}`, value: c.id }, { op: 'replace', path: '/spec/template', value: before.template }] : []), { op: 'replace', path: '/spec/strategy', value: before.strategy }])
  return true
}
/**
 * Takes back what a rollover that did not serve left in the cluster: the Deployment's template and strategy as they were, its standby (or the pods of its template) removed and waited for, so that two never run, and its keys.
 * `old` is the compute that serves, never removed. Every step tolerates being done already, and a lost lease ends it (NotLeading). It returns false, having removed no pod, when the Deployment still holds the rollover's
 * template and cannot be put back.
 */
async function takeBack(c: { ns: string; name: string; id: string }, sec: { status: number; json: any }, old?: string): Promise<boolean> {
  const { name, id } = c
  const keys = async () => { if (sec.status === 200) await kube('PATCH', `/api/v1/namespaces/${CNS}/secrets/compute-${name}`, { data: { [standbyKey(id)]: null, [beforeKey(id)]: null } }, 'application/merge-patch+json') }
  // the Deployment as it was: the standby's ReplicaSet is scaled down by the Deployment's own controller
  if (!(await putDeploymentBack(c, sec))) return false
  // the standby never serves: removed at once, and waited for before the rollover ends, so that two never run
  const standbys = async () => (await podsOf(name)).filter((x) => x.metadata.labels?.[ROLL_LABEL] === id && x.metadata.name !== old)
  for (const p of await standbys()) await kube('DELETE', `/api/v1/namespaces/${CNS}/pods/${p.metadata.name}`, { gracePeriodSeconds: 0 })
  for (let i = 0; i < 20; i++) { leading(`rollover ${c.ns}/${name}: the standby's end`); if ((await standbys()).length === 0) break; await io.sleep(1000) }
  await keys()
  return true
}
/**
 * Takes back what a rollover left that ended without its standby serving and whose pods are still being made: its template is still in the Deployment (the clean-up was refused, or the control layer
 * that ran it ended before it finished), so the Deployment goes on making a pod of it that is told to hold and is never Ready. The Deployment is put back as it was, the pods removed and the keys with them, so that the
 * database ends with its one compute; only then may a rollover of it start (it keeps the Deployment's template as the one to put back). True when the database may go on to the rest of its turn; false, with the reason in
 * the log and in `status.rollover.message`, when the Deployment could not be put right (a person's `peat stop` clears it: a start makes the template again).
 */
async function clearLeftover(o: any): Promise<boolean> {
  const ns = String(o.metadata.namespace), name = String(o.metadata.name), key = keyOf(ns, name)
  try {
    // the lists were read before this database's turn: a rollover that began since is not one that left anything, and the pods are read again
    const now = ok(await kube('GET', dbObjectPath(ns, name)), `read ${name}`, [404]).json
    if (!now) return false
    const r: RolloverStatus | undefined = now.status?.rollover
    if (rolloverActive(r)) return false
    const pods = (await podsOf(name)).filter((p) => !p.metadata.deletionTimestamp)
    // a rollover's label on a pod that is Ready is a pod that serves (a status that was lost), never one to take away: nothing of that rollover is touched
    const serving = new Set(pods.filter((p) => podReady(p)).map((p) => p.metadata.labels?.[ROLL_LABEL]))
    const ids = [...new Set(pods.filter((p) => isLeftoverPod(p, r)).map((p) => String(p.metadata.labels[ROLL_LABEL])))].filter((id) => !serving.has(id))
    for (const id of ids) {
      leading(`rollover ${key}: a rollover's leftover`)
      const sec = await kube('GET', `/api/v1/namespaces/${CNS}/secrets/compute-${name}`)
      if (!(await takeBack({ ns, name, id }, sec))) throw new Error(`the Deployment holds the template of the rollover ${id}, which ended without serving, and the copy of what it was before is not in the compute's Secret: nothing was changed`)
      console.log(`rollover ${key}: the pods of the rollover ${id}, which ended without its standby serving, were never Ready: the Deployment is put back as it was and they are removed`)
      bump('rollover_leftovers_cleared_total')
      forgetDbs()
    }
    return true
  } catch (e) {
    if (e instanceof NotLeading) return false
    const message = `an earlier rollover left its template in the compute's Deployment and it could not be put back (${String((e as any)?.message ?? e).replace(/\s+/g, ' ').slice(0, 220)}): no rollover of it starts until it is; peat stop clears it, and the compute then starts again from its own template`
    const r: RolloverStatus | undefined = o.status?.rollover
    // told when it changes: the loop meets it every few seconds until a person clears it
    if (r?.message !== message) {
      console.log(`rollover ${key}: ${message}`)
      await patchStatus(o, { phase: r?.phase === 'failed' || r?.phase === 'stopped' ? r.phase : 'waiting', message }).catch(() => undefined)
    }
    return false
  }
}
/**
 * Takes back what a rollover made: its standby, the Deployment's template and strategy, the keys. Every step tolerates being done already, and a lost lease ends it (NotLeading).
 * Once the old compute was asked to stop (`terminateAsked`) it is the cold way instead: nothing proves that no writer is left, so the database's compute is scaled to none, every pod (the old, the standby that may
 * have been promoted) is deleted, and a new compute is started at once, by a start as any wake makes it (a fresh spec, and a start of a primary settles the log with the safekeepers at a higher term, which fences what is left).
 */
async function cleanup(c: Ctx): Promise<void> {
  const { name, id } = c
  leading(`rollover ${c.ns}/${name}: the clean-up`)
  const sec = await kube('GET', `/api/v1/namespaces/${CNS}/secrets/compute-${name}`)
  const keys = async () => { if (sec.status === 200) await kube('PATCH', `/api/v1/namespaces/${CNS}/secrets/compute-${name}`, { data: { [standbyKey(id)]: null, [beforeKey(id)]: null } }, 'application/merge-patch+json') }
  if (c.terminateAsked) {
    // every pod of the database is ended (the old, and the standby that may have been promoted) and a compute is started at once, as every replacement of a compute starts one: its start settles the log with the
    // safekeepers at a higher term, which fences any writer that is left (the old compute, a promoted standby) for good. Nothing waits for the pods to be gone: a wake meanwhile starts the same compute.
    await stopCompute(name, false, false)
    // (the start below makes the Deployment's template again, so a copy that could not be read or put back is no reason to leave the database with no compute)
    await putDeploymentBack(c, sec).catch((x) => console.log(`rollover ${c.ns}/${name}: the Deployment was not put back before the new compute: ${x}`))
    await keys()
    const d = await getDb(name)
    leading(`rollover ${c.ns}/${name}: the new compute`)
    // a compute stopped under the rollover stays stopped: the next connection wakes it
    if (d && !c.stopped) await startCompute(d)
    return
  }
  if (!(await takeBack(c, sec, c.old))) throw new Error(`the Deployment holds this rollover's template and the copy of what it was before is not in the compute's Secret`)
}

/**
 * A rollover found under way by a layer that did not start it (the acting layer restarted, or another took the lease). Before the old compute was asked to stop it is put back (the old compute serves, nothing was touched).
 * After it was asked: if the standby serves (it is Ready only as a writable primary) its spec is applied as the normal path applies it and the rollover is finished; otherwise the cold way, as any failure after the ask ends.
 */
export async function resumeRollover(o: any): Promise<void> {
  const ns = String(o.metadata.namespace), name = String(o.metadata.name), r: RolloverStatus = o.status.rollover
  const d = recordOf(o)
  if (!d || !r.id || !r.oldPod) return
  const key = keyOf(ns, name)
  holding.set(key, r.nodes ?? [])
  const ctx: Ctx = { ns, name, id: r.id, d, trigger: String(r.kind ?? ''), old: r.oldPod, oldIP: '', plan: undefined as unknown as StartPlan, terminateAsked: false, oldStopped: false, done: false, switching: false, sessions: 0, oldMax: 0, standby: r.standbyPod, allowUnlogged: true,
    // what the layer that began it knew: a step-up by growth counts toward the day's, and the need it carried goes on to the new compute
    ...(r.growth ? { growth: true } : {}), stepUps0: { n: stepUpsToday(r, io.now()), since: r.stepUpsSince }, carriesHeld: r.carriesHeld === true }
  try {
    leading(`rollover ${key}`)
    const pods = await podsOf(name)
    const standby = pods.find((p) => p.metadata.labels?.[ROLL_LABEL] === r.id && p.metadata.name !== r.oldPod && !p.metadata.deletionTimestamp)
    const oldPod = pods.find((p) => p.metadata.name === r.oldPod && !p.metadata.deletionTimestamp)
    ctx.oldIP = String(oldPod?.status?.podIP ?? '')
    if (r.phase === 'preparing') throw new PutOff('the control layer was restarted while the standby was being made: put back')
    // switching: the old compute was asked to stop only when the status says so (written before the ask); before that nothing was touched, and it serves on
    if (!r.terminateAskedAt) throw new PutOff('the control layer was restarted during the switch, before the old compute was asked to stop: put back')
    ctx.terminateAsked = true
    ctx.switching = true
    if (standby && podReady(standby)) {
      // the standby serves (promoted: it is Ready only as a writable primary): the spec is applied as the normal path applies it, then the rollover ends as it would have
      ctx.standby = String(standby.metadata.name)
      ctx.standbyIP = String(standby.status?.podIP ?? '')
      ctx.oldStopped = true
      // the step the standby was made in (its pod's mark), so that the spec applied is the one it started with
      const made = markOf(standby)
      // (the status still describes the old compute, whose connection limit the first layer kept, so this plan is the standby's)
      const plan = await sizeFor(d, { atLeast: made?.top ?? quantityBytes(standby.spec?.containers?.find((x: any) => x.name === 'compute')?.resources?.limits?.memory), measured: ctx.carriesHeld, minConnections: Number(o.status?.step?.maxConnections) || undefined })
      // recorded under the standby's own mark time, not now: the size loop ties what a compute held to the status by that time (`status.step.at` is the mark's `at`), and a record under another time would leave its need unmeasured for the rest of the awake period
      ctx.plan = made ? { ...plan, record: { ...plan.record, at: made.at }, mark: { ...plan.mark, at: made.at } } : plan
      ctx.cfg = await buildSpec(d, startOf(ctx.plan), 'primary')
      // the old compute's connection limit, which the status still holds: a replica below the new one stops replaying, so a limit that rose puts the replicas to sleep as it does for the layer that began the rollover
      ctx.oldMax = Number(o.status?.step?.maxConnections) || 0
      await applySpec(ctx)
      await finish(ctx)
      return
    }
    throw new Error('the control layer was restarted during the switch, after the old compute was asked to stop and before the standby served')
  } catch (e) {
    await putBack(ctx, e)
  } finally { holding.delete(key) }
}
