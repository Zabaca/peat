// Part of the control layer's program (src/control.ts says what the program is): what is watched: computes that are lost, certificates renewed, storage nodes warming up.
import { certInfo, certNeedsReload, givePlacement, judgeProbes, soleDeploymentPod, replaceAtOnce, replaceInOrder, tcpUp } from '../storage-spec'
import { type Db, knownDb, readRecords } from '../records'
import { CNS, OFF_PLATFORM, NAMES, PEAT_LABEL, PEAT_LABEL_VALUE, WITNESS_MACHINES } from './config'
import { kube, ok, pageserverHost, scoped, storcon } from './cluster'
import { dbObjects, getDb, listDbs, recordObjects, RECORDS } from './db-records'
import { computePlacementOps, DEAD_AFTER, DEAD_TAINT, depPath, LIVE_NODE_UNREACHABLE_AFTER, notReadyFor, podReady, podsOf, postStoredSpec, refreshSpec, START_GRACE_S, STUCK_S } from './compute'
import { tlsSecret } from './database'
import { isLeader, reapHaPods } from './leader'
import { moveTargets } from './move-run'
import { rolloverOwns } from '../rollover'

// ---- the reconciler: a compute that is unknown, stuck or on a dead machine is gone, and is replaced
// Two signals, both ours. (1) Each worker's kubelet port is dialed every PROBE_EVERY_MS; DEAD_AFTER failures in a row mean the machine is dead, and it gets the dead taint (DEAD_TAINT, NoSchedule)
// so that nothing is made on it (removed after DEAD_AFTER answers). Kubernetes itself takes about 50 s to mark such a machine NotReady. (2) Each compute pod's Postgres port is dialed; a pod that answers no
// probe on a dead machine, or fails its status, or was never Ready, or has no owner or no database, is deleted with no grace period: the Deployment makes the next one, from a spec refreshed first.
// A control layer on the dead machine itself can do nothing: Kubernetes' own eviction (5 s toleration, after its 50 s) is the fallback.
interface NodeState { name: string; ip: string; fails: number; oks: number; dead: boolean; tainted?: boolean }
export const nodeStates = new Map<string, NodeState>()
// The machines outside the platform's that are probed too (WITNESS_MACHINES: a keeper's outside machine, the controller's): they weigh in the rule below
// and are never declared dead or tainted, and no other part of this layer reads them as machines of the platform (the replacement pools and the
// gateway view read `nodeStates` alone).
interface WitnessState { name: string; ip: string; fails: number; oks: number; down: boolean }
export const witnessStates = new Map<string, WitnessState>()
let nodesRead = 0
export const counters: Record<string, number> = {}
export const bump = (k: string, by = 1) => { counters[k] = (counters[k] ?? 0) + by }
const taintNode = async (name: string, on: boolean) => {
  const n = ok(await kube('GET', `/api/v1/nodes/${name}`), 'read node').json
  if (n.metadata?.labels?.[PEAT_LABEL] !== PEAT_LABEL_VALUE) throw new Error(`${name} is not a platform machine: not tainted`)
  const taints = ((n.spec?.taints ?? []) as any[]).filter((t) => t.key !== DEAD_TAINT)
  if (on) taints.push({ key: DEAD_TAINT, value: NAMES.deadTaint.value, effect: NAMES.deadTaint.effect })
  await kube('PATCH', `/api/v1/nodes/${name}`, { spec: { taints } }, 'application/merge-patch+json')
}
export async function probeNodes() {
  if (Date.now() - nodesRead > 10_000) {
    // The platform's machines: nodes are listed by their label, so what is declared dead and tainted below is these and no other node (the main node, the database machine, the CI and sandbox machines
    // are never listed as one of them; the admission rule peat-control-keeps-to-peat-nodes refuses a change to any other node whatever this code does). The witnesses are read by name below.
    const r = await kube('GET', `/api/v1/nodes?labelSelector=${encodeURIComponent(`${PEAT_LABEL}=${PEAT_LABEL_VALUE}`)}`)
    if (r.status === 200) {
      nodesRead = Date.now()
      for (const n of r.json.items as any[]) {
        if (n.metadata.labels?.[PEAT_LABEL] !== PEAT_LABEL_VALUE) continue
        const ip = (n.status.addresses as any[]).find((a) => a.type === 'InternalIP')?.address
        if (!ip) continue
        const s = nodeStates.get(n.metadata.name)
        if (s) s.ip = ip
        else nodeStates.set(n.metadata.name, { name: n.metadata.name, ip, fails: 0, oks: 0, dead: false })
      }
      const listed = new Set((r.json.items as any[]).map((n) => n.metadata.name as string))
      for (const k of [...nodeStates.keys()]) if (!listed.has(k)) nodeStates.delete(k)
      await readWitnesses()
    }
  }
  const all = [...nodeStates.values()]
  const outside = [...witnessStates.values()]
  const [platformAnswers, witnessAnswers] = await Promise.all([Promise.all(all.map((s) => tcpUp(s.ip, 10250, 1500))), Promise.all(outside.map((w) => tcpUp(w.ip, 10250, 1500)))])
  // "everything is down" is more likely this program's own network than every machine: nothing is declared dead when half or more of the machines fail at once, read over the platform's alone or over all of them, the witnesses too (a witness can help a declaration, never stop one; a pod that is not on a platform machine counts them only while a platform machine answers it: OFF_PLATFORM)
  const { declared, recovered, witnessesDown, witnessesUp } = judgeProbes(all, outside, { platform: platformAnswers, witnesses: witnessAnswers }, DEAD_AFTER, OFF_PLATFORM)
  for (const s of declared) { console.log(`reconcile: machine ${s.name} (${s.ip}) is dead: ${s.fails} probes of its kubelet failed`); bump('machines_declared_dead_total') }
  for (const s of recovered) console.log(`reconcile: machine ${s.name} answers again`)
  // a witness is told when it stops answering and when it answers again (never each probe): one that is down is a reading the control layer cannot take, and says nothing else
  for (const w of witnessesDown) { console.log(`reconcile: witness ${w.name} (${w.ip}) does not answer: ${w.fails} probes of its kubelet failed; it is never declared dead, and it counts against a declaration only where the platform's machines alone would not allow it${OFF_PLATFORM ? ' (and this pod is not on a platform machine, so it counts only while a platform machine answers it)' : ''}`); bump('witnesses_down_total') }
  for (const w of witnessesUp) console.log(`reconcile: witness ${w.name} answers again`)
  for (const s of all) {
    // only the acting control layer changes a machine's taints (it also repairs one a former leader left behind)
    if (isLeader && s.dead !== s.tainted) { s.tainted = s.dead; await taintNode(s.name, s.dead).catch((e) => { s.tainted = !s.dead; console.log(`taint ${s.name}: ${e}`) }) }
  }
}
/**
 * The witnesses, read by name (they carry no platform label): a machine outside the platform's that is probed with it. One that is a platform
 * machine is not a witness; one the cluster does not know (a 404) is dropped; a read that fails otherwise leaves what is known as it is.
 */
async function readWitnesses() {
  for (const name of WITNESS_MACHINES) {
    if (nodeStates.has(name)) { witnessStates.delete(name); continue }
    const g = await kube('GET', `/api/v1/nodes/${encodeURIComponent(name)}`).catch(() => null)
    if (!g) continue
    if (g.status === 404) { witnessStates.delete(name); continue }
    if (g.status !== 200) continue
    const ip = ((g.json.status?.addresses ?? []) as any[]).find((a) => a.type === 'InternalIP')?.address
    if (!ip) continue
    const w = witnessStates.get(name)
    if (w) w.ip = ip
    else witnessStates.set(name, { name, ip, fails: 0, oks: 0, down: false })
  }
}

export const podFails = new Map<string, number>() // pod uid -> consecutive failed probes of its Postgres port
/**
 * Gives a compute's Deployment the placement of now (the one a replacement's caller has read, or it reads it); whether it is current. A
 * refused patch throws. Only for a pod that is the Deployment's sole pod (soleDeploymentPod): a patch of the template rolls the pod its
 * ReplicaSet has made, and a pod that is an ended leftover, terminating or ownerless is replaced while that one usually serves already.
 */
async function placeCompute(name: string, replacing: any, read?: any): Promise<boolean> {
  const dep = read ?? await kube('GET', depPath(name)).then((r) => (r.status === 200 ? r.json : null))
  return givePlacement(dep, computePlacementOps, async (ops) => {
    ok(await kube('PATCH', depPath(name), ops, 'application/json-patch+json'), `place compute-${name}`)
    console.log(`reconcile: compute-${name} given the machines' placement of now (its template had an older one)`)
  }, async () => {
    if (soleDeploymentPod(replacing, await podsOf(name))) return true
    console.log(`reconcile: compute-${name} not given the machines' placement of now: ${replacing.metadata.name} is not its sole pod, and a patch would roll the pod that serves`)
    return false
  })
}
export const placementRefused = new Set<string>() // pod uid -> its Deployment could not be given the machines' placement: the at-once replacement does not try that pod again
/**
 * Whether the pod was deleted. `refused` is the Deployment of a pod the scheduler refused for its Deployment's old placement (reconcileComputes): its pod is then deleted only once the Deployment is current, and
 * else kept for the ordinary checks (replaceAtOnce).
 */
export async function replaceCompute(p: any, d: Db | null, reason: string, refused?: any): Promise<boolean> {
  const name = p.metadata.labels?.compute as string
  console.log(`reconcile: ${refused !== undefined ? 'trying to replace' : 'replacing'} compute pod ${p.metadata.name} of ${name} on ${p.spec?.nodeName ?? '?'}: ${reason}`)
  // a Deployment made before the machines' label or taint changed would make the next pod where it cannot be placed (stuck, replaced, again): where it may run is brought current
  // first, when the pod is the Deployment's sole pod (placeCompute); then the patch is no extra restart, the pod going anyway. Only that:
  // its other parts wait for a wake from sleep (startCompute)
  const deleted = await replaceInOrder({
    name, log: (l) => console.log(l), placementRequired: refused !== undefined,
    refresh: async () => { if (d) await refreshSpec(d) },
    place: async () => (d ? await placeCompute(name, p, refused) : true),
    remove: async () => {
      bump('compute_replacements_total')
      await kube('DELETE', `/api/v1/namespaces/${CNS}/pods/${p.metadata.name}`, { gracePeriodSeconds: 0 })
      podFails.delete(p.metadata.uid)
    },
  })
  if (!deleted) console.log(`reconcile: compute pod ${p.metadata.name} of ${name} kept: its Deployment was not given the machines' placement (the patch was refused, or another pod of it is one its Deployment runs), so a pod made again would be refused as this one is; this is not tried again for this pod, and the stuck check replaces it once it is older than ${STUCK_S} s`)
  return deleted
}
export async function reconcileComputes() {
  if (!isLeader) return
  await reapHaPods()
  const pods = ok(await kube('GET', `/api/v1/namespaces/${CNS}/pods?labelSelector=app%3Dpeat-compute`), 'list compute pods').json.items as any[]
  // a database is known by its object's status or by the platform's record of it: a status wiped, or a switch before the copy has made
  // the Database objects, leaves the record, and a serving compute is not killed for that
  const dbs = new Map((await listDbs()).map((d) => [d.name, d]))
  const recs = await readRecords(RECORDS)
  // and a move's own compute, by the move under way that made it
  const targets = moveTargets(await dbObjects())
  // a rollover's standby and, while it switches, the old compute are the rollover's own: they are not Ready by design and are never judged stuck here
  const rollovers = new Map((await recordObjects()).map((o) => [String(o.metadata.name), o.status?.rollover]))
  const live = new Set<string>()
  await Promise.all(pods.map(async (p) => {
    if (p.metadata.deletionTimestamp && !(p.spec?.nodeName && nodeStates.get(p.spec.nodeName)?.dead)) return
    live.add(p.metadata.uid)
    const name = p.metadata.labels?.compute as string
    const d = knownDb(name, dbs, recs) ?? targets.get(name) ?? null
    if (d && rolloverOwns(p, rollovers.get(name))) return
    const age = (Date.now() - Date.parse(p.metadata.creationTimestamp)) / 1000
    try {
      if (!d) return await replaceCompute(p, null, 'unknown: no database record')
      if (!p.metadata.ownerReferences?.length) return await replaceCompute(p, d, 'unknown: no owner (a bare pod nothing would replace)')
      const phase = p.status?.phase
      if (phase === 'Failed' || phase === 'Succeeded' || phase === 'Unknown' || p.status?.reason === 'Evicted' || p.status?.reason === 'NodeLost') return await replaceCompute(p, d, `unknown: phase ${phase} ${p.status?.reason ?? ''}`)
      const node = nodeStates.get(p.spec?.nodeName)
      // at once, not after STUCK_S: the scheduler says it cannot place the pod, and the Deployment it came from has an older placement than the machines now have. A pod it could not help (the Deployment refused
      // the patch) goes on to the checks below, the stuck one among them, and is not tried again
      if (await replaceAtOnce(p, placementRefused, async () => { const dep = await kube('GET', depPath(name)); return dep.status === 200 ? dep.json : null }, computePlacementOps, (older) => replaceCompute(p, d, "unschedulable: its Deployment's placement is older than the machines' now", older)) === 'deleted') return
      // not Ready for STUCK_S in a row, counted from when its Ready condition last turned: a pod that served and fails its readiness query for a moment is not stuck (replacing it ends every session it holds)
      const notReady = notReadyFor(p)
      if (notReady > STUCK_S) return await replaceCompute(p, d, `stuck: not Ready for ${Math.round(notReady)} s`)
      if (age <= START_GRACE_S || !p.status?.podIP) return
      const up = await tcpUp(p.status.podIP, 5432, 1500)
      const fails = up ? 0 : (podFails.get(p.metadata.uid) ?? 0) + 1
      podFails.set(p.metadata.uid, fails)
      if (fails >= 1 && node?.dead) return await replaceCompute(p, d, `dead machine ${node.name}: its Postgres port does not answer`)
      if (fails >= LIVE_NODE_UNREACHABLE_AFTER) return await replaceCompute(p, d, `unreachable: ${fails} failed probes of its Postgres port on a machine that answers`)
    } catch (e) { console.log(`reconcile ${p.metadata.name}: ${e}`) }
  }))
  for (const uid of podFails.keys()) if (!live.has(uid)) podFails.delete(uid)
  for (const uid of placementRefused) if (!live.has(uid)) placementRefused.delete(uid)
}
// ---- a running compute's certificate: Postgres reads ssl_cert_file only at start or on a reload, and nothing else asks it to (storage-spec.ts, `certNeedsReload`). Every five minutes the acting layer looks at each awake
// compute's `tls-<name>` Secret; one that changed after its pod started (cert-manager renewed it) and has had five minutes to reach the pod's mounted file gets its stored spec posted to compute_ctl's /configure, which
// reloads Postgres (no restart, no dropped connection: the same call the compute hook makes for a moved pageserver, here with nothing changed but the file). A failure is logged and tried again at the next look; it
// NEVER replaces the compute (unlike the hook, a reload that does not work must not restart a database that is serving).
export const certReloaded = new Map<string, string>() // pod uid -> the serial of the certificate its last reload was made for
export async function reloadRenewedCerts() {
  if (!isLeader) return
  const pods = ok(await kube('GET', `/api/v1/namespaces/${CNS}/pods?labelSelector=app%3Dpeat-compute`), 'list compute pods').json.items as any[]
  const live = new Set<string>()
  for (const p of pods) {
    if (p.metadata.deletionTimestamp || !podReady(p) || !p.status?.podIP) continue
    live.add(p.metadata.uid)
    const name = p.metadata.labels?.compute as string
    const sec = await kube('GET', `/api/v1/namespaces/${CNS}/secrets/${tlsSecret(name)}`)
    if (sec.status !== 200) continue
    // the certificate itself (its serial and its issue time), against when the compute's CONTAINER started (after its volume was mounted): a Secret written for another reason, or after the pod was admitted, is no new certificate
    const cert = certInfo(Buffer.from(String(sec.json?.data?.['tls.crt'] ?? ''), 'base64').toString())
    const startedAt = Date.parse(String((p.status?.containerStatuses ?? []).find((c: any) => c.name === 'compute')?.state?.running?.startedAt ?? ''))
    if (!cert || !certNeedsReload({ notBeforeMs: cert.notBeforeMs, startedAtMs: startedAt, nowMs: Date.now(), serial: cert.serial, reloadedFor: certReloaded.get(p.metadata.uid), settleMs: 300_000 })) continue
    try {
      if (!(await getDb(name))) continue
      // the stored spec, posted as it is (only the reload is wanted: the roles are not applied again, and a catalog step that outlasts the post's timeout cannot leave compute_ctl busy when a hook comes)
      const r = await postStoredSpec(name, p.status.podIP, (stored) => ({ ...stored.cfg, spec: { ...stored.cfg.spec, skip_pg_catalog_updates: true } }))
      if (r.posted && !r.ok) { console.log(`cert-reload ${name}: configure answered ${r.why}: tried again at the next look`); bump('cert_reload_failures_total'); continue }
      certReloaded.set(p.metadata.uid, cert.serial)
      bump('cert_reloads_total')
      console.log(`cert-reload: ${name} (${p.metadata.name}) asked to reload: its certificate (serial ${cert.serial}) was issued at ${new Date(cert.notBeforeMs).toISOString()}, after its container started`)
    } catch (e) { console.log(`cert-reload ${name}: ${e}: tried again at the next look`); bump('cert_reload_failures_total') }
  }
  for (const uid of certReloaded.keys()) if (!live.has(uid)) certReloaded.delete(uid)
}
// ---- how long each storage node has been warming up: the storage controller does not fail a warming-up node's tenants over until its grace ends, and exposes no gauge for it, so the acting control layer
// reads /control/v1/node and exports one (`peat_control_node_warming_up_seconds{node}`, 0 when the node is not warming up) for the alert rule.
const warmingSince = new Map<string, number>()
export const nodeWarming: Record<string, number> = {}
export async function pollStorageNodes() {
  if (!isLeader) { for (const k of Object.keys(nodeWarming)) delete nodeWarming[k]; return }
  const r = await storcon('GET', '/control/v1/node')
  if (r.status !== 200 || !Array.isArray(r.json)) return
  for (const n of r.json as any[]) {
    const id = String(n.id)
    const a = typeof n.availability === 'string' ? n.availability : JSON.stringify(n.availability)
    if (/warming/i.test(a)) { if (!warmingSince.has(id)) warmingSince.set(id, Date.now()); nodeWarming[id] = Math.round((Date.now() - warmingSince.get(id)!) / 1000) }
    else { warmingSince.delete(id); nodeWarming[id] = 0 }
  }
  // tenants the controller believes are attached to a node and that the node does not hold (found 2026-11-19, the disk-loss drill: one tenant directory wiped on a pageserver that kept its others; the controller's disk-loss
  // handling acts only when NO tenant is found locally, so that tenant stayed attached on paper and absent on the pageserver, with no metric of anyone's moving)
  const tenants = await storcon('GET', '/control/v1/tenant')
  if (tenants.status !== 200 || !Array.isArray(tenants.json)) return
  const wanted = new Map<number, string[]>()
  for (const t of tenants.json as any[]) { const n = t.shards?.[0]?.node_attached; if (n) wanted.set(n, [...(wanted.get(n) ?? []), t.tenant_id as string]) }
  for (const [node, ids] of wanted) {
    try {
      const r = await fetch(`http://${pageserverHost(node)}:9898/v1/tenant`, { headers: scoped('pageserverapi'), signal: AbortSignal.timeout(4000) })
      if (!r.ok) continue
      const held = new Set(((await r.json()) as any[]).map((x) => x.id as string))
      const missing = ids.filter((id) => !held.has(id))
      missingAttached[String(node)] = missing.length
      for (const id of missing) { if (!missingSince.has(id)) missingSince.set(id, Date.now()) }
      for (const id of ids) if (held.has(id)) missingSince.delete(id)
    } catch { /* an unreachable pageserver is the controller's heartbeat to judge */ }
  }
  // a tenant missing from the pageserver it is attached to for RECOVER_AFTER_S is attached again: the controller is told to detach it and attach it as before (its placement policy is read first and
  // put back), which makes the pageserver fetch it from the object store again; the compute hook follows as for any attach. A cool-down keeps a tenant that stays missing from being flipped in a loop.
  // Only a PARTIAL loss: when more than a few tenants are missing from one node it is the node's event (a restart that has not finished loading its tenants, or a whole disk lost: the controller's own handling),
  // and flipping hundreds of tenants at once overloaded the controller in the first version of this (2026-11-19: 16 flipped during a pageserver's restart, heartbeats timed out). At most one recovery per 2 minutes.
  const worst = Math.max(0, ...Object.values(missingAttached))
  if (worst > MAX_PARTIAL_MISSING) return
  for (const [id, since] of [...missingSince]) {
    if (Date.now() - lastRecovery < 120_000) break
    if (Date.now() - since < RECOVER_AFTER_S * 1000 || Date.now() - (recoveredAt.get(id) ?? 0) < 600_000) continue
    lastRecovery = Date.now()
    recoveredAt.set(id, Date.now()); missingSince.delete(id)
    try {
      const d = await storcon('GET', `/control/v1/tenant/${id}`)
      const policy = d.json?.policy
      if (d.status !== 200 || !policy || policy === 'Detached') continue
      console.log(`recover: tenant ${id} is attached on the controller and absent on its pageserver for ${Math.round((Date.now() - since) / 1000)} s: attaching it again (policy ${JSON.stringify(policy)})`)
      bump('partial_loss_recoveries_total')
      ok(await storcon('PUT', `/control/v1/tenant/${id}/policy`, { placement: 'Detached' }), 'detach')
      await new Promise((r) => setTimeout(r, 5000))
      ok(await storcon('PUT', `/control/v1/tenant/${id}/policy`, { placement: policy }), 'attach again')
    } catch (e) { console.log(`recover ${id}: ${e}`) }
  }
}
export const missingSince = new Map<string, number>()
export const recoveredAt = new Map<string, number>()
const RECOVER_AFTER_S = Number(process.env['RECOVER_AFTER_S'] ?? '60')
const MAX_PARTIAL_MISSING = Number(process.env['MAX_PARTIAL_MISSING'] ?? '3')
let lastRecovery = 0
export const missingAttached: Record<string, number> = {}
