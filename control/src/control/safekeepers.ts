// Part of the control layer's program (src/control.ts says what the program is): the safekeepers: owned, replaced and seeded by this layer.
import { lostMarkStands, ONLY_A_LOST_DISK, NO_REPLACEMENT_MACHINE, closeDecision, retirementWait, DEFAULT_UPLOAD_CONCURRENCY, formatSeedGroup, isPullTimelineFailure, keeperNodeProblem, keeperReplacementVerdict, lostEverywhere, machineGone, membersOffBox, neverWritten, otherReplacementOpen, parseSeedGroup, placementFor, reopenDecision, replaceDecision, replacementMachines, type ReplacementMark, replacementPool, safekeeperStatefulSet, SEED_GROUP_ANNOTATION, seedCompletion, seedDecision, recoveryWaitingFor, seedGroup, staleNewMember, seedIds, type SkRecord, type TimelineRead, topUpPlan } from '../storage-spec'
import { GROUP } from '../names'
import { CONTROL_URL, KEEPER, KEEPER_LABEL, KEEPER_MACHINES, KEEPER_PLACEMENT, NS, PLACEMENT, S3_PREFIX, SK_RESOURCES, SK_SECRETS, SK_SUFFIX, SK_VOLUME, SK_VOLUME_CREATE, SK_ZONE_LABEL, SPREAD } from './config'
import { kube, ok, scoped, storcon } from './cluster'
import { listDbs } from './db-records'
import { depPath, livePod, podReady } from './compute'
import { startCompute, stopCompute } from './database'
import { bump, nodeStates } from './watch'
import { isLeader } from './leader'

// ---- the safekeepers: this layer owns every one of them, and replaces one only when it should (as the first machine cuts of a live platform taught)
// OWNERSHIP. Every safekeeper StatefulSet is this layer's (`peat-storage` declares none: a declaration would drift from what is live the first time one is replaced, and applying it would recreate a replaced member on an
// empty disk). The first three are SEEDED by the acting layer when the platform has no safekeeper StatefulSet and the storage controller lists none (SAFEKEEPER_SEED: `<id>=<machine>,...`), and registered when their pods answer;
// when a StatefulSet exists nothing is seeded, and when the controller lists safekeepers but no StatefulSet exists it is NOT seeded (the members would be empty disks) and a person is told by a metric and a log line.
// WHEN TO REPLACE. A machine that is gone for minutes and comes back with its disk intact must get its safekeeper back, not a replacement that copies every timeline: the first machine cuts of a live platform replaced a safekeeper
// each, at 180 s, though every machine returned in about 175 s. So: a safekeeper whose disk is known LOST (it refused to start empty: the guard's mark) is replaced at once; one that merely does not answer is replaced only
// after SK_GONE_S (default 1800 s, 30 minutes: a machine is back inside a few minutes, an hour is a decision), and only onto a machine that holds no other Active safekeeper (no timeline's set may have two members on one
// machine: its loss would take two of three). With none, it WAITS (`peat_control_sk_replacement_blocked{id}` 1, a log line every 5 minutes, the StatefulSet-not-ready alert keeps the absence seen). A replacement is a new id
// on such a machine, registered with the storage controller; then every timeline that had the lost member is moved to a set with the new one, SK_MIGRATE_PARALLEL at a time (the controller's `safekeeper_migrate`), each retried;
// then the lost one is decommissioned (so nothing is scheduled onto it) and its StatefulSet removed. Progress: GET /sk-replace, and peat_control_sk_* metrics.
const SK_GONE_S = Number(process.env['SK_GONE_S'] ?? '1800')
const SK_MIGRATE_PARALLEL = Number(process.env['SK_MIGRATE_PARALLEL'] ?? '16')
const SK_REPLACE = process.env['SK_REPLACE'] !== '0'
const STORAGE_IMAGE = process.env['STORAGE_IMAGE'] ?? ''
export const skSeen = new Map<number, number>()
const blockedLogged = new Map<number, number>()
const markTried = new Map<number, number>()
const reopenTried = new Map<number, number>()
let openReported = new Set<string>()
interface SkJob { lost: number; newId?: number; node?: string; phase: string; startedAt: number; endedAt?: number; total: number; done: number; failed: number; inFlight: number; maxInFlight: number; parallel: number; note?: string; durationsMs: number[]; created?: boolean; nodeBlips: number; levels: Record<string, { n: number; sumMs: number; since: number }> }
export let skJob: SkJob | null = null
export let skJobHistory: SkJob[] = []
// The safekeeper's pod is `storage-spec.ts`'s (one definition for the three the platform starts with and for a replacement): built here from the environment the Deployment gives this pod.
// stamped with the release of the storage image it runs (RELEASE, from the operator), which the Platform's status reports
const RELEASE = process.env['RELEASE'] ?? ''
export const skStatefulSet = (id: number, node: string) => {
  const o = safekeeperStatefulSet({
    id, node, namespace: NS, image: STORAGE_IMAGE, controlUrl: CONTROL_URL,
    remote: { endpoint: process.env['S3_ENDPOINT'] ?? '', bucket: process.env['S3_BUCKET'] ?? '', region: process.env['S3_REGION'] ?? 'auto', prefix: S3_PREFIX, uploads: { concurrency: Number(process.env['SK_UPLOAD_CONCURRENCY'] || DEFAULT_UPLOAD_CONCURRENCY), maxMbit: Number(process.env['SK_UPLOAD_MAX_MBIT']) || undefined, requests: Number(process.env['S3_CONCURRENCY']) || undefined }, ...(process.env['S3_CA_CONFIGMAP'] ? { ca: { configMap: process.env['S3_CA_CONFIGMAP'], key: process.env['S3_CA_KEY'] || 'ca.crt' } } : {}) },
    secrets: SK_SECRETS,
    placement: placementFor(node, { keeperMachines: KEEPER_MACHINES, platform: PLACEMENT, keeper: KEEPER_PLACEMENT }), volumeRoot: SK_VOLUME, volumeCreate: SK_VOLUME_CREATE, walBackupParallelJobs: Number(process.env['SK_WAL_BACKUP_JOBS'] ?? '2'),
    resources: SK_RESOURCES,
    labels: { 'peat-sk': 'true' },
  })
  if (RELEASE) o.metadata.annotations = { ...(o.metadata.annotations ?? {}), [`${GROUP}/release`]: RELEASE }
  return o
}
/** The machine a member is pinned to: its pod's (placed or waiting), else its StatefulSet's template (a pod the cluster removed with its machine is made again from it), or null. */
export async function memberMachine(id: number, k: typeof kube = kube): Promise<string | null> {
  const m = await skMachine(id, k)
  if (m) return m
  const s = await k('GET', `/apis/apps/v1/namespaces/${NS}/statefulsets/safekeeper-w${id}`)
  return s.status === 200 ? ((s.json?.spec?.template?.spec?.nodeSelector?.['kubernetes.io/hostname'] ?? null) as string | null) : null
}
/**
 * A member whose machine's Node is gone (deleted: the one way to say a machine is lost) stays Pending on it for ever, and nothing says it is lost (its pod never started, so it never refused an empty disk). A Node can be
 * deleted while its machine and disk are fine, so this is NOT the lost-disk mark (`sk-lost-<id>`, which says the disk is gone and counts as evidence of it in `totalLossEvidence` and `lostEverywhere`): it is its own mark,
 * `sk-nodegone-<id>` (label `peat-sk-nodegone`), which starts the replacement on an allowed machine with no hand edit of selectors and is evidence of nothing: retiring such a member, when no surviving quorum holds its
 * timelines, needs `force=1` and says the disks on that machine may still hold the newest writes (`decommissionDecision`). A machine that is unreachable, rebooting, NotReady, or whose label was removed is still a Node and is never marked (`machineGone`).
 */
const NODE_GONE_S = Number(process.env['SK_NODE_GONE_S'] ?? '60')
const SK_NEW_READY_S = Number(process.env['SK_NEW_READY_S'] ?? '600')
const nodeAbsent = new Map<string, number>()
/** Whether the Node of `machine` is gone now (`machineGone`: a 404 on the Node read by name, unbroken for NODE_GONE_S). A read that fails any other way never says gone. */
async function nodeGone(machine: string): Promise<boolean> {
  const n = await kube('GET', `/api/v1/nodes/${encodeURIComponent(machine)}`).catch(() => null)
  const v = machineGone({ nodeStatus: n ? n.status : null, absentSince: nodeAbsent.get(machine), now: Date.now(), afterS: NODE_GONE_S })
  if (v.absentSince === undefined) nodeAbsent.delete(machine); else nodeAbsent.set(machine, v.absentSince)
  return v.gone
}
async function markMembersOnGoneMachines(list: any[]) {
  for (const sk of list) {
    if (sk.scheduling_policy !== 'Active') continue
    const machine = await memberMachine(sk.id)
    if (!machine) continue
    const mark = `/api/v1/namespaces/${NS}/configmaps/sk-nodegone-${sk.id}`
    if (!(await nodeGone(machine))) {
      // the machine came back (a Node of its name again) before a replacement was made: the member is not lost and its mark is taken away; a replacement already begun is finished by the member answering again
      if ((await kube('GET', mark)).status === 200 && (await kube('GET', `/api/v1/namespaces/${NS}/configmaps/sk-replacement-${sk.id}`)).status === 404) {
        await kube('DELETE', mark)
        console.log(`sk-replace: the Node of ${machine} is back before a replacement of safekeeper ${sk.id} began: its mark is removed`)
      }
      continue
    }
    const made = await kube('POST', `/api/v1/namespaces/${NS}/configmaps`, { apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: `sk-nodegone-${sk.id}`, namespace: NS, labels: { 'peat-sk-nodegone': 'true', 'peat-sk-open': 'true' } }, data: { id: String(sk.id), machine, at: new Date().toISOString() } })
    if (made.status < 300) console.log(`sk-replace: safekeeper ${sk.id} is pinned to ${machine}, whose Node is gone: its replacement is started (its disk is not taken to be lost)`)
  }
}
/**
 * Whether a member that does not answer may be retired now (`retirementWait`, with `force=1` too): its machine is read from its pod, else from its StatefulSet's selector (`memberMachine`: between the cluster
 * removing the pod of a deleted Node and the StatefulSet making the next one there is no pod, and the machine must not read as none), and is gone when its `sk-nodegone-<id>` mark is there or its Node is absent now.
 * A member with neither a pod nor a StatefulSet (the old members of a rebuilt cluster) has no machine, and is never held.
 */
export async function retirementGate(id: number, k: typeof kube = kube) {
  const machine = await memberMachine(id, k)
  const marked = (await k('GET', `/api/v1/namespaces/${NS}/configmaps/sk-nodegone-${id}`)).status === 200
  const absent = machine ? (await k('GET', `/api/v1/nodes/${encodeURIComponent(machine)}`)).status === 404 : false
  const memo = await k('GET', `/api/v1/namespaces/${NS}/configmaps/sk-replacement-${id}`)
  const newId = memo.status === 200 ? Number(memo.json?.data?.newId) : NaN
  const newPod = Number.isInteger(newId) ? await k('GET', `/api/v1/namespaces/${NS}/pods/safekeeper-w${newId}-0`) : null
  const ready = Boolean(newPod && newPod.status === 200 && (newPod.json?.status?.conditions ?? []).some((c: any) => c.type === 'Ready' && c.status === 'True'))
  const lastJobNote = [...skJobHistory, ...(skJob ? [skJob] : [])].filter((j) => j.lost === id).pop()?.note
  return retirementWait({ id, machineGone: marked || absent, replacement: Number.isInteger(newId) ? { newId, ready } : null, lastJobNote })
}
/** The machine a safekeeper's pod is on (or pinned to while it waits), or null when it has no pod. */
export async function skMachine(id: number, k: typeof kube = kube): Promise<string | null> {
  const p = await k('GET', `/api/v1/namespaces/${NS}/pods/safekeeper-w${id}-0`)
  if (p.status !== 200) return null
  return (p.json?.spec?.nodeName ?? p.json?.spec?.nodeSelector?.['kubernetes.io/hostname'] ?? null) as string | null
}
/**
 * A member's registration. Its availability zone is its MACHINE: the storage controller picks a new timeline's members from distinct zones (`safekeepers_for_new_timeline`, read 2026-11-20), so with a zone per machine a set never
 * holds two members of one machine, and a lost member and its replacement (made on one machine) are never both in a set. (It was `sk-<id>`, a zone per member, which allowed both.)
 */
const skRegistration = (id: number, machine: string | null, zone: string | null = machine) => ({ id, created_at: '2023-10-25T09:11:25Z', updated_at: '2024-08-28T11:32:43Z', region_id: 'peat', host: `safekeeper-w${id}-0${SK_SUFFIX}`, port: 5454, http_port: 7676, https_port: null, version: 5957, availability_zone_id: SPREAD === 'none' ? `sk-${id}` : (zone ?? `sk-${id}`) })
/** A member's zone: its machine's name, or the value of SAFEKEEPER_ZONE_LABEL on its machine; a zone of its own with spread none. */
async function zoneOf(id: number, machine: string | null): Promise<string | null> {
  if (SPREAD === 'none') return `sk-${id}`
  if (!machine || SK_ZONE_LABEL === 'kubernetes.io/hostname') return machine
  const n = await kube('GET', `/api/v1/nodes/${machine}`)
  return n.status === 200 ? String(n.json?.metadata?.labels?.[SK_ZONE_LABEL] ?? machine) : machine
}
/** Registers a running safekeeper with the storage controller and makes it Active, as neon_local does (control_plane/src/storage_controller.rs, register_safekeepers). Safe to repeat. Used for a replacement and, by `POST /sk-register`, for the platform's first three (nothing else registers them). */
export async function registerSafekeeper(id: number): Promise<void> {
  const machine = await skMachine(id)
  ok(await storcon('POST', `/control/v1/safekeeper/${id}`, skRegistration(id, machine, await zoneOf(id, machine))), 'register')
  ok(await storcon('POST', `/control/v1/safekeeper/${id}/scheduling_policy`, { scheduling_policy: 'Active' }), 'activate')
}
/** Puts every listed member that is not decommissioned in the zone of its machine (an upsert only: its scheduling policy is left alone). Members registered before zones were machines are moved here once. */
async function ensureSkZones(list: any[]): Promise<Map<number, string | null>> {
  const machines = new Map<number, string | null>()
  for (const sk of list) {
    if (/^decom/i.test(String(sk.scheduling_policy))) continue
    const machine = await skMachine(sk.id)
    machines.set(sk.id, machine)
    const zone = await zoneOf(sk.id, machine)
    if (!machine || !zone || sk.availability_zone_id === zone) continue
    const r = await storcon('POST', `/control/v1/safekeeper/${sk.id}`, skRegistration(sk.id, machine, zone))
    console.log(`sk-zone: safekeeper ${sk.id} (was ${sk.availability_zone_id}) put in the zone ${zone}: ${r.status}`)
  }
  return machines
}
// ---- seeding the first safekeepers (this layer owns them; see above)
const SAFEKEEPER_SEED = (process.env['SAFEKEEPER_SEED'] ?? '').split(',').filter(Boolean).map((x) => { const [id, node] = x.split('='); return { id: Number(id), node: node ?? '' } })
let seedRefusedLogged = 0
async function registerWhenReady(id: number) {
  for (let i = 0; i < 150; i++) {
    const p = await kube('GET', `/api/v1/namespaces/${NS}/pods/safekeeper-w${id}-0`)
    if (p.status === 200 && podReady(p.json)) { await registerSafekeeper(id).then(() => console.log(`sk-seed: safekeeper ${id} registered`)).catch((e) => console.log(`sk-seed: register ${id}: ${e}`)); return }
    await new Promise((r) => setTimeout(r, 2000))
  }
  console.log(`sk-seed: safekeeper ${id} did not become ready in 5 minutes: not registered (POST /sk-register?id=${id} when it is)`)
}
export async function seedSafekeepers() {
  if (!isLeader || SAFEKEEPER_SEED.length === 0) return
  const sts = ok(await kube('GET', `/apis/apps/v1/namespaces/${NS}/statefulsets`), 'list statefulsets').json.items as any[]
  const names = sts.map((x) => String(x.metadata.name))
  const makeOne = async (id: number, node: string, group: string) => {
    const body = skStatefulSet(id, node)
    body.metadata.annotations = { ...(body.metadata.annotations ?? {}), [SEED_GROUP_ANNOTATION]: group }
    ok(await kube('POST', `/apis/apps/v1/namespaces/${NS}/statefulsets`, body), `seed safekeeper ${id}`, [409])
    void registerWhenReady(id)
  }
  if (seedDecision(names, []) === 'exists') {
    // the usual tick. A seeding that stopped half way (the group is on its StatefulSets) is finished: the members never made and never listed by the controller are made now
    const group = parseSeedGroup(sts.map((x) => x.metadata.annotations?.[SEED_GROUP_ANNOTATION] as string | undefined).find(Boolean))
    if (group.length === 0) return
    const list = await storcon('GET', '/control/v1/safekeeper')
    if (list.status !== 200 || !Array.isArray(list.json)) return
    const missing = seedCompletion(group, names, (list.json as any[]).map((x) => x.id as number))
    if (missing.length === 0) return
    console.log(`sk-seed: finishing a seeding that stopped half way: making ${missing.map((m) => `${m.id} on ${m.node}`).join(', ')}`)
    for (const m of missing) await makeOne(m.id, m.node, formatSeedGroup(group))
    return
  }
  const list = await storcon('GET', '/control/v1/safekeeper')
  if (list.status !== 200 || !Array.isArray(list.json)) return // asked again at the next tick
  const listed = list.json as any[]
  const what = seedDecision(names, listed)
  if (what === 'exists') return
  if (what === 'refuse') {
    bump_gauge('sk_seed_refused', 1)
    if (Date.now() - seedRefusedLogged > 300_000) { seedRefusedLogged = Date.now(); console.log('sk-seed: the storage controller lists safekeepers that are not decommissioned but no safekeeper StatefulSet exists: NOT seeding (every new member would be an empty disk under an old name); this needs a person') }
    return
  }
  bump_gauge('sk_seed_refused', 0)
  // one member on the labelled keeper machine when it is ready (`seedGroup`): the set after a total loss is two on the platform's machines and one on the keeper machine, as the platform runs
  const seed = seedGroup(SAFEKEEPER_SEED, KEEPER_MACHINES, await keepersReady())
  const ids = seedIds(seed.map((x) => x.id), listed)
  const group = seed.map((x, i) => ({ id: ids[i]!, node: x.node }))
  console.log(`sk-seed: no safekeeper exists${listed.length ? ` (every listed one is decommissioned: a total loss)` : ''}: making ${group.map((x) => `${x.id} on ${x.node}`).join(', ')}`)
  for (const m of group) await makeOne(m.id, m.node, formatSeedGroup(group))
}
/**
 * A retired member's pod on a machine that does not answer stays `Terminating` for as long as that machine is in the cluster, since its kubelet never says it ended,
 * and by then its StatefulSet is gone. The safekeepers' disruption budget counts from the replicas of its pods' StatefulSets, and counts nothing at all while one
 * of them has none: no safekeeper could be evicted until that machine came back or its Node was deleted. So such a pod's object is removed, its disk untouched:
 * only a pod overdue past its grace, of a member retired or never registered (`list`, the storage controller's), whose StatefulSet is gone: none of its name, or one
 * that is not the pod's owner (a replacement tried again takes the id and the name of the attempt before, whose pod then also holds the new one's name).
 */
export async function removeLeftoverPods(list: any[], k: typeof kube = kube): Promise<void> {
  const pods = ((await k('GET', `/api/v1/namespaces/${NS}/pods?labelSelector=app%3Dsafekeeper`)).json?.items ?? []) as any[]
  for (const p of pods) {
    // `deletionTimestamp` is when the grace ends
    if (!p.metadata.deletionTimestamp || Date.now() - Date.parse(p.metadata.deletionTimestamp) < 30_000) continue
    const id = Number(p.metadata.labels?.['node-id'])
    if (!Number.isInteger(id) || list.some((x) => x.id === id && !/^decom/i.test(String(x.scheduling_policy)))) continue
    const set = await k('GET', `/apis/apps/v1/namespaces/${NS}/statefulsets/safekeeper-w${id}`)
    const owner = (p.metadata.ownerReferences ?? []).find((o: any) => o.controller && o.kind === 'StatefulSet')?.uid
    // any other answer, and a pod or a StatefulSet that does not say which it is, decide nothing
    const replaced = set.status === 200 && Boolean(owner && set.json?.metadata?.uid) && set.json.metadata.uid !== owner
    if (set.status !== 404 && !replaced) continue
    const gone = await k('DELETE', `/api/v1/namespaces/${NS}/pods/${p.metadata.name}`, { gracePeriodSeconds: 0, preconditions: { uid: p.metadata.uid } })
    if (gone.status < 300) console.log(`sk-replace: ${p.metadata.name}, left over (${replaced ? 'its StatefulSet has been made again since' : 'its StatefulSet is gone'}), was still terminating on ${p.spec?.nodeName ?? 'its machine'}: its pod object is removed`)
  }
}
export async function skWatch() {
  if (!isLeader) nodeAbsent.clear() // what this pod saw as absent while it was not acting says nothing about now: a Node's absence is timed anew by the pod that acts
  if (!isLeader || !SK_REPLACE) return
  const list = await storcon('GET', '/control/v1/safekeeper')
  if (list.status !== 200 || !Array.isArray(list.json)) return
  await removeLeftoverPods(list.json as any[]).catch((e) => console.log(`sk-replace: leftover pods: ${e}`))
  const machines = await ensureSkZones(list.json as any[]).catch((e) => { console.log(`sk-zone: ${e}`); return new Map<number, string | null>() })
  // how many members sit on a keeper machine: 1 is the design (two on the platform's machines, one on the keeper machine); 0 after the keeper's member was replaced onto the platform's machines (a person moves one back)
  if (KEEPER_MACHINES.length > 0 && machines.size > 0) bump_gauge('sk_members_off_box', membersOffBox((list.json as any[]).map((x) => ({ id: x.id, scheduling_policy: x.scheduling_policy, machine: machines.get(x.id) ?? null, answers: true })), KEEPER_MACHINES))
  // the open replacements (a member marked lost, a replacement not yet closed): how long each has been open, and the members whose replacement ended with failures or unknowns and that answer again
  const openMarks = ((await kube('GET', `/api/v1/namespaces/${NS}/configmaps?labelSelector=peat-sk-open`)).json?.items ?? []) as any[]
  const nowOpen = new Set<string>()
  for (const m of openMarks) {
    const id = String(m.data?.id ?? ''); if (!id) continue
    nowOpen.add(id)
    bump_gauge(`sk_replacement_open_seconds{id="${id}"}`, Math.max(0, Math.round((Date.now() - Date.parse(m.metadata.creationTimestamp)) / 1000)))
  }
  for (const id of openReported) if (!nowOpen.has(id)) bump_gauge(`sk_replacement_open_seconds{id="${id}"}`, 0)
  openReported = nowOpen
  // the replacement marks of the whole cluster (not this pod's skJob): a job starts only when no other member's replacement is open, and a rerun keeps the move's target the mark recorded
  const replacementMarks: ReplacementMark[] = openMarks.filter((m) => String(m.metadata.name).startsWith('sk-replacement-')).map((m) => ({ id: Number(m.data?.id), at: Date.parse(m.metadata.creationTimestamp) || 0, moveTo: String(m.data?.moveTo ?? ''), settled: m.data?.settled === 'true' }))
  const replacementIds = new Set(replacementMarks.map((m) => m.id))
  // a member that answers again has not been lost for good: the keeper machine is not given up on for it (the mark is for one loss)
  const triedMarks = ((await kube('GET', `/api/v1/namespaces/${NS}/configmaps?labelSelector=peat-sk-keeper-tried`)).json?.items ?? []) as any[]
  for (const sk of list.json as any[]) {
    if (sk.scheduling_policy !== 'Active') continue
    const r = await fetch(`http://${sk.host}:${sk.http_port}/v1/status`, { headers: scoped('safekeeperdata'), signal: AbortSignal.timeout(2000) }).catch(() => null)
    if (r?.ok || !skSeen.has(sk.id)) skSeen.set(sk.id, Date.now())
    const gone = (Date.now() - skSeen.get(sk.id)!) / 1000
    bump_gauge(`sk_gone_seconds{id="${sk.id}"}`, r?.ok ? 0 : Math.round(gone))
    if (r?.ok) bump_gauge(`sk_replacement_blocked{id="${sk.id}"}`, 0)
    if (r?.ok && triedMarks.some((m) => String(m.data?.id) === String(sk.id))) await kube('DELETE', `/api/v1/namespaces/${NS}/configmaps/sk-keeper-tried-${sk.id}`)
    // a member marked lost that answers has its disk after all (one that was not mounted): the mark is no evidence any more (the marks were read before this ask)
    if (r?.ok && openMarks.some((m) => m.metadata.name === `sk-lost-${sk.id}`)) {
      await kube('DELETE', `/api/v1/namespaces/${NS}/configmaps/sk-lost-${sk.id}`)
      console.log(`sk-replace: safekeeper ${sk.id} was marked lost and answers: its disk is there, the mark is removed`)
    }
    if (reopenDecision({ answers: Boolean(r?.ok), hasReplacementMark: replacementIds.has(sk.id), jobRunning: skJob !== null || otherReplacementOpen(replacementMarks, sk.id) !== null, sinceLastTryS: (Date.now() - (reopenTried.get(sk.id) ?? 0)) / 1000, everyS: 300 }) === 'rerun') {
      reopenTried.set(sk.id, Date.now())
      console.log(`sk-replace: safekeeper ${sk.id} answers again with its replacement still open: finishing the replacement`)
      void replaceSafekeeper(sk.id, list.json as any[], false, replacementMarks.find((m) => m.id === sk.id)?.moveTo || undefined)
    }
    if (gone > SK_GONE_S && !skJob && otherReplacementOpen(replacementMarks, sk.id) === null) {
      const where = await replacementMachinesNow(sk.id, list.json as any[]).catch(() => [] as string[])
      const what = replaceDecision(gone, SK_GONE_S, where)
      bump_gauge(`sk_replacement_blocked{id="${sk.id}"}`, what === 'wait' ? 1 : 0)
      if (what === 'replace') void replaceSafekeeper(sk.id, list.json as any[])
      else if (Date.now() - (blockedLogged.get(sk.id) ?? 0) > 300_000) {
        blockedLogged.set(sk.id, Date.now())
        console.log(`sk-replace: safekeeper ${sk.id} has not answered for ${Math.round(gone)} s and no machine without another member exists: waiting, not replacing`)
      }
    }
  }
  await markMembersOnGoneMachines(list.json as any[]).catch((e) => console.log(`sk-replace: machines of the members: ${e}`))
  // a safekeeper that refused to start empty (the guard above) left a mark: it is lost now, whatever its pod does
  if (!skJob) {
    const lost = ((await kube('GET', `/api/v1/namespaces/${NS}/configmaps?labelSelector=peat-sk-lost`)).json?.items ?? []) as any[]
    const goneNode = ((await kube('GET', `/api/v1/namespaces/${NS}/configmaps?labelSelector=peat-sk-nodegone`)).json?.items ?? []) as any[]
    for (const m of [...lost.map((x) => ({ m: x, why: 'it refused to start on an empty disk' })), ...goneNode.map((x) => ({ m: x, why: `its machine ${x.data?.machine} is gone: its Node was deleted` }))]) {
      const id = Number(m.m.data?.id)
      if (!id || !(list.json as any[]).some((x) => x.id === id && x.scheduling_policy === 'Active')) { await kube('DELETE', `/api/v1/namespaces/${NS}/configmaps/${m.m.metadata.name}`); continue }
      if (otherReplacementOpen(replacementMarks, id) !== null) continue // another member's replacement is open: this one waits for it
      if (Date.now() - (markTried.get(id) ?? 0) < 60_000) continue // a replacement that could not be made (no machine free of another member) is tried again each minute, not each tick
      markTried.set(id, Date.now())
      console.log(`sk-replace: safekeeper ${id} is lost (${m.why}): replacing it now`)
      void replaceSafekeeper(id, list.json as any[], true, undefined, m.why)
      break
    }
  }
  await topUpSafekeepers(list.json as any[], replacementMarks)
}
/** A registered member asked to start on an empty disk: it is marked lost, and each time it asks again the mark says when (`lostMarkStands`). */
export async function markLost(id: number): Promise<void> {
  const at = new Date().toISOString()
  const made = await kube('POST', `/api/v1/namespaces/${NS}/configmaps`, { apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: `sk-lost-${id}`, namespace: NS, labels: { 'peat-sk-lost': 'true', 'peat-sk-open': 'true' } }, data: { id: String(id), at } })
  if (made.status < 300) console.log(`sk-replace: safekeeper ${id} asked to start on an empty disk: refused, marked lost`)
  else if (made.status === 409) await kube('PATCH', `/api/v1/namespaces/${NS}/configmaps/sk-lost-${id}`, { data: { at } }, 'application/merge-patch+json')
}
export const gauges: Record<string, number> = {}
const bump_gauge = (k: string, v: number) => { gauges[k] = v }
// ---- the set's size: members a person retired that no replacement stood in for are made again
// A person retires lost members in any order and at any moment (`POST /sk/<id>/decommission`). A member retired before its replacement began, or while it was being made, leaves the set short, and no seeding makes one while a
// StatefulSet exists (it is not this layer's to recreate what a person removed from a set that still has members). So the set is brought back to its size (the length of SAFEKEEPER_SEED) here: the members the platform has are every
// listed one that is not decommissioned and every StatefulSet the controller does not list yet (a member being made); a StatefulSet that is Ready and not listed is registered. Nothing is made while a job runs or a replacement is
// open that is not settled (its job would share the ids), nor while a seeding is half way (its own pass finishes it). A member that is lost and not yet retired counts as a member: it is replaced by its own job.
let topUpBusy = false
let topUpShortLogged = 0
async function topUpSafekeepers(listed: any[], marks: ReplacementMark[]) {
  if (!isLeader || SAFEKEEPER_SEED.length === 0 || skJob || topUpBusy || marks.some((m) => !m.settled)) return
  topUpBusy = true
  try {
    const sts = ok(await kube('GET', `/apis/apps/v1/namespaces/${NS}/statefulsets`), 'list statefulsets').json.items as any[]
    const names = sts.map((x) => String(x.metadata.name))
    const made = names.map((n) => /^safekeeper-w(\d+)$/.exec(n)?.[1]).filter((x): x is string => x !== undefined).map(Number)
    if (made.length === 0) return // none exists: the seeding's
    const group = parseSeedGroup(sts.map((x) => x.metadata.annotations?.[SEED_GROUP_ANNOTATION] as string | undefined).find(Boolean))
    const listedIds = listed.map((x) => x.id as number)
    if (seedCompletion(group, names, listedIds).length > 0) return // a seeding that stopped half way is finished by its own pass
    const unlisted: number[] = []
    for (const id of made.filter((x) => !listedIds.includes(x))) {
      const p = await kube('GET', `/api/v1/namespaces/${NS}/pods/safekeeper-w${id}-0`)
      const set = sts.find((x) => x.metadata.name === `safekeeper-w${id}`)
      // A member that was made and never registered holds no timeline (only a registered member is given one), so one that never becomes Ready is only removed, as the job's own cleanup does: its machine's Node is gone,
      // or it is older than SK_NEW_READY_S and not Ready (a seeding's own members are left to its pass). It then stops counting, and the next pass makes another on an allowed machine.
      const ready = p.status === 200 && podReady(p.json)
      const machine = set?.spec?.template?.spec?.nodeSelector?.['kubernetes.io/hostname'] as string | undefined
      const age = (Date.now() - Date.parse(set?.metadata?.creationTimestamp ?? '')) / 1000
      if (staleNewMember({ ready, seeded: Boolean(set?.metadata?.annotations?.[SEED_GROUP_ANNOTATION]), machineGone: Boolean(machine && (await nodeGone(machine))), ageS: age, boundS: SK_NEW_READY_S })) {
        await kube('DELETE', `/apis/apps/v1/namespaces/${NS}/statefulsets/safekeeper-w${id}`)
        console.log(`sk-topup: safekeeper ${id} was made and never became Ready (${machine && age <= SK_NEW_READY_S ? `its machine ${machine} is gone` : `${Math.round(age)} s`}): removed, it held nothing`)
        continue
      }
      unlisted.push(id)
      if (ready) { await registerSafekeeper(id).then(() => console.log(`sk-topup: safekeeper ${id} was made and not registered: registered`)).catch((e) => console.log(`sk-topup: register ${id}: ${e}`)) }
    }
    const members = [...listed.filter((x) => !/^decom/i.test(String(x.scheduling_policy))).map((x) => ({ id: x.id as number, scheduling_policy: String(x.scheduling_policy) })), ...unlisted.map((id) => ({ id, scheduling_policy: 'Active' }))]
    if (members.length >= SAFEKEEPER_SEED.length) { bump_gauge('sk_topup_short', 0); return }
    const pods = ok(await kube('GET', `/api/v1/namespaces/${NS}/pods?labelSelector=app%3Dsafekeeper`), 'list safekeepers').json.items as any[]
    const podRecords = pods.map((p) => ({ nodeId: String(p.metadata.labels?.['node-id']), node: (p.spec?.nodeName ?? p.spec?.nodeSelector?.['kubernetes.io/hostname'] ?? '') as string }))
    const alive = [...nodeStates.values()].filter((m) => !m.dead).map((m) => m.name)
    const free = SPREAD === 'none' ? alive : replacementMachines(0, members, podRecords, [...nodeStates.keys()].map((n) => ({ name: n, dead: Boolean(nodeStates.get(n)?.dead) })))
    const onKeeper = podRecords.some((p) => KEEPER_MACHINES.includes(p.node) && members.some((m) => String(m.id) === p.nodeId))
    const keeper = onKeeper ? null : (await keepersReady())[0] ?? null
    const plan = topUpPlan({ target: SAFEKEEPER_SEED.length, have: members.length, topId: Math.max(0, ...listedIds, ...made), free, keeper, spreadNone: SPREAD === 'none' })
    bump_gauge('sk_topup_short', plan.short)
    if (plan.short > 0 && Date.now() - topUpShortLogged > 300_000) { topUpShortLogged = Date.now(); console.log(`sk-topup: ${members.length} of ${SAFEKEEPER_SEED.length} members exist and no machine without another member is free for ${plan.short} more: waiting`) }
    if (plan.make.length === 0) return
    console.log(`sk-topup: ${members.length} of ${SAFEKEEPER_SEED.length} members exist (a member was retired and none stood in for it): making ${plan.make.map((x) => `${x.id} on ${x.node}`).join(', ')}`)
    for (const m of plan.make) {
      ok(await kube('POST', `/apis/apps/v1/namespaces/${NS}/statefulsets`, skStatefulSet(m.id, m.node)), `make safekeeper ${m.id}`, [409])
      void registerWhenReady(m.id)
    }
  } finally { topUpBusy = false }
}
/** The machines a replacement may go to (`storage-spec.ts`, `replacementMachines`, which a test judges): from the live pods and the machines this layer knows. */
/** Why a keeper machine cannot hold a member now, or null when it can: it must carry the keeper label (a hand step: `kubectl label node <machine> <KEEPER_LABEL>`) and be Ready, its directory must exist (the Job keeper-prep completed) and the storage image must already be on the node (a first pull over a slow link inside the three minutes a new member is given would fail). */
export async function keeperProblem(machine: string): Promise<string | null> {
  const n = await kube('GET', `/api/v1/nodes/${machine}`)
  if (n.status !== 200) return `${machine} is not a Ready node carrying ${KEEPER_LABEL}=${KEEPER.value}`
  // Ready is not enough: a cordoned node, a taint the keeper's pod does not tolerate and Disk, Memory or PID pressure each leave a new member Pending or evict it (`keeperNodeProblem`)
  const node = keeperNodeProblem(n.json, KEEPER, KEEPER_PLACEMENT.tolerations)
  if (node) return node
  const prep = await kube('GET', `/apis/batch/v1/namespaces/${NS}/jobs/keeper-prep`)
  if (prep.status !== 200 || (prep.json?.status?.succeeded ?? 0) < 1) return 'the Job keeper-prep has not completed: the keeper\'s directory does not exist (apply peat-keeper)'
  const digest = STORAGE_IMAGE.split('@')[1] ?? STORAGE_IMAGE
  const present = ((n.json?.status?.images ?? []) as any[]).some((i) => ((i.names ?? []) as string[]).some((nm) => nm.includes(digest)))
  if (!present) return `the storage image is not on ${machine} yet (the keeper-prep Job pulls it)`
  return null
}
/** The keeper machines that can hold a member now (`keeperProblem` says none): what a replacement of the keeper's own member and a seeding after a total loss use. */
async function keepersReady(): Promise<string[]> {
  const out: string[] = []
  for (const m of KEEPER_MACHINES) if ((await keeperProblem(m).catch(() => 'unreadable')) === null) out.push(m)
  return out
}
/** The keeper machine is tried once per loss: a replacement that failed on it leaves this mark (not an open mark: it blocks nothing), and the next decision for that member uses the platform's machines. Removed when the member is closed or decommissioned. */
async function markKeeperTried(lost: number, why: string) {
  const made = await kube('POST', `/api/v1/namespaces/${NS}/configmaps`, { apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: `sk-keeper-tried-${lost}`, namespace: NS, labels: { 'peat-sk-keeper-tried': 'true' } }, data: { id: String(lost), at: new Date().toISOString(), why } })
  if (made.status >= 300 && made.status !== 409) console.log(`sk-replace: could not mark that the keeper machine was tried for safekeeper ${lost}: ${made.status}`)
  else console.log(`sk-replace: the keeper machine was tried for safekeeper ${lost} and did not work (${why}): the next attempt goes to the platform's machines`)
}
const keeperTried = async (lost: number): Promise<boolean> => (await kube('GET', `/api/v1/namespaces/${NS}/configmaps/sk-keeper-tried-${lost}`)).status === 200
async function replacementMachinesNow(lost: number, all: any[]): Promise<string[]> {
  const pods = ok(await kube('GET', `/api/v1/namespaces/${NS}/pods?labelSelector=app%3Dsafekeeper`), 'list safekeepers').json.items as any[]
  const podRecords = pods.map((p) => ({ nodeId: String(p.metadata.labels?.['node-id']), node: (p.spec?.nodeName ?? p.spec?.nodeSelector?.['kubernetes.io/hostname'] ?? '') as string }))
  // the keeper's own member comes back to its machine when that is ready (`replacementPool`); a member of the platform's machines never goes to a keeper machine
  const lostNode = podRecords.find((p) => p.nodeId === String(lost))?.node ?? ''
  const onKeeper = KEEPER_MACHINES.includes(lostNode)
  const keeperReady = onKeeper ? await keepersReady() : []
  // a one-machine trial: any machine that is alive, the lost member's first (the platform survives no machine's loss anyway)
  if (SPREAD === 'none') return [...nodeStates.values()].filter((m) => !m.dead).map((m) => m.name).sort((a, b) => (a === lostNode ? -1 : 0) - (b === lostNode ? -1 : 0))
  return replacementMachines(
    lost, all as SkRecord[], podRecords,
    replacementPool([...nodeStates.keys()].map((n) => ({ name: n, dead: Boolean(nodeStates.get(n)?.dead) })), lostNode, KEEPER_MACHINES, keeperReady, onKeeper ? await keeperTried(lost) : false),
  )
}
async function pickNode(lost: number, all: any[]): Promise<string> {
  const where = await replacementMachinesNow(lost, all)
  if (!where.length) throw new Error(`${NO_REPLACEMENT_MACHINE}: waiting`)
  return where[0]!
}
/**
 * Asks the members other than `lost` (ids 1 to `ceiling`, in id order, the first answer decides) about every primary timeline of the control layer's records: which still list `lost` (or a pending change of members), and which
 * nobody answered about (unknown). The rule that turns this into a decision is `closeDecision` (storage-spec.ts).
 */
export async function readTimelines(lost: number, lostHost: string, ceiling: number, answerLostEverywhere = false) {
  const todo: { tenant: string; timeline: string; set: number[] }[] = []
  const reads: TimelineRead[] = []
  let onNew = 0 // timelines that refer to the new member (`ceiling` is its id) in their set or a pending change of it: where a replacement made progress
  const pairs: [string, string][] = []
  const seen = new Set<string>()
  for (const d of await listDbs()) { const k = `${d.tenant}/${d.timeline}`; if (d.mode === 'primary' && !seen.has(k)) { seen.add(k); pairs.push([d.tenant, d.timeline]) } }
  // the members that are lost for good: a lost-disk mark that still counts (its pod goes on refusing to start empty, and is not Ready), or decommissioned already
  const marks = ok(await kube('GET', `/api/v1/namespaces/${NS}/configmaps?labelSelector=peat-sk-lost`), 'list the lost marks').json.items as any[]
  const marked = await Promise.all(marks.map(async (m) => {
    const id = Number(String(m.metadata?.name).replace(/^sk-lost-/, ''))
    const pod = ok(await kube('GET', `/api/v1/namespaces/${NS}/pods/safekeeper-w${id}-0`), `read the pod of safekeeper ${id}`, [404])
    const json = pod.status === 200 ? pod.json : null
    return lostMarkStands(m.data?.at, json, Date.now()) && !podReady(json) ? id : NaN
  }))
  const listed = await storcon('GET', '/control/v1/safekeeper')
  const lostIds = new Set<number>([
    ...marked.filter(Number.isInteger),
    ...(Array.isArray(listed.json) ? (listed.json as any[]).filter((x) => /^decom/i.test(String(x.scheduling_policy))).map((x) => Number(x.id)) : []),
  ])
  let pi = 0
  await Promise.all(Array.from({ length: 16 }, async () => {
    for (;;) {
      const i = pi++; if (i >= pairs.length) return
      const [t, tl] = pairs[i]!
      let read: TimelineRead = { answered: false } // nobody answered: unknown, never "not on the lost one"
      for (let id = 1; id <= ceiling; id++) {
        if (id === lost) continue
        const r = await fetch(`http://safekeeper-w${id}-0${SK_SUFFIX}:7676/v1/tenant/${t}/timeline/${tl}`, { headers: scoped('safekeeperdata'), signal: AbortSignal.timeout(3000) }).catch(() => null)
        if (!r?.ok) continue
        const m = ((await r.json()) as any).mconf
        const ids = (m.members as any[]).map((x) => x.id as number)
        const onLost = m.members.some((x: any) => x.host === lostHost) || Boolean(m.new_members ?? null)
        if (ids.includes(ceiling) || JSON.stringify(m).includes(`safekeeper-w${ceiling}-0`)) onNew++
        if (onLost) todo.push({ tenant: t, timeline: tl, set: ids })
        read = { answered: true, onLost }
        break
      }
      // nobody answered: answered for only when every member the controller lists for it (and any it moves to) is lost for good, and only for
      // a person's decommission: every member that looks lost may be a data disk that was not mounted, so a total loss is never accepted
      // without someone who checked
      if (!read.answered && answerLostEverywhere) {
        const loc = await storcon('GET', `/debug/v1/tenant/${t}/timeline/${tl}/locate`).catch(() => null)
        const members = loc?.status === 200 ? [...((loc.json.sk_set ?? []) as number[]), ...((loc.json.new_sk_set ?? []) as number[])].map(Number) : []
        if (lostEverywhere(members, lostIds)) read = { answered: true, onLost: false }
      }
      reads.push(read)
    }
  }))
  const { unknown, close } = closeDecision(reads)
  return { todo, pairs: pairs.length, unknown, close, onNew }
}
/** Whether a safekeeper replacement is open: a job running, a member marked lost, or a replacement made whose lost member is not yet closed. */
export async function replacementOpen(): Promise<string | null> {
  if (skJob) return `safekeeper ${skJob.lost} is being replaced`
  const marks = await kube('GET', `/api/v1/namespaces/${NS}/configmaps?labelSelector=peat-sk-open`)
  const open = ((marks.json?.items ?? []) as any[]).map((m) => String(m.data?.id ?? m.metadata.name))
  return open.length ? `the replacement of safekeeper ${open.join(', ')} is not closed` : null
}
/** The timelines already given their first start by this pod, and the one start that runs at a time (a platform machine holds about five computes). */
export const firstStarted = new Set<string>()
let firstStartChain: Promise<unknown> = Promise.resolve()
/**
 * A timeline that was never written (`neverWritten`: a safekeeper's flush position is still its start) has no WAL file, and a migration of it fails in `pull_timeline`. If its database is asleep it is started once, waited for
 * until Ready (its first record is then on the safekeepers) and stopped again; true when that was done now or earlier, so that the migration is tried again. One at a time. False when the timeline has been written, has no
 * database of its own to start or the start failed: the migration's failure then stands.
 */
async function startOnceIfNeverWritten(tenant: string, timeline: string, set: number[]): Promise<boolean> {
  const key = `${tenant}/${timeline}`
  if (firstStarted.has(key)) return true
  // the status of EVERY member of the set that answers: one that has not caught up can show the start for a timeline that was written (`neverWritten` takes the highest flush position)
  const statuses: any[] = []
  for (const id of set) {
    const r = await fetch(`http://safekeeper-w${id}-0${SK_SUFFIX}:7676/v1/tenant/${tenant}/timeline/${timeline}`, { headers: scoped('safekeeperdata'), signal: AbortSignal.timeout(3000) }).catch(() => null)
    if (r?.ok) statuses.push(await r.json())
  }
  if (!neverWritten(statuses)) return false
  const d = (await listDbs()).find((x) => x.tenant === tenant && x.timeline === timeline && x.mode === 'primary')
  if (!d) return false
  const run = firstStartChain.then(async () => {
    if (firstStarted.has(key)) return true
    const dep = await kube('GET', depPath(d.name))
    if (dep.status === 200 && dep.json.spec.replicas === 1) return false // awake: it is not the first start that is missing
    console.log(`sk-replace: ${key} (${d.name}) was never written: starting its database once so that it has a WAL file`)
    let started = false, ready = false
    try {
      started = true // from here a throw may have left it scaled up
      await startCompute(d, { evenClosed: true })
      for (let i = 0; i < 90 && !ready; i++) { ready = podReady(await livePod(d.name)); if (!ready) await new Promise((res) => setTimeout(res, 1000)) }
    } finally {
      if (started) await stopCompute(d.name).catch((e) => console.log(`sk-replace: could not stop ${d.name} after its first start: ${e}`))
    }
    if (ready) firstStarted.add(key)
    return ready
  }).catch((e) => { console.log(`sk-replace: the first start of ${d.name} failed: ${e}`); return false })
  firstStartChain = run
  return run
}
/** What a recovery that was asked too early is waiting for (`recoveryWaitingFor`): the members as the storage controller lists them (with whether each answered), the lost-disk marks and the StatefulSets not listed yet. */
export async function recoveryWaiting(members: { id: number; active: boolean; answers: boolean }[]): Promise<string> {
  const marks = (await kube('GET', `/api/v1/namespaces/${NS}/configmaps?labelSelector=peat-sk-lost`)).json?.items as any[] | undefined
  const lostIds = new Set((marks ?? []).map((m) => Number(m.data?.id)))
  const gone = ((await kube('GET', `/api/v1/namespaces/${NS}/configmaps?labelSelector=peat-sk-nodegone`)).json?.items ?? []) as any[]
  const goneOf = new Map<number, string>(gone.map((m) => [Number(m.data?.id), String(m.data?.machine ?? '')]))
  const sts = await kube('GET', `/apis/apps/v1/namespaces/${NS}/statefulsets`)
  const made = ((sts.json?.items ?? []) as any[]).map((x) => /^safekeeper-w(\d+)$/.exec(String(x.metadata.name))?.[1]).filter((x): x is string => x !== undefined).map(Number)
  const starting = made.filter((id) => !members.some((m) => m.id === id))
  return recoveryWaitingFor({ target: SAFEKEEPER_SEED.length || 3, members: members.map((m) => ({ ...m, lostMark: lostIds.has(m.id), nodeGone: goneOf.get(m.id) })), starting })
}
/** The listed members and, beside them, the StatefulSets the controller does not list yet (members being made, as the top-up counts them): ids and machines are chosen over both. */
async function withUnlisted(all: any[]): Promise<any[]> {
  const sts = await kube('GET', `/apis/apps/v1/namespaces/${NS}/statefulsets`)
  const ids = ((sts.json?.items ?? []) as any[]).map((x) => /^safekeeper-w(\d+)$/.exec(String(x.metadata?.name))?.[1]).filter((x): x is string => x !== undefined).map(Number)
  return [...all, ...ids.filter((id) => !all.some((x) => x.id === id)).map((id) => ({ id, scheduling_policy: 'Active' }))]
}
/** Whether a person (or an earlier job) retired the member in the storage controller: a job that finds its lost member retired makes nothing more for it, whatever phase it is in. */
async function retiredNow(id: number): Promise<boolean> {
  const l = await storcon('GET', '/control/v1/safekeeper').catch(() => null)
  return l?.status === 200 && Array.isArray(l.json) && (l.json as any[]).some((x) => x.id === id && /^decom/i.test(String(x.scheduling_policy)))
}
export async function replaceSafekeeper(lost: number, all: any[], immediate = false, moveTo?: string, reason = 'empty disk') {
  const job: SkJob = { lost, phase: 'starting', startedAt: Date.now(), total: 0, done: 0, failed: 0, inFlight: 0, maxInFlight: 0, parallel: SK_MIGRATE_PARALLEL, durationsMs: [], nodeBlips: 0, levels: {} }
  skJob = job
  let keeperAbandoned = false, tryBoxAtOnce = false
  let madeEarlier = false // the replacement was made by an earlier job (its mark says so): not this job's to undo
  let monitor: ReturnType<typeof setInterval> | undefined // the migrations' monitor: cleared in the `finally` too, so a throw cannot leave it running (and holding the job) for the life of the pod
  const finish = (note?: string) => { job.endedAt = Date.now(); job.note = note ?? job.note; skJobHistory.push(job); skJob = null; skSeen.set(lost, Date.now()) }
  try {
    // the members a top-up made and has not registered yet are members too: the new id is after every one, and their machines are taken (after `skJob` is set, so that a top-up in the same pass waits)
    all = await withUnlisted(all)
    console.log(moveTo ? `sk-move: safekeeper ${lost} moves to ${moveTo}, ${SK_MIGRATE_PARALLEL} migrations at a time` : `sk-replace: safekeeper ${lost} ${immediate ? `is lost (${reason})` : `has not answered for ${SK_GONE_S} s`}: replacing it, ${SK_MIGRATE_PARALLEL} migrations at a time`)
    // an earlier job for this safekeeper may have made its replacement already (it left a ConfigMap): that one is used, so that a job that ended with failures does not leave a new safekeeper behind each time it runs
    const memo = await kube('GET', `/api/v1/namespaces/${NS}/configmaps/sk-replacement-${lost}`)
    if (memo.status === 200) {
      job.newId = Number(memo.json.data.newId)
      if (memo.json.data.settled === 'true') await kube('PATCH', `/api/v1/namespaces/${NS}/configmaps/sk-replacement-${lost}`, { data: { settled: 'false' } }, 'application/merge-patch+json') // a rerun is a job again: it holds the others back until it ends
      moveTo ??= (memo.json.data.moveTo as string | undefined) || undefined // a rerun keeps the target the first job was given
      if (moveTo) job.node = moveTo
      if (memo.json.data.created !== 'false') { madeEarlier = true; job.node = moveTo ?? memo.json.data.node; job.note = 'reused the replacement an earlier job made'; job.created = true } // marks made before `created` existed were made after the replacement
    } else {
      if (moveTo) job.node = moveTo
      job.newId = Math.max(...all.map((x) => x.id as number)) + 1
      // the mark that says a replacement is open is made now, so that both control layer pods refuse new databases from the job's first second (the replacement itself follows)
      ok(await kube('POST', `/api/v1/namespaces/${NS}/configmaps`, { apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: `sk-replacement-${lost}`, namespace: NS, labels: { 'peat-sk-open': 'true' } }, data: { id: String(lost), newId: String(job.newId), created: 'false', ...(moveTo ? { moveTo } : {}) } }), 'mark the replacement open', [409])
    }
    const operatorMove = Boolean(moveTo) // an operator chose the machine (a move, or a rerun of one): the keeper machine is not given up on
    const lostHost = (all.find((x) => x.id === lost)?.host ?? '') as string
    const findTodo = () => readTimelines(lost, lostHost, job.newId!)
    // the number in flight adapts: the controller's heartbeats to the pageservers time out when too many migrations run at once (64 in flight took both pageservers Offline for about 5 minutes, 2026-11-19), so
    // a check every 5 s halves it when a storage node is not Active and raises it by 2 after 12 good checks, up to the ceiling (SK_MIGRATE_PARALLEL)
    const ceiling = job.parallel
    let good = 0
    monitor = setInterval(async () => {
      const r = await storcon('GET', '/control/v1/node').catch(() => null)
      const bad = !r || r.status !== 200 || !Array.isArray(r.json) || (r.json as any[]).some((n) => (typeof n.availability === 'string' ? n.availability : JSON.stringify(n.availability)) !== 'Active')
      if (bad) { job.nodeBlips++; good = 0; if (job.parallel > 2) job.parallel = Math.max(2, Math.floor(job.parallel / 2)) } else if (++good >= 12 && job.parallel < ceiling) { job.parallel = Math.min(ceiling, job.parallel + 2); good = 0 }
    }, 5000)
    // The replacement is made first, whether or not any timeline is found to need it: a set must not shrink because nothing was found to move (when every member lost its disk no safekeeper knows a timeline, and a replacement that waited for
    // one to move would be skipped while the lost members were decommissioned, leaving none).
    if (!job.created) {
      // retired by a person since the job began (the route runs at any moment): nothing is made for it, and the mark is removed; the set is brought back to its size by `topUpSafekeepers`
      if (await retiredNow(lost)) {
        await kube('DELETE', `/api/v1/namespaces/${NS}/configmaps/sk-replacement-${lost}`)
        job.phase = 'done'; finish(`safekeeper ${lost} was retired by a person before its replacement was made: nothing was made for it`)
        console.log(`sk-replace: safekeeper ${lost} was retired before its replacement was made: nothing made for it`)
        return
      }
      job.created = true
      if (!job.node) job.node = await pickNode(lost, all).catch(async (e) => { await kube('DELETE', `/api/v1/namespaces/${NS}/configmaps/sk-replacement-${lost}`); throw e }) // nothing was made: nothing is open
      job.phase = 'creating'
      ok(await kube('POST', `/apis/apps/v1/namespaces/${NS}/statefulsets`, skStatefulSet(job.newId, job.node)), 'create safekeeper statefulset', [409])
      for (let i = 0; i < 90; i++) {
        const p = await kube('GET', `/api/v1/namespaces/${NS}/pods/safekeeper-w${job.newId}-0`)
        if (p.status === 200 && podReady(p.json)) break
        if (i === 89) throw new Error('the new safekeeper did not become ready in 3 minutes')
        await new Promise((r) => setTimeout(r, 2000))
      }
      job.phase = 'registering'
      await registerSafekeeper(job.newId)
      // The lost one is NOT paused here: the controller panics (safekeeper_reconciler.rs:69, an unwrap on a missing reconciler) when it schedules the exclusion of a paused safekeeper from a timeline that is being
      // moved off it (seen 2026-11-19, the first fleet run: the controller exited and restarted at the first migrations). It is decommissioned after the last timeline has left it.
      // a 404 is the lost member retired by a person while the new one was made (the route deletes the mark): the new member is registered and stands, and the passes below stop at once
      ok(await kube('PATCH', `/api/v1/namespaces/${NS}/configmaps/sk-replacement-${lost}`, { data: { created: 'true', node: job.node } }, 'application/merge-patch+json'), 'record the replacement', [404])
    }
    for (let pass = 1; pass <= 4; pass++) {
      if (!isLeader) throw new Error('this pod is no longer the acting control layer: the acting one finishes the replacement from its mark')
      if (await retiredNow(lost)) break
      job.phase = pass === 1 ? 'finding the timelines' : `finding what is left (pass ${pass})`
      const { todo, pairs } = await findTodo()
      if (todo.length === 0) break
      job.total += todo.length; if (pass === 1) job.failed = 0
      job.phase = pass === 1 ? 'migrating' : `migrating (pass ${pass})`
      console.log(`sk-replace: pass ${pass}: ${todo.length} of ${pairs} timelines still have safekeeper ${lost}; the new one is ${job.newId} on ${job.node}`)
      let ti = 0
      await Promise.all(Array.from({ length: 128 }, async (_, w) => {
        for (;;) {
          if (ti >= todo.length) return
          if (w >= job.parallel) { await new Promise((res) => setTimeout(res, 1000)); continue }
          const i = ti++; if (i >= todo.length) return
          const x = todo[i]!
          job.inFlight++; job.maxInFlight = Math.max(job.maxInFlight, job.inFlight)
          const level = String(job.parallel)
          job.levels[level] ??= { n: 0, sumMs: 0, since: Date.now() }
          const t0 = Date.now()
          let okd = false
          for (let attempt = 0; attempt < 3 && !okd; attempt++) {
            try {
              const r = await storcon('POST', `/v1/tenant/${x.tenant}/timeline/${x.timeline}/safekeeper_migrate`, { new_sk_set: [...x.set.filter((y) => y !== lost), job.newId!].filter((y, k, a) => a.indexOf(y) === k).slice(0, 3) }, 300_000)
              okd = r.status < 300
              // a recovered database never started has no WAL file and the migration's pull_timeline breaks on it: its database is started once and stopped, and the migration is tried again at once
              if (!okd && attempt === 0 && isPullTimelineFailure(JSON.stringify(r.json)) && (await startOnceIfNeverWritten(x.tenant, x.timeline, x.set))) continue
              if (!okd) { if (attempt === 2) console.log(`sk-replace: ${x.tenant}/${x.timeline}: ${r.status} ${JSON.stringify(r.json).slice(0, 160)}`); await new Promise((res) => setTimeout(res, 3000 * (attempt + 1))) }
            } catch (e) { if (attempt === 2) console.log(`sk-replace: ${x.tenant}/${x.timeline}: ${e}`); await new Promise((res) => setTimeout(res, 3000 * (attempt + 1))) }
          }
          job.inFlight--
          if (okd) { job.done++; job.durationsMs.push(Date.now() - t0); job.levels[level]!.n++; job.levels[level]!.sumMs += Date.now() - t0 } else job.failed++
        }
      }))
      if (pass > 1) await new Promise((res) => setTimeout(res, 5000))
    }
    clearInterval(monitor)
    if (await retiredNow(lost)) {
      // retired by a person while the job ran: its marks are gone with it (the route removes them); what was made for it stands, registered, and nothing is moved off a member that no longer exists
      for (const m of [`sk-replacement-${lost}`, `sk-lost-${lost}`, `sk-nodegone-${lost}`, `sk-keeper-tried-${lost}`]) await kube('DELETE', `/api/v1/namespaces/${NS}/configmaps/${m}`)
      job.phase = 'done'; finish(`safekeeper ${lost} was retired by a person while its replacement ran: the new member ${job.newId} stands`)
      console.log(`sk-replace: safekeeper ${lost} was retired while its replacement ran: member ${job.newId} stands`)
      return
    }
    // what is left after the passes is counted from the safekeepers themselves: a move that was reported failed may have gone through. The lost member is closed only when every timeline was answered about and none lists it
    const fin = await findTodo()
    job.failed = fin.todo.length
    job.phase = 'closing'
    if (fin.close) {
      await storcon('POST', `/control/v1/safekeeper/${lost}/scheduling_policy`, { scheduling_policy: 'Decomissioned' }).catch(() => {})
      await kube('DELETE', `/apis/apps/v1/namespaces/${NS}/statefulsets/safekeeper-w${lost}`)
      await kube('DELETE', `/api/v1/namespaces/${NS}/configmaps/sk-replacement-${lost}`)
      await kube('DELETE', `/api/v1/namespaces/${NS}/configmaps/sk-lost-${lost}`)
      await kube('DELETE', `/api/v1/namespaces/${NS}/configmaps/sk-nodegone-${lost}`)
      await kube('DELETE', `/api/v1/namespaces/${NS}/configmaps/sk-keeper-tried-${lost}`)
    } else if (keeperReplacementVerdict({ onKeeper: KEEPER_MACHINES.includes(job.node ?? ''), operatorMove, failed: job.failed, referencingNew: fin.onNew, unknown: fin.unknown, done: job.done }) === 'abandon') {
      // the keeper machine took the member and not a single timeline could be moved onto it (the machine is cordoned, under pressure, or cannot be reached from the platform's machines): the member is retired (it holds nothing), the machine is
      // marked tried, and the next attempt, at once, goes to the platform's machines
      await markKeeperTried(lost, `${job.failed} migrations to safekeeper ${job.newId} on ${job.node} failed and none moved`)
      await storcon('POST', `/control/v1/safekeeper/${job.newId}/scheduling_policy`, { scheduling_policy: 'Decomissioned' }).catch(() => {})
      await kube('DELETE', `/apis/apps/v1/namespaces/${NS}/statefulsets/safekeeper-w${job.newId}`)
      await kube('DELETE', `/api/v1/namespaces/${NS}/configmaps/sk-replacement-${lost}`)
      job.note = `the keeper machine ${job.node} did not work: safekeeper ${job.newId} on it was retired (nothing had moved to it), the next attempt goes to the platform's machines`
      keeperAbandoned = true
    } else if (fin.unknown > 0) {
      job.note = `${fin.unknown} timelines were not answered about: safekeeper ${lost} is kept (retire it by hand, POST /sk/${lost}/decommission, ${ONLY_A_LOST_DISK})`
      // nothing is left to move and its new member is made and registered: the mark no longer holds back the replacement of another lost member (a total loss has every member in this state)
      if (job.failed === 0) await kube('PATCH', `/api/v1/namespaces/${NS}/configmaps/sk-replacement-${lost}`, { data: { settled: 'true' } }, 'application/merge-patch+json')
    }
    job.phase = keeperAbandoned ? 'done with failures' : fin.close ? 'done' : fin.unknown > 0 && job.failed === 0 ? 'done with unknowns' : 'done with failures'
    console.log(`sk-replace: ${job.phase} in ${Math.round((Date.now() - job.startedAt) / 1000)} s: ${job.done} moved, ${job.failed} failed, ${fin.unknown} unknown`)
    finish()
    if (keeperAbandoned) skSeen.set(lost, Date.now() - (SK_GONE_S + 1) * 1000) // the attempt on the platform's machines is not made to wait the half hour a failed attempt otherwise does
  } catch (e) {
    // A replacement whose new member never became Ready, with nothing registered or migrated, is undone: its StatefulSet and its mark are deleted, so that nothing stays open (every new database is refused while one is)
    if (job.phase === 'creating' && job.newId !== undefined && !madeEarlier) {
      await kube('DELETE', `/apis/apps/v1/namespaces/${NS}/statefulsets/safekeeper-w${job.newId}`).catch(() => {})
      await kube('DELETE', `/api/v1/namespaces/${NS}/configmaps/sk-replacement-${lost}`).catch(() => {})
      // on the keeper machine this is the machine's doing (a Ready node that cannot run the pod): it is not chosen again for this loss, and the attempt on the platform's machines is not made to wait
      if (KEEPER_MACHINES.includes(job.node ?? '') && !moveTo) { await markKeeperTried(lost, `the new member ${job.newId} did not become Ready on ${job.node}`).catch(() => {}); tryBoxAtOnce = true }
      console.log(`sk-replace: the new member ${job.newId} did not start and nothing was moved: its StatefulSet and the replacement mark of safekeeper ${lost} are removed (${e})`)
    }
    job.phase = 'failed'; console.log(`sk-replace: ${e}`); finish(String(e))
    if (tryBoxAtOnce) skSeen.set(lost, Date.now() - (SK_GONE_S + 1) * 1000)
  } finally {
    clearInterval(monitor)
  }
}
export async function loop(name: string, everyMs: number, fn: () => Promise<void>) {
  for (;;) {
    try { await fn() } catch (e) { console.log(`${name}: ${e}`); bump(`loop_errors_total`) }
    await new Promise((res) => setTimeout(res, everyMs))
  }
}
