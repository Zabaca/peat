// The platform stopped and started as a whole (spec.stopped): the order, what each step waits for, and the start. The reason is a store
// that moves (guide: Moving the store): a pageserver started on a new store would read indexes the old one has since moved past, so every
// piece that writes to the store ends before the store is changed, and every piece starts together after.
//
// Stopping, one phase at a time (a phase is left when what it stopped is gone, as the cluster says; each pass of the operator looks):
//   door         the gateways (new connections are refused at once, open sessions end with the pods)
//   control      the control layer: from here nothing wakes, trims, replaces a keeper, rolls a database over or drills
//   computes     every compute, by the same scale to zero and SIGTERM a database's sleep is (Postgres's own shutdown, so everything
//                acknowledged is with the keepers); then every Database reads asleep
//   controller   the storage controller and the broker
//   pageservers  each by SIGTERM, flushing and uploading within its grace period (render.ts, PAGESERVER_GRACE_S)
//   keepers      the safekeepers (the control layer's StatefulSets, scaled to zero here), whose disks keep their data
//   stopped      no piece that writes to the store runs
// Starting: the store changed meanwhile is asked for each bucket with its piece's key (the platform stays Stopped, with the store's own
// error, when one fails), the keepers are given the settings the Platform now says and started, and every other piece starts at once; the
// gateways open when every piece is ready and the storage is settled (every pageserver Active, every shard attached, every keeper
// answering: an upgrade's end checks).
// Pure where it can be (haltedAt, the phases); the rest reads and changes the cluster through the Kube it is given.
import { API_VERSION } from '../api/v1alpha1'
import { ok, type Kube } from '../kube'
import { controlUrl } from '../names'
import { safekeeperStatefulSet } from '../storage-spec'
import { NOT_HALTED, type Halted, type Resolved } from './platform'
import { SECRETS } from './render'
import type { Storage } from './storage'

export type StopPhase = 'door' | 'control' | 'computes' | 'controller' | 'pageservers' | 'keepers' | 'stopped' | 'starting'
export interface StopState { phase: StopPhase; since: string; stoppedAt?: string }
/** The phases of a stop, in order. */
export const STOPPING: StopPhase[] = ['door', 'control', 'computes', 'controller', 'pageservers', 'keepers']

/** The pieces a phase holds at nothing. (The computes and the safekeepers are scaled by the stop's own work, not rendered.) */
export function haltedAt(phase: StopPhase | undefined): Halted {
  if (!phase) return { ...NOT_HALTED }
  const i = STOPPING.indexOf(phase)
  if (phase === 'starting') return { ...NOT_HALTED, gateways: true }
  if (phase === 'stopped') return { gateways: true, control: true, controller: true, pageservers: true }
  return { gateways: i >= 0, control: i >= 1, controller: i >= 3, pageservers: i >= 4 }
}

export interface StopContext {
  /** spec.stopped. */
  wanted: boolean
  /** status.stop. */
  state?: StopState
  /** An upgrade or a change of settings is under way: a stop waits for it. */
  busy: boolean
  now: Date
  /** The store in the Platform is not the one recorded: it is checked, bucket by bucket, before a start. */
  storeChanged: boolean
  /** One request to the store for each piece's bucket with its key: what the store refused, empty when every bucket answers. */
  storeCheck: () => Promise<string[]>
  /** The pieces that are not ready, by name (empty: every piece runs). */
  piecesNotReady: () => Promise<string[]>
  storage: () => Storage
  /**
   * Written before the keepers are started, never after: the state `starting` and the store the pieces start on (status.store), so that a pass
   * that fails part way, or a stop asked at once, finds the platform on one store and not two.
   */
  begin: (state: StopState) => Promise<void>
}

export interface StopResult {
  /** What status.stop becomes (none: it is removed). */
  state?: StopState
  /** The Platform's phase while a stop or a start is in play; none otherwise (the pass reports as it does). */
  phase?: 'Stopping' | 'Stopped' | 'Starting'
  message: string
  /** Said beside the pass's own status: a stop that was asked for and waits. */
  refusal?: string
  /** A start that has just ended: the gateways open in this pass. */
  finishedStart?: boolean
}

const appPods = async (k: Kube, ns: string, app: string): Promise<any[]> => (ok(await k.request('GET', `/api/v1/namespaces/${ns}/pods?labelSelector=${encodeURIComponent(`app=${app}`)}`), `list the ${app} pods`).json.items ?? []) as any[]
const podsIn = async (k: Kube, ns: string, apps: string[]): Promise<number> => (await Promise.all(apps.map((a) => appPods(k, ns, a)))).reduce((n, l) => n + l.length, 0)
const said = (n: number, what: string) => `${n} ${what}${n === 1 ? '' : 's'}`

/** The StatefulSets of the safekeepers (the control layer's: it labels each it makes). */
const keeperSets = async (k: Kube, ns: string): Promise<any[]> => (ok(await k.request('GET', `/apis/apps/v1/namespaces/${ns}/statefulsets?labelSelector=${encodeURIComponent('peat-sk=true')}`), 'list the safekeepers').json.items ?? []) as any[]

/** Every compute asked to end: its Deployment scaled to zero (nothing makes the pod again) and its pod deleted, as a database's sleep does. */
async function endComputes(k: Kube, ns: string): Promise<void> {
  const deployments = (ok(await k.request('GET', `/apis/apps/v1/namespaces/${ns}/deployments`), 'list the computes').json.items ?? []) as any[]
  for (const d of deployments) if ((d.spec?.replicas ?? 1) !== 0) ok(await k.request('PATCH', `/apis/apps/v1/namespaces/${ns}/deployments/${d.metadata.name}`, { spec: { replicas: 0 } }, 'application/merge-patch+json'), `scale compute ${d.metadata.name} down`, [404])
  for (const p of await appPods(k, ns, 'peat-compute')) if (!p.metadata?.deletionTimestamp) ok(await k.request('DELETE', `/api/v1/namespaces/${ns}/pods/${p.metadata.name}`), `end the compute pod ${p.metadata.name}`, [404])
}

/** Every Database that reads awake, read asleep: its compute is gone. (The control layer writes the same when a compute ends.) */
async function markAsleep(k: Kube): Promise<void> {
  const list = ok(await k.request('GET', `/apis/${API_VERSION}/databases`), 'list the Databases', [404])
  for (const d of (list.status === 404 ? [] : list.json.items ?? []) as any[]) {
    if (d.status?.awake !== true) continue
    ok(await k.request('PATCH', `/apis/${API_VERSION}/namespaces/${d.metadata.namespace}/databases/${d.metadata.name}/status`, { status: { awake: false } }, 'application/merge-patch+json'), `mark ${d.metadata.name} asleep`, [404])
  }
}

/** The safekeepers' StatefulSets scaled to zero: their pods end, their directories stay on their machines. */
async function endKeepers(k: Kube, ns: string): Promise<void> {
  for (const s of await keeperSets(k, ns)) if ((s.spec?.replicas ?? 1) !== 0) ok(await k.request('PATCH', `/apis/apps/v1/namespaces/${ns}/statefulsets/${s.metadata.name}`, { spec: { replicas: 0 } }, 'application/merge-patch+json'), `scale ${s.metadata.name} down`, [404])
}

/** The parts of a keeper's StatefulSet that a start sets, as the API server holds them: the defaults it fills in (a volume's `defaultMode`) are left out of the comparison. */
const ours = (o: any): string => JSON.stringify({
  replicas: o.spec?.replicas,
  env: o.spec?.template?.spec?.containers?.[0]?.env, args: o.spec?.template?.spec?.containers?.[0]?.args, mounts: o.spec?.template?.spec?.containers?.[0]?.volumeMounts,
  volumes: o.spec?.template?.spec?.volumes,
}, (key, v) => (key === 'defaultMode' ? undefined : v))

/**
 * Each safekeeper's StatefulSet given the settings the Platform says (the store's endpoint, bucket, folder and key, its authority and its cap on
 * requests) and one replica: a keeper is the control layer's StatefulSet, made once, and carries the store in its command, so a store that
 * moved reaches it here, while no keeper runs. Rebuilt by the definition the control layer makes it from (storage-spec.ts) out of what the
 * live one holds (its machine, its image, its placement, its volume, its resources), so that nothing but the store's settings differs.
 */
export async function startKeepers(k: Kube, r: Resolved): Promise<void> {
  const ns = r.names.namespace
  const sk = r.store.safekeepers
  for (const live of await keeperSets(k, ns)) {
    const spec = live.spec?.template?.spec ?? {}
    const hostname = String(spec.nodeSelector?.['kubernetes.io/hostname'] ?? '')
    const { 'kubernetes.io/hostname': _pin, ...selector } = (spec.nodeSelector ?? {}) as Record<string, string>
    const container = (spec.containers ?? [])[0] ?? {}
    const volume = ((spec.volumes ?? []) as any[]).find((v) => v.name === 'volume')?.hostPath ?? {}
    const id = Number(/^safekeeper-w(\d+)$/.exec(String(live.metadata.name))?.[1])
    if (!id || !hostname || !container.image) throw new Error(`the safekeeper ${live.metadata.name} is not as the control layer makes one (no machine, image or number): left stopped`)
    const made = safekeeperStatefulSet({
      id, node: hostname, image: String(container.image), namespace: ns, controlUrl: controlUrl(r.names),
      remote: { endpoint: r.store.endpoint, bucket: sk.bucket, region: r.store.region, prefix: sk.prefix, uploads: r.store.uploads, ...(r.store.ca ? { ca: r.store.ca } : {}) },
      secrets: { store: sk.credentialsSecret, auth: SECRETS.authPublic, tokens: SECRETS.safekeeperTokens },
      placement: { nodeSelector: selector, tolerations: (spec.tolerations ?? []) as object[] },
      volumeRoot: String(volume.path ?? ''), volumeCreate: volume.type === '', walBackupParallelJobs: Number(/--wal-backup-parallel-jobs (\d+)/.exec(String((container.args ?? [])[0] ?? ''))?.[1] ?? 2), resources: container.resources ?? {},
    })
    // only the template's own parts that the store reaches are taken from the rebuilt one; the pod's machine, placement and the rest stay as the live one holds them
    const next = structuredClone(live)
    const nc = next.spec.template.spec.containers[0]
    const mc = made.spec.template.spec.containers[0]
    nc.env = mc.env
    nc.args = mc.args
    nc.volumeMounts = mc.volumeMounts
    next.spec.template.spec.volumes = made.spec.template.spec.volumes.map((v: any) => (v.name === 'volume' ? (spec.volumes as any[]).find((x) => x.name === 'volume') : v))
    next.spec.replicas = 1
    // one that already has them (a start under way, a pass that ran twice) is not written again
    if (ours(next) === ours(live)) continue
    delete next.status
    ok(await k.request('PUT', `/apis/apps/v1/namespaces/${ns}/statefulsets/${live.metadata.name}`, next), `start ${live.metadata.name}`)
  }
}

/** Where a phase stands: why it is not done (and any work it does on the way), or null when what it stops is gone. */
async function waiting(k: Kube, r: Resolved, phase: StopPhase): Promise<string | null> {
  const n = r.names
  switch (phase) {
    case 'door': { const c = await podsIn(k, n.gatewayNamespace, ['peat-gateway']); return c ? `the gateways are ending (${said(c, 'pod')} left)` : null }
    case 'control': { const c = await podsIn(k, n.namespace, ['peat-control']); return c ? `the control layer is ending (${said(c, 'pod')} left)` : null }
    case 'computes': {
      await endComputes(k, n.computeNamespace)
      const c = (await appPods(k, n.computeNamespace, 'peat-compute')).length
      if (c) return `${said(c, 'compute')} ending`
      await markAsleep(k)
      return null
    }
    case 'controller': { const c = await podsIn(k, n.namespace, ['storage-controller', 'storage-broker']); return c ? `the storage controller is ending (${said(c, 'pod')} left)` : null }
    case 'pageservers': { const c = await podsIn(k, n.namespace, ['pageserver']); return c ? `the pageservers are flushing and ending (${said(c, 'pod')} left)` : null }
    case 'keepers': {
      await endKeepers(k, n.namespace)
      const c = await podsIn(k, n.namespace, ['safekeeper'])
      return c ? `the safekeepers are ending (${said(c, 'pod')} left)` : null
    }
    default: return null
  }
}

/**
 * One pass of a stop or a start. Decides the state from the Platform's wish (`wanted`), the state recorded and what the cluster shows; does the
 * work of the phase it is in (the pieces the operator renders are held by `haltedAt` of the returned state, applied after this returns).
 */
export async function stopPass(k: Kube, r: Resolved, c: StopContext): Promise<StopResult> {
  const at = c.now.toISOString()
  let state = c.state
  if (c.wanted) {
    if (!state) {
      if (c.busy) return { message: '', refusal: 'stopped is true and waits: an upgrade or a change of settings is under way, and a stop starts when it has ended' }
      state = { phase: 'door', since: at }
    } else if (state.phase === 'starting') {
      // asked to stop again while it started: back to the door, then the same order (what is already gone is passed at once)
      state = { phase: 'door', since: at }
    }
    let why: string | null = null
    while (state.phase !== 'stopped') {
      why = await waiting(k, r, state.phase)
      if (why) break
      const following: StopPhase | undefined = STOPPING[STOPPING.indexOf(state.phase) + 1]
      state = following ? { phase: following, since: at } : { phase: 'stopped', since: at, stoppedAt: at }
    }
    if (state.phase === 'stopped') return { state, phase: 'Stopped', message: `stopped since ${state.stoppedAt ?? state.since}: no piece that writes to the store runs; set stopped to false to start it` }
    return { state, phase: 'Stopping', message: `stopping, at the ${state.phase}: ${why}` }
  }
  if (!state) return { message: '' }
  const startKeepersOnce = async () => { await startKeepers(k, r) }
  if (state.phase === 'starting') {
    // the keepers again each pass (a start that failed part way is finished; one that is whole changes nothing)
    await startKeepersOnce()
    const notReady = await c.piecesNotReady()
    if (notReady.length) return { state, phase: 'Starting', message: `starting: waiting for ${notReady.slice(0, 6).join(', ')}` }
    const problems = await c.storage().problems(r.placements.pageservers.map((p) => p.id)).catch((e) => [String(e).slice(0, 200)])
    if (problems.length) return { state, phase: 'Starting', message: `starting: the storage is not settled yet: ${problems.slice(0, 4).join('; ')}` }
    return { message: '', finishedStart: true }
  }
  // a stop that never reached `stopped` and was called off starts on the store the pieces have (the one recorded): a change of the store asked
  // with it waits for a stop that is carried through. Only from `stopped` is the store in the Platform checked and used.
  if (state.phase === 'stopped' && c.storeChanged) {
    const problems = await c.storeCheck()
    if (problems.length) return { state, phase: 'Stopped', message: `the platform stays stopped: ${problems.join('; ')}` }
  }
  const starting: StopState = { phase: 'starting', since: at }
  await c.begin(starting)
  await startKeepersOnce()
  return { state: starting, phase: 'Starting', message: 'starting: every piece started on the Platform as it is now; the gateways open when they are ready and the storage is settled' }
}
