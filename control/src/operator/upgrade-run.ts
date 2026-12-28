// One pass of an upgrade's current step: the work its phase does to the cluster and what it waits for, bounded by the Platform's
// upgrades.checkTimeout (past it the upgrade halts there, with why). The check before and after each step is the whole platform's: every
// piece ready and the storage settled (storage.ts).
import { durationMs } from '../api/schema'
import { notRefused, ok, type Answer, type Kube } from '../kube'
import type { Resolved } from './platform'
import type { Storage } from './storage'
import { RELEASE_ANNOTATION, safekeeperPlacement } from './render'
import { placementDiffers, placementPatch, withUploadLimits } from '../storage-spec'
import { nextPhase, overdue, pageserverOf, settingsOf, type Phase, type UpgradeState } from './upgrade'

export interface StepWork { state: UpgradeState; message: string }

/** The pieces (as the status names them) a step moves. */
export function piecesOf(step: string): string[] {
  if (step === 'controller') return ['storage-controller', 'storage-broker']
  if (step === 'gateways') return ['peat-gateway']
  if (step === 'control') return ['peat-control']
  return [step]
}

const imageOf = (o: any): string => String(o?.spec?.template?.spec?.containers?.[0]?.image ?? o?.spec?.containers?.[0]?.image ?? '')
const deploymentDone = (o: any, image: string) => o && imageOf(o) === image && (o.status?.observedGeneration ?? 0) >= (o.metadata?.generation ?? 0) && (o.status?.updatedReplicas ?? 0) >= (o.spec?.replicas ?? 1) && (o.status?.readyReplicas ?? 0) >= (o.spec?.replicas ?? 1) && (o.status?.replicas ?? 0) <= (o.spec?.replicas ?? 1)
// its controller has seen the template applied (until then its status is the old template's, and reads done), and every pod is of it and ready
const statefulSetDone = (o: any, image: string) => o && imageOf(o) === image && (o.status?.observedGeneration ?? 0) >= (o.metadata?.generation ?? 0) && (o.status?.updatedReplicas ?? 0) >= (o.spec?.replicas ?? 1) && (o.status?.readyReplicas ?? 0) >= (o.spec?.replicas ?? 1) && (!o.status?.updateRevision || o.status.updateRevision === o.status.currentRevision)
export const podReady = (p: any) => !!p?.status?.conditions?.some((c: any) => c.type === 'Ready' && c.status === 'True')

/** The machine a safekeeper's StatefulSet is pinned to. */
const pinnedTo = (sts: any): string => String(sts?.spec?.template?.spec?.nodeSelector?.['kubernetes.io/hostname'] ?? '')
/** The patch that gives a safekeeper's StatefulSet the upload limits the Platform says (objectStore.uploads); none when it has them. */
const safekeeperUploadOps = (r: Resolved, sts: any): object[] => {
  const args = sts?.spec?.template?.spec?.containers?.[0]?.args as unknown
  const script = Array.isArray(args) && typeof args[0] === 'string' ? args[0] : ''
  const want = withUploadLimits(script, r.store.uploads)
  return want === script ? [] : [{ op: 'replace', path: '/spec/template/spec/containers/0/args/0', value: want }]
}
/**
 * Whether a safekeeper's StatefulSet no longer carries what the Platform says of it: where it may run (a changed machine label or taint) or
 * the limits on its uploads. Its step changes it.
 */
export const safekeeperOutdated = (r: Resolved, sts: any): boolean => placementDiffers(sts?.spec?.template?.spec, safekeeperPlacement(r, pinnedTo(sts))) || safekeeperUploadOps(r, sts).length > 0
/** The patch that gives a safekeeper's StatefulSet the placement and the upload limits the Platform says, its machine pin kept; none when it has them. */
export const safekeeperOps = (r: Resolved, sts: any): object[] => [...placementOps(r, sts), ...safekeeperUploadOps(r, sts)]
/** Only the placement part of those (the machine must carry it before a serving member is given it). */
const placementOps = (r: Resolved, sts: any): object[] => placementPatch(sts?.spec?.template?.spec, safekeeperPlacement(r, pinnedTo(sts)), pinnedTo(sts) || undefined)

/**
 * What a safekeeper's own machine lacks of the placement its step is about to give it, said for a person; null when the machine carries
 * every label the new nodeSelector asks for (taints are the Platform's to tolerate, and are not read). The pod is pinned to that machine,
 * so a pod made again from a template whose selector the machine does not satisfy is Pending, and the member that was serving is down.
 */
async function machineLacks(k: Kube, r: Resolved, sts: any): Promise<string | null> {
  const node = pinnedTo(sts)
  if (!node) return null
  const m = await k.request('GET', `/api/v1/nodes/${node}`)
  if (m.status === 404) return `its machine ${node} is not in the cluster, so its pod would not be restarted onto the new placement`
  if (m.status !== 200) return `its machine ${node} could not be read (${m.status})`
  const labels = (m.json?.metadata?.labels ?? {}) as Record<string, string>
  const lacking = Object.entries(safekeeperPlacement(r, node).nodeSelector).filter(([key, value]) => labels[key] !== value).map(([key, value]) => `${key}=${value}`)
  return lacking.length ? `its machine ${node} does not carry ${lacking.join(', ')}, which its new placement selects: its pod is not restarted until the machine does (label it, or set the placement back)` : null
}

export async function runStep(k: Kube, r: Resolved, storage: Storage, u: UpgradeState, now: Date, notReady: string[]): Promise<StepWork> {
  const step = u.step!
  const phase = u.phase!
  const target = u.direction === 'forward' ? u.toImages : u.fromImages
  const ns = r.names.namespace
  const psIds = r.placements.pageservers.map((p) => p.id)
  const count = psIds.length
  const at = now.toISOString()
  const advance = (msg: string, extra: Partial<UpgradeState> = {}): StepWork => {
    const next = nextPhase(step, phase, count)
    if (next === 'done') {
      const moved = u.direction === 'forward' ? [...u.moved, step] : u.moved.filter((x) => x !== step)
      return { state: { ...u, ...extra, moved, step: undefined, phase: undefined, since: undefined }, message: `${step} ${u.direction === 'forward' ? `moved to ${u.to}` : `moved back to ${u.from}`}` }
    }
    return { state: { ...u, ...extra, phase: next as Phase, since: at }, message: msg }
  }
  const wait = (why: string, extra: Partial<UpgradeState> = {}): StepWork => {
    const bound = Math.round(durationMs(r.spec.upgrades.checkTimeout) / 1000)
    if (overdue(u, now, bound)) return { state: { ...u, ...extra, halted: { at, step, reason: `${phase}: ${why} (for more than ${r.spec.upgrades.checkTimeout})` } }, message: `halted at ${step}: ${why}` }
    return { state: { ...u, ...extra }, message: `${step}, ${phase}: ${why}` }
  }
  const pageserverId = pageserverOf(step)
  const ownNode = new RegExp(`\\bnode ${pageserverId}\\b`)
  const keeperId = /^safekeeper-w(\d+)$/.exec(step)?.[1]

  // a pageserver whose template changed again after its restart (settings set back while its check after waits or is halted): its pod is
  // of an older template, and only a restart makes it again (the StatefulSet is OnDelete), so the step goes back to its drain (it was
  // filled again after its first restart, so it holds shards) and restarts from there
  if (phase === 'postcheck' && pageserverId) {
    const [sts, pod] = (await Promise.all([k.request('GET', `/apis/apps/v1/namespaces/${ns}/statefulsets/${step}`), k.request('GET', `/api/v1/namespaces/${ns}/pods/${step}-0`)])).map((a) => notRefused(a, `read ${step} and its pod`)) as [Answer, Answer]
    const revision = sts.json?.status?.updateRevision
    const settled = sts.status === 200 && (sts.json.status?.observedGeneration ?? 0) >= (sts.json.metadata?.generation ?? 0)
    if (settled && pod.status === 200 && (imageOf(pod.json) !== imageOf(sts.json) || Boolean(revision && pod.json.metadata?.labels?.['controller-revision-hash'] && pod.json.metadata.labels['controller-revision-hash'] !== revision))) return { state: { ...u, phase: count > 1 ? 'draining' : 'restarting', since: at }, message: `${step}: its template changed again, its pod is restarted on it${count > 1 ? ', drained first' : ''}` }
  }
  if (phase === 'precheck' || phase === 'postcheck') {
    // the step's own piece is left out of the check before it: on the way back it is the broken piece the way back mends (so it can never
    // be ready first), and its node may still read Draining or PauseForRestart from an earlier attempt at this step
    const own = (name: string) => piecesOf(step).includes(name)
    // a change of settings is checked as the way back is: the piece it changes may be the broken one the change mends (its memory raised)
    const back = phase === 'precheck' && (u.direction === 'back' || settingsOf(u))
    // the storage readings that are the step's own piece's, left out on the way back: at the controller's step every reading (they all go
    // through the controller, which may be the broken piece); at a pageserver's, its node's; at a keeper's, its own answer (the others
    // must still answer: a write needs two of three)
    const ownReading = (x: string) => (pageserverId ? ownNode.test(x) : keeperId ? x === `safekeeper ${keeperId} does not answer` : false)
    const read = await storage.problems(back && pageserverId ? psIds.filter((x) => x !== pageserverId) : psIds).then((x) => ({ problems: x, failed: false }), (e) => ({ problems: [String(e)], failed: true }))
    // a node a dropped draining step left paused is filled again first, at any check: the check waits until it reads Active (bounded by
    // checkTimeout, as every wait), and a failed reading or fill is a wait too. Not at the controller's check before its step on the way
    // back: the fill goes through the controller, which may be the broken piece; the refill stays in the state for the controller's check
    // after its step, against the controller restored
    if (u.refill && !(back && step === 'controller')) {
      const id = u.refill
      try {
        const n = await storage.node(id)
        if (n?.scheduling !== 'Active') { await storage.fill(id); return wait(`filling pageserver ${id} again (a drain dropped by the way back left it ${n?.scheduling ?? 'unread'})`) }
        u = { ...u }; delete u.refill
      } catch (e) { return wait(`filling pageserver ${id} again: ${String(e).slice(0, 200)}`) }
    }
    // at the controller's step on the way back every storage reading is the controller's own (it may be the broken piece, failing or
    // answering wrongly); the other pieces' readiness still counts
    const storageProblems = back && step === 'controller' ? []
      : read.problems.filter((x) => !(phase === 'precheck' && (back ? ownReading(x) : pageserverId && /^node \d+ scheduling is/.test(x) && ownNode.test(x))))
    const problems = [...notReady.filter((x) => !(back && own(x))).map((x) => `${x} is not ready`), ...storageProblems]
    // a keeper is restarted only with the others answering (a write needs two of three) and no keeper replacement open (the control layer
    // is moving a member)
    if (step.startsWith('safekeeper-w') && phase === 'precheck') {
      const open = await k.request('GET', `/api/v1/namespaces/${ns}/configmaps?labelSelector=peat-sk-open%3Dtrue`)
      if (open.status !== 200) problems.push(`the keeper replacements could not be read: ${open.status}`)
      else if ((open.json.items as any[]).length) problems.push(`a keeper replacement is open: ${(open.json.items as any[]).map((x) => x.metadata.name).join(', ')}`)
    }
    const lastCheck = { at, passed: problems.length === 0, message: problems.length ? problems.slice(0, 5).join('; ') : 'every piece ready, the storage settled' }
    if (problems.length) return wait(`the platform is not settled: ${lastCheck.message}`, { lastCheck })
    // the drain is asked in the draining phase, once the status says the step is there (a pass that dies between leaves nothing unrecorded)
    return advance(`${step}: the check passed`, { lastCheck })
  }
  if (phase === 'draining') {
    // a reading or a drain the controller refuses (no node to drain to, the controller restarting) is a wait, bounded by checkTimeout: the
    // upgrade halts there, never aborts every pass
    try {
      const n = await storage.node(pageserverId)
      // an offline pageserver has nothing attached to drain (the controller moved its shards when it went): on the way back the broken one
      // is restarted at once (WarmingUp is not offline: it may serve shards)
      if (n && n.availability === 'Offline' && (u.direction === 'back' || settingsOf(u))) return advance(`pageserver ${pageserverId} is offline: nothing to drain`)
      const d = await storage.drained(pageserverId)
      if (d.done) return advance(`pageserver ${pageserverId} drained`)
      // asked again whenever the node reads Active: a drain the controller ended (its own restart) is started again; so is one a person
      // cancelled, until checkTimeout halts the upgrade. Asked again too when it reads PauseForRestart with shards still attached: the
      // controller skips a shard whose secondary lags too far behind and ends the drain all the same, and never comes back to it
      if (n && (n.scheduling === 'Active' || n.scheduling === 'PauseForRestart')) await storage.drain(pageserverId)
      return wait(`draining: ${d.why}`)
    } catch (e) { return wait(`draining: ${String(e).slice(0, 200)}`) }
  }
  if (phase === 'applying') {
    // the operator's own pieces were rendered at the step's images in this pass; a safekeeper is the control layer's StatefulSet, changed here
    if (step.startsWith('safekeeper-w')) {
      const path = `/apis/apps/v1/namespaces/${ns}/statefulsets/${step}`
      const live = ok(await k.request('GET', path), `read ${step}`).json
      // a placement its machine cannot satisfy is not given: it would restart a serving member onto a template its pod cannot be placed
      // from, down until a person labels the machine. The step waits, bounded like every wait (the image waits with it: one patch, one restart)
      const placement = safekeeperOps(r, live)
      if (placementOps(r, live).length) {
        const lacks = await machineLacks(k, r, live)
        if (lacks) return wait(lacks)
      }
      // and where it may run (and the limits on its uploads): a changed machine label or taint reaches a safekeeper here, in its own step, as any other piece's settings do
      const ops = [
        ...((live.spec.template.spec.containers ?? []) as any[]).map((_: unknown, i: number) => ({ op: 'replace', path: `/spec/template/spec/containers/${i}/image`, value: target.storage })),
        ...((live.spec.template.spec.initContainers ?? []) as any[]).map((_: unknown, i: number) => ({ op: 'replace', path: `/spec/template/spec/initContainers/${i}/image`, value: target.storage })),
        ...placement,
      ]
      ok(await k.request('PATCH', path, ops, 'application/json-patch+json'), `move ${step}`)
      // its release stamp too, so the status reads the release it now runs
      ok(await k.request('PATCH', path, { metadata: { annotations: { [RELEASE_ANNOTATION]: target.release } } }, 'application/merge-patch+json'), `mark ${step}'s release`)
    }
    return advance(`${step}: its new image applied`)
  }
  if (phase === 'restarting') {
    // the pod is deleted only once its StatefulSet's template carries the new image: a pod made again from an older template comes back on
    // the old image (a template someone else changed back)
    const sts = notRefused(await k.request('GET', `/apis/apps/v1/namespaces/${ns}/statefulsets/${step}`), `read ${step}`)
    // the StatefulSet's status is read only once its controller has seen the template applied: its updateRevision is the new one's then
    if (sts.status === 200 && (sts.json.status?.observedGeneration ?? 0) < (sts.json.metadata?.generation ?? 0)) return wait('its StatefulSet has not taken the new template in yet')
    if (sts.status !== 200 || imageOf(sts.json) !== target.storage) return wait(`its StatefulSet's template does not carry ${target.storage}${sts.status === 200 ? ` (it has ${imageOf(sts.json)})` : ''}`)
    const podPath = `/api/v1/namespaces/${ns}/pods/${step}-0`
    const pod = notRefused(await k.request('GET', podPath), `read the pod of ${step}`)
    // a pod of an older template: another image, or (the image kept, its settings changed) another revision of the StatefulSet's template
    const revision = sts.json.status?.updateRevision
    const stale = (p: any) => imageOf(p) !== target.storage || Boolean(revision && p.metadata?.labels?.['controller-revision-hash'] && p.metadata.labels['controller-revision-hash'] !== revision)
    if (pod.status === 200 && stale(pod.json) && !pod.json.metadata?.deletionTimestamp) {
      notRefused(await k.request('DELETE', podPath), `delete the pod of ${step}`)
      return wait('its pod restarting on the new template')
    }
    if (pod.status !== 200 || stale(pod.json) || !podReady(pod.json)) return wait('its pod not ready on the new template yet')
    if (count > 1) await storage.fill(pageserverId).catch(() => undefined)
    return advance(`${step}: restarted on the new image`)
  }
  if (phase === 'filling') {
    // a reading that fails is a wait, as in draining: the upgrade halts at checkTimeout, never aborts every pass
    try {
      const f = await storage.filled(pageserverId)
      if (!f.done) { await storage.fill(pageserverId).catch(() => undefined); return wait(`filling: ${f.why}`) }
      return advance(`pageserver ${pageserverId} filled`)
    } catch (e) { return wait(`filling: ${String(e).slice(0, 200)}`) }
  }
  // waiting: the step's workloads rolled out on the new image
  const read = async (kind: 'deployments' | 'statefulsets', namespace: string, name: string) => { const a = notRefused(await k.request('GET', `/apis/apps/v1/namespaces/${namespace}/${kind}/${name}`), `read ${name}`); return a.status === 200 ? a.json : null }
  if (step === 'controller') {
    const [c, b] = await Promise.all([read('deployments', ns, 'storage-controller'), read('deployments', ns, 'storage-broker')])
    return deploymentDone(c, target.storage) && deploymentDone(b, target.storage) ? advance('the controller and the broker on the new image') : wait('the controller and the broker rolling out')
  }
  if (step === 'gateways') return deploymentDone(await read('deployments', r.names.gatewayNamespace, 'peat-gateway'), target.control) ? advance('the gateways on the new image') : wait('the gateways rolling out, one pod at a time')
  if (step === 'control') return deploymentDone(await read('deployments', ns, 'peat-control'), target.control) ? advance('the control layer on the new image') : wait('the control layer rolling out, one pod at a time')
  if (step.startsWith('safekeeper-w')) return statefulSetDone(await read('statefulsets', ns, step), target.storage) ? advance(`${step} on the new image`) : wait(`${step} restarting`)
  return wait(`no work is known for ${step}`)
}
