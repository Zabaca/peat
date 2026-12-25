import { afterEach, beforeEach, describe, expect, test } from 'bun:test'
import { reconcile } from '../src/operator/reconcile'
import { differences } from '../src/operator/differences'
import type { Storage } from '../src/operator/storage'
import { computeImagesOf, decide, earlierOf, imagesFor, nextPhase, sameImage, stepsOf, type UpgradeState } from '../src/operator/upgrade'
import { FakeKube, storeSecret } from './fake-kube'

// The ordered upgrade, first as decisions, then as passes of the operator over an API server in memory with a stand-in storage: the order,
// the checks between steps, a halt that waits for a person, a retry, going back over only what moved, quiet hours, and adoption.

const img = (rel: string) => ({ release: rel, storage: `s:${rel}`, control: `c:${rel}`, compute: { 18: `p18:${rel}`, 19: `p19:${rel}` } })
const NOW = new Date('2026-12-01T12:00:00Z')
const steps = stepsOf([2, 1], ['safekeeper-w3', 'safekeeper-w1', 'safekeeper-w2'])

describe('one image under two names', () => {
  test('a tag and the digest of that tag are one image; two digests, or a digest without a tag, are not', () => {
    const d = (c: string) => `sha256:${c.repeat(64)}`
    expect(sameImage('registry.example/peat/storage:r1', `registry.example/peat/storage:r1@${d('a')}`)).toBe(true)
    expect(sameImage(`registry.example/peat/storage:r1@${d('a')}`, 'registry.example/peat/storage:r1')).toBe(true)
    expect(sameImage('registry.example:5000/peat/storage:r1', `registry.example:5000/peat/storage:r1@${d('a')}`)).toBe(true)
    expect(sameImage(`registry.example/peat/storage:r1@${d('a')}`, `registry.example/peat/storage:r1@${d('b')}`)).toBe(false)
    expect(sameImage('registry.example/peat/storage:r2', `registry.example/peat/storage:r1@${d('a')}`)).toBe(false)
    expect(sameImage('registry.example:5000/peat/storage', `registry.example:5000/peat/storage@${d('a')}`)).toBe(false)
  })
})

describe('the decisions', () => {
  test('the order: the controller, each pageserver, each safekeeper, the gateways, the control layer', () => {
    expect(steps).toEqual(['controller', 'pageserver-w1', 'pageserver-w2', 'safekeeper-w1', 'safekeeper-w2', 'safekeeper-w3', 'gateways', 'control'])
    expect(nextPhase('pageserver-w1', 'precheck', 2)).toBe('draining')
    expect(nextPhase('pageserver-w1', 'precheck', 1)).toBe('applying') // one pageserver: nowhere to drain to
    expect(nextPhase('controller', 'postcheck', 2)).toBe('done')
  })
  test('nothing to do on a first install, or when the release is the one running; a changed release starts one', () => {
    expect(decide({ release: 'b', images: img('b'), steps, quietHours: [], now: NOW }).kind).toBe('none')
    expect(decide({ release: 'a', images: img('a'), running: { release: 'a', images: img('a') }, steps, quietHours: [], now: NOW }).kind).toBe('none')
    const d = decide({ release: 'b', images: img('b'), running: { release: 'a', images: img('a') }, steps, quietHours: [], now: NOW })
    expect(d.kind).toBe('continue')
    expect((d as any).state).toMatchObject({ from: 'a', to: 'b', direction: 'forward', step: 'controller', phase: 'precheck', moved: [] })
  })
  const mid: UpgradeState = { from: 'a', to: 'b', fromImages: img('a'), toImages: img('b'), direction: 'forward', steps, moved: ['controller'], step: 'pageserver-w1', phase: 'restarting', since: NOW.toISOString(), startedAt: NOW.toISOString() }
  test('mid-upgrade, each piece is rendered at the release its step has reached', () => {
    const at = imagesFor(mid, img('b'))
    expect(at('controller').storage).toBe('s:b')
    expect(at('pageserver-w1').storage).toBe('s:b') // applied, restarting
    expect(at('pageserver-w2').storage).toBe('s:a')
    expect(at('control').control).toBe('c:a')
    expect(imagesFor({ ...mid, phase: 'draining' }, img('b'))('pageserver-w1').storage).toBe('s:a') // not applied yet
  })
  test('a halt waits for a person: it stays halted until a new retry is asked, then goes on', () => {
    const halted = { ...mid, halted: { at: NOW.toISOString(), step: 'pageserver-w1', reason: 'x' } }
    expect(decide({ release: 'b', images: img('b'), state: halted, steps, quietHours: [], now: NOW }).kind).toBe('halt')
    const retried = decide({ release: 'b', images: img('b'), state: halted, steps, retry: 'r1', quietHours: [], now: NOW })
    expect(retried.kind).toBe('continue')
    expect((retried as any).state).toMatchObject({ halted: undefined, retried: 'r1', step: 'pageserver-w1' })
    expect(decide({ release: 'b', images: img('b'), state: { ...halted, retried: 'r1' }, steps, retry: 'r1', quietHours: [], now: NOW }).kind).toBe('halt')
  })
  test('the earlier release set back: only what moved goes back, the step under way included once applied, in reverse order', () => {
    const d = decide({ release: 'a', images: img('a'), state: mid, steps, quietHours: [], now: NOW }) as any
    expect(d.kind).toBe('continue')
    expect(d.state).toMatchObject({ direction: 'back', moved: ['controller', 'pageserver-w1'], step: 'pageserver-w1', phase: 'precheck' })
    const notApplied = decide({ release: 'a', images: img('a'), state: { ...mid, phase: 'draining' }, steps, quietHours: [], now: NOW }) as any
    expect(notApplied.state).toMatchObject({ direction: 'back', moved: ['controller'], step: 'controller' })
    const back = decide({ release: 'a', images: img('a'), state: { ...mid, direction: 'back', moved: [], step: undefined, phase: undefined }, steps, quietHours: [], now: NOW }) as any
    expect(back).toMatchObject({ kind: 'finish', release: 'a' })
  })
  test('a third release halts it, and every step done finishes it', () => {
    expect(decide({ release: 'c', images: img('c'), state: mid, steps, quietHours: [], now: NOW }).kind).toBe('halt')
    expect(decide({ release: 'b', images: img('b'), state: { ...mid, moved: steps, step: undefined, phase: undefined }, steps, quietHours: [], now: NOW })).toMatchObject({ kind: 'finish', release: 'b' })
  })
  test('quiet hours pause it at a step boundary, never inside a step', () => {
    const q = [{ start: '11:30', end: '12:30' }]
    expect(decide({ release: 'b', images: img('b'), state: { ...mid, step: undefined, phase: undefined }, steps, quietHours: q, now: NOW }).kind).toBe('pause')
    expect(decide({ release: 'b', images: img('b'), state: mid, steps, quietHours: q, now: NOW }).kind).toBe('continue')
    expect(decide({ release: 'b', images: img('b'), running: { release: 'a', images: img('a') }, steps, quietHours: q, now: NOW }).kind).toBe('pause')
  })
  test('a change of settings that a newer operator finds on its first pass (a template that differs, the release kept) starts at once, or waits at the boundary in an open quiet window; a release patched meanwhile ends it and starts the upgrade that moves each piece once', () => {
    const running = { release: 'a', images: img('a') }
    const changed = ['controller', 'pageserver-w1', 'gateways', 'control']
    // no hold: its first step starts on that very pass, and a release patched a minute later finds the controller already restarted (it is restarted again by the release's own step)
    expect(decide({ release: 'a', images: img('a'), running, steps, changed, quietHours: [], now: NOW })).toMatchObject({ kind: 'continue', state: { from: 'a', to: 'a', step: 'controller', phase: 'precheck' } })
    // held by a window that is always open (00:00 to 00:00 runs past midnight, every day): the same pass starts it and pauses it before any step, so nothing restarts
    const always = [{ start: '00:00', end: '00:00' }]
    const held = decide({ release: 'a', images: img('a'), running, steps, changed, quietHours: always, now: NOW }) as any
    expect(held.kind).toBe('pause')
    expect(held.state.step).toBeUndefined()
    // the release patched and the window removed in one change: the held change of settings finishes at its boundary ...
    const ended = decide({ release: 'b', images: img('b'), running, state: held.state, steps, changed, quietHours: [], now: NOW }) as any
    expect(ended.kind).toBe('finish')
    expect(ended.state.moved).toEqual([])
    // ... and the next pass starts the release upgrade, every piece in order, at the first step
    expect(decide({ release: 'b', images: img('b'), running, state: ended.state, steps, changed: [], quietHours: [], now: NOW })).toMatchObject({ kind: 'continue', state: { from: 'a', to: 'b', step: 'controller', moved: [], steps } })
  })
  test('the comparison reads only what the operator sets: defaults the API server filled are no difference', () => {
    const want = { spec: { replicas: 1, template: { spec: { containers: [{ name: 'x', image: 'i:2' }] } } }, metadata: { name: 'a', labels: { mine: 'yes' } } }
    const live = { spec: { replicas: 1, revisionHistoryLimit: 10, template: { spec: { containers: [{ name: 'x', image: 'i:1', imagePullPolicy: 'IfNotPresent' }] } } }, metadata: { name: 'a' } }
    expect(differences(want, live)).toEqual(['.spec.template.spec.containers[0].image: "i:1" would be "i:2"'])
    expect(differences({ ...want, spec: { ...want.spec, template: { spec: { containers: [{ name: 'x', image: 'i:1' }] } } } }, live)).toEqual([])
  })
})

// ---- whole passes

const LABEL = { 'peat.zabaca.com/machine': 'true' }
let k: FakeKube
let clock: Date
let unsettled: string[]
const calls: string[] = []
/** The storage controller's nodes, played here: a drain asked puts a node to PauseForRestart (done), a fill puts it back to Active. */
const scheduling = new Map<number, string>()
const storage: Storage = {
  problems: async () => [...unsettled],
  node: async (id) => ({ availability: 'Active', scheduling: scheduling.get(id) ?? 'Active' }),
  drain: async (id) => { calls.push(`drain ${id}`); scheduling.set(id, 'PauseForRestart') },
  drained: async (id) => (scheduling.get(id) === 'PauseForRestart' ? { done: true, why: '' } : { done: false, why: `node ${id} scheduling is ${scheduling.get(id) ?? 'Active'}` }),
  fill: async (id) => { calls.push(`fill ${id}`); scheduling.set(id, 'Active') },
  filled: async (id) => (scheduling.get(id) === 'PauseForRestart' ? { done: false, why: 'paused' } : { done: true, why: '' }),
}
const platform = (release: string, more: Record<string, unknown> = {}) => ({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Platform', metadata: { name: 'peat' }, spec: { release, objectStore: { endpoint: 'https://s3.example.com', bucket: 'b', credentialsSecret: 's' }, upgrades: { checkTimeout: '1m' }, ...more } })
const statusOf = () => k.get('peat.zabaca.com/v1alpha1', 'platforms', null, 'peat').status
/** A change to the Platform's spec, as kubectl apply makes one: the status stays. */
const respec = (release: string, more: Record<string, unknown> = {}) => { const o = k.get('peat.zabaca.com/v1alpha1', 'platforms', null, 'peat'); o.spec = platform(release, more).spec; o.metadata.generation = (o.metadata.generation ?? 1) + 1 }
/** A workload played as not ready (a piece that keeps crashing), for the tests that set it. */
let down: (o: any) => boolean = () => false
const revisionOf = (s: any) => `${s.metadata.name}-${Bun.hash(JSON.stringify(s.spec.template)).toString(36)}`
const ready = () => {
  // the cluster's controllers, played here: every workload rolled out on its template, every pod made again from its template
  for (const o of [...k.all('deployments'), ...k.all('statefulsets')]) o.status = { readyReplicas: down(o) ? 0 : o.spec.replicas ?? 1, updatedReplicas: o.spec.replicas ?? 1, replicas: o.spec.replicas ?? 1, observedGeneration: o.metadata.generation ?? 1 }
  // a pageserver's StatefulSet names its template's revision, and a pod carries the revision it was made from (never made again unless deleted)
  for (const s of k.all('statefulsets')) if (s.metadata.name.startsWith('pageserver-')) s.status.updateRevision = revisionOf(s)
  // a safekeeper's too, as a StatefulSet's controller writes it once it has seen the template (current and update agree: its step waits on neither)
  for (const s of k.all('statefulsets')) if (s.metadata.name.startsWith('safekeeper-')) s.status.updateRevision = s.status.currentRevision = revisionOf(s)
  for (const s of k.all('statefulsets')) if (!k.get('v1', 'pods', 'peat', `${s.metadata.name}-0`)) k.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: `${s.metadata.name}-0`, namespace: 'peat', labels: { 'controller-revision-hash': revisionOf(s) } }, spec: { nodeName: s.spec.template.spec.nodeSelector?.['kubernetes.io/hostname'], containers: [{ image: s.spec.template.spec.containers[0].image }] }, status: { conditions: [{ type: 'Ready', status: 'True' }] } })
}
const pass = async () => { const r = await reconcile(k, { storage: () => storage, now: () => clock }); ready(); clock = new Date(clock.getTime() + 10_000); return r }
const image = (kind: string, ns: string, name: string) => k.get('apps/v1', kind, ns, name).spec.template.spec.containers[0].image as string

beforeEach(async () => {
  k = new FakeKube()
  for (const n of ['machine-1', 'machine-2', 'machine-3']) k.put({ apiVersion: 'v1', kind: 'Node', metadata: { name: n, labels: LABEL } })
  k.put(storeSecret('s'))
  clock = new Date('2026-12-01T12:00:00Z')
  unsettled = []
  calls.length = 0
  down = () => false
  scheduling.clear()
  k.put(platform('release-a'))
  await pass()
  for (const [i, m] of ['machine-1', 'machine-2', 'machine-3'].entries()) k.put({ apiVersion: 'apps/v1', kind: 'StatefulSet', metadata: { name: `safekeeper-w${i + 1}`, namespace: 'peat', labels: { 'peat-sk': 'true' } }, spec: { replicas: 1, template: { spec: { nodeSelector: { ...LABEL, 'kubernetes.io/hostname': m }, containers: [{ image: 'ghcr.io/zabaca/peat/storage:release-a' }] } } } })
  ready()
  await pass()
  expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-a' })
})

describe('an upgrade, pass by pass', () => {
  test('one changed line moves every piece in order, each checked before and after, a pageserver drained and filled; then Ready on the new release', async () => {
    respec('release-b')
    const order: string[] = []
    for (let i = 0; i < 80 && (i === 0 || statusOf().phase !== 'Ready'); i++) {
      await pass()
      const u = statusOf().upgrade
      if (u?.step && order.at(-1) !== u.step) order.push(u.step)
    }
    expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-b' })
    expect(order).toEqual(['controller', 'pageserver-w1', 'pageserver-w2', 'safekeeper-w1', 'safekeeper-w2', 'safekeeper-w3', 'gateways', 'control'])
    expect(calls).toEqual(['drain 1', 'fill 1', 'drain 2', 'fill 2'])
    expect(image('deployments', 'peat', 'storage-controller')).toBe('ghcr.io/zabaca/peat/storage:release-b')
    expect(image('statefulsets', 'peat', 'pageserver-w2')).toBe('ghcr.io/zabaca/peat/storage:release-b')
    expect(image('statefulsets', 'peat', 'safekeeper-w3')).toBe('ghcr.io/zabaca/peat/storage:release-b')
    expect(image('deployments', 'peat-gateway', 'peat-gateway')).toBe('ghcr.io/zabaca/peat/control:release-b')
    expect(image('deployments', 'peat', 'peat-control')).toBe('ghcr.io/zabaca/peat/control:release-b')
  })
  test('mid-upgrade the pieces run two releases, and the control layer\'s account may make a safekeeper of either', async () => {
    respec('release-b')
    for (let i = 0; i < 6; i++) await pass()
    expect(image('deployments', 'peat', 'storage-controller')).toBe('ghcr.io/zabaca/peat/storage:release-b')
    expect(image('deployments', 'peat', 'peat-control')).toBe('ghcr.io/zabaca/peat/control:release-a')
    const guard = JSON.stringify(k.get('admissionregistration.k8s.io/v1', 'validatingadmissionpolicies', null, 'peat-control-statefulsets-keep-to-the-safekeeper'))
    expect(guard).toContain('storage:release-a')
    expect(guard).toContain('storage:release-b')
  })
  // the images the control layer's account may make a compute Deployment of, as the API server has them in the policy
  const computeGuard = () => {
    const policy = k.get('admissionregistration.k8s.io/v1', 'validatingadmissionpolicies', null, 'peat-control-computes-of-the-compute-images')
    const list = /variables\.keepsImages \|\| .*?c\.image in \[([^\]]*)\]/.exec(policy.spec.validations[1].expression)![1]!
    return list.split(',').map((x: string) => x.trim().replace(/^'|'$/g, '')).sort()
  }
  const compute = (...rels: string[]) => rels.flatMap((r) => [`ghcr.io/zabaca/peat/compute-pg18:${r}`, `ghcr.io/zabaca/peat/compute-pg19:${r}`]).sort()
  const upgradeTo = async (release: string) => {
    respec(release)
    for (let i = 0; i < 80 && (i === 0 || statusOf().phase !== 'Ready'); i++) await pass()
    expect(statusOf()).toMatchObject({ phase: 'Ready', release })
  }
  test('the control layer\'s account may make a compute Deployment of the release before, while an upgrade is under way and after it finished: the clean-up of a rollover the upgrade came in the middle of puts that template back', async () => {
    // a platform that has not been upgraded: its own release only
    expect(computeGuard()).toEqual(compute('release-a'))
    respec('release-b')
    // the control layer's own step is last: until it has moved, the control layer that runs is the old one, which names the old images; the policy holds both from the start
    for (let i = 0; i < 6; i++) await pass()
    expect(statusOf().upgrade.complete).toBeFalsy()
    expect(computeGuard()).toEqual(compute('release-a', 'release-b'))
    for (let i = 0; i < 80 && (i === 0 || statusOf().phase !== 'Ready'); i++) await pass()
    expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-b' })
    expect(image('deployments', 'peat', 'peat-control')).toBe('ghcr.io/zabaca/peat/control:release-b')
    // finished, and the control layer on the new release: this is the state the policy refused the clean-up in (it named only the new release's images)
    expect(statusOf().upgrade.complete).toBe(true)
    expect(computeGuard()).toEqual(compute('release-a', 'release-b'))
    // and it stays so, pass after pass
    for (let i = 0; i < 3; i++) await pass()
    expect(computeGuard()).toEqual(compute('release-a', 'release-b'))
  })
  test('only one release back: a second upgrade drops the first release\'s images from the policy', async () => {
    await upgradeTo('release-b')
    await upgradeTo('release-c')
    expect(computeGuard()).toEqual(compute('release-b', 'release-c'))
    expect(computeGuard().join()).not.toContain('release-a')
  })
  test('a change of settings after an upgrade keeps the release before in the policy, through any number of them, and the next upgrade of release drops it: never more than one release back', async () => {
    await upgradeTo('release-b')
    expect(computeGuard()).toEqual(compute('release-a', 'release-b'))
    // a settings change (the control layer's memory) replaces the record with one that has one release at both ends: it carries the release before
    const memory = (limit: string) => ({ control: { memory: { request: '64Mi', limit } } })
    respec('release-b', memory('300Mi'))
    for (let i = 0; i < 80 && (i === 0 || statusOf().phase !== 'Ready' || statusOf().upgrade.complete !== true); i++) { await pass(); expect(computeGuard()).toEqual(compute('release-a', 'release-b')) }
    expect(statusOf().upgrade).toMatchObject({ from: 'release-b', to: 'release-b', complete: true })
    expect(statusOf().upgrade.earlierCompute).toEqual(compute('release-a'))
    expect(computeGuard()).toEqual(compute('release-a', 'release-b'))
    // and a second change of settings carries it again, still the one release back
    respec('release-b', memory('310Mi'))
    for (let i = 0; i < 80 && (i === 0 || statusOf().phase !== 'Ready' || statusOf().upgrade.complete !== true); i++) await pass()
    expect(image('deployments', 'peat', 'peat-control')).toBe('ghcr.io/zabaca/peat/control:release-b')
    expect(computeGuard()).toEqual(compute('release-a', 'release-b'))
    for (let i = 0; i < 3; i++) await pass()
    expect(computeGuard()).toEqual(compute('release-a', 'release-b'))
    // the next upgrade of release starts a record of its own: release-a is two releases back now
    await upgradeTo('release-c')
    expect(statusOf().upgrade.earlierCompute).toBeUndefined()
    expect(computeGuard()).toEqual(compute('release-b', 'release-c'))
    // and a change of settings after it carries release-b, not release-a
    respec('release-c', memory('320Mi'))
    for (let i = 0; i < 80 && (i === 0 || statusOf().phase !== 'Ready' || statusOf().upgrade.complete !== true || statusOf().upgrade.to !== 'release-c' || statusOf().upgrade.from !== 'release-c'); i++) await pass()
    expect(computeGuard()).toEqual(compute('release-b', 'release-c'))
  })
  test('the release before a way back is the one carried by a change of settings after it; none is carried on a platform that was never upgraded', () => {
    const done = (over: Partial<UpgradeState>): UpgradeState => ({ from: 'a', to: 'b', fromImages: img('a'), toImages: img('b'), direction: 'forward', steps, moved: [], startedAt: NOW.toISOString(), complete: true, ...over })
    expect(earlierOf(undefined)).toBeUndefined()
    expect(earlierOf(done({}))).toEqual(['p18:a', 'p19:a'])
    expect(earlierOf(done({ direction: 'back' }))).toEqual(['p18:b', 'p19:b'])
    // a change of settings carries what the one before it carried, and has none to carry when nothing did
    const settings = done({ from: 'b', to: 'b', fromImages: img('b'), toImages: img('b'), earlierCompute: ['p18:a', 'p19:a'] })
    expect(earlierOf(settings)).toEqual(['p18:a', 'p19:a'])
    expect(earlierOf({ ...settings, earlierCompute: undefined })).toBeUndefined()
    const start = (state?: UpgradeState) => decide({ release: 'b', images: img('b'), running: { release: 'b', images: img('b') }, state, steps, changed: ['control'], quietHours: [], now: NOW }) as any
    expect(start(done({})).state).toMatchObject({ from: 'b', to: 'b', earlierCompute: ['p18:a', 'p19:a'] })
    expect(start(settings).state).toMatchObject({ earlierCompute: ['p18:a', 'p19:a'] })
    expect(start(undefined).state.earlierCompute).toBeUndefined()
    // a real upgrade after one never carries it
    const next = decide({ release: 'c', images: img('c'), running: { release: 'b', images: img('b') }, state: settings, steps, quietHours: [], now: NOW }) as any
    expect(next.state.earlierCompute).toBeUndefined()
    expect(computeImagesOf(next.state)).toEqual(['p18:b', 'p19:b', 'p18:c', 'p19:c'])
  })
  test('an upgrade set back half way admits both releases, as one that went forward does', async () => {
    respec('release-b')
    for (let i = 0; i < 12; i++) await pass()
    respec('release-a')
    for (let i = 0; i < 60 && (i === 0 || statusOf().phase !== 'Ready'); i++) await pass()
    expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-a' })
    expect(statusOf().upgrade).toMatchObject({ direction: 'back', complete: true })
    expect(computeGuard()).toEqual(compute('release-a', 'release-b'))
  })
  test('a failed check halts it at that step with why; it stays halted after the check passes again; a retry goes on', async () => {
    respec('release-b')
    await pass()
    unsettled = ['a secondary is not warm']
    for (let i = 0; i < 10; i++) await pass()
    expect(statusOf().phase).toBe('Halted')
    expect(statusOf().upgrade.halted.reason).toContain('a secondary is not warm')
    unsettled = []
    for (let i = 0; i < 3; i++) await pass()
    expect(statusOf().phase).toBe('Halted')
    respec('release-b', { requests: { retry: 'one' } })
    for (let i = 0; i < 80 && (i === 0 || statusOf().phase !== 'Ready'); i++) await pass()
    expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-b' })
  })
  test('the earlier release set back moves back only what had moved, and the platform runs it again', async () => {
    respec('release-b')
    for (let i = 0; i < 12; i++) await pass()
    const u0 = statusOf().upgrade
    const movedBefore = [...u0.moved]
    expect(movedBefore.length).toBeGreaterThan(0)
    // what goes back: every step moved, and the one under way if anything of it was applied, last first
    const expectedBack = [...movedBefore, ...(u0.step && !['precheck', 'draining'].includes(u0.phase) ? [u0.step] : [])].reverse()
    expect(image('deployments', 'peat', 'peat-control')).toBe('ghcr.io/zabaca/peat/control:release-a')
    respec('release-a')
    const backOrder: string[] = []
    for (let i = 0; i < 60 && statusOf().release !== 'release-a' || (i < 60 && statusOf().phase !== 'Ready'); i++) {
      await pass()
      const u = statusOf().upgrade
      if (u?.direction === 'back' && u.step && backOrder.at(-1) !== u.step) backOrder.push(u.step)
    }
    expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-a' })
    expect(backOrder).toEqual(expectedBack)
    expect(image('deployments', 'peat', 'storage-controller')).toBe('ghcr.io/zabaca/peat/storage:release-a')
  })
  test('quiet hours: no step starts inside them; the upgrade waits Paused and goes on after', async () => {
    respec('release-b', { upgrades: { checkTimeout: '1m', quietHours: [{ start: '12:00', end: '12:30' }] } })
    await pass()
    expect(statusOf().phase).toBe('Paused')
    expect(image('deployments', 'peat', 'storage-controller')).toBe('ghcr.io/zabaca/peat/storage:release-a')
    clock = new Date('2026-12-01T12:31:00Z')
    for (let i = 0; i < 80 && (i === 0 || statusOf().phase !== 'Ready'); i++) await pass()
    expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-b' })
  })
})


describe('the review\'s faults, each played', () => {
  test('going back past a pageserver that never becomes ready on the new image: the way back mends it, it does not wait for it', async () => {
    respec('release-b')
    // pageserver-w1 on release-b never becomes ready
    const broken = () => { for (const o of k.all('statefulsets').filter((x) => x.metadata.name === 'pageserver-w1' && x.spec.template.spec.containers[0].image.endsWith(':release-b'))) o.status = { readyReplicas: 0, replicas: 1 }; const pod = k.get('v1', 'pods', 'peat', 'pageserver-w1-0'); if (pod?.spec.containers[0].image.endsWith(':release-b')) pod.status = { conditions: [] } }
    for (let i = 0; i < 30 && statusOf().phase !== 'Halted'; i++) { await pass(); broken() }
    expect(statusOf().phase).toBe('Halted')
    expect(statusOf().upgrade.step).toBe('pageserver-w1')
    respec('release-a')
    for (let i = 0; i < 40 && !(statusOf().phase === 'Ready' && statusOf().release === 'release-a'); i++) { await pass(); broken() }
    expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-a' })
    expect(image('statefulsets', 'peat', 'pageserver-w1')).toBe('ghcr.io/zabaca/peat/storage:release-a')
  })
  test('the drain is asked only once the status says draining; a drain the controller ended is asked again', async () => {
    respec('release-b')
    for (let i = 0; i < 30 && statusOf().upgrade?.step !== 'pageserver-w1'; i++) await pass()
    // the pass whose check passed recorded draining and asked nothing yet
    expect(statusOf().upgrade.phase).toBe('draining')
    expect(calls).toEqual([])
    // the drain asked, then ended by the controller (its own restart): the node reads Active again, and the drain is asked again
    storage.drained = async () => ({ done: false, why: 'shards still attached' })
    await pass()
    expect(calls).toEqual(['drain 1'])
    scheduling.set(1, 'Active')
    await pass()
    expect(calls).toEqual(['drain 1', 'drain 1'])
    storage.drained = async (id) => (scheduling.get(id) === 'PauseForRestart' ? { done: true, why: '' } : { done: false, why: 'draining' })
  })
  test('a drain that ended with a shard still attached (its secondary lagged) is asked again, and the upgrade goes on once the shard has moved', async () => {
    respec('release-b')
    for (let i = 0; i < 30 && statusOf().upgrade?.phase !== 'draining'; i++) await pass()
    const drained = storage.drained
    try {
      let left = 1
      storage.drained = async (id) => (left > 0 ? { done: false, why: `${left} shards are still attached to node ${id}` } : drained(id))
      await pass()
      expect(scheduling.get(1)).toBe('PauseForRestart')
      await pass()
      expect(calls).toEqual(['drain 1', 'drain 1'])
      expect(statusOf().upgrade.phase).toBe('draining')
      left = 0
      await pass()
      expect(calls).toEqual(['drain 1', 'drain 1'])
      expect(statusOf().upgrade).toMatchObject({ step: 'pageserver-w1', phase: 'applying' })
    } finally { storage.drained = drained }
  })
  test('a node left Draining or PauseForRestart by an earlier attempt at the step does not fail its own check', async () => {
    respec('release-b')
    for (let i = 0; i < 30 && !(statusOf().upgrade?.moved ?? []).includes('controller'); i++) await pass()
    expect(statusOf().upgrade.step).toBeUndefined()
    // the next pass begins pageserver-w1 with its check: its own node's scheduling is no problem there, another node's is
    unsettled = ['node 1 scheduling is "PauseForRestart"']
    await pass()
    expect(statusOf().upgrade).toMatchObject({ step: 'pageserver-w1', phase: 'draining' })
    unsettled = ['node 2 scheduling is "Draining"']
    respec('release-b')
    const u = statusOf().upgrade
    k.get('peat.zabaca.com/v1alpha1', 'platforms', null, 'peat').status.upgrade = { ...u, phase: 'precheck' }
    await pass()
    expect(statusOf().upgrade.phase).toBe('precheck')
    expect(statusOf().upgrade.lastCheck.message).toContain('node 2 scheduling')
    unsettled = []
  })
  test('a pod delete the operator is refused ends the pass Failed, naming it, and the upgrade goes on once the right is there', async () => {
    k.forced.set('DELETE /api/v1/namespaces/peat/pods/pageserver-w1-0', { status: 403, json: { message: 'pods is forbidden: User "operator" cannot delete resource "pods"' } })
    respec('release-b')
    for (let i = 0; i < 40 && statusOf().phase !== 'Failed'; i++) await pass()
    expect(statusOf().message).toContain('delete the pod of pageserver-w1: the API server refused the operator')
    expect(statusOf().upgrade).toMatchObject({ step: 'pageserver-w1', phase: 'restarting' })
    k.forced.clear()
    for (let i = 0; i < 80 && statusOf().phase !== 'Ready'; i++) await pass()
    expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-b' })
  })
  test('a safekeeper list the operator is refused starts no upgrade that would leave the safekeepers out', async () => {
    const request = k.request.bind(k)
    // only the first read of the list is refused: the pass must stop on it, whatever a later read of the same list would answer
    let seen = 0
    k.request = async (m: string, path: string, body?: unknown, ct?: string) => (m === 'GET' && path.includes('/statefulsets?labelSelector=peat-sk') && ++seen === 1 ? { status: 403, json: { message: 'cannot list resource "statefulsets"' } } : request(m, path, body, ct))
    respec('release-b')
    await pass()
    expect(statusOf().phase).toBe('Failed')
    expect(statusOf().upgrade).toBeUndefined()
    expect(image('deployments', 'peat', 'storage-controller')).toBe('ghcr.io/zabaca/peat/storage:release-a')
  })
  test('a pod is deleted for a restart only once its template carries the new image', async () => {
    respec('release-b')
    for (let i = 0; i < 30 && !(statusOf().upgrade?.step === 'pageserver-w1' && statusOf().upgrade?.phase === 'restarting'); i++) await pass()
    // the template held back (as a pending change would hold it)
    const sts = k.get('apps/v1', 'statefulsets', 'peat', 'pageserver-w1')
    sts.spec.template.spec.containers[0].image = 'ghcr.io/zabaca/peat/storage:release-a'
    const pod = k.get('v1', 'pods', 'peat', 'pageserver-w1-0')
    const r = await reconcile(k, { storage: () => storage, now: () => clock })
    expect(k.calls.filter((c) => c === 'DELETE /api/v1/namespaces/peat/pods/pageserver-w1-0')).toEqual([])
    expect(k.get('v1', 'pods', 'peat', 'pageserver-w1-0').metadata.uid).toBe(pod.metadata.uid)
    expect(r.phase).toBe('Upgrading')
  })
  test('with safekeepers outside, the keeper-prep Job is made again on the new image (a Job\'s template cannot change)', async () => {
    // the keeper machine carries the keeper's label, as a keeper machine does: a safekeeper's step does not restart its member onto one its machine lacks
    k.get('v1', 'nodes', null, 'machine-3').metadata.labels = { ...LABEL, 'peat.zabaca.com/keeper': 'true' }
    respec('release-a', { safekeepers: { outside: { machines: ['machine-3'] } } })
    await pass()
    const before = k.get('batch/v1', 'jobs', 'peat', 'keeper-prep')
    expect(before).toBeDefined()
    respec('release-b', { safekeepers: { outside: { machines: ['machine-3'] } } })
    for (let i = 0; i < 80 && (i === 0 || statusOf().phase !== 'Ready'); i++) await pass()
    expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-b' })
    const after = k.get('batch/v1', 'jobs', 'peat', 'keeper-prep')
    expect(after.metadata.uid).not.toBe(before.metadata.uid)
    expect(after.spec.template.spec.containers[0].image).toBe('ghcr.io/zabaca/peat/storage:release-b')
  })
  test('the comparison reads the annotations the operator sets and a Secret\'s values', () => {
    expect(differences({ metadata: { annotations: { 'lb.example/ip': '192.0.2.6', 'peat.zabaca.com/release': 'b' } } }, { metadata: { annotations: { 'lb.example/ip': '192.0.2.5', 'peat.zabaca.com/release': 'a', 'other.example/x': '1' } } }))
      .toEqual(['.metadata.annotations.lb.example/ip: "192.0.2.5" would be "192.0.2.6"'])
    expect(differences({ stringData: { 'auth_public_key.pem': 'mine' } }, { data: { 'auth_public_key.pem': Buffer.from('theirs').toString('base64') } })).toEqual(['.data.auth_public_key.pem: its value would change'])
    expect(differences({ stringData: { k: 'same' } }, { data: { k: Buffer.from('same').toString('base64') } })).toEqual([])
  })
})

describe('the review\'s smaller points', () => {
  test('a keeper waits while a keeper replacement is open, and carries the release it now runs', async () => {
    respec('release-b')
    for (let i = 0; i < 40 && !(statusOf().upgrade?.moved ?? []).includes('pageserver-w2'); i++) await pass()
    k.put({ apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: 'sk-replacement-2', namespace: 'peat', labels: { 'peat-sk-open': 'true' } }, data: {} })
    for (let i = 0; i < 3; i++) await pass()
    expect(statusOf().upgrade).toMatchObject({ step: 'safekeeper-w1', phase: 'precheck' })
    expect(statusOf().upgrade.lastCheck.message).toContain('a keeper replacement is open: sk-replacement-2')
    k.objects.delete([...k.objects.keys()].find((x) => x.endsWith('|configmaps|sk-replacement-2'))!)
    for (let i = 0; i < 80 && statusOf().phase !== 'Ready'; i++) await pass()
    expect(k.get('apps/v1', 'statefulsets', 'peat', 'safekeeper-w1').metadata.annotations['peat.zabaca.com/release']).toBe('release-b')
  })
  test('the same release name with other images starts an upgrade too', async () => {
    respec('release-a', { images: { storage: 'registry.example.com/storage:pinned' } })
    await pass()
    expect(statusOf().phase).toBe('Upgrading')
  })
  test('a third release halts with how to go on: set it again and retry', async () => {
    respec('release-b')
    await pass()
    respec('release-c')
    await pass()
    const halted = statusOf().upgrade.halted
    expect(halted.reason).toContain('set release-b again and run peat retry to go on, or set release-a to go back')
    await pass()
    expect(statusOf().upgrade.halted.at).toBe(halted.at)
  })
})

describe('the second review\'s faults, with their siblings', () => {
  // a piece broken on release-b: its workload never ready there, and the storage readings a broken piece of that kind gives
  const breakOn = (piece: string) => {
    const isB = (o: any) => String(o?.spec?.template?.spec?.containers?.[0]?.image ?? '').endsWith(':release-b')
    const broken = () => {
      for (const o of [...k.all('deployments'), ...k.all('statefulsets')]) if (o.metadata.name === piece && isB(o)) o.status = { readyReplicas: 0, replicas: 1, observedGeneration: o.metadata.generation ?? 1 }
      const pod = k.get('v1', 'pods', 'peat', `${piece}-0`)
      if (pod?.spec.containers[0].image.endsWith(':release-b')) pod.status = { conditions: [] }
    }
    const brokenNow = () => [...k.all('deployments'), ...k.all('statefulsets')].some((o) => o.metadata.name === piece && isB(o))
    storage.problems = async () => {
      if (piece === 'storage-controller' && brokenNow()) throw new Error('fetch failed')
      const m = /^safekeeper-w(\d)$/.exec(piece)
      if (m && brokenNow()) return [`safekeeper ${m[1]} does not answer`]
      return [...unsettled]
    }
    return broken
  }
  afterEach(() => { storage.problems = async () => [...unsettled] })
  for (const piece of ['storage-controller', 'storage-broker', 'pageserver-w1', 'pageserver-w2', 'safekeeper-w1', 'safekeeper-w2', 'safekeeper-w3', 'peat-gateway', 'peat-control']) {
    test(`going back past a broken ${piece}: the way back mends it, it does not wait for it`, async () => {
      const broken = breakOn(piece)
      respec('release-b')
      for (let i = 0; i < 80 && statusOf().phase !== 'Halted'; i++) { await pass(); broken() }
      expect(statusOf().phase).toBe('Halted')
      respec('release-a')
      for (let i = 0; i < 80 && !(statusOf().phase === 'Ready' && statusOf().release === 'release-a'); i++) { await pass(); broken() }
      expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-a' })
    })
  }
  test('while one keeper is mended on the way back the others must still answer', async () => {
    const broken = breakOn('safekeeper-w1')
    respec('release-b')
    for (let i = 0; i < 80 && statusOf().phase !== 'Halted'; i++) { await pass(); broken() }
    const own = storage.problems
    storage.problems = async (x) => [...(await own(x)), 'safekeeper 2 does not answer']
    respec('release-a')
    for (let i = 0; i < 5; i++) { await pass(); broken() }
    expect(statusOf().upgrade.lastCheck.message).toContain('safekeeper 2 does not answer')
    expect(statusOf().upgrade.lastCheck.message).not.toContain('safekeeper 1 does not answer')
  })
})


describe('the keeper-prep Job, steady', () => {
  test('with safekeepers outside and no tolerations, keeper-prep is made once and left alone pass after pass', async () => {
    respec('release-a', { safekeepers: { outside: { machines: ['machine-3'] } } })
    await pass()
    const uid = k.get('batch/v1', 'jobs', 'peat', 'keeper-prep').metadata.uid
    k.calls.length = 0
    for (let i = 0; i < 5; i++) await pass()
    expect(k.get('batch/v1', 'jobs', 'peat', 'keeper-prep').metadata.uid).toBe(uid)
    expect(k.calls.filter((c) => c.startsWith('DELETE /apis/batch/v1/namespaces/peat/jobs/keeper-prep'))).toEqual([])
  })
})

describe('a drain the controller refuses', () => {
  test('is a wait bounded by checkTimeout: the upgrade halts there, every pass completes', async () => {
    const drain = storage.drain, node = storage.node
    storage.drain = async () => { throw new Error('drain of pageserver 1: 412 no other node to drain to') }
    respec('release-b')
    for (let i = 0; i < 40 && statusOf().phase !== 'Halted'; i++) await pass()
    expect(statusOf().phase).toBe('Halted')
    expect(statusOf().upgrade.halted.reason).toContain('412 no other node to drain to')
    storage.node = async () => { throw new Error('the storage controller: fetch failed') }
    const r = await reconcile(k, { storage: () => storage, now: () => clock })
    expect(r.phase).toBe('Halted')
    storage.drain = drain; storage.node = node
  })
})

describe('the third review\'s faults', () => {
  const pinned = (storage: string, control: string) => ({ images: { storage, control, compute: { '18': 'ghcr.io/zabaca/peat/compute-pg18:release-a', '19': 'ghcr.io/zabaca/peat/compute-pg19:release-a' } } })
  const strip = () => {
    // as a platform installed another way: no release stamp on any piece, images pinned by digest, no release recorded
    for (const o of [...k.all('deployments'), ...k.all('statefulsets')]) {
      if (o.metadata.annotations) delete o.metadata.annotations['peat.zabaca.com/release']
      for (const c of [...(o.spec.template.spec.containers ?? []), ...(o.spec.template.spec.initContainers ?? [])]) c.image = c.image.replace(/storage:release-a$/, 'storage@sha256:aaa').replace(/control:release-a$/, 'control@sha256:bbb')
    }
    const p = k.get('peat.zabaca.com/v1alpha1', 'platforms', null, 'peat')
    delete p.status.release; delete p.status.images; delete p.status.upgrade
  }
  test('a platform whose images no release records: nothing starts, nothing moves; pinning spec.images to what runs records the release under the spec\'s name', async () => {
    strip()
    respec('release-b')
    for (let i = 0; i < 3; i++) await pass()
    expect(statusOf().phase).toBe('Installing')
    expect(statusOf().message).toContain('the pieces run images no release records (storage ghcr.io/zabaca/peat/storage@sha256:aaa')
    expect(statusOf().upgrade).toBeUndefined()
    expect(statusOf().release).toBeUndefined()
    expect(image('deployments', 'peat', 'storage-controller')).toBe('ghcr.io/zabaca/peat/storage@sha256:aaa')
    expect(image('deployments', 'peat', 'peat-control')).toBe('ghcr.io/zabaca/peat/control@sha256:bbb')
    respec('release-b', pinned('ghcr.io/zabaca/peat/storage@sha256:aaa', 'ghcr.io/zabaca/peat/control@sha256:bbb'))
    // the control layer is told the release's name: a change of its settings, which goes through its own step
    for (let i = 0; i < 20 && (i < 3 || statusOf().phase !== 'Ready'); i++) await pass()
    expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-b' })
    // and from there an ordinary upgrade
    respec('release-c')
    for (let i = 0; i < 80 && (i === 0 || statusOf().phase !== 'Ready'); i++) await pass()
    expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-c' })
    expect(image('statefulsets', 'peat', 'pageserver-w2')).toBe('ghcr.io/zabaca/peat/storage:release-c')
  })
  test('a halted upgrade\'s images replaced by a new spec: what moved goes back, then the upgrade runs to the new images', async () => {
    respec('release-b')
    const isBad = (o: any) => String(o?.spec?.template?.spec?.containers?.[0]?.image ?? '').endsWith(':release-b')
    const broken = () => { for (const o of k.all('statefulsets').filter((x) => x.metadata.name === 'pageserver-w1' && isBad(x))) o.status = { readyReplicas: 0, replicas: 1 }; const pod = k.get('v1', 'pods', 'peat', 'pageserver-w1-0'); if (pod && isBad(pod)) pod.status = { conditions: [] } }
    for (let i = 0; i < 40 && statusOf().phase !== 'Halted'; i++) { await pass(); broken() }
    expect(statusOf().phase).toBe('Halted')
    respec('release-b', pinned('ghcr.io/zabaca/peat/storage:release-b-fixed', 'ghcr.io/zabaca/peat/control:release-b'))
    for (let i = 0; i < 160 && !(statusOf().phase === 'Ready' && statusOf().release === 'release-b'); i++) { await pass(); broken() }
    expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-b' })
    for (const n of ['storage-controller']) expect(image('deployments', 'peat', n)).toBe('ghcr.io/zabaca/peat/storage:release-b-fixed')
    expect(image('statefulsets', 'peat', 'pageserver-w1')).toBe('ghcr.io/zabaca/peat/storage:release-b-fixed')
  })
  test('the way back finishes at the images it started from, and renders them', async () => {
    respec('release-b')
    for (let i = 0; i < 6; i++) await pass()
    respec('release-a')
    for (let i = 0; i < 60 && !(statusOf().phase === 'Ready' && statusOf().release === 'release-a'); i++) await pass()
    expect(statusOf().images.storage).toBe('ghcr.io/zabaca/peat/storage:release-a')
    expect(image('deployments', 'peat', 'storage-controller')).toBe('ghcr.io/zabaca/peat/storage:release-a')
  })
  test('on the way back the controller\'s step skips every storage reading: a controller that answers wrongly is mended too', async () => {
    const isB = () => image('deployments', 'peat', 'storage-controller').endsWith(':release-b')
    storage.problems = async () => (isB() ? ['node 1 availability is "Offline"', 'node 2 availability is "Offline"'] : [...unsettled])
    respec('release-b')
    for (let i = 0; i < 40 && statusOf().phase !== 'Halted'; i++) await pass()
    expect(statusOf().phase).toBe('Halted')
    respec('release-a')
    for (let i = 0; i < 40 && !(statusOf().phase === 'Ready' && statusOf().release === 'release-a'); i++) await pass()
    expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-a' })
    storage.problems = async () => [...unsettled]
  })
  test('a way back set while a pageserver drains forward fills its node again before anything else', async () => {
    const drained = storage.drained
    storage.drained = async () => ({ done: false, why: 'shards still attached' })
    respec('release-b')
    for (let i = 0; i < 40 && !(statusOf().upgrade?.step === 'pageserver-w1' && statusOf().upgrade?.phase === 'draining' && calls.includes('drain 1')); i++) await pass()
    expect(scheduling.get(1)).toBe('PauseForRestart')
    respec('release-a')
    for (let i = 0; i < 40 && !(statusOf().phase === 'Ready' && statusOf().release === 'release-a'); i++) await pass()
    expect(calls).toContain('fill 1')
    expect(scheduling.get(1)).toBe('Active')
    expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-a' })
    storage.drained = drained
  })
  test('a reading that fails while filling is a wait, never an aborted pass', async () => {
    const filled = storage.filled
    storage.filled = async () => { throw new Error('the storage controller: fetch failed') }
    respec('release-b')
    for (let i = 0; i < 60 && statusOf().phase !== 'Halted'; i++) await pass()
    expect(statusOf().phase).toBe('Halted')
    expect(statusOf().upgrade.halted.reason).toContain('filling: Error: the storage controller: fetch failed')
    storage.filled = filled
  })
})

describe('the comparison a Job\'s remake reads', () => {
  test('an empty wanted object is not a subset of a live one: a selector of every namespace is a difference', () => {
    expect(differences({ ingress: [{ from: [{ namespaceSelector: {} }] }] }, { ingress: [{ from: [{ podSelector: { matchLabels: { a: 'b' } } }] }] })).toEqual(['.ingress[0].from[0].namespaceSelector: none would be set'])
    expect(differences({ namespaceSelector: {} }, { namespaceSelector: { matchLabels: { a: 'b' } } })).toEqual(['.namespaceSelector: {"matchLabels":{"a":"b"}} would be {}'])
    expect(differences({ tolerations: [] }, {})).toEqual([])
  })
})

describe('the fourth review\'s upgrade points, adoption cut', () => {
  test('adopt and requests.applyPending are refused, never ignored', async () => {
    respec('release-a', { adopt: [{ kind: 'Deployment', namespace: 'peat', name: 'storage-broker' }] })
    const r = await reconcile(k, { storage: () => storage, now: () => clock })
    expect(r.phase).toBe('Failed')
    expect(r.message).toContain('adopt: not in this release')
    respec('release-a', { requests: { applyPending: 'now' } })
    expect((await reconcile(k, { storage: () => storage, now: () => clock })).message).toContain('requests.applyPending: not in this release')
  })
  test('a way back mid-drain refills its node, and the next upgrade carries no stale refill', async () => {
    const drained = storage.drained
    storage.drained = async () => ({ done: false, why: 'shards still attached' })
    respec('release-b')
    for (let i = 0; i < 40 && !(statusOf().upgrade?.step === 'pageserver-w1' && statusOf().upgrade?.phase === 'draining' && calls.includes('drain 1')); i++) await pass()
    storage.drained = drained
    respec('release-a')
    for (let i = 0; i < 60 && !(statusOf().phase === 'Ready' && statusOf().release === 'release-a'); i++) await pass()
    expect(statusOf().upgrade.refill).toBeUndefined()
    // the next upgrade: node 1 paused again by a person; the upgrade must see it, not filter it out as a refill
    respec('release-b')
    await pass()
    expect(statusOf().upgrade.refill).toBeUndefined()
    expect(statusOf().upgrade.reason).toBeUndefined()
    unsettled = ['node 1 scheduling is "Pause"']
    for (let i = 0; i < 3; i++) await pass()
    expect(statusOf().upgrade.lastCheck.message).toContain('node 1 scheduling is "Pause"')
    unsettled = []
  })
  test('a way back mid-drain past a broken controller: its check does not fill through it; the node is filled once it is restored', async () => {
    const drained = storage.drained, node = storage.node, fill = storage.fill
    storage.drained = async () => ({ done: false, why: 'shards still attached' })
    respec('release-b')
    for (let i = 0; i < 40 && !(statusOf().upgrade?.step === 'pageserver-w1' && statusOf().upgrade?.phase === 'draining' && calls.includes('drain 1')); i++) await pass()
    storage.drained = drained
    // the new controller broken: every call through it fails until the way back restores it
    const brokenNow = () => image('deployments', 'peat', 'storage-controller').endsWith(':release-b')
    storage.node = async (id) => { if (brokenNow()) throw new Error('the storage controller: fetch failed'); return node(id) }
    storage.fill = async (id) => { if (brokenNow()) throw new Error('the storage controller: fetch failed'); return fill(id) }
    respec('release-a')
    for (let i = 0; i < 60 && !(statusOf().phase === 'Ready' && statusOf().release === 'release-a'); i++) await pass()
    expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-a' })
    expect(calls).toContain('fill 1')
    expect(scheduling.get(1)).toBe('Active')
    storage.node = node; storage.fill = fill
  })
  test('a refill is waited for at every check, and a fill that fails is a wait', async () => {
    const fill = storage.fill
    storage.fill = async () => { throw new Error('fill of pageserver 1: 503') }
    respec('release-b')
    await pass()
    const p = k.get('peat.zabaca.com/v1alpha1', 'platforms', null, 'peat')
    p.status.upgrade = { ...p.status.upgrade, refill: 1, phase: 'postcheck' }
    scheduling.set(1, 'PauseForRestart')
    const r = await reconcile(k, { storage: () => storage, now: () => clock })
    expect(r.message).toContain('filling pageserver 1 again: Error: fill of pageserver 1: 503')
    storage.fill = fill
    await pass(); await pass()
    expect(scheduling.get(1)).toBe('Active')
    expect(statusOf().upgrade.refill).toBeUndefined()
  })
  test('a start held inside quiet hours: the pass completes and says why', async () => {
    const p = k.get('peat.zabaca.com/v1alpha1', 'platforms', null, 'peat')
    delete p.status.release; delete p.status.images; delete p.status.upgrade
    for (const o of k.all('deployments').filter((x) => x.metadata.name === 'storage-broker')) o.spec.template.spec.containers[0].image = 'ghcr.io/zabaca/peat/storage:by-hand'
    respec('release-b', { upgrades: { checkTimeout: '1m', quietHours: [{ start: '12:00', end: '12:30' }] } })
    const r = await reconcile(k, { storage: () => storage, now: () => clock })
    expect(r.phase).toBe('Installing')
    expect(r.message).toContain('the pieces do not all run the same images (storage-broker runs ghcr.io/zabaca/peat/storage:by-hand')
  })
})

describe('a change of settings, the release kept', () => {
  const limit = (kind: string, ns: string, name: string) => k.get('apps/v1', kind, ns, name).spec.template.spec.containers[0].resources.limits.memory as string
  const more = { pageservers: { memory: { request: '768Mi', limit: '2Gi' } }, control: { memory: { request: '64Mi', limit: '300Mi' } } }
  const untilReady = async (each: () => void = () => undefined) => { for (let i = 0; i < 80 && (i === 0 || statusOf().phase !== 'Ready'); i++) { await pass(); each() } }

  test('only the pieces it changes move, one at a time in the upgrade\'s order, each checked, a pageserver drained and its pod made again', async () => {
    const pods = ['pageserver-w1-0', 'pageserver-w2-0'].map((n) => k.get('v1', 'pods', 'peat', n).metadata.uid)
    const controller = JSON.stringify(k.get('apps/v1', 'deployments', 'peat', 'storage-controller').spec.template)
    const gateway = JSON.stringify(k.get('apps/v1', 'deployments', 'peat-gateway', 'peat-gateway').spec.template)
    respec('release-a', more)
    const order: string[] = []
    const seen: string[] = []
    await untilReady(() => {
      const u = statusOf().upgrade
      if (u?.step && order.at(-1) !== u.step) order.push(u.step)
      // while the first pageserver is in its step, the second and the control layer run their old settings
      if (u?.step === 'pageserver-w1') seen.push(`${limit('statefulsets', 'peat', 'pageserver-w2')} ${limit('deployments', 'peat', 'peat-control')}`)
    })
    expect(order).toEqual(['pageserver-w1', 'pageserver-w2', 'control'])
    expect(new Set(seen)).toEqual(new Set(['1536Mi 256Mi']))
    expect(calls).toEqual(['drain 1', 'fill 1', 'drain 2', 'fill 2'])
    expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-a' })
    expect(statusOf().message).toContain('the change of settings on release-a is done')
    expect(limit('statefulsets', 'peat', 'pageserver-w1')).toBe('2Gi')
    expect(limit('statefulsets', 'peat', 'pageserver-w2')).toBe('2Gi')
    expect(limit('deployments', 'peat', 'peat-control')).toBe('300Mi')
    // each pageserver's pod was made again from its new template; the pieces whose settings did not change were not touched
    expect(['pageserver-w1-0', 'pageserver-w2-0'].map((n) => k.get('v1', 'pods', 'peat', n).metadata.uid)).not.toEqual(pods)
    expect(k.get('v1', 'pods', 'peat', 'pageserver-w1-0').metadata.labels['controller-revision-hash']).toBe(k.get('apps/v1', 'statefulsets', 'peat', 'pageserver-w1').status.updateRevision)
    expect(JSON.stringify(k.get('apps/v1', 'deployments', 'peat', 'storage-controller').spec.template)).toBe(controller)
    expect(JSON.stringify(k.get('apps/v1', 'deployments', 'peat-gateway', 'peat-gateway').spec.template)).toBe(gateway)
    // and nothing more to do: the next passes change nothing
    const calls0 = calls.length
    await pass()
    expect(statusOf().phase).toBe('Ready')
    expect(calls.length).toBe(calls0)
  })
  test('quiet hours hold it: no piece changes inside them, and it goes on after', async () => {
    respec('release-a', { ...more, upgrades: { checkTimeout: '1m', quietHours: [{ start: '12:00', end: '12:30' }] } })
    await pass()
    await pass()
    expect(statusOf().phase).toBe('Paused')
    expect(statusOf().message).toContain('the change of settings on release-a waits for the quiet hours')
    expect(limit('statefulsets', 'peat', 'pageserver-w1')).toBe('1536Mi')
    expect(limit('deployments', 'peat', 'peat-control')).toBe('256Mi')
    clock = new Date('2026-12-01T12:31:00Z')
    await untilReady()
    expect(limit('statefulsets', 'peat', 'pageserver-w2')).toBe('2Gi')
    expect(limit('deployments', 'peat', 'peat-control')).toBe('300Mi')
  })
  test('a failed check halts it there, the pieces after it unchanged; a retry goes on', async () => {
    respec('release-a', more)
    for (let i = 0; i < 40 && statusOf().upgrade?.step !== 'pageserver-w2'; i++) await pass()
    unsettled = ['a shard is not settled']
    // its check before had passed: the pageserver takes its change, and the check after it fails
    for (let i = 0; i < 20; i++) await pass()
    expect(statusOf().phase).toBe('Halted')
    expect(statusOf().message).toContain('the change of settings on release-a halted at pageserver-w2')
    expect(limit('statefulsets', 'peat', 'pageserver-w2')).toBe('2Gi')
    expect(limit('deployments', 'peat', 'peat-control')).toBe('256Mi')
    unsettled = []
    respec('release-a', { ...more, requests: { retry: 'again-1' } })
    await untilReady()
    expect(limit('statefulsets', 'peat', 'pageserver-w2')).toBe('2Gi')
    expect(limit('deployments', 'peat', 'peat-control')).toBe('300Mi')
  })
  test('the settings set back between steps end it: the pieces not reached never change, the one changed goes back in a step of its own', async () => {
    respec('release-a', more)
    for (let i = 0; i < 40 && statusOf().upgrade?.step !== 'pageserver-w2'; i++) await pass()
    expect(limit('statefulsets', 'peat', 'pageserver-w1')).toBe('2Gi')
    respec('release-a')
    const order: string[] = []
    await untilReady(() => { const u = statusOf().upgrade; if (u?.step && order.at(-1) !== u.step) order.push(u.step) })
    expect(limit('statefulsets', 'peat', 'pageserver-w1')).toBe('1536Mi')
    expect(limit('statefulsets', 'peat', 'pageserver-w2')).toBe('1536Mi')
    expect(limit('deployments', 'peat', 'peat-control')).toBe('256Mi')
    expect(order).not.toContain('control')
  })
  test('an upgrade carries a change of settings: each piece takes both in its own step, none before', async () => {
    respec('release-b', more)
    const seen: string[] = []
    await untilReady(() => {
      const u = statusOf().upgrade
      if (u?.step === 'controller' || u?.step === 'pageserver-w1') seen.push(`${limit('statefulsets', 'peat', 'pageserver-w2')} ${image('statefulsets', 'peat', 'pageserver-w2')} ${limit('deployments', 'peat', 'peat-control')}`)
    })
    expect(new Set(seen)).toEqual(new Set(['1536Mi ghcr.io/zabaca/peat/storage:release-a 256Mi']))
    expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-b' })
    expect(limit('statefulsets', 'peat', 'pageserver-w2')).toBe('2Gi')
    expect(limit('deployments', 'peat', 'peat-control')).toBe('300Mi')
    expect(calls).toEqual(['drain 1', 'fill 1', 'drain 2', 'fill 2'])
  })
  test('a release set while settings change: the step under way finishes, then the upgrade runs and carries what is left', async () => {
    respec('release-a', more)
    for (let i = 0; i < 40 && statusOf().upgrade?.step !== 'pageserver-w1'; i++) await pass()
    respec('release-b', more)
    await untilReady()
    expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-b' })
    expect(image('statefulsets', 'peat', 'pageserver-w1')).toBe('ghcr.io/zabaca/peat/storage:release-b')
    expect(limit('statefulsets', 'peat', 'pageserver-w2')).toBe('2Gi')
    expect(limit('deployments', 'peat', 'peat-control')).toBe('300Mi')
  })
  test('a change that mends a broken piece is applied: the piece it changes is left out of the check before its own step', async () => {
    // the first pageserver keeps dying for want of memory, until its limit is raised
    down = (o) => o.metadata.name === 'pageserver-w1' && o.spec.template.spec.containers[0].resources.limits.memory === '1536Mi'
    await pass()
    await pass()
    expect(statusOf().phase).toBe('Installing')
    respec('release-a', { pageservers: { memory: { request: '768Mi', limit: '2Gi' } } })
    await untilReady()
    expect(statusOf().phase).toBe('Ready')
    expect(limit('statefulsets', 'peat', 'pageserver-w1')).toBe('2Gi')
    expect(limit('statefulsets', 'peat', 'pageserver-w2')).toBe('2Gi')
  })
  test('settings set back while a step is halted after its restart: a retry restarts the pod on the template set back', async () => {
    respec('release-a', more)
    for (let i = 0; i < 40 && statusOf().upgrade?.step !== 'pageserver-w2'; i++) await pass()
    unsettled = ['a shard is not settled']
    for (let i = 0; i < 20; i++) await pass()
    expect(statusOf().phase).toBe('Halted')
    unsettled = []
    calls.length = 0
    respec('release-a', { requests: { retry: 'again-2' } })
    await untilReady()
    // each pageserver that had changed goes back in a step of its own, drained before its pod is deleted
    expect(calls).toEqual(['drain 1', 'fill 1', 'drain 2', 'fill 2'])
    expect(limit('statefulsets', 'peat', 'pageserver-w2')).toBe('1536Mi')
    expect(limit('statefulsets', 'peat', 'pageserver-w1')).toBe('1536Mi')
    for (const n of ['pageserver-w1', 'pageserver-w2']) expect(k.get('v1', 'pods', 'peat', `${n}-0`).metadata.labels['controller-revision-hash']).toBe(k.get('apps/v1', 'statefulsets', 'peat', n).status.updateRevision)
  })
  test('a pageserver\'s settings changed again while its step waits after its restart: it is drained again before its pod is deleted', async () => {
    respec('release-a', more)
    for (let i = 0; i < 40 && !(statusOf().upgrade?.step === 'pageserver-w1' && statusOf().upgrade?.phase === 'postcheck'); i++) await pass()
    expect(calls).toEqual(['drain 1', 'fill 1'])
    respec('release-a', { ...more, pageservers: { memory: { request: '768Mi', limit: '3Gi' } } })
    unsettled = ['a shard is not settled']
    await pass()
    unsettled = []
    const pod = k.get('v1', 'pods', 'peat', 'pageserver-w1-0').metadata.uid
    await pass()
    // back at its drain, its pod still there
    expect(statusOf().upgrade).toMatchObject({ step: 'pageserver-w1', phase: 'draining' })
    expect(k.get('v1', 'pods', 'peat', 'pageserver-w1-0').metadata.uid).toBe(pod)
    await untilReady()
    expect(calls.slice(0, 4)).toEqual(['drain 1', 'fill 1', 'drain 1', 'fill 1'])
    expect(limit('statefulsets', 'peat', 'pageserver-w1')).toBe('3Gi')
    expect(k.get('v1', 'pods', 'peat', 'pageserver-w1-0').metadata.uid).not.toBe(pod)
  })
  test('a first install changes its pieces freely: nothing is held before the platform has been Ready', async () => {
    k = new FakeKube()
    for (const n of ['machine-1', 'machine-2', 'machine-3']) k.put({ apiVersion: 'v1', kind: 'Node', metadata: { name: n, labels: LABEL } })
    k.put(storeSecret('s'))
    k.put(platform('release-a'))
    await reconcile(k, { storage: () => storage, now: () => clock })
    respec('release-a', more)
    await reconcile(k, { storage: () => storage, now: () => clock })
    expect(statusOf().upgrade).toBeUndefined()
    expect(limit('statefulsets', 'peat', 'pageserver-w1')).toBe('2Gi')
    expect(limit('deployments', 'peat', 'peat-control')).toBe('300Mi')
  })
})

describe('a taint given to the machines, the release kept', () => {
  const taint = { key: 'example.com/dedicated', value: 'peat', effect: 'NoSchedule' }
  const tolerated = { key: 'example.com/dedicated', operator: 'Equal', value: 'peat', effect: 'NoSchedule' }
  const keeper = (id: number) => k.get('apps/v1', 'statefulsets', 'peat', `safekeeper-w${id}`).spec.template.spec
  const tolerates = (spec: any) => (spec.tolerations ?? []).some((t: any) => t.key === taint.key)

  test('reaches the safekeepers the control layer made before it, each in its own step, one at a time, and nothing else of them', async () => {
    const before = [1, 2, 3].map((i) => keeper(i))
    respec('release-a', { machines: { taint } })
    const order: string[] = []
    const seen: string[] = []
    for (let i = 0; i < 80 && (i === 0 || statusOf().phase !== 'Ready'); i++) {
      await pass()
      const u = statusOf().upgrade
      if (u?.step && order.at(-1) !== u.step) order.push(u.step)
      // while one safekeeper is in its step, the others keep the template they had: a write still needs two of three
      if (u?.step?.startsWith('safekeeper-w')) seen.push(`${u.step} ${[1, 2, 3].map((i) => tolerates(keeper(i))).join(' ')}`)
    }
    // at every pass of each safekeeper's step, those before it have the new placement, those after it the old one, and it is the only one in between
    for (const n of [1, 2, 3]) {
      const own = seen.filter((x) => x.startsWith(`safekeeper-w${n} `))
      expect(own.length, `safekeeper-w${n} was in its step`).toBeGreaterThan(0)
      for (const x of own) {
        const flags = x.split(' ').slice(1).map((f) => f === 'true')
        expect(flags.slice(0, n - 1).every(Boolean), x).toBe(true)
        expect(flags.slice(n).some(Boolean), x).toBe(false)
      }
      expect(own.some((x) => x.split(' ')[n] === 'true'), `safekeeper-w${n} took it in its step`).toBe(true)
    }
    expect(order).toEqual(['controller', 'pageserver-w1', 'pageserver-w2', 'safekeeper-w1', 'safekeeper-w2', 'safekeeper-w3', 'gateways', 'control'])
    expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-a' })
    for (const [i, m] of ['machine-1', 'machine-2', 'machine-3'].entries()) {
      expect(keeper(i + 1).tolerations).toEqual([tolerated])
      expect(keeper(i + 1).nodeSelector).toEqual({ ...LABEL, 'kubernetes.io/hostname': m })
      expect({ ...keeper(i + 1), tolerations: undefined }).toEqual({ ...before[i], tolerations: undefined })
    }
    // the platform's own pieces took it too, and the next pass has nothing left to change
    expect(k.get('apps/v1', 'deployments', 'peat', 'peat-control').spec.template.spec.tolerations).toContainEqual(tolerated)
    await pass()
    expect(statusOf().phase).toBe('Ready')
    expect(statusOf().upgrade.complete).toBe(true)
  })
  test('a safekeeper read back from the API server (an empty value left out) is not moved again', async () => {
    respec('release-a', { machines: { taint: { key: 'example.com/dedicated', effect: 'NoExecute' } } })
    for (let i = 0; i < 80 && (i === 0 || statusOf().phase !== 'Ready'); i++) {
      await pass()
      // the API server leaves an empty value out of what it gives back (the operator's own pieces are compared through its dry run)
      for (const s of k.all('statefulsets').filter((x) => x.metadata.labels?.['peat-sk'])) for (const t of s.spec.template.spec.tolerations ?? []) if (t.value === '') delete t.value
    }
    expect(keeper(1).tolerations).toEqual([{ key: 'example.com/dedicated', operator: 'Equal', effect: 'NoExecute' }])
    const steps = statusOf().upgrade.steps
    await pass()
    await pass()
    expect(statusOf()).toMatchObject({ phase: 'Ready', upgrade: { steps, complete: true } })
  })
  test('a safekeeper\'s step is not done before its StatefulSet has seen the new template (its status until then is the old one\'s)', async () => {
    respec('release-a', { machines: { taint } })
    for (let i = 0; i < 80 && !(statusOf().upgrade?.step === 'safekeeper-w1' && statusOf().upgrade?.phase === 'waiting'); i++) await pass()
    const s = k.get('apps/v1', 'statefulsets', 'peat', 'safekeeper-w1')
    s.status = { ...s.status, observedGeneration: s.metadata.generation - 1 }
    await reconcile(k, { storage: () => storage, now: () => clock })
    expect(statusOf().upgrade).toMatchObject({ step: 'safekeeper-w1', phase: 'waiting' })
    for (let i = 0; i < 10 && !statusOf().upgrade.moved.includes('safekeeper-w1'); i++) await pass()
    expect(statusOf().upgrade.moved).toContain('safekeeper-w1')
  })
  test('a safekeeper already Pending where it is no longer tolerated is given the placement at once and its pod is deleted on the next pass, once its StatefulSet shows the new revision; the others wait for their steps', async () => {
    // its pod was made again after the machines were tainted, and could not be placed: it is down, and a StatefulSet does not replace it
    down = (o) => o.metadata.name === 'safekeeper-w2' && !tolerates(o.spec.template.spec)
    const pending = k.get('v1', 'pods', 'peat', 'safekeeper-w2-0')
    delete pending.spec.nodeName
    pending.status = { phase: 'Pending', conditions: [{ type: 'PodScheduled', status: 'False', reason: 'Unschedulable' }] }
    ready()
    respec('release-a', { machines: { taint } })
    await reconcile(k, { storage: () => storage, now: () => clock })
    expect([1, 2, 3].map((i) => tolerates(keeper(i)))).toEqual([false, true, false])
    // its StatefulSet does not yet say the pod is of an older template (its controller has not seen the new one): the pod goes on a later pass, not never
    expect(k.get('v1', 'pods', 'peat', 'safekeeper-w2-0')).toBeDefined()
    ready()
    await reconcile(k, { storage: () => storage, now: () => clock })
    expect(k.get('v1', 'pods', 'peat', 'safekeeper-w2-0')).toBeUndefined()
    const order: string[] = []
    for (let i = 0; i < 80 && (i === 0 || statusOf().phase !== 'Ready'); i++) {
      await pass()
      const u = statusOf().upgrade
      if (u?.step && order.at(-1) !== u.step) order.push(u.step)
    }
    expect(order).toEqual(['controller', 'pageserver-w1', 'pageserver-w2', 'safekeeper-w1', 'safekeeper-w3', 'gateways', 'control'])
    expect([1, 2, 3].map((i) => tolerates(keeper(i)))).toEqual([true, true, true])
    expect(statusOf().phase).toBe('Ready')
  })
  test('a safekeeper whose pod is not there at all (the StatefulSet has made none: a 404) is as unplaced as one that is Pending: given the placement at once, and no pod is deleted', async () => {
    down = (o) => o.metadata.name === 'safekeeper-w2' && !tolerates(o.spec.template.spec)
    k.objects.delete([...k.objects.keys()].find((x) => x.endsWith('|pods|safekeeper-w2-0'))!)
    respec('release-a', { machines: { taint } })
    await reconcile(k, { storage: () => storage, now: () => clock })
    expect([1, 2, 3].map((i) => tolerates(keeper(i)))).toEqual([false, true, false])
    expect(k.calls.filter((c) => c.startsWith('DELETE') && c.includes('/pods/safekeeper'))).toEqual([])
    // the others wait for their steps
    const order: string[] = []
    for (let i = 0; i < 80 && (i === 0 || statusOf().phase !== 'Ready'); i++) {
      await pass()
      const u = statusOf().upgrade
      if (u?.step && order.at(-1) !== u.step) order.push(u.step)
    }
    expect(order).toEqual(['controller', 'pageserver-w1', 'pageserver-w2', 'safekeeper-w1', 'safekeeper-w3', 'gateways', 'control'])
    expect([1, 2, 3].map((i) => tolerates(keeper(i)))).toEqual([true, true, true])
  })
  test('a release upgrade\'s safekeeper step carries the new placement with the new image, in the same step, one at a time', async () => {
    respec('release-b', { machines: { taint } })
    const seen: string[] = []
    for (let i = 0; i < 100 && (i === 0 || statusOf().phase !== 'Ready'); i++) {
      await pass()
      const step = statusOf().upgrade?.step
      if (step?.startsWith('safekeeper-w')) seen.push(`${step} ${[1, 2, 3].map((n) => `${tolerates(keeper(n))}/${keeper(n).containers[0].image.endsWith('release-b')}`).join(' ')}`)
    }
    expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-b' })
    for (const [i, m] of ['machine-1', 'machine-2', 'machine-3'].entries()) {
      expect(keeper(i + 1).tolerations).toEqual([tolerated])
      expect(keeper(i + 1).nodeSelector).toEqual({ ...LABEL, 'kubernetes.io/hostname': m })
      expect(keeper(i + 1).containers[0].image).toBe('ghcr.io/zabaca/peat/storage:release-b')
    }
    // a safekeeper takes the image and the placement together (never one without the other), and the ones after it have neither yet
    for (const n of [1, 2, 3]) {
      for (const x of seen.filter((y) => y.startsWith(`safekeeper-w${n} `))) {
        const flags = x.split(' ').slice(1)
        expect(flags[n - 1] === 'true/true' || flags[n - 1] === 'false/false', x).toBe(true)
        for (const after of flags.slice(n)) expect(after, x).toBe('false/false')
      }
    }
    expect(seen.some((x) => x.startsWith('safekeeper-w3 ') && x.split(' ')[3] === 'true/true')).toBe(true)
  })
  // a pod its StatefulSet made and the scheduler could not place; the pod of a StatefulSet that is not ready is not replaced by it
  const pod = (name: string) => k.get('v1', 'pods', 'peat', `${name}-0`)
  const strand = (name: string) => {
    delete pod(name).spec.nodeName
    pod(name).status = { phase: 'Pending', conditions: [{ type: 'PodScheduled', status: 'False', reason: 'Unschedulable' }] }
  }
  /** The state an operator that stopped after its patch and before its delete finds: w2 tolerates the taint, its pod is Pending on the revision before. */
  const patchedNotDeleted = () => {
    down = (o) => o.metadata.name === 'safekeeper-w2' && !pod('safekeeper-w2').spec.nodeName
    const sts = k.get('apps/v1', 'statefulsets', 'peat', 'safekeeper-w2')
    sts.spec.template.spec.tolerations = [tolerated]
    sts.metadata.generation++
    strand('safekeeper-w2')
    ready()
    respec('release-a', { machines: { taint } })
  }
  const again = () => reconcile(k, { storage: () => storage, now: () => clock })
  test('a pod left Pending on an older template by an operator that stopped between its patch and its delete is deleted on the next pass, though the template is already current', async () => {
    patchedNotDeleted()
    expect([1, 2, 3].map((i) => tolerates(keeper(i)))).toEqual([false, true, false])
    await again()
    expect(pod('safekeeper-w2')).toBeUndefined()
  })
  test('the pass says when it deletes a stranded safekeeper pod: which, and why (nothing else of it is otherwise seen in the log)', async () => {
    patchedNotDeleted()
    const lines: string[] = []
    const log = console.log
    console.log = (...a: unknown[]) => { lines.push(a.map(String).join(' ')) }
    try { await again() } finally { console.log = log }
    const said = lines.filter((l) => l.includes('safekeeper-w2'))
    expect(said).toHaveLength(1)
    expect(said[0]).toContain('safekeeper-w2-0')
    expect(said[0]).toContain('no machine')
    expect(said[0]).toContain('older template')
    expect(pod('safekeeper-w2')).toBeUndefined()
    // a pass that deletes nothing says nothing of it
    lines.length = 0
    console.log = (...a: unknown[]) => { lines.push(a.map(String).join(' ')) }
    try { await again() } finally { console.log = log }
    expect(lines.filter((l) => l.includes('safekeeper-w2'))).toEqual([])
  })
  test('a delete that fails is tried again on the next pass, though the patch before it no longer shows', async () => {
    down = (o) => o.metadata.name === 'safekeeper-w2' && !tolerates(o.spec.template.spec)
    strand('safekeeper-w2')
    ready()
    respec('release-a', { machines: { taint } })
    k.forcedOnce.set('DELETE /api/v1/namespaces/peat/pods/safekeeper-w2-0', { status: 500, json: { message: 'the API server is busy' } })
    await again() // its patch lands; its StatefulSet has not yet said the pod is of an older template
    ready()
    await expect(again()).rejects.toThrow('safekeeper-w2')
    expect(pod('safekeeper-w2')).toBeDefined()
    await again()
    expect(pod('safekeeper-w2')).toBeUndefined()
  })
  for (const code of [404, 409]) {
    test(`a delete answered ${code} (the pod is already gone, or already another by its uid) is no error`, async () => {
      patchedNotDeleted()
      k.forcedOnce.set('DELETE /api/v1/namespaces/peat/pods/safekeeper-w2-0', { status: code, json: { message: 'gone or another' } })
      const lines: string[] = []
      const log = console.log
      console.log = (...a: unknown[]) => { lines.push(a.map(String).join(' ')) }
      try { await again() } finally { console.log = log }
      // nothing was deleted by this pass: it does not say it did
      expect(lines.filter((l) => l.includes('safekeeper-w2'))).toEqual([])
      // the delete was sent, and its answer was not an error
      expect(k.calls.filter((c) => c === 'DELETE /api/v1/namespaces/peat/pods/safekeeper-w2-0')).toHaveLength(1)
    })
  }
  test('a pod already terminating is left alone: it is on its way out, and deleting it again changes nothing', async () => {
    patchedNotDeleted()
    pod('safekeeper-w2').metadata.deletionTimestamp = '2027-01-01T00:00:00Z'
    await again()
    expect(pod('safekeeper-w2')).toBeDefined()
    expect(k.calls.filter((c) => c.startsWith('DELETE') && c.includes('/pods/safekeeper'))).toEqual([])
  })
  test('a pod that has a machine is never deleted, whatever its template: it may be serving, or starting', async () => {
    patchedNotDeleted()
    pod('safekeeper-w2').spec.nodeName = 'machine-2'
    pod('safekeeper-w2').status = { phase: 'Running', conditions: [{ type: 'Ready', status: 'False' }] }
    await again()
    await again()
    expect(pod('safekeeper-w2')).toBeDefined()
    expect(k.calls.filter((c) => c.startsWith('DELETE') && c.includes('/pods/safekeeper'))).toEqual([])
  })
  test('a Pending pod of the StatefulSet\'s current template is left alone: deleting it would only make it again, unplaced as before', async () => {
    patchedNotDeleted()
    pod('safekeeper-w2').metadata.labels['controller-revision-hash'] = k.get('apps/v1', 'statefulsets', 'peat', 'safekeeper-w2').status.updateRevision
    await again()
    expect(pod('safekeeper-w2')).toBeDefined()
  })
  const patchedSafekeepers = () => k.calls.filter((c) => c.startsWith('PATCH /apis/apps/v1/namespaces/peat/statefulsets/safekeeper-'))
  const notReadyPods = () => { for (const i of [1, 2, 3]) pod(`safekeeper-w${i}`).status = { phase: 'Running', conditions: [{ type: 'Ready', status: 'False' }] } }
  test('a first install (never Ready, no release recorded, no upgrade) gives it at once to its safekeepers whose pods are not ready yet: nothing serves', async () => {
    const status = k.get('peat.zabaca.com/v1alpha1', 'platforms', null, 'peat').status
    delete status.firstReadyAt
    delete status.release
    delete status.images
    notReadyPods()
    respec('release-a', { machines: { taint } })
    await reconcile(k, { storage: () => storage, now: () => clock })
    expect(statusOf().upgrade).toBeUndefined()
    expect([1, 2, 3].map((i) => keeper(i).tolerations)).toEqual([[tolerated], [tolerated], [tolerated]])
  })
  test('on a first install, a safekeeper whose pod is Ready is left for its step whatever the status says, and those not ready are given it at once', async () => {
    delete k.get('peat.zabaca.com/v1alpha1', 'platforms', null, 'peat').status
    for (const i of [2, 3]) pod(`safekeeper-w${i}`).status = { phase: 'Running', conditions: [{ type: 'Ready', status: 'False' }] }
    respec('release-a', { machines: { taint } })
    await reconcile(k, { storage: () => storage, now: () => clock })
    expect(patchedSafekeepers()).toEqual(['PATCH /apis/apps/v1/namespaces/peat/statefulsets/safekeeper-w2', 'PATCH /apis/apps/v1/namespaces/peat/statefulsets/safekeeper-w3'])
    expect([1, 2, 3].map((i) => tolerates(keeper(i)))).toEqual([false, true, true])
  })
  test('a Platform restored without its status over a running platform (it reads as a first install) does not restart its Ready safekeepers together: each takes it in its own step once the platform reads Ready', async () => {
    delete k.get('peat.zabaca.com/v1alpha1', 'platforms', null, 'peat').status
    respec('release-a', { machines: { taint } })
    await reconcile(k, { storage: () => storage, now: () => clock })
    expect(patchedSafekeepers()).toEqual([])
    expect([1, 2, 3].map((i) => tolerates(keeper(i)))).toEqual([false, false, false])
    const order: string[] = []
    for (let i = 0; i < 100 && (i === 0 || statusOf().phase !== 'Ready' || !statusOf().upgrade?.complete); i++) {
      await pass()
      const u = statusOf().upgrade
      if (u?.step && order.at(-1) !== u.step) order.push(u.step)
      // never two safekeepers differ from the first at once: the one in its step is the only one that has changed
      if (u?.step?.startsWith('safekeeper-w')) expect([1, 2, 3].filter((n) => tolerates(keeper(n))).length).toBeLessThanOrEqual(Number(u.step.slice(-1)))
    }
    expect(order.filter((x) => x.startsWith('safekeeper-w'))).toEqual(['safekeeper-w1', 'safekeeper-w2', 'safekeeper-w3'])
    expect([1, 2, 3].map((i) => tolerates(keeper(i)))).toEqual([true, true, true])
    expect(statusOf().firstReadyAt).toBeDefined()
  })
  const busyOnce = (name: string) => k.forcedOnce.set(`GET /api/v1/namespaces/peat/pods/${name}-0`, { status: 503, json: { message: 'the API server is busy' } })
  test('a pod that could not be read decides nothing: on a restored Platform a 503 on one Ready safekeeper\'s pod leaves it unpatched, the next pass reads it Ready and leaves it too, and each takes its own step once the platform reads Ready', async () => {
    delete k.get('peat.zabaca.com/v1alpha1', 'platforms', null, 'peat').status
    respec('release-a', { machines: { taint } })
    busyOnce('safekeeper-w2')
    await reconcile(k, { storage: () => storage, now: () => clock })
    expect(patchedSafekeepers()).toEqual([])
    await reconcile(k, { storage: () => storage, now: () => clock })
    expect(patchedSafekeepers()).toEqual([])
    const order: string[] = []
    for (let i = 0; i < 100 && (i === 0 || statusOf().phase !== 'Ready' || !statusOf().upgrade?.complete); i++) {
      await pass()
      const u = statusOf().upgrade
      if (u?.step && order.at(-1) !== u.step) order.push(u.step)
    }
    expect(order.filter((x) => x.startsWith('safekeeper-w'))).toEqual(['safekeeper-w1', 'safekeeper-w2', 'safekeeper-w3'])
    expect([1, 2, 3].map((i) => tolerates(keeper(i)))).toEqual([true, true, true])
  })
  test('on a first install a pod that could not be read is not patched in that pass (it may be Ready), and is patched on the next, as the others are', async () => {
    const status = k.get('peat.zabaca.com/v1alpha1', 'platforms', null, 'peat').status
    delete status.firstReadyAt
    delete status.release
    delete status.images
    notReadyPods()
    // a piece not ready keeps the platform from reading Ready and from recording its release: it is still a first install on the next pass
    down = (o) => o.metadata.name === 'peat-gateway'
    ready()
    respec('release-a', { machines: { taint } })
    busyOnce('safekeeper-w2')
    await reconcile(k, { storage: () => storage, now: () => clock })
    expect(patchedSafekeepers()).toEqual(['PATCH /apis/apps/v1/namespaces/peat/statefulsets/safekeeper-w1', 'PATCH /apis/apps/v1/namespaces/peat/statefulsets/safekeeper-w3'])
    expect([1, 2, 3].map((i) => tolerates(keeper(i)))).toEqual([true, false, true])
    await reconcile(k, { storage: () => storage, now: () => clock })
    expect([1, 2, 3].map((i) => tolerates(keeper(i)))).toEqual([true, true, true])
  })
  describe('a platform that serves but has never read Ready (a piece of it not ready since its install, or its firstReadyAt lost after a release was recorded)', () => {
    // a piece that is not ready keeps it from reading Ready (a pass that read Ready would record the first time); the release is recorded, so it is no first install
    const neverReady = (also: (o: any) => boolean = () => false) => {
      delete k.get('peat.zabaca.com/v1alpha1', 'platforms', null, 'peat').status.firstReadyAt
      down = (o) => o.metadata.name === 'peat-gateway' || also(o)
      ready()
    }
    test('a safekeeper whose pod is placed is never given the placement outside its own step: the three are not restarted together', async () => {
      neverReady()
      respec('release-a', { machines: { taint } })
      for (let i = 0; i < 5; i++) await pass()
      // the pods are as they were and no StatefulSet of a safekeeper was patched: a patch is a restart of the pod, and three restarted at once stop the writes
      expect(patchedSafekeepers()).toEqual([])
      expect([1, 2, 3].map((i) => tolerates(keeper(i)))).toEqual([false, false, false])
    })
    test('it has no step of its own there (a change of settings starts only on a platform that has been Ready, as for every piece), so it is left as it is, serving, pass after pass', async () => {
      neverReady()
      respec('release-a', { machines: { taint } })
      for (let i = 0; i < 12; i++) await pass()
      expect(statusOf().upgrade).toBeUndefined()
      expect(statusOf().firstReadyAt).toBeUndefined()
      expect(patchedSafekeepers()).toEqual([])
    })
    test('an unplaced one is still mended at once (it serves nothing), and the placed ones are not touched with it', async () => {
      neverReady((o) => o.metadata.name === 'safekeeper-w2' && !tolerates(o.spec.template.spec))
      strand('safekeeper-w2')
      respec('release-a', { machines: { taint } })
      await reconcile(k, { storage: () => storage, now: () => clock })
      expect([1, 2, 3].map((i) => tolerates(keeper(i)))).toEqual([false, true, false])
      expect(patchedSafekeepers()).toEqual(['PATCH /apis/apps/v1/namespaces/peat/statefulsets/safekeeper-w2'])
    })
  })
})

describe('the limits on uploads (objectStore.uploads), the release kept', () => {
  const keeper = (id: number) => k.get('apps/v1', 'statefulsets', 'peat', `safekeeper-w${id}`).spec.template.spec.containers[0]
  const remote = (uploads: string) => `--remote-storage "{endpoint='http://s', bucket_name='b', bucket_region='auto', prefix_in_bucket='p', timeout='20m'${uploads}}"`
  const script = (uploads: string) => `set -eu\nexec /usr/local/bin/safekeeper -D /vol/sk-1 \\\n  ${remote(uploads)}\n`
  /** The safekeepers as the control layer made them before the limits existed: their command ends the way it did then. */
  const madeBefore = () => { for (const i of [1, 2, 3]) { keeper(i).args = [script('')]; k.get('apps/v1', 'statefulsets', 'peat', `safekeeper-w${i}`).metadata.generation++ } }

  test('reaches the safekeepers made before it, each in its step, one at a time, and changes nothing else of them', async () => {
    madeBefore()
    const before = [1, 2, 3].map((i) => ({ ...keeper(i), args: undefined }))
    respec('release-a', { objectStore: { endpoint: 'https://s3.example.com', bucket: 'b', credentialsSecret: 's', uploads: { concurrency: 4, maxMbit: 8 } } })
    const seen: string[] = []
    for (let i = 0; i < 80 && (i === 0 || statusOf().phase !== 'Ready'); i++) {
      await pass()
      const u = statusOf().upgrade
      if (u?.step?.startsWith('safekeeper-w')) seen.push(`${u.step} ${[1, 2, 3].map((n) => keeper(n).args[0].includes('upload_bytes_per_second=1000000')).join(' ')}`)
    }
    // at every pass of a safekeeper's step, those before it have the limits, those after it do not, and it is the only one in between
    for (const n of [1, 2, 3]) {
      const own = seen.filter((x) => x.startsWith(`safekeeper-w${n} `))
      expect(own.length, `safekeeper-w${n} was in its step`).toBeGreaterThan(0)
      for (const x of own) {
        const flags = x.split(' ').slice(1).map((f) => f === 'true')
        expect(flags.slice(0, n - 1).every(Boolean), x).toBe(true)
        expect(flags.slice(n).some(Boolean), x).toBe(false)
      }
    }
    for (const i of [1, 2, 3]) {
      expect(keeper(i).args).toEqual([script(', write_concurrency_limit=4, upload_bytes_per_second=1000000')])
      expect({ ...keeper(i), args: undefined }).toEqual(before[i - 1])
    }
    expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-a' })
    // and the next pass has nothing left to change
    await pass()
    expect(statusOf().upgrade.complete).toBe(true)
  })
  test('a safekeeper that has the limits is not changed again, and one whose command the operator cannot read is left alone', async () => {
    for (const i of [1, 2, 3]) keeper(i).args = [script(', write_concurrency_limit=4')]
    k.get('apps/v1', 'statefulsets', 'peat', 'safekeeper-w3').spec.template.spec.containers[0].args = ['sleep 1']
    const calls: string[] = []
    const request = k.request.bind(k)
    k.request = (async (m: string, path: string, ...rest: any[]) => { if (m === 'PATCH' && path.includes('safekeeper-w')) calls.push(`${m} ${path}`); return (request as any)(m, path, ...rest) }) as any
    respec('release-a', {})
    for (let i = 0; i < 6; i++) await pass()
    expect(calls).toEqual([])
    expect(statusOf().phase).toBe('Ready')
  })
})

describe('a safekeeper\'s step does not restart a serving member onto a placement its own machine cannot satisfy', () => {
  // a keeper machine: outside the platform's, carrying the keeper's label and not the machines' label, holding safekeeper-w3
  const KEEPER_LABEL = { 'example.com/keeper': 'true' }
  const outside = { machines: ['outside-1'], label: { key: 'example.com/keeper', value: 'true' } }
  const sts = (name: string) => k.get('apps/v1', 'statefulsets', 'peat', name)
  const podOf = (name: string) => k.get('v1', 'pods', 'peat', `${name}-0`)
  const reached = (step: string, phase: string) => statusOf().upgrade?.step === step && statusOf().upgrade?.phase === phase
  /** safekeeper-w3 on the keeper machine as the control layer made it, the Platform naming that machine, the platform settled on it. */
  const keeperHoldsW3 = async () => {
    k.put({ apiVersion: 'v1', kind: 'Node', metadata: { name: 'outside-1', labels: KEEPER_LABEL } })
    const s = sts('safekeeper-w3')
    s.spec.template.spec.nodeSelector = { ...KEEPER_LABEL, 'kubernetes.io/hostname': 'outside-1' }
    s.metadata.generation++
    k.objects.delete([...k.objects.keys()].find((x) => x.endsWith('|pods|safekeeper-w3-0'))!)
    ready()
    respec('release-a', { safekeepers: { outside } })
    for (let i = 0; i < 80 && (i === 0 || statusOf().phase !== 'Ready'); i++) await pass()
    expect(statusOf().phase).toBe('Ready')
    expect(podOf('safekeeper-w3').spec.nodeName).toBe('outside-1')
  }
  /** The machine removed from the Platform's keeper machines while it holds the member: the member's new placement is the platform's, which the machine does not carry. */
  const removeTheKeeper = async () => {
    respec('release-a')
    for (let i = 0; i < 80 && !reached('safekeeper-w3', 'applying'); i++) await pass()
    expect(reached('safekeeper-w3', 'applying')).toBe(true)
  }
  test('a keeper machine removed from the Platform while it holds a member: the step waits, naming the machine and the label it lacks, and patches and restarts nothing', async () => {
    await keeperHoldsW3()
    const before = JSON.stringify(sts('safekeeper-w3').spec)
    const uid = podOf('safekeeper-w3').metadata.uid
    await removeTheKeeper()
    for (let i = 0; i < 3; i++) await pass()
    expect(statusOf().upgrade).toMatchObject({ step: 'safekeeper-w3', phase: 'applying' })
    expect(statusOf().upgrade.halted).toBeUndefined()
    expect(statusOf().message).toContain('outside-1')
    expect(statusOf().message).toContain('peat.zabaca.com/machine=true')
    expect(JSON.stringify(sts('safekeeper-w3').spec)).toBe(before)
    expect(podOf('safekeeper-w3').metadata.uid).toBe(uid)
    expect(k.calls.filter((c) => c.startsWith('DELETE') && c.includes('/pods/safekeeper-w3'))).toEqual([])
    // the two others went before it, in their own steps, one at a time
    expect(statusOf().upgrade.moved).not.toContain('safekeeper-w3')
  })
  test('it waits the way every other wait does: bounded by checkTimeout, then halted with the machine and the label named; a retry after the machine is labelled goes on', async () => {
    await keeperHoldsW3()
    await removeTheKeeper()
    // checkTimeout is 1m and a pass is 10 s
    for (let i = 0; i < 12; i++) await pass()
    expect(statusOf().phase).toBe('Halted')
    expect(statusOf().upgrade.halted).toMatchObject({ step: 'safekeeper-w3' })
    expect(statusOf().upgrade.halted.reason).toContain('outside-1')
    expect(statusOf().upgrade.halted.reason).toContain('peat.zabaca.com/machine=true')
    expect(sts('safekeeper-w3').spec.template.spec.nodeSelector).toEqual({ ...KEEPER_LABEL, 'kubernetes.io/hostname': 'outside-1' })
    // the machine is labelled as the platform's, and the retry is asked
    k.get('v1', 'nodes', null, 'outside-1').metadata.labels = { ...KEEPER_LABEL, ...LABEL }
    respec('release-a', { requests: { retry: 'one' } })
    for (let i = 0; i < 80 && (i === 0 || statusOf().phase !== 'Ready'); i++) await pass()
    expect(statusOf().phase).toBe('Ready')
    expect(sts('safekeeper-w3').spec.template.spec.nodeSelector).toEqual({ ...LABEL, 'kubernetes.io/hostname': 'outside-1' })
  })
  test('a machine that already carries the label the new placement asks for is not waited for: the step goes on, and the member is moved in its step', async () => {
    await keeperHoldsW3()
    k.get('v1', 'nodes', null, 'outside-1').metadata.labels = { ...KEEPER_LABEL, ...LABEL }
    respec('release-a')
    for (let i = 0; i < 80 && (i === 0 || statusOf().phase !== 'Ready'); i++) await pass()
    expect(statusOf().phase).toBe('Ready')
    expect(sts('safekeeper-w3').spec.template.spec.nodeSelector).toEqual({ ...LABEL, 'kubernetes.io/hostname': 'outside-1' })
  })
  test('a machine that cannot be read waits too (and halts at checkTimeout), as one that lacks the label does', async () => {
    await keeperHoldsW3()
    await removeTheKeeper()
    k.objects.delete([...k.objects.keys()].find((x) => x.endsWith('|nodes|outside-1'))!)
    await pass()
    expect(statusOf().message).toContain('outside-1')
    for (let i = 0; i < 12; i++) await pass()
    expect(statusOf().phase).toBe('Halted')
    expect(sts('safekeeper-w3').spec.template.spec.nodeSelector).toEqual({ ...KEEPER_LABEL, 'kubernetes.io/hostname': 'outside-1' })
  })
})

describe('a change of the number of gateways', () => {
  const deployment = () => k.get('apps/v1', 'deployments', 'peat-gateway', 'peat-gateway')
  const share = () => k.get('v1', 'configmaps', 'peat-gateway', 'peat-gateway-share').data['compute-close-limit'] as string

  test('is applied at once, with each gateway\'s new share, and restarts none: their template does not change', async () => {
    expect(share()).toBe('10')
    const template = JSON.stringify(deployment().spec.template)
    respec('release-a', { gateways: { count: 10 } })
    await pass()
    expect(deployment().spec.replicas).toBe(10)
    expect(share()).toBe('2')
    expect(JSON.stringify(deployment().spec.template)).toBe(template)
    expect(statusOf().upgrade).toBeUndefined()
    expect(statusOf().message).not.toContain('running settings')
  })
})

// a piece whose template change cannot be told is never applied out of its turn: it alone is left as it runs, the Platform says so, and the rest of the pass goes on
describe('a read or a preview of a piece that the API server fails', () => {
  const gateway = '/apis/apps/v1/namespaces/peat-gateway/deployments/peat-gateway'
  // a setting that changes the gateways' template beside the release: applied ahead of the gateways' step, it restarts them out of turn
  const poolSize = () => k.get('apps/v1', 'deployments', 'peat-gateway', 'peat-gateway').spec.template.spec.containers[0].env.find((x: any) => x.name === 'POOLER_POOL_SIZE').value as string
  const upgrade = () => respec('release-b', { gateways: { pooler: { poolSize: 7 } } })
  /** Fails the preview (the server's dry run) of the gateways alone, their reads and applies answering; returns the way back. */
  const failPreview = (status: number) => {
    const request = k.request.bind(k)
    k.request = async (method, path, body, contentType) => (path.startsWith(`${gateway}?`) && path.includes('dryRun=All') ? { status, json: { message: `no preview today (${status})` } } : request(method, path, body, contentType))
    return () => { k.request = request }
  }
  const toReady = async () => { for (let i = 0; i < 80 && (i === 0 || statusOf().phase !== 'Ready'); i++) await pass() }

  for (const status of [403, 422, 500]) {
    test(`a preview answered ${status}: the gateways keep their template until their step, the upgrade moves the pieces before them, and the Platform says why`, async () => {
      upgrade()
      const before = poolSize()
      const mend = failPreview(status)
      for (let i = 0; i < 4; i++) await pass()
      expect(poolSize()).toBe(before)
      expect(statusOf().phase).toBe('Upgrading')
      expect(statusOf().message).toContain(status === 403 ? 'preview Deployment/peat-gateway/peat-gateway: the API server refused the operator (403: no preview today (403))' : `preview Deployment/peat-gateway/peat-gateway: the API server answered ${status} (no preview today (${status}))`)
      mend()
      await toReady()
      expect(statusOf().phase).toBe('Ready')
      expect(poolSize()).toBe('7')
    })
  }

  test('a preview that keeps failing does not hold back a repair: the pageserver of a lost machine is moved, and the walk of settings leaves the piece alone', async () => {
    failPreview(403)
    k.put({ apiVersion: 'v1', kind: 'Node', metadata: { name: 'machine-4', labels: LABEL } })
    const pinned = () => k.get('apps/v1', 'statefulsets', 'peat', 'pageserver-w2').spec.template.spec.nodeSelector['kubernetes.io/hostname'] as string
    const lost = pinned()
    k.objects.delete([...k.objects.keys()].find((x) => x.endsWith(`|nodes|${lost}`))!)
    for (let i = 0; i < 3; i++) await pass()
    expect(pinned()).not.toBe(lost)
    // the other pieces the move changes go their ordinary way
    expect(statusOf().phase).not.toBe('Failed')
    expect(statusOf().message).toContain('preview Deployment/peat-gateway/peat-gateway')
    expect(statusOf().message).toContain('it is left as it runs until that answers')
  })

  test('a read answered 500 is not taken for "nothing would change": the gateways are not applied', async () => {
    upgrade()
    const before = poolSize()
    k.forcedOnce.set(`GET ${gateway}`, { status: 500, json: { message: 'not now' } })
    await pass()
    expect(poolSize()).toBe(before)
    await toReady()
    expect(poolSize()).toBe('7')
  })
})

// a pass the API server fails: the Platform says what failed rather than what it last said, and the pass is still a failed one
describe('a pass that fails', () => {
  // an object that is no piece: nothing is previewed for it, so its apply is what fails
  const broker = '/api/v1/namespaces/peat/services/storage-broker'
  for (const status of [500, 422]) {
    test(`on a ${status} twice in a row: the Platform says it, and reads Ready again once a pass succeeds`, async () => {
      k.forced.set(`PATCH ${broker}`, { status, json: { message: 'no such luck' } })
      await expect(reconcile(k, { storage: () => storage, now: () => clock })).rejects.toThrow(`apply Service/peat/storage-broker: ${status}`)
      expect(statusOf().phase).toBe('Ready')
      await expect(reconcile(k, { storage: () => storage, now: () => clock })).rejects.toThrow()
      expect(statusOf()).toMatchObject({ phase: 'Failed', message: `the pass failed and is tried again: apply Service/peat/storage-broker: ${status} no such luck` })
      k.forced.clear()
      await pass()
      expect(statusOf().phase).toBe('Ready')
      // a success starts the count again
      k.forced.set(`PATCH ${broker}`, { status, json: { message: 'no such luck' } })
      await expect(reconcile(k, { storage: () => storage, now: () => clock })).rejects.toThrow()
      expect(statusOf().phase).toBe('Ready')
    })
  }
  test('on a conflict, which the next pass settles, the Platform keeps what it said', async () => {
    k.forced.set(`PATCH ${broker}`, { status: 409, json: { message: 'changed meanwhile' } })
    await expect(reconcile(k, { storage: () => storage, now: () => clock })).rejects.toThrow('409')
    expect(statusOf().phase).toBe('Ready')
  })
})
