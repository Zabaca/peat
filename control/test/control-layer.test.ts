import { afterAll, beforeAll, beforeEach, describe, expect, mock, test } from 'bun:test'
import { generateKeyPairSync } from 'node:crypto'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { API_VERSION } from '../src/api/v1alpha1'
import { resolve, specOf } from '../src/operator/platform'
import { controlEnv, safekeeperPlacement } from '../src/operator/render'
import { placementDiffers } from '../src/storage-spec'
import { FakeKube } from './fake-kube'

// The control layer's own modules, loaded as the program loads them: from the environment the operator hands its Deployment (`controlEnv`),
// not from a copy of it. Its signing key is a made one in a folder of its own. The environment is set for the length of this file and put back.

const taint = { key: 'example.com/dedicated', value: 'peat', effect: 'NoSchedule' }
const keeperToleration = { key: 'example.com/outside', operator: 'Equal', value: 'true', effect: 'NoSchedule' }
const platform = {
  apiVersion: API_VERSION, kind: 'Platform', metadata: { name: 'peat' },
  spec: {
    release: 'release-a', objectStore: { endpoint: 'https://s3.example.com', bucket: 'b', credentialsSecret: 's' },
    machines: { label: { key: 'example.com/pool', value: 'db' }, taint },
    safekeepers: { outside: { machines: ['outside-1'], label: { key: 'example.com/keeper', value: 'true' }, tolerations: [keeperToleration] } },
  },
}
const checked = specOf(platform as any)
if (!('spec' in checked)) throw new Error(checked.errors.join('; '))
const r = resolve(platform as any, checked.spec, { pageservers: [{ id: 1, node: 'machine-1' }, { id: 2, node: 'machine-2' }], safekeepers: [{ id: 1, node: 'machine-1' }, { id: 2, node: 'machine-2' }, { id: 3, node: 'machine-3' }], controller: 'machine-3' })

const saved = new Map<string, string | undefined>()
const set = (name: string, value: string) => { if (!saved.has(name)) saved.set(name, process.env[name]); process.env[name] = value }
let dir = ''
beforeAll(() => {
  dir = mkdtempSync(join(tmpdir(), 'peat-control-layer-'))
  writeFileSync(join(dir, 'auth_private_key.pem'), generateKeyPairSync('ed25519').privateKey.export({ type: 'pkcs8', format: 'pem' }))
  for (const e of controlEnv(r)) if (e.value !== undefined) set(e.name, e.value)
  set('KEY_DIR', dir)
  set('POD_NAME', 'peat-control-test')
})
afterAll(() => {
  for (const [name, v] of saved) { if (v === undefined) delete process.env[name]; else process.env[name] = v }
  rmSync(dir, { recursive: true, force: true })
})

describe('the safekeeper placement rule, as the operator renders it and as the control layer builds it from what the operator hands it', () => {
  test('the pod the control layer makes carries, on a platform machine and on a keeper machine, the placement the operator compares it against: no pass patches what the control layer just made', async () => {
    const { skStatefulSet } = await import('../src/control/safekeepers')
    for (const node of ['machine-1', 'outside-1']) {
      const made = skStatefulSet(7, node).spec.template.spec
      expect(placementDiffers(made, safekeeperPlacement(r, node)), node).toBe(false)
      expect(made.nodeSelector['kubernetes.io/hostname'], node).toBe(node)
    }
    // the rule is not vacuous: the two machines' placements are not each other's, and the platform machine's is the platform's label and taint
    expect(placementDiffers(skStatefulSet(7, 'machine-1').spec.template.spec, safekeeperPlacement(r, 'outside-1'))).toBe(true)
    expect(skStatefulSet(7, 'machine-1').spec.template.spec.nodeSelector).toEqual({ 'example.com/pool': 'db', 'kubernetes.io/hostname': 'machine-1' })
    expect(skStatefulSet(7, 'machine-1').spec.template.spec.tolerations).toEqual([{ key: taint.key, operator: 'Equal', value: taint.value, effect: taint.effect }])
    expect(skStatefulSet(7, 'outside-1').spec.template.spec.tolerations).toEqual([keeperToleration])
  })
})

// ---- the control layer's loop over the compute pods, driven over an API server in memory
// `kube` is the one thing replaced (it reads the pod's service account and calls the API server over the network); everything else in
// the program runs as it does. Nothing here reaches the storage controller: what a replacement asks of it (the spec it will read) fails at
// once, as it does when the controller is away, and is logged, as ever.

let api: FakeKube
let watch: typeof import('../src/control/watch')
let leader: typeof import('../src/control/leader')
let cns = ''
const realFetch = globalThis.fetch
beforeAll(async () => {
  // the module is read once for what it exports, then every importer after this gets its `kube` over the fake API server
  const real = await import('../src/control/cluster')
  mock.module('../src/control/cluster', () => ({ ...real, kube: (m: string, path: string, body?: unknown, ct?: string) => api.request(m, path, body, ct) }))
  watch = await import('../src/control/watch')
  leader = await import('../src/control/leader')
  cns = (await import('../src/control/config')).CNS
  globalThis.fetch = (() => Promise.reject(new Error('no network in this test'))) as unknown as typeof fetch
})
afterAll(() => { globalThis.fetch = realFetch })

describe('reconcileComputes over a Deployment whose placement is older than the machines\' now', () => {
  const before = { nodeSelector: { 'peat.zabaca.com/machine': 'true' }, tolerations: [] as object[] }
  const owner = [{ apiVersion: 'apps/v1', kind: 'ReplicaSet', name: 'compute-orders-5d9', uid: 'rs-1' }]
  const long = new Date(Date.now() - 3_600_000).toISOString()
  const now = new Date().toISOString()
  const pod = (name: string, over: Record<string, any> = {}) => api.put({ apiVersion: 'v1', kind: 'Pod', ...over, metadata: { name, namespace: cns, labels: { app: 'peat-compute', compute: 'orders' }, ownerReferences: owner, creationTimestamp: long, uid: `uid-${name}`, ...(over['metadata'] ?? {}) } })
  const unschedulable = { phase: 'Pending', conditions: [{ type: 'PodScheduled', status: 'False', reason: 'Unschedulable', message: '0/3 nodes are available: 3 node(s) had untolerated taint' }] }
  const deployment = () => api.get('apps/v1', 'deployments', cns, 'compute-orders')
  const patched = () => api.calls.filter((c) => c.startsWith(`PATCH /apis/apps/v1/namespaces/${cns}/deployments/compute-orders`))
  const deleted = () => api.calls.filter((c) => c.startsWith('DELETE') && c.includes(`/namespaces/${cns}/pods/`)).map((c) => c.split('/').at(-1))
  const present = (name: string) => api.get('v1', 'pods', cns, name) !== undefined
  /** One look of the loop, with what it logs. */
  const look = async () => {
    const lines: string[] = []
    const log = console.log
    console.log = (...a: unknown[]) => { lines.push(a.map(String).join(' ')) }
    try { await watch.reconcileComputes() } finally { console.log = log }
    return lines
  }
  beforeEach(async () => {
    api = new FakeKube()
    api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'orders', namespace: 'peat-db' }, status: { tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), pgVersion: 19, createdAt: long, record: { mode: 'primary', root: true, port: 15010 } } })
    api.put({ apiVersion: 'apps/v1', kind: 'Deployment', metadata: { name: 'compute-orders', namespace: cns }, spec: { replicas: 1, template: { spec: { ...before, containers: [{ name: 'compute', image: 'compute:1' }] } } } })
    const log = console.log
    console.log = () => {}
    try { await leader.leaderTick() } finally { console.log = log }
    expect(leader.isLeader).toBe(true)
    watch.placementRefused.clear()
  })
  test('the only pod of its Deployment, stuck: the Deployment is given the placement of now, then the pod is deleted', async () => {
    pod('orders-stuck', { status: { phase: 'Pending', conditions: [] } })
    const lines = await look()
    expect(patched()).toHaveLength(1)
    expect(deployment().spec.template.spec.nodeSelector).toEqual({ 'example.com/pool': 'db' })
    expect(deployment().spec.template.spec.tolerations).toContainEqual({ key: 'example.com/dedicated', operator: 'Equal', value: 'peat', effect: 'NoSchedule' })
    expect(deleted()).toEqual(['orders-stuck'])
    expect(lines.some((l) => l.includes('replacing compute pod orders-stuck') && l.includes('stuck'))).toBe(true)
  })
  test('an Evicted leftover beside the pod its ReplicaSet made, which serves: the leftover is deleted and the Deployment is not touched (a patch would restart the serving pod)', async () => {
    pod('orders-evicted', { status: { phase: 'Failed', reason: 'Evicted' } })
    pod('orders-serving', { metadata: { creationTimestamp: now }, spec: { nodeName: 'machine-1' }, status: { phase: 'Running', conditions: [{ type: 'Ready', status: 'True' }] } })
    await look()
    expect(patched()).toEqual([])
    expect(deleted()).toEqual(['orders-evicted'])
    expect(present('orders-serving')).toBe(true)
    expect(deployment().spec.template.spec.nodeSelector).toEqual(before.nodeSelector)
  })
  test('a pod no Deployment owns is deleted, beside the pod that serves, and the Deployment is left alone', async () => {
    pod('orders-bare', { metadata: { ownerReferences: [] }, status: { phase: 'Running' } })
    pod('orders-serving', { metadata: { creationTimestamp: now }, spec: { nodeName: 'machine-1' }, status: { phase: 'Running', conditions: [{ type: 'Ready', status: 'True' }] } })
    await look()
    expect(patched()).toEqual([])
    expect(deleted()).toEqual(['orders-bare'])
  })
  test('a pod the scheduler cannot place, of a Deployment that has the older placement: said as a try, the Deployment given the placement, the pod deleted', async () => {
    pod('orders-pending', { metadata: { creationTimestamp: now }, status: unschedulable })
    const lines = await look()
    expect(patched()).toHaveLength(1)
    expect(deleted()).toEqual(['orders-pending'])
    expect(lines.some((l) => l.includes('trying to replace compute pod orders-pending'))).toBe(true)
    expect(lines.some((l) => l.includes('replacing compute pod orders-pending'))).toBe(false)
  })
  test('when the Deployment refuses the patch the pod is kept, once, and the log never says a pod was replaced', async () => {
    pod('orders-pending', { metadata: { creationTimestamp: now }, status: unschedulable })
    api.forced.set(`PATCH /apis/apps/v1/namespaces/${cns}/deployments/compute-orders`, { status: 422, json: { message: 'admission webhook denied the request' } })
    const first = await look()
    expect(deleted()).toEqual([])
    expect(present('orders-pending')).toBe(true)
    expect(first.some((l) => l.includes('trying to replace compute pod orders-pending'))).toBe(true)
    expect(first.some((l) => /\breplacing compute pod orders-pending/.test(l))).toBe(false)
    expect(first.some((l) => l.includes('kept'))).toBe(true)
    // the second look neither reads nor patches the Deployment again for the same pod
    const calls = patched().length
    await look()
    expect(patched()).toHaveLength(calls)
  })
})
