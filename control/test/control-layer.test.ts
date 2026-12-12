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

// ---- a running compute's cache follows its memory, driven over the same API server in memory
// What is stood in for besides `kube`: the network. The storage controller, a safekeeper and the compute's own compute_ctl answer from `answer` below, so that what the loop posts to a compute's /configure is read from the call.

describe('reconcileSizes: a running compute\'s local cache follows the memory its pod has', () => {
  let sizes: typeof import('../src/control/databases-run')
  const POD_IP = '10.244.1.7'
  const posted: { url: string; body: any }[] = []
  let configureAnswer = 200
  const tenant = 'a'.repeat(32), timeline = 'b'.repeat(32)
  const conf = (max: number, now: number) => `ssl=on\nshared_buffers=128MB\nneon.max_file_cache_size=${max}MB\nneon.file_cache_size_limit=${now}MB\nneon.file_cache_path='/var/cache/peat/file.cache'\n`
  const spec = (c: string) => ({ spec: { cluster: { postgresql_conf: c, roles: [] }, pageserver_connstring: 'postgresql://no_user@old:6400' }, compute_ctl_config: { jwks: { keys: [] } } })
  const storedConf = () => {
    const s = api.get('v1', 'secrets', cns, 'compute-orders')
    return JSON.parse(Buffer.from(s.data['config.json'], 'base64').toString()).spec.cluster.postgresql_conf as string
  }
  let uids = 0 // a pod of each test is another pod: what the loop remembers of a pod it remembers by its uid
  const podOf = (limit: string, over: Record<string, any> = {}) => api.put({
    apiVersion: 'v1', kind: 'Pod',
    metadata: { name: 'compute-orders-x', namespace: cns, labels: { app: 'peat-compute', compute: 'orders' }, uid: `pod-uid-${++uids}` },
    spec: { nodeName: 'machine-1', containers: [{ name: 'compute', resources: { requests: { memory: '512Mi' }, limits: { memory: limit } } }] },
    status: { phase: 'Running', podIP: POD_IP, conditions: [{ type: 'Ready', status: 'True' }], containerStatuses: [{ name: 'compute', resources: { requests: { memory: '512Mi' }, limits: { memory: over['applied'] ?? limit } } }] },
  })
  /** One pass of the size loop, and the follow it starts in the background, waited for. */
  const pass = async () => {
    const lines: string[] = []
    const log = console.log
    console.log = (...a: unknown[]) => { lines.push(a.map(String).join(' ')) }
    try {
      await sizes.reconcileSizes()
      for (let i = 0; i < 100 && !lines.some((l) => /cache (followed|could not follow)/.test(l)) && !(posted.length && configureAnswer === 200 && api.calls.some((c) => c.startsWith('PATCH') && c.includes('/secrets/compute-orders'))); i++) await new Promise((res) => setTimeout(res, 10))
      await new Promise((res) => setTimeout(res, 30))
    } finally { console.log = log }
    return lines
  }
  beforeAll(async () => { sizes = await import('../src/control/databases-run') })
  beforeEach(async () => {
    api = new FakeKube()
    posted.length = 0; configureAnswer = 200
    api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'orders', namespace: 'peat-db' }, status: { tenant, timeline, pgVersion: 19, createdAt: new Date(Date.now() - 3_600_000).toISOString(), record: { mode: 'primary', root: true, port: 15010 } } })
    api.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'compute-orders', namespace: cns }, data: { 'config.json': Buffer.from(JSON.stringify(spec(conf(8192, 1024)))).toString('base64') } })
    globalThis.fetch = (async (url: string | URL | Request, init?: RequestInit) => {
      const u = String(url)
      if (u.includes(':3080/configure')) { posted.push({ url: u, body: JSON.parse(String(init?.body)) }); return new Response(configureAnswer === 200 ? '{}' : 'no', { status: configureAnswer }) }
      if (u.includes(`/control/v1/tenant/${tenant}`)) return new Response(JSON.stringify({ shards: [{ node_attached: 1 }] }))
      if (u.includes(`/v1/tenant/${tenant}/timeline/${timeline}`) && u.includes('safekeeper-w1-0')) return new Response(JSON.stringify({ mconf: { members: [{ host: 'sk-1', pg_port: 5454 }], generation: 1 } }))
      return Promise.reject(new Error(`no network in this test: ${u}`))
    }) as unknown as typeof fetch
    const log = console.log
    console.log = () => {}
    try { await leader.leaderTick() } finally { console.log = log }
    expect(leader.isLeader).toBe(true)
  })

  test('a compute whose memory grew gets a larger cache by one reload: its stored spec posted to compute_ctl with only the size line changed, then kept, and nothing replaced', async () => {
    podOf('4Gi')
    const lines = await pass()
    expect(posted).toHaveLength(1)
    expect(posted[0]!.url).toBe(`http://${POD_IP}:3080/configure`)
    expect(posted[0]!.body.spec.cluster.postgresql_conf).toBe(conf(8192, 4096))
    // the stored spec says what the compute has now
    expect(storedConf()).toBe(conf(8192, 4096))
    expect(lines.some((l) => l.includes('its cache followed its memory: 1024 MB to 4096 MB'))).toBe(true)
    // the pod serves on: nothing was deleted or restarted
    expect(api.calls.filter((c) => c.startsWith('DELETE'))).toEqual([])
    expect(api.get('v1', 'pods', cns, 'compute-orders-x')).toBeDefined()
  })

  test('a compute whose cache has what its memory gives is not touched, and a pass after a reload does not post again', async () => {
    podOf('1Gi')
    await pass()
    expect(posted).toEqual([])
    // the same pod resized to 4 GiB: one reload; the next pass finds the stored spec as it should be
    api.put({ ...api.get('v1', 'pods', cns, 'compute-orders-x'), spec: { nodeName: 'machine-1', containers: [{ name: 'compute', resources: { requests: { memory: '512Mi' }, limits: { memory: '4Gi' } } }] }, status: { ...api.get('v1', 'pods', cns, 'compute-orders-x').status, containerStatuses: [{ name: 'compute', resources: { requests: { memory: '512Mi' }, limits: { memory: '4Gi' } } }] } })
    await pass()
    expect(posted).toHaveLength(1)
    await pass()
    expect(posted).toHaveLength(1)
  })

  test('a compute given less memory gets a smaller cache, never below nothing and never past the largest it started with', async () => {
    api.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'compute-orders', namespace: cns }, data: { 'config.json': Buffer.from(JSON.stringify(spec(conf(2048, 2048)))).toString('base64') } })
    podOf('1Gi', { applied: '1Gi' })
    await pass()
    expect(storedConf()).toBe(conf(2048, 1024))
  })
  test('a memory beyond the largest cache the compute started with stops at the largest', async () => {
    podOf('16Gi')
    await pass()
    expect(storedConf()).toBe(conf(8192, 8192))
  })

  test('the memory the kubelet has applied counts, not the one asked for: a resize not applied yet changes nothing', async () => {
    podOf('4Gi', { applied: '1Gi' })
    await pass()
    expect(posted).toEqual([])
    expect(storedConf()).toBe(conf(8192, 1024))
  })

  test('a compute not Ready is left alone', async () => {
    const p = podOf('4Gi')
    api.put({ ...p, status: { ...p.status, conditions: [{ type: 'Ready', status: 'False' }] } })
    await pass()
    expect(posted).toEqual([])
  })

  test('compute_ctl refuses: the stored spec is not changed, the failure is said, the compute is not replaced, and the same size is not asked again within a minute', async () => {
    configureAnswer = 500
    podOf('4Gi')
    const lines = await pass()
    expect(posted).toHaveLength(1)
    expect(storedConf()).toBe(conf(8192, 1024))
    expect(lines.some((l) => l.includes('its cache could not follow its memory to 4096 MB') && l.includes('500'))).toBe(true)
    expect(api.calls.filter((c) => c.startsWith('DELETE'))).toEqual([])
    await pass()
    expect(posted).toHaveLength(1)
  })

  test('a compute started with no cache, or by a release whose largest cache was its size in use, has nothing to follow', async () => {
    api.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'compute-orders', namespace: cns }, data: { 'config.json': Buffer.from(JSON.stringify(spec('ssl=on\nshared_buffers=128MB\n'))).toString('base64') } })
    podOf('4Gi')
    await pass()
    expect(posted).toEqual([])
    api.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'compute-orders', namespace: cns }, data: { 'config.json': Buffer.from(JSON.stringify(spec(conf(1024, 1024)))).toString('base64') } })
    await pass()
    expect(posted).toEqual([])
  })
})
