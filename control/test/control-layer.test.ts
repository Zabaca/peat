import { afterAll, beforeAll, beforeEach, describe, expect, mock, test } from 'bun:test'
import { generateKeyPairSync } from 'node:crypto'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { API_VERSION } from '../src/api/v1alpha1'
import { resolve, specOf } from '../src/operator/platform'
import { controlEnv, safekeeperPlacement } from '../src/operator/render'
import { placementDiffers } from '../src/storage-spec'
import { newCa, newLeaf } from '../src/operator/keys'
import { CACHE_FOLLOWS_MARK } from '../src/usage'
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
  // a pod that has been Ready for an hour and fails its readiness query for a moment (a slow query, a machine's report that came late, a safekeeper restarting under it) was replaced by the stuck check at the next look:
  // it counted its time from when the pod was made, so any pod older than STUCK_S was stuck the moment it was not Ready, and every session it held ended
  const readyFalse = (secondsAgo: number) => ({ phase: 'Running', conditions: [{ type: 'Ready', status: 'False', lastTransitionTime: new Date(Date.now() - secondsAgo * 1000).toISOString() }] })
  test('an old compute that has been not Ready for seconds is kept, and the log says nothing of replacing it', async () => {
    pod('orders-blip', { spec: { nodeName: 'machine-1' }, status: readyFalse(5) })
    const lines = await look()
    expect(deleted()).toEqual([])
    expect(patched()).toEqual([])
    expect(present('orders-blip')).toBe(true)
    expect(lines.some((l) => l.includes('replacing compute pod'))).toBe(false)
  })
  test('an old compute that has been not Ready for longer than STUCK_S is replaced, the log saying for how long', async () => {
    pod('orders-hung', { spec: { nodeName: 'machine-1' }, status: readyFalse(300) })
    const lines = await look()
    expect(deleted()).toEqual(['orders-hung'])
    expect(lines.some((l) => l.includes('replacing compute pod orders-hung') && /stuck: not Ready for 30\d s/.test(l))).toBe(true)
  })
  test('a compute that never became Ready is stuck STUCK_S after it was made, as before', async () => {
    pod('orders-never', { spec: { nodeName: 'machine-1' }, status: { phase: 'Running', conditions: [{ type: 'Ready', status: 'False', lastTransitionTime: long }] } })
    await look()
    expect(deleted()).toEqual(['orders-never'])
  })
  test('a compute not Ready for a moment is kept on every look until STUCK_S has passed since it last turned', async () => {
    pod('orders-slow', { spec: { nodeName: 'machine-1' }, status: readyFalse(100) })
    await look()
    expect(deleted()).toEqual([])
    api.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: 'orders-slow', namespace: cns, labels: { app: 'peat-compute', compute: 'orders' }, ownerReferences: owner, creationTimestamp: long, uid: 'uid-orders-slow' }, spec: { nodeName: 'machine-1' }, status: readyFalse(130) })
    await look()
    expect(deleted()).toEqual(['orders-slow'])
  })
})

describe('notReadyFor: how long a pod has been not Ready', () => {
  let c: typeof import('../src/control/compute')
  beforeAll(async () => { c = await import('../src/control/compute') })
  const t0 = Date.parse('2026-12-12T10:00:00Z')
  const at = (s: number) => new Date(t0 + s * 1000).toISOString()
  test('0 for a Ready pod, however old', () => {
    expect(c.notReadyFor({ metadata: { creationTimestamp: at(-3600) }, status: { conditions: [{ type: 'Ready', status: 'True', lastTransitionTime: at(-3500) }] } }, t0)).toBe(0)
  })
  test('counted from when the Ready condition last turned, not from when the pod was made', () => {
    expect(c.notReadyFor({ metadata: { creationTimestamp: at(-3600) }, status: { conditions: [{ type: 'Ready', status: 'False', lastTransitionTime: at(-7) }] } }, t0)).toBe(7)
  })
  test('counted from when the pod was made when no Ready condition says better', () => {
    expect(c.notReadyFor({ metadata: { creationTimestamp: at(-90) }, status: { conditions: [{ type: 'PodScheduled', status: 'False' }] } }, t0)).toBe(90)
    expect(c.notReadyFor({ metadata: { creationTimestamp: at(-90) }, status: {} }, t0)).toBe(90)
    expect(c.notReadyFor({ metadata: { creationTimestamp: at(-90) }, status: { conditions: [{ type: 'Ready', status: 'False' }] } }, t0)).toBe(90)
  })
  test('0 for a pod that says nothing of when', () => {
    expect(c.notReadyFor({ metadata: {}, status: {} }, t0)).toBe(0)
  })
})

// ---- a running compute's cache follows its memory, driven over the same API server in memory
// What is stood in for besides `kube`: the network. The storage controller, a safekeeper and the compute's own compute_ctl answer from `answer` below, so that what the loop posts to a compute's /configure is read from the call.

describe('reconcileSizes: a running compute\'s local cache follows the memory its pod has', () => {
  let sizes: typeof import('../src/control/databases-run')
  const POD_IP = '192.0.2.7'
  const posted: { url: string; body: any }[] = []
  let configureAnswer = 200
  /** Replaces the compute_ctl answer for a test that needs one held, busy or ordered (called with the call's number, 1 for the first). */
  let configureHandler: ((n: number, body: any) => Promise<Response> | Response) | null = null
  /** The pageserver the storage controller says holds the tenant (a test moves it), and a hold on its next answer (the storage controller slow to answer, as when a pageserver is lost). */
  let attached = 1
  let storconNode: () => number = () => attached
  let storconGate: (() => Promise<void>) | null = null
  let storconCalls = 0
  const tenant = 'a'.repeat(32), timeline = 'b'.repeat(32)
  const conf = (max: number, now: number) => `ssl=on\nshared_buffers=128MB\n${CACHE_FOLLOWS_MARK}\nneon.max_file_cache_size=${max}MB\nneon.file_cache_size_limit=${now}MB\nneon.file_cache_path='/var/cache/peat/file.cache'\n`
  const spec = (c: string) => ({ spec: { skip_pg_catalog_updates: false, cluster: { postgresql_conf: c, roles: [] }, pageserver_connstring: ps(1) }, compute_ctl_config: { jwks: { keys: [] } } })
  const storedConf = () => {
    const s = api.get('v1', 'secrets', cns, 'compute-orders')
    return JSON.parse(Buffer.from(s.data['config.json'], 'base64').toString()).spec.cluster.postgresql_conf as string
  }
  /** The pageserver connection string the control layer writes for a pageserver (set when the module is loaded). */
  let ps: (n: number) => string = () => ''
  beforeAll(async () => { const c = await import('../src/control/compute'); const k = await import('../src/control/cluster'); ps = (n) => c.psConnstr(k.pageserverHost(n)) })
  const storedCfg = () => JSON.parse(Buffer.from(api.get('v1', 'secrets', cns, 'compute-orders').data['config.json'], 'base64').toString())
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
    posted.length = 0; configureAnswer = 200; configureHandler = null; attached = 1; storconNode = () => attached; storconGate = null; storconCalls = 0
    ;(await import('../src/control/compute')).forgetComputeLocks() // a test that timed out holds its compute's lock for good
    ;(await import('../src/control/db-records')).forgetDbs() // what an earlier test's API server held is not this one's
    api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'orders', namespace: 'peat-db' }, status: { tenant, timeline, pgVersion: 19, createdAt: new Date(Date.now() - 3_600_000).toISOString(), record: { mode: 'primary', root: true, port: 15010 } } })
    api.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'compute-orders', namespace: cns }, data: { 'config.json': Buffer.from(JSON.stringify(spec(conf(8192, 1024)))).toString('base64') } })
    globalThis.fetch = (async (url: string | URL | Request, init?: RequestInit) => {
      const u = String(url)
      if (u.includes(':3080/configure')) {
        const body = JSON.parse(String(init?.body)); posted.push({ url: u, body })
        return configureHandler ? configureHandler(posted.length, body) : new Response(configureAnswer === 200 ? '{}' : 'no', { status: configureAnswer })
      }
      if (u.includes(`/control/v1/tenant/${tenant}`)) { storconCalls++; const gate = storconGate; storconGate = null; if (gate) await gate(); return new Response(JSON.stringify({ shards: [{ node_attached: storconNode() }] })) }
      if (u.includes(`/v1/tenant/${tenant}/timeline/${timeline}`) && u.includes('safekeeper-w1-0')) return new Response(JSON.stringify({ mconf: { members: [{ host: 'sk-1', pg_port: 5454 }], generation: 1 } }))
      return Promise.reject(new Error(`no network in this test: ${u}`))
    }) as unknown as typeof fetch
    const log = console.log
    console.log = () => {}
    try { await leader.leaderTick() } finally { console.log = log }
    expect(leader.isLeader).toBe(true)
  })

  // first in this block on purpose: the loop remembers for good that a cluster cannot resize a pod once it has been told so, and this one is about the pass before that
  test('an autoscaled compute whose memory was not read this pass still has its cache followed', async () => {
    const o = api.get('peat.zabaca.com/v1alpha1', 'databases', 'peat-db', 'orders')
    api.put({ ...o, spec: { autoscale: { min: '1Gi', max: '4Gi' } } })
    podOf('4Gi')
    await pass() // the node's kubelet cannot be reached in this test: no reading, the size is left as it is, and the cache is not
    expect(storedConf()).toBe(conf(8192, 4096))
  })

  test('a compute whose memory grew gets a larger cache by one reload: its stored spec posted to compute_ctl with only the size line changed, then kept, and nothing replaced', async () => {
    podOf('4Gi')
    const lines = await pass()
    expect(posted).toHaveLength(1)
    expect(posted[0]!.url).toBe(`http://${POD_IP}:3080/configure`)
    expect(posted[0]!.body.spec.cluster.postgresql_conf).toBe(conf(8192, 4096))
    // the post only reloads the settings (no roles applied again, no catalog step); the stored spec does not carry that flag
    expect(posted[0]!.body.spec.skip_pg_catalog_updates).toBe(true)
    expect(storedCfg().spec.skip_pg_catalog_updates).toBe(false)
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

  test('a compute started with no cache, or by the release before (no mark), has nothing to follow, at any memory', async () => {
    const older = (cache: number) => `ssl=on\nshared_buffers=128MB\nneon.max_file_cache_size=${cache}MB\nneon.file_cache_size_limit=${cache}MB\nneon.file_cache_path='/var/cache/peat/file.cache'\n`
    for (const [stored, limit] of [['ssl=on\nshared_buffers=128MB\n', '4Gi'], [older(1024), '4Gi'], [older(1024), '512Mi'], [older(1024), '256Mi']] as const) {
      api.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'compute-orders', namespace: cns }, data: { 'config.json': Buffer.from(JSON.stringify(spec(stored))).toString('base64') } })
      podOf(limit)
      await pass()
      expect(posted, `${limit}`).toEqual([])
      expect(storedConf(), `${limit}`).toBe(stored)
    }
  })

  test('the stored spec is written back only in its size line, on the spec as it is when the reload is done: a pageserver the hook stored meanwhile is not undone', async () => {
    configureHandler = async () => {
      // while compute_ctl is applying the size, another change lands in the stored spec (by a replica of the control layer that does not share this one's lock)
      const cfg = storedCfg(); cfg.spec.pageserver_connstring = 'postgresql://no_user@newer:6400'
      api.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'compute-orders', namespace: cns }, data: { 'config.json': Buffer.from(JSON.stringify(cfg)).toString('base64') } })
      return new Response('{}')
    }
    podOf('4Gi')
    await pass()
    expect(posted).toHaveLength(2) // and, the stored routing having changed under the post, the stored spec again
    expect(posted[1]!.body.spec.pageserver_connstring).toBe('postgresql://no_user@newer:6400')
    expect(storedConf()).toBe(conf(8192, 4096))
    expect(storedCfg().spec.pageserver_connstring).toBe('postgresql://no_user@newer:6400')
  })

  test('a stored spec that cannot be written after compute_ctl took the size is not reported as reloaded', async () => {
    podOf('4Gi')
    const request = api.request.bind(api)
    api.request = (m: string, path: string, body?: unknown, ct?: string) => (m === 'PATCH' && path.includes('/secrets/compute-orders') ? Promise.resolve({ status: 500, json: { message: 'etcd is away' } }) : request(m, path, body, ct)) as any
    const lines = await pass()
    expect(posted).toHaveLength(1)
    expect(lines.some((l) => l.includes('its cache followed its memory'))).toBe(false)
    expect(lines.some((l) => l.includes('its cache could not follow its memory to 4096 MB') && l.includes('could not be written'))).toBe(true)
  })


  const labelled = (limit: string) => { const pod = podOf(limit); api.put({ ...pod, metadata: { ...pod.metadata, labels: { ...pod.metadata.labels, tenant } } }) }
  const settle = async (done: () => boolean) => { for (let i = 0; i < 300 && !done(); i++) await new Promise((res) => setTimeout(res, 10)) }
  const quiet = async <T>(fn: () => Promise<T>): Promise<T> => { const log = console.log; console.log = () => {}; try { return await fn() } finally { console.log = log } }
  /** The stored spec as another replica's hook leaves it: a pageserver of its choosing. */
  const storeOther = (pageserver: string) => { const cfg = storedCfg(); cfg.spec.pageserver_connstring = pageserver; api.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'compute-orders', namespace: cns }, data: { 'config.json': Buffer.from(JSON.stringify(cfg)).toString('base64') } }) }

  test('a hook and the cache follow on one compute run one after the other: the hook is not met by a busy compute_ctl and does not replace the compute, and the compute ends with both changes', async () => {
    const hooks = await import('../src/control/hooks')
    let release: () => void = () => {}
    const held = new Promise<void>((res) => { release = res })
    configureHandler = async (n) => { if (n === 1) await held; return new Response('{}') }
    labelled('4Gi')
    const landed: string[] = []
    const base = configureHandler
    configureHandler = async (n, body) => { const r = await base(n, body); landed.push(body.spec.pageserver_connstring); return r }
    const log = console.log; console.log = () => {}
    let r: Awaited<ReturnType<typeof hooks.repoint>>
    try {
      const follow = sizes.reconcileSizes()
      await settle(() => posted.length >= 1)
      expect(posted).toHaveLength(1) // the follow's post is in flight, held
      const hook = hooks.repoint(tenant, 2)
      await new Promise((res) => setTimeout(res, 150))
      expect(posted).toHaveLength(1) // the hook waits for the lock: it has not called compute_ctl
      release()
      await follow
      r = await hook
      await settle(() => landed.length >= 2)
    } finally { console.log = log }
    expect(r.repointed).toEqual(['orders'])
    expect(r.restarted).toEqual([])
    // the follow's post, then the hook's (it waited for the lock, and the size line was stored in the follow's hold, so the hook's spec carries it); the follow may post again if it read the stored spec after the hook wrote it
    expect(landed[0]).toBe(ps(1))
    expect(landed.at(-1)).toBe(ps(2))
    expect(posted.at(-1)!.body.spec.cluster.postgresql_conf).toBe(conf(8192, 4096))
    expect(storedConf()).toBe(conf(8192, 4096))
    expect(storedCfg().spec.pageserver_connstring).toBe(ps(2))
    expect(api.calls.filter((c) => c.startsWith('DELETE'))).toEqual([])
  })

  test('a hook that another replica of the control layer answers while this one\'s post is on its way is not undone: the compute ends on the pageserver the hook named, and so does the stored spec', async () => {
    const landed: string[] = [] // what compute_ctl was last given, in the order the calls reached it
    configureHandler = async (n, body) => {
      if (n === 1) { storeOther(ps(2)); landed.push(ps(2)) } // the other replica's hook stores and posts pageserver 2 while this replica's post, of the spec it read, is on its way
      landed.push(body.spec.pageserver_connstring)
      return new Response('{}')
    }
    podOf('4Gi')
    const lines = await pass()
    await settle(() => storedConf() === conf(8192, 4096) && landed.length >= 3)
    expect(landed).toEqual([ps(2), ps(1), ps(2)]) // the first post did land after the hook's and pointed the compute back; it was corrected
    expect(storedCfg().spec.pageserver_connstring).toBe(ps(2))
    expect(storedConf()).toBe(conf(8192, 4096))
    expect(lines.some((l) => l.includes('its cache followed its memory: 1024 MB to 4096 MB'))).toBe(true)
    expect(api.calls.filter((c) => c.startsWith('DELETE'))).toEqual([])
  })

  test('a stored spec that keeps changing under the post is followed three times and then given up on, with the compute still serving and the reload reported as failed', async () => {
    configureHandler = async (n) => { storeOther(ps(n % 2 === 1 ? 2 : 1)); return new Response('{}') }
    podOf('4Gi')
    const lines = await pass()
    await settle(() => lines.some((l) => /could not follow/.test(l)))
    expect(posted).toHaveLength(3)
    expect(lines.some((l) => l.includes('its cache could not follow its memory to 4096 MB') && l.includes('changed'))).toBe(true)
    expect(api.calls.filter((c) => c.startsWith('DELETE'))).toEqual([])
  })

  test('the storage controller\'s intent ahead of the hook (a live migration under way: it intends the pageserver 2, which does not serve the tenant yet): the follow posts the stored pageserver 1, never asks the controller, and leaves the spec at 1; the hook then names 2 and the compute ends on 2', async () => {
    const hooks = await import('../src/control/hooks')
    attached = 2 // what GET /control/v1/tenant says: the intent
    labelled('4Gi')
    const lines = await pass()
    await settle(() => storedConf() === conf(8192, 4096))
    expect(posted).toHaveLength(1)
    expect(posted[0]!.body.spec.pageserver_connstring).toBe(ps(1))
    expect(storedCfg().spec.pageserver_connstring).toBe(ps(1))
    expect(storconCalls).toBe(0)
    expect(lines.some((l) => l.includes('its cache followed its memory'))).toBe(true)
    // the controller's notification, when 2 serves: the compute ends on it
    const r = await quiet(() => hooks.repoint(tenant, 2))
    expect(r.repointed).toEqual(['orders'])
    expect(posted.at(-1)!.body.spec.pageserver_connstring).toBe(ps(2))
    expect(posted.at(-1)!.body.spec.cluster.postgresql_conf).toBe(conf(8192, 4096))
    expect(storedCfg().spec.pageserver_connstring).toBe(ps(2))
  })

  /** A certificate issued 20 minutes ago, after the container's start an hour ago, with the settle time past: the reload is due. */
  const renewedCert = async () => {
    const { newCa, newLeaf } = await import('../src/operator/keys')
    const leaf = newLeaf(newCa(), ['orders.peat-db.svc'], new Date(Date.now() - 20 * 60_000))
    api.put({ apiVersion: 'v1', kind: 'Secret', type: 'kubernetes.io/tls', metadata: { name: 'tls-orders', namespace: cns }, data: { 'tls.crt': Buffer.from(leaf.certPem).toString('base64'), 'tls.key': Buffer.from(leaf.keyPem).toString('base64') } })
    const pod = podOf('1Gi')
    api.put({ ...pod, status: { ...pod.status, containerStatuses: [{ ...pod.status.containerStatuses[0], state: { running: { startedAt: new Date(Date.now() - 3_600_000).toISOString() } } }] } })
  }

  test('a renewed certificate\'s reload posts the stored spec as it is, pageserver 1 while the controller intends 2, asks only for the reload (skip_pg_catalog_updates), and keeps the stored spec as it was', async () => {
    attached = 2
    await renewedCert()
    const { reloadRenewedCerts } = await import('../src/control/watch')
    await quiet(() => reloadRenewedCerts())
    expect(posted).toHaveLength(1)
    expect(posted[0]!.body.spec.skip_pg_catalog_updates).toBe(true)
    expect(posted[0]!.body.spec.pageserver_connstring).toBe(ps(1))
    expect(storedCfg().spec.skip_pg_catalog_updates).toBe(false)
    expect(storedCfg().spec.pageserver_connstring).toBe(ps(1))
    expect(storconCalls).toBe(0)
  })

  test('a hook is not held by a slow storage controller read of a spec refresh: it posts at once, and the refresh, when the read ends, takes the lock only for its writes', async () => {
    const hooks = await import('../src/control/hooks')
    const compute = await import('../src/control/compute')
    const { getDb } = await import('../src/control/db-records')
    let open: () => void = () => {}
    let waiting = false
    storconGate = () => new Promise<void>((res) => { waiting = true; open = res })
    labelled('1Gi')
    const d = (await getDb('orders'))!
    const refresh = quiet(() => compute.refreshSpec(d))
    await settle(() => waiting)
    expect(waiting).toBe(true) // the refresh is reading the storage controller, and holds no lock
    const t0 = Date.now()
    const r = await quiet(() => hooks.repoint(tenant, 2))
    const took = Date.now() - t0
    expect(posted).toHaveLength(1)
    open()
    await refresh
    expect(took).toBeLessThan(1500)
    expect(r.repointed).toEqual(['orders'])
  })

  test('a hook that cannot write the new pageserver into the stored spec still posts it, and then answers with a failure the storage controller asks again about (503), not a 500 it counts as final', async () => {
    const hooks = await import('../src/control/hooks')
    labelled('1Gi')
    const request = api.request.bind(api)
    api.request = (m: string, path: string, body?: unknown, ct?: string) => (m === 'PATCH' && path.includes('/secrets/compute-orders') ? Promise.resolve({ status: 500, json: { message: 'etcd is away' } }) : request(m, path, body, ct)) as any
    const err = await quiet(() => hooks.repoint(tenant, 2).then(() => null, (e) => e))
    expect(err).toBeInstanceOf(hooks.HookRetry)
    expect(err.status).toBe(503)
    expect(posted).toHaveLength(1)
    expect(posted[0]!.body.spec.pageserver_connstring).toBe(ps(2))
    expect(api.calls.filter((c) => c.startsWith('DELETE'))).toEqual([])
  })

  test('the safekeepers hook, too: its post goes out and its answer is the failure to ask again about, when the spec cannot be written', async () => {
    const hooks = await import('../src/control/hooks')
    labelled('1Gi')
    const request = api.request.bind(api)
    api.request = (m: string, path: string, body?: unknown, ct?: string) => (m === 'PATCH' && path.includes('/secrets/compute-orders') ? Promise.resolve({ status: 500, json: { message: 'etcd is away' } }) : request(m, path, body, ct)) as any
    const err = await quiet(() => hooks.resafekeepers(tenant, timeline, 2, ['sk-9']).then(() => null, (e) => e))
    expect(err).toBeInstanceOf(hooks.HookRetry)
    expect(posted).toHaveLength(1)
    expect(posted[0]!.body.spec.safekeepers_generation).toBe(2)
  })

  test('a hook that meets a busy compute_ctl (412) asks again before it replaces the compute', async () => {
    const hooks = await import('../src/control/hooks')
    configureHandler = async (n) => (n === 1 ? new Response('busy', { status: 412 }) : new Response('{}'))
    const pod = podOf('1Gi')
    api.put({ ...pod, metadata: { ...pod.metadata, labels: { ...pod.metadata.labels, tenant } } })
    const log = console.log; console.log = () => {}
    let r: Awaited<ReturnType<typeof hooks.repoint>>
    try { r = await hooks.repoint(tenant, 2) } finally { console.log = log }
    expect(posted).toHaveLength(2)
    expect(r.repointed).toEqual(['orders'])
    expect(r.restarted).toEqual([])
    expect(api.calls.filter((c) => c.startsWith('DELETE'))).toEqual([])
  })
})

// ---- a start writes the compute's spec: its buffer and the cache it starts with
describe('startCompute: the stored spec a new compute is started from', () => {
  let platformNs = ''
  beforeAll(async () => { platformNs = (await import('../src/control/config')).NS })
  const tenant = 'c'.repeat(32), timeline = 'd'.repeat(32)
  const stored = (name: string) => JSON.parse(Buffer.from(api.get('v1', 'secrets', cns, `compute-${name}`).data['config.json'], 'base64').toString()).spec.cluster.postgresql_conf as string
  const database = (name: string, annotations: Record<string, string>, memory?: { limit: string }) => {
    api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name, namespace: 'peat-db', annotations }, ...(memory ? { spec: { memory } } : {}), status: { tenant, timeline, pgVersion: 19, createdAt: new Date(Date.now() - 3_600_000).toISOString(), record: { mode: 'primary', root: true, port: 15011 } } })
    // its certificate is there and not about to expire, so that the start does not sign one (that needs the platform's authority mounted)
    const leaf = newLeaf(newCa(), [`${name}.peat-db.svc`])
    api.put({ apiVersion: 'v1', kind: 'Secret', type: 'kubernetes.io/tls', metadata: { name: `tls-${name}`, namespace: cns }, data: { 'tls.crt': Buffer.from(leaf.certPem).toString('base64'), 'tls.key': Buffer.from(leaf.keyPem).toString('base64') } })
    api.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: `db-${name}-login`, namespace: platformNs }, data: { password: Buffer.from('s3cret').toString('base64') } })
  }
  const start = async (name: string) => {
    const { getDb } = await import('../src/control/db-records')
    const { startCompute } = await import('../src/control/database')
    const d = await getDb(name)
    expect(d, name).not.toBeNull()
    const log = console.log; console.log = () => {}
    try { await startCompute(d!) } finally { console.log = log }
  }
  beforeEach(async () => {
    api = new FakeKube()
    ;(await import('../src/control/db-records')).forgetDbs()
    globalThis.fetch = (async (url: string | URL | Request) => {
      const u = String(url)
      if (u.includes(`/control/v1/tenant/${tenant}`)) return new Response(JSON.stringify({ shards: [{ node_attached: 1 }] }))
      if (u.includes(`/v1/tenant/${tenant}/timeline/${timeline}`) && u.includes('safekeeper-w1-0')) return new Response(JSON.stringify({ mconf: { members: [{ host: 'sk-1', pg_port: 5454 }], generation: 1 } }))
      return Promise.reject(new Error(`no network in this test: ${u}`))
    }) as unknown as typeof fetch
  })

  test('a database is started with the platform\'s 128MB buffer and a cache in use as large as its memory; a drill\'s database with the buffer it names; neither marks a compute that is no drill\'s', async () => {
    const { CACHE_FOLLOWS_MARK: mark } = await import('../src/usage')
    database('orders', { 'peat.zabaca.com/drill-shared-buffers': '1024MB' }, { limit: '2Gi' }) // the annotation is no drill's: it is not honoured
    database('drill-buffers', { 'peat.zabaca.com/drill': 'true', 'peat.zabaca.com/drill-shared-buffers': '1024MB' }, { limit: '4Gi' })
    database('plain', {}, undefined)
    for (const n of ['orders', 'drill-buffers', 'plain']) await start(n)
    const orders = stored('orders'), drill = stored('drill-buffers'), plain = stored('plain')
    expect(orders).toContain('shared_buffers=128MB\n')
    expect(orders).not.toContain('shared_buffers=1024MB')
    expect(drill).toContain('shared_buffers=1024MB\n')
    expect(drill).not.toContain('shared_buffers=128MB')
    // the cache: the platform's maximum, the size in use the memory the database asks for (the platform's own memory when it asks for none)
    expect(orders).toContain(`${mark}\n`)
    expect(orders).toMatch(/neon\.max_file_cache_size=\d+MB\nneon\.file_cache_size_limit=2048MB\n/)
    expect(drill).toMatch(/neon\.max_file_cache_size=\d+MB\nneon\.file_cache_size_limit=4096MB\n/)
    expect(plain).toMatch(/neon\.file_cache_size_limit=\d+MB\n/)
    // and the Deployment each was made with has that memory
    expect(api.get('apps/v1', 'deployments', cns, 'compute-orders').spec.template.spec.containers[0].resources.limits.memory).toBe('2Gi')
  })
})
