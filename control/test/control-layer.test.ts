import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, mock, test, setSystemTime } from 'bun:test'
import { X509Certificate, generateKeyPairSync } from 'node:crypto'
import { mkdtempSync, renameSync, rmSync, writeFileSync } from 'node:fs'
import { connect as tlsConnect, createServer as createTlsServer } from 'node:tls'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { API_VERSION } from '../src/api/v1alpha1'
import { resolve, specOf } from '../src/operator/platform'
import { controlEnv, render, safekeeperPlacement } from '../src/operator/render'
import { placementDiffers, safekeeperScript, withUploadLimits } from '../src/storage-spec'
import { safekeeperOutdated } from '../src/operator/upgrade-run'
import { makeMissing, newCa, newLeaf } from '../src/operator/keys'
import { computeImagesOf } from '../src/operator/upgrade'
import { CACHE_FOLLOWS_MARK, quantityBytes } from '../src/usage'
import { FakeKube } from './fake-kube'
import { controlSource } from './control-source'
import { judgeProbes, leaseWaitS } from '../src/storage-spec'
import { CARRY_ALL_CHUNKS, frameList, LFC_FOLDER, LFC_PATH, LFC_PREWARM_CHUNKS, LFC_STATE_MAX_BYTES, lfcObjectKey, unframeList } from '../src/lfc'

// The control layer's own modules, loaded as the program loads them: from the environment the operator hands its Deployment (`controlEnv`),
// not from a copy of it. Its signing key is a made one in a folder of its own. The environment is set for the length of this file and put back.

const taint = { key: 'example.com/dedicated', value: 'peat', effect: 'NoSchedule' }
const keeperToleration = { key: 'example.com/outside', operator: 'Equal', value: 'true', effect: 'NoSchedule' }
const platform = {
  apiVersion: API_VERSION, kind: 'Platform', metadata: { name: 'peat' },
  spec: {
    release: 'release-a', objectStore: { endpoint: 'https://s3.example.com', bucket: 'b', credentialsSecret: 's' },
    machines: { label: { key: 'example.com/pool', value: 'db' }, taint, unreachablePatience: 'unlimited' },
    safekeepers: { outside: { machines: ['outside-1'], label: { key: 'example.com/keeper', value: 'true' }, tolerations: [keeperToleration] } },
    controller: { outside: { machine: 'control-plane-1' } },
  },
}
const checked = specOf(platform as any)
if (!('spec' in checked)) throw new Error(checked.errors.join('; '))
const r = resolve(platform as any, checked.spec, { pageservers: [{ id: 1, node: 'machine-1' }, { id: 2, node: 'machine-2' }], safekeepers: [{ id: 1, node: 'machine-1' }, { id: 2, node: 'machine-2' }, { id: 3, node: 'outside-1' }], controller: 'control-plane-1' })

const saved = new Map<string, string | undefined>()
const set = (name: string, value: string) => { if (!saved.has(name)) saved.set(name, process.env[name]); process.env[name] = value }
let dir = ''
let authority: ReturnType<typeof newCa>
beforeAll(() => {
  dir = mkdtempSync(join(tmpdir(), 'peat-control-layer-'))
  writeFileSync(join(dir, 'auth_private_key.pem'), generateKeyPairSync('ed25519').privateKey.export({ type: 'pkcs8', format: 'pem' }))
  for (const e of controlEnv(r)) if (e.value !== undefined) set(e.name, e.value)
  set('KEY_DIR', dir)
  // the platform's own authority, mounted where the control layer reads it (the pooled address is offered when it is there)
  authority = newCa()
  writeFileSync(join(dir, 'tls.crt'), authority.certPem)
  writeFileSync(join(dir, 'tls.key'), authority.keyPem)
  set('CA_DIR', dir)
  set('POD_NAME', 'peat-control-test')
})
afterAll(() => {
  for (const [name, v] of saved) { if (v === undefined) delete process.env[name]; else process.env[name] = v }
  rmSync(dir, { recursive: true, force: true })
})

describe('a compute made by the control layer, from what the operator hands it', () => {
  test('it tolerates a lost machine as the platform says: no seconds under unlimited, and the placement of its Deployment is the one it is patched to', async () => {
    const c = await import('../src/control/compute')
    const forever: any[] = ['node.kubernetes.io/unreachable', 'node.kubernetes.io/not-ready'].map((key) => ({ key, operator: 'Exists', effect: 'NoExecute' }))
    expect(c.COMPUTE_PLACEMENT.tolerations).toEqual([{ key: taint.key, operator: 'Equal', value: taint.value, effect: taint.effect }, ...forever])
    // a Deployment made while the platform was short (5 s) is brought to it by the patch the control layer gives it at its next start
    const before = { nodeSelector: c.COMPUTE_PLACEMENT.nodeSelector, tolerations: [{ key: taint.key, operator: 'Equal', value: taint.value, effect: taint.effect }, ...forever.map((t) => ({ ...t, tolerationSeconds: 5 }))] }
    expect(c.computePlacementOps({ spec: { template: { spec: before } } })).toHaveLength(2)
    expect(c.computePlacementOps({ spec: { template: { spec: { nodeSelector: c.COMPUTE_PLACEMENT.nodeSelector, tolerations: c.COMPUTE_PLACEMENT.tolerations } } } })).toEqual([])
  })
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
    // this platform's patience for a lost machine is unlimited: the safekeeper's pod carries the two tolerations with no seconds, on either kind of machine
    const forever: any[] = ['node.kubernetes.io/unreachable', 'node.kubernetes.io/not-ready'].map((key) => ({ key, operator: 'Exists', effect: 'NoExecute' }))
    expect(skStatefulSet(7, 'machine-1').spec.template.spec.tolerations).toEqual([{ key: taint.key, operator: 'Equal', value: taint.value, effect: taint.effect }, ...forever])
    expect(skStatefulSet(7, 'outside-1').spec.template.spec.tolerations).toEqual([keeperToleration, ...forever])
  })
  test('the pod the control layer makes carries the upload limits the operator compares it against, and the operator reads no difference in it', async () => {
    const { skStatefulSet } = await import('../src/control/safekeepers')
    for (const node of ['machine-1', 'outside-1']) {
      const made = skStatefulSet(7, node)
      expect(made.spec.template.spec.containers[0].args[0]).toContain(`timeout='20m', write_concurrency_limit=4}"`)
      expect(safekeeperOutdated(r, made), node).toBe(false)
    }
    // the check is not vacuous: a platform that says another limit finds the same pod outdated, and the patch it makes ends that
    const cappedSpec = specOf({ ...platform, spec: { ...platform.spec, objectStore: { ...platform.spec.objectStore, uploads: { concurrency: 2, maxMbit: 8 } } } } as any)
    if (!('spec' in cappedSpec)) throw new Error(cappedSpec.errors.join('; '))
    const capped = resolve(platform as any, cappedSpec.spec, { pageservers: [], safekeepers: [], controller: 'machine-3' } as any)
    expect(safekeeperOutdated(capped, skStatefulSet(7, 'machine-1'))).toBe(true)
  })
  test('a command is given the limits by its end alone, and one with no such end is left as it is', () => {
    const script = (u: string) => safekeeperScript({ id: 1, namespace: 'peat', controlUrl: 'http://c', walBackupParallelJobs: 2, remote: { endpoint: 'http://s', bucket: 'b', region: 'auto', prefix: 'p', uploads: { concurrency: 7 } } }).replace(', write_concurrency_limit=7', u)
    expect(withUploadLimits(script(''), { concurrency: 4, maxMbit: 8 })).toBe(script(', write_concurrency_limit=4, upload_bytes_per_second=1000000'))
    expect(withUploadLimits(script(', write_concurrency_limit=2, upload_bytes_per_second=5'), { concurrency: 4 })).toBe(script(', write_concurrency_limit=4'))
    expect(withUploadLimits('sleep 1', { concurrency: 4 })).toBe('sleep 1')
    // it does not depend on the timeout written before the limits
    const flag = (rest: string) => `exec safekeeper --remote-storage "{endpoint='http://s', timeout='5m'${rest}}"\n`
    expect(withUploadLimits(flag(''), { concurrency: 4 })).toBe(flag(', write_concurrency_limit=4'))
    expect(withUploadLimits(flag(', write_concurrency_limit=9, upload_bytes_per_second=7'), { concurrency: 4, maxMbit: 1 })).toBe(flag(', write_concurrency_limit=4, upload_bytes_per_second=125000'))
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
/** What the node's kubelet says of its pods, for a test that has one say it (by default it answers nothing). */
let kubelet: (address: string) => Promise<any> = async () => { throw new Error('no network in this test') }
const realFetch = globalThis.fetch
beforeAll(async () => {
  // the module is read once for what it exports, then every importer after this gets its `kube` over the fake API server
  const real = await import('../src/control/cluster')
  mock.module('../src/control/cluster', () => ({ ...real, kube: (m: string, path: string, body?: unknown, ct?: string) => api.request(m, path, body, ct), kubeMetadata: (path: string) => api.request('GET', path), kubeletSummary: (address: string) => kubelet(address) }))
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
    metadata: { name: 'compute-orders-x', namespace: cns, labels: { app: 'peat-compute', compute: 'orders' }, uid: `pod-uid-${++uids}`, ...(over['annotations'] ? { annotations: over['annotations'] } : {}) },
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

  // these come before any test that tells the loop a cluster cannot resize a pod: it remembers that for good
  // ---- autoscale counts what a database reads, and a compute started in a step is held to it
  const MIB = 2 ** 20
  const stepAnnotation = (at: string, bottomMi: number, floorMi: number) => ({ 'peat.zabaca.com/memory-step': JSON.stringify({ at, bottom: bottomMi * MIB, requestFloor: floorMi * MIB }) })
  /** What the node's kubelet says of the compute pod: the memory its sessions and queries hold. */
  let machineFree = 64 * 2 ** 30
  const kubeletSays = (workingMi: number) => {
    kubelet = async () => ({ node: { memory: { availableBytes: machineFree } }, pods: [{ podRef: { name: 'compute-orders-x', namespace: cns }, containers: [{ name: 'compute', memory: { workingSetBytes: workingMi * MIB } }] }] })
  }
  /** The text compute_ctl gives at /autoscaling_metrics when the database has read `readMi` MiB in the last 15 minutes. */
  const metrics = (readMi: number) => `# TYPE lfc_approximate_working_set_size_windows gauge\nlfc_approximate_working_set_size_windows{duration_seconds="60"} 10\nlfc_approximate_working_set_size_windows{duration_seconds="900"} ${(readMi * MIB) / 8192}\n`
  let readMi: number | null = null
  const scaling = (min: string, max: string) => { const o = api.get('peat.zabaca.com/v1alpha1', 'databases', 'peat-db', 'orders'); api.put({ ...o, spec: { autoscale: { min, max } } }) }
  const statusOfOrders = () => api.get('peat.zabaca.com/v1alpha1', 'databases', 'peat-db', 'orders').status
  const resizeCalls = () => api.calls.filter((c) => c.startsWith('PATCH') && c.endsWith('/resize'))
  beforeEach(() => {
    // the node has an address (the loop keeps one for a minute, so a test that comes after one without it would not see it), and its kubelet answers nothing unless a test has it say something
    api.put({ apiVersion: 'v1', kind: 'Node', metadata: { name: 'machine-1' }, status: { addresses: [{ type: 'InternalIP', address: '192.0.2.50' }] } })
    kubelet = async () => { throw new Error('no network in this test') }; readMi = null; machineFree = 64 * 2 ** 30
    const wrapped = globalThis.fetch
    globalThis.fetch = (async (url: string | URL | Request, init?: RequestInit) => {
      if (String(url).includes(':3080/autoscaling_metrics')) return readMi === null ? new Response('no', { status: 500 }) : new Response(metrics(readMi))
      return wrapped(url as any, init)
    }) as unknown as typeof fetch
  })
  /** A pass of the size loop, with the read of the compute's metrics, which the loop asks for in the background, let to land first. */
  const passReading = async () => { await pass(); await new Promise((res) => setTimeout(res, 20)) }

  test('a database that reads more than its limit holds grows though its sessions hold little: the data it read counts as much as what its sessions hold', async () => {
    scaling('512Mi', '4Gi')
    podOf('512Mi', { annotations: stepAnnotation('2026-12-12T00:00:00.000Z', 0, 0) })
    kubeletSays(100)
    readMi = 768
    await passReading() // the first pass only asks the compute what it has read
    expect(resizeCalls()).toEqual([])
    const lines = await pass()
    expect(resizeCalls()).toHaveLength(1)
    expect(lines.some((l) => l.includes('grown from 512Mi to 768Mi: the data it read in 15 minutes was 150% of its limit'))).toBe(true)
    expect(statusOfOrders().scaled).toBe('grown from 512Mi to 768Mi: the data it read in 15 minutes was 150% of its limit')
  })

  test('the same database reading little stays where it is, and one whose compute gives no answer is sized by its sessions alone', async () => {
    scaling('512Mi', '4Gi')
    podOf('512Mi', { annotations: stepAnnotation('2026-12-12T00:00:00.000Z', 0, 0) })
    kubeletSays(100)
    readMi = 100
    await passReading(); await pass()
    expect(resizeCalls()).toEqual([])
    readMi = null // compute_ctl answers 500: nothing counted
    podOf('512Mi', { annotations: stepAnnotation('2026-12-12T00:00:00.000Z', 0, 0) })
    await passReading(); await pass()
    expect(resizeCalls()).toEqual([])
  })

  test('a compute started in a step above the first keeps the request it asked for: its Database\'s own smaller one is never put back by the loop', async () => {
    const o = api.get('peat.zabaca.com/v1alpha1', 'databases', 'peat-db', 'orders')
    api.put({ ...o, spec: { memory: { limit: '6Gi' } } })
    // a fixed 6 GiB compute started in the step of 4 to 16 GiB: it asks its machine for 2 GiB, whatever the platform's request is
    const mark = stepAnnotation('2026-12-12T00:00:00.000Z', 4096, 2048)
    api.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: 'compute-orders-x', namespace: cns, labels: { app: 'peat-compute', compute: 'orders' }, uid: `pod-uid-${++uids}`, annotations: mark }, spec: { nodeName: 'machine-1', containers: [{ name: 'compute', resources: { requests: { memory: '2048Mi' }, limits: { memory: '6Gi' } } }] }, status: { phase: 'Running', podIP: POD_IP, conditions: [{ type: 'Ready', status: 'True' }], containerStatuses: [{ name: 'compute', resources: { requests: { memory: '2048Mi' }, limits: { memory: '6Gi' } } }] } })
    await pass()
    expect(resizeCalls()).toEqual([])
    // a compute with no step (started before steps) is as it was: the platform's request is what its Database asks for
    api.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: 'compute-orders-x', namespace: cns, labels: { app: 'peat-compute', compute: 'orders' }, uid: `pod-uid-${++uids}` }, spec: { nodeName: 'machine-1', containers: [{ name: 'compute', resources: { requests: { memory: '2048Mi' }, limits: { memory: '6Gi' } } }] }, status: { phase: 'Running', podIP: POD_IP, conditions: [{ type: 'Ready', status: 'True' }], containerStatuses: [{ name: 'compute', resources: { requests: { memory: '2048Mi' }, limits: { memory: '6Gi' } } }] } })
    await pass()
    expect(resizeCalls()).toHaveLength(1)
  })

  /** Passes a minute of the loop's clock apart, as the loop's are (every 5 s, here fewer: a reading more than a minute after the last starts the history again). */
  const heldRun = async (minutes: number, workingMi: (minute: number) => number) => {
    const real = Date.now
    let clock = real()
    Date.now = () => clock
    try {
      const log = console.log
      console.log = () => {}
      try { for (let m = 0; m <= minutes; m++) { kubeletSays(workingMi(m)); await sizes.reconcileSizes(); await new Promise((res) => setTimeout(res, 3)); clock += 60_000 } } finally { console.log = log }
    } finally { Date.now = real }
  }

  test('the most memory a compute needs for 15 minutes in a row is kept in its Database\'s status once it rises, and nothing for a shorter time or a stale record', async () => {
    const at = '2026-12-12T01:00:00.000Z'
    scaling('512Mi', '8Gi')
    const o = api.get('peat.zabaca.com/v1alpha1', 'databases', 'peat-db', 'orders')
    api.put({ ...o, status: { ...o.status, step: { bottom: '0Mi', top: '1024Mi', sharedBuffers: '128MB', maxConnections: 100, cache: '8192Mi', request: '512Mi', because: 'its least', at } } })
    podOf('1Gi', { annotations: stepAnnotation(at, 0, 0) })
    // 12 minutes at 700 MiB, then more: not yet 15 in a row at one level
    await heldRun(12, () => 700)
    expect(statusOfOrders().step.held).toBeUndefined()
    // 16 minutes in all, a dip at the start (500 MiB) that is out of the window by the end: the most held for 15 in a row is 700 MiB, kept in 64 MiB units
    podOf('1Gi', { annotations: stepAnnotation(at, 0, 0) }) // another pod: its readings are its own
    await heldRun(16, (m) => (m < 1 ? 500 : 700))
    expect(statusOfOrders().step.held).toBe('704Mi')
    expect(statusOfOrders().step.heldAt).toBe(at)
    // a pod whose mark is not the one the status describes (a start since) writes nothing
    const fresh = api.get('peat.zabaca.com/v1alpha1', 'databases', 'peat-db', 'orders')
    api.put({ ...fresh, status: { ...fresh.status, step: { ...fresh.status.step, held: undefined, at: '2026-12-12T09:00:00.000Z' } } })
    podOf('1Gi', { annotations: stepAnnotation(at, 0, 0) })
    await heldRun(16, () => 900)
    expect(statusOfOrders().step.held).toBeUndefined()
  })

  const AT = '2026-12-12T01:00:00.000Z'
  const withStep = (step: Record<string, unknown>) => { const o = api.get('peat.zabaca.com/v1alpha1', 'databases', 'peat-db', 'orders'); api.put({ ...o, status: { ...o.status, step: { bottom: '0Mi', top: '1024Mi', sharedBuffers: '128MB', maxConnections: 100, cache: '8192Mi', request: '512Mi', because: 'its least', at: AT, ...step } } }) }
  const notReady = () => { const p = api.get('v1', 'pods', cns, 'compute-orders-x'); api.put({ ...p, status: { ...p.status, conditions: [{ type: 'Ready', status: 'False' }] } }) }

  test('what a compute held never passes the limit it had: a scan that holds the read estimate at 20 GiB records the memory the compute had, no more', async () => {
    scaling('512Mi', '64Gi')
    withStep({})
    podOf('1Gi', { annotations: stepAnnotation(AT, 0, 0) })
    readMi = 20 * 1024
    machineFree = 0 // its machine has no room to grow it: the limit stays where it is
    await heldRun(16, () => 100)
    expect(statusOfOrders().step.held).toBe('1024Mi')
  })

  test('the last period\'s held is kept through a start and cleared once the new compute is Ready, never before: a start that fails does not lose it', async () => {
    scaling('512Mi', '64Gi')
    withStep({ held: '5120Mi', heldAt: '2026-12-11T00:00:00.000Z' })
    podOf('1Gi', { annotations: stepAnnotation(AT, 0, 0) })
    notReady()
    kubeletSays(100)
    await pass()
    expect(statusOfOrders().step.held).toBe('5120Mi') // not Ready: the start may still fail
    podOf('1Gi', { annotations: stepAnnotation(AT, 0, 0) })
    await pass()
    expect(statusOfOrders().step.held).toBeUndefined() // Ready: the start read it, this period's takes its place
    expect(statusOfOrders().step.heldAt).toBeUndefined()
    // a held written in this period is not the last one's: it stays
    withStep({ held: '2048Mi', heldAt: AT })
    await pass()
    expect(statusOfOrders().step.held).toBe('2048Mi')
  })

  const podAt = (limit: string, request: string, annotations: Record<string, string>) => api.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: 'compute-orders-x', namespace: cns, labels: { app: 'peat-compute', compute: 'orders' }, uid: `pod-uid-${++uids}`, annotations }, spec: { nodeName: 'machine-1', containers: [{ name: 'compute', resources: { requests: { memory: request }, limits: { memory: limit } } }] }, status: { phase: 'Running', podIP: POD_IP, conditions: [{ type: 'Ready', status: 'True' }], containerStatuses: [{ name: 'compute', resources: { requests: { memory: request }, limits: { memory: limit } } }] } })

  test('a fixed size lowered below the step its compute started in is held until the next start, and the status says so; within the step it is applied', async () => {
    const o = api.get('peat.zabaca.com/v1alpha1', 'databases', 'peat-db', 'orders')
    api.put({ ...o, spec: { memory: { limit: '6Gi' } } })
    podAt('6Gi', '2048Mi', stepAnnotation(AT, 4096, 2048)) // started in the step of 4 to 16 GiB, with its 1 GiB buffer
    api.put({ ...api.get('peat.zabaca.com/v1alpha1', 'databases', 'peat-db', 'orders'), spec: { memory: { limit: '1Gi' } } })
    await pass()
    expect(resizeCalls()).toEqual([])
    expect(statusOfOrders().resize).toBe('its new size (1Gi) is below the memory step it started in (4096Mi, where its buffer would not fit): it takes the size at its next start (peat stop puts a database that never idles to sleep now)')
    // within its step: applied as ever
    api.put({ ...api.get('peat.zabaca.com/v1alpha1', 'databases', 'peat-db', 'orders'), spec: { memory: { limit: '5Gi' } } })
    ;(await import('../src/control/db-records')).forgetDbs() // the loop reads the objects through a cache of a few seconds
    await pass()
    expect(resizeCalls()).toHaveLength(1)
  })

  test('an autoscaled compute whose most is lowered below the step it started in stays at the step\'s bottom until the next start, and the status says so', async () => {
    withStep({ bottom: '4096Mi', top: '16384Mi' })
    scaling('512Mi', '1Gi')
    podAt('4Gi', '2048Mi', stepAnnotation(AT, 4096, 2048))
    kubeletSays(100)
    await pass()
    expect(resizeCalls()).toEqual([])
    expect(statusOfOrders().resize).toBe('its most (1024Mi) is below the memory step it started in: it stays at least 4096Mi until its next start (peat stop puts a database that never idles to sleep now)')
  })

  test('the data a compute read counts only for a compute that started in a step: an older compute is sized by its sessions as ever, so an upgrade resizes no running one', async () => {
    scaling('512Mi', '4Gi')
    podOf('512Mi') // no step annotation: started before steps
    kubeletSays(100)
    readMi = 2048
    await passReading(); await pass()
    expect(resizeCalls()).toEqual([])
  })

  test('a reading of what a compute read is dropped once it is older than a few minutes', async () => {
    const pod = podOf('512Mi', { annotations: stepAnnotation(AT, 0, 0) })
    const real = Date.now
    let clock = real()
    Date.now = () => clock
    try {
      readMi = 768
      sizes.readsOf(pod); await new Promise((res) => setTimeout(res, 20))
      expect(sizes.readsOf(pod)).toBe(768 * MIB)
      readMi = null // the compute answers no more
      clock += 61_000
      sizes.readsOf(pod); await new Promise((res) => setTimeout(res, 20))
      expect(sizes.readsOf(pod)).toBe(768 * MIB) // a minute old: still the last answer
      clock += 4 * 60_000
      sizes.readsOf(pod); await new Promise((res) => setTimeout(res, 20))
      expect(sizes.readsOf(pod)).toBeUndefined() // five minutes old: nothing
    } finally { Date.now = real }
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

// ---- the Database objects as they are held between lists (db-records.ts)
describe('the records held, through the writes a storm makes', () => {
  const G = 'peat.zabaca.com/v1alpha1'
  const object = (name: string, namespace = 'peat-db', status: Record<string, unknown> | null = {}) => api.put({ apiVersion: G, kind: 'Database', metadata: { name, namespace }, status: status === null ? { phase: 'Failed' } : { tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), pgVersion: 19, phase: 'Ready', record: { mode: 'primary', root: true, port: 15010 }, ...status } })
  const lists = () => api.calls.filter((c) => c === 'GET /apis/peat.zabaca.com/v1alpha1/databases').length
  let records: typeof import('../src/control/db-records')
  beforeEach(async () => {
    records = await import('../src/control/db-records')
    records.forgetDbs()
    api = new FakeKube()
    object('orders'); object('lake')
  })
  /** Every list of the Database objects is taken when asked and answered only when `release` is called: a list on its way. */
  const slowList = () => {
    let release = () => {}
    const gate = new Promise<void>((res) => { release = res })
    const request = api.request.bind(api)
    api.request = async (method, path, body, contentType) => {
      const answer = await request(method, path, body, contentType)
      if (method === 'GET' && path.endsWith('/databases')) await gate
      return answer
    }
    return release
  }

  test('a status write is seen by the next read, and no Database is read again for it: a database closed a moment ago reads closed', async () => {
    expect((await records.getDb('orders'))?.closed).toBe(false)
    api.calls.length = 0
    await records.patchDbStatus('peat-db', 'orders', { phase: 'Closed' })
    await records.patchDbStatus('peat-db', 'lake', { awake: true })
    expect((await records.getDb('orders'))?.closed).toBe(true)
    expect((await records.listDbs()).find((d) => d.name === 'orders')?.closed).toBe(true)
    expect((await records.dbObject('lake'))?.status.awake).toBe(true)
    expect(lists()).toBe(0)
  })
  test('a timeline written is the one read next', async () => {
    await records.getDb('orders')
    await records.patchDbStatus('peat-db', 'orders', { timeline: 'c'.repeat(32) })
    expect((await records.getDb('orders'))?.timeline).toBe('c'.repeat(32))
  })
  test('a write made while the list is on its way is in it for whoever asks after the write, with no second list', async () => {
    const release = slowList()
    const before = records.getDb('orders')
    await new Promise((res) => setTimeout(res, 5))
    await records.patchDbStatus('peat-db', 'orders', { phase: 'Closed' })
    const after = records.getDb('orders')
    release()
    expect((await after)?.closed).toBe(true)
    await before
    expect(lists()).toBe(1)
  })
  test('a list that holds a later version than the write keeps it', async () => {
    const request = api.request.bind(api)
    let release = () => {}
    const gate = new Promise<void>((res) => { release = res })
    // the write is made, another writer writes after it, then the list is taken, and only then does this layer get its write's answer
    api.request = async (method, path, body, contentType) => {
      const answer = await request(method, path, body, contentType)
      if (method === 'PATCH') await gate
      return answer
    }
    const write = records.patchDbStatus('peat-db', 'orders', { message: 'ours' })
    await new Promise((res) => setTimeout(res, 5))
    await request('PATCH', `/apis/${G}/namespaces/peat-db/databases/orders/status`, { status: { message: 'theirs, later' } }, 'application/merge-patch+json')
    const list = records.dbObjects()
    await list
    release()
    await write
    expect((await records.dbObject('orders'))?.status.message).toBe('theirs, later')
  })
  test('a write of an object the list does not hold, and a write that was refused, have the objects read again', async () => {
    await records.getDb('orders')
    object('new')
    await records.patchDbStatus('peat-db', 'new', { awake: true })
    expect((await records.getDb('new'))?.name).toBe('new')
    api.calls.length = 0
    api.forcedOnce.set(`PATCH /apis/${G}/namespaces/peat-db/databases/orders/status`, { status: 409, json: { message: 'the object has been modified' } })
    await records.patchDbStatus('peat-db', 'orders', { awake: true })
    await records.getDb('orders')
    expect(lists()).toBe(1)
  })
  test('a name is the database that holds its record, not an object another namespace made under it and was refused', async () => {
    api = new FakeKube()
    records.forgetDbs()
    object('orders', 'other', null); object('orders', 'peat-db')
    expect((await records.getDb('orders'))?.namespace).toBe('peat-db')
    expect((await records.dbObject('orders'))?.metadata.namespace).toBe('peat-db')
  })
  test('an object that gains its record by a write is found by name', async () => {
    object('making', 'peat-db', null)
    expect(await records.getDb('making')).toBeNull()
    await records.patchDbStatus('peat-db', 'making', { tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), record: { mode: 'primary', root: true, port: 15011 } })
    expect((await records.getDb('making'))?.port).toBe(15011)
  })
  const path = (name: string) => `/apis/${G}/namespaces/peat-db/databases/${name}`
  /** A write of the status by someone else: not this layer's, so nothing held hears of it. */
  const elsewhere = (name: string, status: Record<string, unknown>) => api.request('PATCH', `${path(name)}/status`, { status }, 'application/merge-patch+json')

  test('a list that fails is let through: the writes queued behind it start none of their own, and the next read lists once', async () => {
    let refusing = true, asked = 0
    let release = () => {}
    const gate = new Promise<void>((res) => { release = res })
    const request = api.request.bind(api)
    api.request = async (method, at, body, contentType) => {
      if (method === 'GET' && at.endsWith('/databases')) {
        asked++
        if (refusing) { await gate; return { status: 429, json: { message: 'too many requests' } } }
      }
      return request(method, at, body, contentType)
    }
    const first = records.getDb('orders').then(() => 'read', () => 'refused')
    await new Promise((res) => setTimeout(res, 5))
    for (let i = 0; i < 40; i++) await records.patchDbStatus('peat-db', 'orders', { message: `write ${i}` })
    const queued = records.getDb('orders').then(() => 'read', () => 'refused')
    release()
    expect(await first).toBe('refused')
    expect(await queued).toBe('refused')
    await new Promise((res) => setTimeout(res, 20))
    expect(asked).toBe(1)
    refusing = false
    expect((await records.dbObject('orders'))?.status.message).toBe('write 39')
    expect(asked).toBe(2)
  })
  test('what is held is read again once it is a second old, and a write of this layer\'s does not make it younger', async () => {
    const t0 = 1_900_000_000_000
    try {
      setSystemTime(new Date(t0))
      await records.getDb('orders')
      await elsewhere('orders', { phase: 'Closed' })
      api.calls.length = 0
      setSystemTime(new Date(t0 + 900))
      await records.patchDbStatus('peat-db', 'lake', { awake: true })
      expect((await records.getDb('orders'))?.closed).toBe(false)
      expect(lists()).toBe(0)
      setSystemTime(new Date(t0 + 1000))
      expect((await records.getDb('orders'))?.closed).toBe(true)
      expect(lists()).toBe(1)
    } finally { setSystemTime() }
  })
  test('a write answered by another object of the same name (made again meanwhile) has the objects read again', async () => {
    await records.getDb('orders')
    object('orders') // deleted and made again by someone else: another uid
    api.calls.length = 0
    await records.patchDbStatus('peat-db', 'orders', { awake: true })
    await records.getDb('orders')
    expect(lists()).toBe(1)
  })
})

// ---- a start writes the compute's spec: its buffer and the cache it starts with
describe('startCompute: the stored spec a new compute is started from', () => {
  let platformNs = ''
  beforeAll(async () => { platformNs = (await import('../src/control/config')).NS })
  const tenant = 'c'.repeat(32), timeline = 'd'.repeat(32)
  const stored = (name: string) => JSON.parse(Buffer.from(api.get('v1', 'secrets', cns, `compute-${name}`).data['config.json'], 'base64').toString()).spec.cluster.postgresql_conf as string
  const database = (name: string, annotations: Record<string, string>, memory?: { limit: string }, more: { spec?: Record<string, unknown>; status?: Record<string, unknown> } = {}) => {
    const spec = { ...(memory ? { memory } : {}), ...(more.spec ?? {}) }
    api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name, namespace: 'peat-db', annotations }, ...(Object.keys(spec).length ? { spec } : {}), status: { tenant, timeline, pgVersion: 19, createdAt: new Date(Date.now() - 3_600_000).toISOString(), record: { mode: 'primary', root: true, port: 15011 }, ...(more.status ?? {}) } })
    // its certificate is there and not about to expire, so that the start does not sign one (that needs the platform's authority mounted)
    const leaf = newLeaf(newCa(), [`${name}.peat-db.svc`])
    api.put({ apiVersion: 'v1', kind: 'Secret', type: 'kubernetes.io/tls', metadata: { name: `tls-${name}`, namespace: cns }, data: { 'tls.crt': Buffer.from(leaf.certPem).toString('base64'), 'tls.key': Buffer.from(leaf.keyPem).toString('base64') } })
    api.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: `db-${name}-login`, namespace: platformNs }, data: { password: Buffer.from('s3cret').toString('base64') } })
  }
  const start = async (name: string) => {
    const { forgetDbs, getDb } = await import('../src/control/db-records')
    const { startCompute } = await import('../src/control/database')
    forgetDbs() // the test made the object itself, a moment ago: not a write of the layer's, so the list it holds may not have it yet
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

  test('a database is started with its step\'s buffer and a cache in use as large as its memory; a drill\'s database with the buffer it names; neither marks a compute that is no drill\'s', async () => {
    const { CACHE_FOLLOWS_MARK: mark } = await import('../src/usage')
    database('orders', { 'peat.zabaca.com/drill-shared-buffers': '1024MB' }, { limit: '2Gi' }) // the annotation is no drill's: it is not honoured
    database('drill-buffers', { 'peat.zabaca.com/drill': 'true', 'peat.zabaca.com/drill-shared-buffers': '1024MB' }, { limit: '4Gi' })
    database('plain', {}, undefined)
    for (const n of ['orders', 'drill-buffers', 'plain']) await start(n)
    const orders = stored('orders'), drill = stored('drill-buffers'), plain = stored('plain')
    // 2 GiB is in the step of 1 to 2 GiB: a quarter of its bottom, 256MB, and 100 connections for each GiB it may use; the platform's own 1 GiB is in the first step, today's 128MB and 100
    expect(orders).toContain('shared_buffers=256MB\n')
    expect(orders).toContain('max_connections=200\n')
    expect(orders).not.toContain('shared_buffers=1024MB')
    expect(drill).toContain('shared_buffers=1024MB\n')
    expect(drill).not.toContain('shared_buffers=128MB')
    expect(plain).toContain('shared_buffers=128MB\n')
    expect(plain).toContain('max_connections=100\n')
    // the cache: its largest is the database's step's top for a fixed size, the size in use the memory the database asks for (the platform's own memory when it asks for none)
    expect(orders).toContain(`${mark}\n`)
    expect(orders).toMatch(/neon\.max_file_cache_size=2048MB\nneon\.file_cache_size_limit=2048MB\n/)
    expect(drill).toMatch(/neon\.max_file_cache_size=4096MB\nneon\.file_cache_size_limit=4096MB\n/)
    expect(plain).toMatch(/neon\.max_file_cache_size=1024MB\nneon\.file_cache_size_limit=1024MB\n/)
    // and the Deployment each was made with has that memory
    expect(api.get('apps/v1', 'deployments', cns, 'compute-orders').spec.template.spec.containers[0].resources.limits.memory).toBe('2Gi')
  })

  const podSpec = (name: string) => api.get('apps/v1', 'deployments', cns, `compute-${name}`).spec.template
  const statusOf = (name: string) => api.get('peat.zabaca.com/v1alpha1', 'databases', 'peat-db', name).status
  const stepMark = (name: string) => JSON.parse(podSpec(name).metadata.annotations['peat.zabaca.com/memory-step'])

  test('a database up to 1 GiB, fixed or autoscaled, is started with exactly the settings every compute had: 128MB, 100 connections, the request it had; its cache may be as large as its most', async () => {
    database('small', {}, undefined, { spec: { autoscale: { min: '256Mi', max: '8Gi' } } })
    database('fixed', {}, { limit: '768Mi' })
    await start('small'); await start('fixed')
    for (const n of ['small', 'fixed']) {
      expect(stored(n), n).toContain('shared_buffers=128MB\n')
      expect(stored(n), n).toContain('max_connections=100\n')
      expect(stepMark(n).requestFloor, n).toBe(0)
    }
    // autoscaled: its least is its start, its request lowered to it; the cache may grow to its most
    expect(podSpec('small').spec.containers[0].resources).toMatchObject({ requests: { memory: '256Mi' }, limits: { memory: '256Mi' } })
    expect(stored('small')).toMatch(/neon\.max_file_cache_size=8192MB\nneon\.file_cache_size_limit=256MB\n/)
    // fixed: the memory it asks for is the one it has, request untouched
    expect(podSpec('fixed').spec.containers[0].resources).toMatchObject({ requests: { memory: '512Mi' }, limits: { memory: '768Mi' } })
    expect(stored('fixed')).toMatch(/neon\.max_file_cache_size=1024MB\nneon\.file_cache_size_limit=768MB\n/)
    // what it started in is in its status, not its spec
    expect(statusOf('small').step).toMatchObject({ bottom: '0Mi', top: '1024Mi', sharedBuffers: '128MB', maxConnections: 100, cache: '8192Mi' })
    expect(api.get('peat.zabaca.com/v1alpha1', 'databases', 'peat-db', 'small').spec).toEqual({ autoscale: { min: '256Mi', max: '8Gi' } })
  })

  test('a compute\'s disk, as its pod template states it: the cache volume twice the cache, the data volume the scratch and the log\'s room, and a request for the disk (never a limit) of the cache at its start and the log\'s share', async () => {
    database('plain', {}, undefined)
    database('fixed', {}, { limit: '768Mi' })
    database('small', {}, undefined, { spec: { autoscale: { min: '256Mi', max: '8Gi' } } })
    database('big', {}, undefined, { spec: { autoscale: { min: '4Gi', max: '16Gi' } } })
    for (const n of ['plain', 'fixed', 'small', 'big']) await start(n)
    const disk = (n: string) => {
      const s = podSpec(n).spec
      return { cache: s.volumes.find((v: any) => v.name === 'cache').emptyDir, pgdata: s.volumes.find((v: any) => v.name === 'pgdata').emptyDir, resources: s.containers[0].resources }
    }
    // the platform's own 1 GiB compute (the one the release-day loads evicted): cache 1024 MiB on 2048, 2 GiB of scratch and 2 GiB of log on 4096; it asks 1024 + 1024
    expect(disk('plain')).toEqual({ cache: { sizeLimit: '2048Mi' }, pgdata: { sizeLimit: '4096Mi' }, resources: { requests: { cpu: '250m', memory: '512Mi', 'ephemeral-storage': '2048Mi' }, limits: { memory: '1Gi' } } })
    // the cache at its start is the memory it starts with: 768 + 1024
    expect(disk('fixed').resources.requests['ephemeral-storage']).toBe('1792Mi')
    expect(disk('fixed').cache.sizeLimit).toBe('2048Mi') // its ceiling is its step's top, 1 GiB
    // an autoscaled one is started small and its cache may grow to its most: the volume is made for the most, the request is the start's
    expect(disk('small').cache.sizeLimit).toBe('16384Mi')
    expect(disk('small').resources.requests['ephemeral-storage']).toBe('1280Mi')
    expect(disk('big').cache.sizeLimit).toBe('32768Mi')
    expect(disk('big').resources.requests['ephemeral-storage']).toBe('5120Mi') // 4096 + 1024
    // the scratch does not grow with the memory: it is the temporary files' room and the log's, whatever the size
    for (const n of ['plain', 'fixed', 'small', 'big']) expect(disk(n).pgdata.sizeLimit, n).toBe('4096Mi')
    // no limit on the pod's own disk: it would evict for the logs and the container's writes too
    for (const n of ['plain', 'fixed', 'small', 'big']) expect(disk(n).resources.limits, n).toEqual({ memory: expect.any(String) })
  })

  test('a compute\'s /dev/shm is a memory-backed volume of half its limit (less, where the limit has little room after the buffer), the Database\'s own setting wins, and the container mounts it', async () => {
    database('plain', {}, undefined)
    database('fixed', {}, { limit: '3Gi' })
    database('small', {}, undefined, { spec: { autoscale: { min: '256Mi', max: '8Gi' } } })
    database('own', {}, { limit: '2Gi' }, { spec: { shm: '300Mi' } })
    database('pct', {}, { limit: '2Gi' }, { spec: { shm: '25%' } })
    for (const n of ['plain', 'fixed', 'small', 'own', 'pct']) await start(n)
    const shm = (n: string) => {
      const s = podSpec(n).spec
      return { volume: s.volumes.find((v: any) => v.name === 'shm'), mount: s.containers[0].volumeMounts.find((m: any) => m.name === 'shm') }
    }
    expect(shm('plain')).toEqual({ volume: { name: 'shm', emptyDir: { medium: 'Memory', sizeLimit: '512Mi' } }, mount: { name: 'shm', mountPath: '/dev/shm' } })
    expect(shm('fixed').volume.emptyDir).toEqual({ medium: 'Memory', sizeLimit: '1536Mi' })
    expect(shm('small').volume.emptyDir).toEqual({ medium: 'Memory', sizeLimit: '64Mi' }) // 256Mi: no room beside the buffer, the container's own 64Mi
    expect(shm('own').volume.emptyDir).toEqual({ medium: 'Memory', sizeLimit: '300Mi' })
    expect(shm('pct').volume.emptyDir).toEqual({ medium: 'Memory', sizeLimit: '512Mi' })
    // the pod's memory is what the volume's pages are charged to: the pod asks for no more memory because of it
    expect(podSpec('plain').spec.containers[0].resources).toMatchObject({ requests: { memory: '512Mi' }, limits: { memory: '1Gi' } })
  })

  test('a compute started with no cache has no cache volume and asks the log\'s share of disk alone', async () => {
    database('plain', {}, undefined)
    const { getDb } = await import('../src/control/db-records')
    const { computePodTemplate } = await import('../src/control/compute')
    const d = (await getDb('plain'))!
    const template = computePodTemplate(d, { memory: { request: '512Mi', limit: '1Gi' }, autoscaled: false, cacheMb: 0, shmMi: 512, mark: { at: 'x', bottom: 0, top: 2 ** 30, requestFloor: 0 } as any })
    const volumes: any[] = template.spec.volumes
    expect(volumes.map((v) => v.name)).not.toContain('cache')
    expect(volumes.find((v) => v.name === 'pgdata')?.emptyDir.sizeLimit).toBe('4096Mi')
    expect((template.spec.containers[0]!.resources.requests as Record<string, string>)['ephemeral-storage']).toBe('1024Mi')
  })

  test('an autoscaled database whose range is inside one step starts with that step\'s settings, at no less than its bottom', async () => {
    database('mid', {}, undefined, { spec: { autoscale: { min: '3Gi', max: '4Gi' } } })
    await start('mid')
    // 3 to 4 GiB is inside the step of 2 to 4 GiB: 512MB of buffer, 400 connections (100 for each GiB of its most); it asks its machine for at least 1024Mi, which is under its 3Gi least
    expect(stored('mid')).toContain('shared_buffers=512MB\n')
    expect(stored('mid')).toContain('max_connections=400\n')
    expect(stored('mid')).toMatch(/neon\.max_file_cache_size=4096MB\nneon\.file_cache_size_limit=3072MB\n/)
    expect(statusOf('mid').step).toMatchObject({ bottom: '2048Mi', top: '4096Mi', sharedBuffers: '512MB', maxConnections: 400, cache: '4096Mi' })
    expect(stepMark('mid')).toMatchObject({ bottom: 2048 * 2 ** 20, top: 4096 * 2 ** 20, requestFloor: 1024 * 2 ** 20 })
    expect(stepMark('mid').at).toBe(statusOf('mid').step.at)
  })

  test('a database that held more than a step\'s top for 15 minutes in its last awake period starts in the higher step: its bottom, its buffer, its connection limit, and a request of twice its buffer', async () => {
    database('grown', {}, undefined, { spec: { autoscale: { min: '512Mi', max: '64Gi' } }, status: { step: { held: '5120Mi', at: '2026-12-12T00:00:00.000Z' } } })
    await start('grown')
    // 5 GiB is in the step of 4 to 8 GiB: a 1 GiB buffer, 800 connections, a request of 2 GiB; it starts at the step's bottom, 4 GiB
    expect(stored('grown')).toContain('shared_buffers=1024MB\n')
    expect(stored('grown')).toContain('max_connections=800\n')
    expect(podSpec('grown').spec.containers[0].resources).toMatchObject({ requests: { memory: '2048Mi' }, limits: { memory: '4096Mi' } })
    expect(stored('grown')).toMatch(/neon\.max_file_cache_size=65536MB\nneon\.file_cache_size_limit=4096MB\n/)
    expect(podSpec('grown').spec.volumes.find((v: any) => v.name === 'cache').emptyDir.sizeLimit).toBe('131072Mi')
    expect(stepMark('grown')).toMatchObject({ bottom: 4 * 2 ** 30, requestFloor: 2 * 2 ** 30 })
    // the last period's reading is read at this start and left in the status until the new compute is Ready
    expect(statusOf('grown').step.held).toBe('5120Mi') // kept: the size loop clears it once the compute is Ready, so a start that fails does not lose it
    expect(statusOf('grown').step).toMatchObject({ bottom: '4096Mi', top: '8192Mi', sharedBuffers: '1024MB', maxConnections: 800, request: '2048Mi' })
  })

  test('a held memory outside its range is cut to the range: never a step past its most, never below its least', async () => {
    database('capped', {}, undefined, { spec: { autoscale: { min: '512Mi', max: '3Gi' } }, status: { step: { held: '40Gi' } } })
    database('floored', {}, undefined, { spec: { autoscale: { min: '5Gi', max: '9Gi' } }, status: { step: { held: '700Mi' } } })
    await start('capped'); await start('floored')
    expect(statusOf('capped').step).toMatchObject({ bottom: '2048Mi', top: '4096Mi', sharedBuffers: '512MB', maxConnections: 300 })
    expect(podSpec('capped').spec.containers[0].resources.limits.memory).toBe('2048Mi')
    expect(statusOf('floored').step).toMatchObject({ bottom: '4096Mi', top: '8192Mi', sharedBuffers: '1024MB', maxConnections: 800 })
    expect(podSpec('floored').spec.containers[0].resources.limits.memory).toBe('5120Mi')
  })

  test('a fixed size above a step\'s bottom is in that step whatever it held: a start never reads `held` for it', async () => {
    database('fixed-big', {}, { limit: '6Gi' }, { status: { step: { held: '100Mi' } } })
    await start('fixed-big')
    expect(stored('fixed-big')).toContain('shared_buffers=1024MB\n')
    expect(stored('fixed-big')).toContain('max_connections=600\n')
    // it asks its machine for at least 2 GiB: the platform's own 512Mi request is raised to it
    expect(podSpec('fixed-big').spec.containers[0].resources).toMatchObject({ requests: { memory: '2048Mi' }, limits: { memory: '6Gi' } })
    expect(stored('fixed-big')).toMatch(/neon\.max_file_cache_size=8192MB\nneon\.file_cache_size_limit=6144MB\n/)
  })
  test('a step no machine can place is not started in: the wake takes the step below, whatever the database held', async () => {
    const { sizeFor } = await import('../src/control/compute')
    const { PEAT_LABEL, PEAT_LABEL_VALUE } = await import('../src/control/config')
    database('wide', {}, undefined, { spec: { autoscale: { min: '512Mi', max: '64Gi' } }, status: { step: { held: '20480Mi' } } })
    // no machine is read: the step it held (16 to 32 GiB: a request of 8 GiB)
    expect((await sizeFor({ namespace: 'peat-db', name: 'wide' })).memory).toEqual({ request: '8192Mi', limit: '16384Mi' })
    // machines of 7 GiB: the step of 8 to 16 GiB, whose request is 4 GiB (the step above asks for 8 GiB)
    api.put({ apiVersion: 'v1', kind: 'Node', metadata: { name: 'm1', labels: { [PEAT_LABEL]: PEAT_LABEL_VALUE } }, status: { allocatable: { memory: '7340032Ki' } } })
    api.put({ apiVersion: 'v1', kind: 'Node', metadata: { name: 'm2', labels: { [PEAT_LABEL]: PEAT_LABEL_VALUE } }, status: { allocatable: { memory: '3670016Ki' } } })
    const plan = await sizeFor({ namespace: 'peat-db', name: 'wide' })
    expect(plan.memory).toEqual({ request: '4096Mi', limit: '8192Mi' })
    expect(plan.record.because).toContain('no machine can place the step above')
    // a machine that is not the platform's is not counted
    api.put({ apiVersion: 'v1', kind: 'Node', metadata: { name: 'other', labels: {} }, status: { allocatable: { memory: '67108864Ki' } } })
    expect((await sizeFor({ namespace: 'peat-db', name: 'wide' })).memory.limit).toBe('8192Mi')
  })

  test('a replica is started with at least its primary\'s connection limit', async () => {
    const { sizeFor } = await import('../src/control/compute')
    database('prim', {}, { limit: '6Gi' }, { status: { step: { maxConnections: 600 } } })
    database('rep', {}, undefined, { spec: { replicaOf: 'prim' } })
    database('rep-of-old', {}, undefined, { spec: { replicaOf: 'old' } })
    database('old', {}, undefined)
    expect((await sizeFor({ namespace: 'peat-db', name: 'rep' })).maxConnections).toBe(600)
    expect((await sizeFor({ namespace: 'peat-db', name: 'rep-of-old' })).maxConnections).toBe(100) // a primary from before steps has the platform's 100
    expect((await sizeFor({ namespace: 'peat-db', name: 'prim' })).maxConnections).toBe(600)
  })

  /**
   * A scheduler for the tests: a Deployment at one replica with no pod gets one, placed when the memory it asks for is no more than `free` bytes (the machine's room), else Pending and
   * Unschedulable as the real scheduler leaves it. Stopped by the returned function.
   */
  const scheduler = (free: number, why = '0/1 nodes are available: 1 Insufficient memory.') => {
    let n = 0
    const timer = setInterval(() => {
      for (const dep of api.all('deployments').filter((x) => x.metadata.namespace === cns)) {
        const name = dep.metadata.name.replace(/^compute-/, '')
        const live = api.all('pods').filter((p) => p.metadata.namespace === cns && p.metadata.labels?.compute === name)
        if (dep.spec.replicas !== 1 || live.length) continue
        const t = dep.spec.template
        const fits = (quantityBytes(t.spec.containers[0].resources.requests.memory) ?? 0) <= free
        api.put({
          apiVersion: 'v1', kind: 'Pod', metadata: { name: `${dep.metadata.name}-p${++n}`, namespace: cns, labels: t.metadata.labels, annotations: t.metadata.annotations },
          spec: { ...t.spec, ...(fits ? { nodeName: 'machine-1' } : {}) },
          status: fits ? { phase: 'Running', conditions: [] } : { phase: 'Pending', conditions: [{ type: 'PodScheduled', status: 'False', reason: 'Unschedulable', message: why }] },
        })
      }
    }, 40)
    return () => clearInterval(timer)
  }
  const wake = async (name: string) => {
    const { getDb } = await import('../src/control/db-records')
    const { startPlaced } = await import('../src/control/database')
    const d = (await getDb(name))!
    const log = console.log
    console.log = () => {}
    try { return await startPlaced(d, Date.now()) } finally { console.log = log }
  }

  test('a wake is not refused for the step: a database that held 5 GiB on a cluster with room for 1 GiB comes up one step down, in the same wake, and the status says so', async () => {
    database('busy', {}, undefined, { spec: { autoscale: { min: '512Mi', max: '64Gi' } }, status: { step: { held: '5120Mi' } } })
    const stop = scheduler(1024 * 2 ** 20)
    try {
      const r = await wake('busy')
      expect(r).toEqual({ pod: 'compute-busy' })
      // the step of 5 GiB (4 to 8 GiB) asks for 2 GiB: not placed; the step below (2 to 4 GiB) asks for 1024Mi and starts at 2 GiB
      expect(podSpec('busy').spec.containers[0].resources).toMatchObject({ requests: { memory: '1024Mi' }, limits: { memory: '2048Mi' } })
      expect(stored('busy')).toContain('shared_buffers=512MB\n')
      expect(statusOf('busy').step.bottom).toBe('2048Mi')
      expect(statusOf('busy').step.because).toBe('it held 5120Mi for 15 minutes in its last awake period; the step above could not be started for room, so this one')
      // the next start is capped too, until a compute started with the cap is Ready; the held is kept
      expect(statusOf('busy').step.cap).toBe(2)
      expect(statusOf('busy').step.held).toBe('5120Mi')
      // the pod the scheduler left Pending is gone, the placed one is there
      const pods = api.all('pods').filter((p) => p.metadata.labels?.compute === 'busy')
      expect(pods).toHaveLength(1)
      expect(pods[0].spec.nodeName).toBe('machine-1')
    } finally { stop() }
  })

  test('a wake that cannot be placed even in the first step is refused as it was: nothing is stepped down to a request that is no smaller', async () => {
    database('crowded', {}, undefined, { spec: { autoscale: { min: '512Mi', max: '64Gi' } } })
    const stop = scheduler(100 * 2 ** 20)
    try {
      const r = await wake('crowded')
      expect('refused' in r).toBe(true)
      expect(statusOf('crowded').step.cap).toBeUndefined()
    } finally { stop() }
    // a refusal comes at the end of the look (START_LOOK_S, read once at load), so the test waits past it
  }, 20000)

  test('a wake refused for a taint, not for memory, is not stepped down: a smaller step would be refused as well', async () => {
    database('tainted', {}, undefined, { spec: { autoscale: { min: '512Mi', max: '64Gi' } }, status: { step: { held: '5120Mi' } } })
    const stop = scheduler(100 * 2 ** 20, '0/1 nodes are available: 1 node(s) had untolerated taint {peat: only}. preemption: 0/1 nodes are available: 1 Preemption is not helpful for scheduling.')
    try {
      const r = await wake('tainted')
      expect('refused' in r).toBe(true)
      expect(statusOf('tainted').step.cap).toBeUndefined()
    } finally { stop() }
  }, 20000)

  const everyCompute = () => api.calls.filter((c) => c === `GET /api/v1/namespaces/${cns}/pods?labelSelector=app%3Dpeat-compute`).length

  test('a wake whose pod is placed reads that database\'s own pods and never every compute: a storm of N wakes would else list N pods N times', async () => {
    database('placed', {}, undefined)
    const stop = scheduler(64 * 2 ** 30)
    try {
      api.calls.length = 0
      expect(await wake('placed')).toEqual({ pod: 'compute-placed' })
      expect(everyCompute()).toBe(0)
    } finally { stop() }
  })

  test('a wake whose pod cannot be placed reads every compute, and is not refused while another\'s pod is on its way out', async () => {
    database('waits', {}, undefined)
    api.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: 'compute-other-x', namespace: cns, labels: { app: 'peat-compute', compute: 'other' }, deletionTimestamp: '2027-01-01T00:00:00Z' }, spec: { nodeName: 'machine-1' }, status: { phase: 'Running' } })
    const stop = scheduler(100 * 2 ** 20, '0/1 nodes are available: 1 node(s) had untolerated taint {peat: only}.')
    try {
      api.calls.length = 0
      expect(await wake('waits')).toEqual({ pod: 'compute-waits' })
      expect(everyCompute()).toBeGreaterThan(0)
    } finally { stop() }
  }, 20000)

  test('a wake is not stepped down while another\'s compute is on its way out, whose memory is about to be free: a pod the scheduler refused has every compute looked at', async () => {
    database('patient', {}, undefined, { spec: { autoscale: { min: '512Mi', max: '64Gi' } }, status: { step: { held: '5120Mi' } } })
    api.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: 'compute-other-x', namespace: cns, labels: { app: 'peat-compute', compute: 'other' }, deletionTimestamp: '2027-01-01T00:00:00Z' }, spec: { nodeName: 'machine-1' }, status: { phase: 'Running' } })
    const stop = scheduler(100 * 2 ** 20)
    try {
      expect(await wake('patient')).toEqual({ pod: 'compute-patient' })
      expect(statusOf('patient').step.cap).toBeUndefined()
      expect(podSpec('patient').spec.containers[0].resources.requests.memory).toBe('2048Mi')
    } finally { stop() }
  }, 20000)

  /** The database as this layer held it, then changed by someone else, then started. */
  const startedAfter = async (name: string, change: () => unknown) => {
    const { forgetDbs, getDb } = await import('../src/control/db-records')
    const { startCompute } = await import('../src/control/database')
    forgetDbs()
    const d = (await getDb(name))!
    await change()
    const log = console.log; console.log = () => {}
    try { return await startCompute(d) } finally { console.log = log }
  }
  const objectPath = (name: string) => `/apis/peat.zabaca.com/v1alpha1/namespaces/peat-db/databases/${name}`
  const deploymentOf = (name: string) => api.all('deployments').find((x) => x.metadata.name === `compute-${name}`)
  const removed = async (name: string, phase: string) => {
    const o = api.get('peat.zabaca.com/v1alpha1', 'databases', 'peat-db', name)
    api.put({ ...o, metadata: { ...o.metadata, deletionTimestamp: '2027-01-01T00:00:00Z' }, status: { ...o.status, phase } })
  }

  test('a database deleted elsewhere a moment ago is not started, and nothing is made for it', async () => {
    const { GoneDb } = await import('../src/control/database')
    database('gone', {}, undefined)
    await expect(startedAfter('gone', () => api.request('DELETE', objectPath('gone')))).rejects.toBeInstanceOf(GoneDb)
    database('leaving', {}, undefined)
    await expect(startedAfter('leaving', () => removed('leaving', 'Deleting'))).rejects.toBeInstanceOf(GoneDb)
    database('again', {}, undefined)
    await expect(startedAfter('again', () => api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'again', namespace: 'peat-db' } }))).rejects.toBeInstanceOf(GoneDb)
    expect([deploymentOf('gone'), deploymentOf('leaving'), deploymentOf('again')]).toEqual([undefined, undefined, undefined])
  })
  test('a deleted database that still waits for what was made from it to be deleted first is started as before', async () => {
    database('parent', {}, undefined)
    expect(await startedAfter('parent', () => removed('parent', 'Ready'))).toBe('compute-parent')
    expect(deploymentOf('parent').spec.replicas).toBe(1)
  })

  test('the next start is capped at the step below the one that could not be started, and a cap is the planner\'s only: the step of what the database held is taken once it is cleared', async () => {
    const { sizeFor } = await import('../src/control/compute')
    database('capped2', {}, undefined, { spec: { autoscale: { min: '512Mi', max: '64Gi' } }, status: { step: { held: '20480Mi', cap: 1 } } })
    expect((await sizeFor({ namespace: 'peat-db', name: 'capped2' })).step.step.index).toBe(1)
    expect((await sizeFor({ namespace: 'peat-db', name: 'capped2' }, { maxStep: 0 })).step.step.index).toBe(0)
    database('uncapped', {}, undefined, { spec: { autoscale: { min: '512Mi', max: '64Gi' } }, status: { step: { held: '20480Mi' } } })
    expect((await sizeFor({ namespace: 'peat-db', name: 'uncapped' })).step.step.index).toBe(5)
  })

  const pendingPod = (name: string, ageS: number, conditions: any[], more: Record<string, unknown> = {}) => {
    const dep = api.get('apps/v1', 'deployments', cns, `compute-${name}`)
    const t = dep.spec.template
    return api.put({
      apiVersion: 'v1', kind: 'Pod', metadata: { name: `compute-${name}-q`, namespace: cns, labels: t.metadata.labels, annotations: t.metadata.annotations, creationTimestamp: new Date(Date.now() - ageS * 1000).toISOString() },
      spec: t.spec, status: { phase: 'Pending', conditions, ...more },
    })
  }
  const unschedulable = [{ type: 'PodScheduled', status: 'False', reason: 'Unschedulable', message: '0/1 nodes are available: 1 Insufficient memory.' }]

  test('a pod that stays unplaced for 30 seconds in a step above the first is started again one step down, with the cap kept for the next start; a pod that served and lost Ready is not', async () => {
    const run = await import('../src/control/databases-run')
    database('waiting', {}, undefined, { spec: { autoscale: { min: '512Mi', max: '64Gi' } }, status: { step: { held: '5120Mi' } } })
    await start('waiting')
    expect(podSpec('waiting').spec.containers[0].resources.requests.memory).toBe('2048Mi')
    const objects = () => new Map([['waiting', api.get('peat.zabaca.com/v1alpha1', 'databases', 'peat-db', 'waiting')]])
    const quiet = async (f: () => Promise<void>) => { const log = console.log; console.log = () => {}; try { await f() } finally { console.log = log } }
    // 10 seconds unplaced: not yet
    pendingPod('waiting', 10, unschedulable)
    await quiet(() => run.stepDownStuck(api.all('pods').filter((p) => p.metadata.labels?.compute === 'waiting'), objects()))
    expect(podSpec('waiting').spec.containers[0].resources.requests.memory).toBe('2048Mi')
    // 60 seconds unplaced: started again one step down
    pendingPod('waiting', 60, unschedulable)
    await quiet(() => run.stepDownStuck(api.all('pods').filter((p) => p.metadata.labels?.compute === 'waiting'), objects()))
    expect(podSpec('waiting').spec.containers[0].resources).toMatchObject({ requests: { memory: '1024Mi' }, limits: { memory: '2048Mi' } })
    expect(statusOf('waiting').step.cap).toBe(2)
    expect(statusOf('waiting').step.because).toContain('could not be started for room')
    // a pod that was Ready and lost it is the stuck check's, not a step's: left alone however long
    // a pod unplaced for a taint (not memory) is not stepped down however long
    database('taint', {}, undefined, { spec: { autoscale: { min: '512Mi', max: '64Gi' } }, status: { step: { held: '5120Mi' } } })
    await start('taint')
    pendingPod('taint', 600, [{ type: 'PodScheduled', status: 'False', reason: 'Unschedulable', message: '0/1 nodes are available: 1 node(s) had untolerated taint {peat: only}.' }])
    await quiet(() => run.stepDownStuck(api.all('pods').filter((p) => p.metadata.labels?.compute === 'taint'), new Map([['taint', api.get('peat.zabaca.com/v1alpha1', 'databases', 'peat-db', 'taint')]])))
    expect(podSpec('taint').spec.containers[0].resources.requests.memory).toBe('2048Mi')
    expect(statusOf('taint').step.cap).toBeUndefined()
    // a placed pod that never becomes Ready (an image being pulled, a pageserver out of reach) is not stepped down however long
    database('pulling', {}, undefined, { spec: { autoscale: { min: '512Mi', max: '64Gi' } }, status: { step: { held: '5120Mi' } } })
    await start('pulling')
    pendingPod('pulling', 600, [{ type: 'PodScheduled', status: 'True' }, { type: 'Ready', status: 'False' }], { phase: 'Pending' })
    await quiet(() => run.stepDownStuck(api.all('pods').filter((p) => p.metadata.labels?.compute === 'pulling'), new Map([['pulling', api.get('peat.zabaca.com/v1alpha1', 'databases', 'peat-db', 'pulling')]])))
    expect(podSpec('pulling').spec.containers[0].resources.requests.memory).toBe('2048Mi')
    expect(statusOf('pulling').step.cap).toBeUndefined()
    // a pod that served and lost Ready is left alone however long
    database('served', {}, undefined, { spec: { autoscale: { min: '512Mi', max: '64Gi' } }, status: { step: { held: '5120Mi' } } })
    await start('served')
    pendingPod('served', 600, [{ type: 'Ready', status: 'False', lastTransitionTime: new Date(Date.now() - 200_000).toISOString() }], { podIP: '192.0.2.9' })
    const before = podSpec('served').spec.containers[0].resources.requests.memory
    await quiet(() => run.stepDownStuck(api.all('pods').filter((p) => p.metadata.labels?.compute === 'served'), new Map([['served', api.get('peat.zabaca.com/v1alpha1', 'databases', 'peat-db', 'served')]])))
    expect(podSpec('served').spec.containers[0].resources.requests.memory).toBe(before)
    expect(statusOf('served').step.cap).toBeUndefined()
  })

  test('a rollover\'s standby that the scheduler cannot place is the rollover\'s to judge: it is never the cause of a step down, which would stop the compute that serves and cut the database cold', async () => {
    const run = await import('../src/control/databases-run')
    database('rolled', {}, undefined, { spec: { autoscale: { min: '512Mi', max: '64Gi' } }, status: { step: { held: '5120Mi' } } })
    await start('rolled')
    const q = pendingPod('rolled', 120, unschedulable)
    api.put({ ...q, metadata: { ...q.metadata, labels: { ...q.metadata.labels, 'peat.zabaca.com/roll': 'r-aaaaaaaaaaaa' } } })
    const o = api.get('peat.zabaca.com/v1alpha1', 'databases', 'peat-db', 'rolled')
    api.put({ ...o, status: { ...o.status, rollover: { id: 'r-aaaaaaaaaaaa', phase: 'preparing', oldPod: 'compute-rolled-old', pods: ['compute-rolled-old'] } } })
    const quiet = async (f: () => Promise<void>) => { const log = console.log; console.log = () => {}; try { await f() } finally { console.log = log } }
    const depBefore = structuredClone(api.get('apps/v1', 'deployments', cns, 'compute-rolled').spec)
    await quiet(() => run.stepDownStuck(api.all('pods').filter((p) => p.metadata.labels?.compute === 'rolled'), new Map([['rolled', api.get('peat.zabaca.com/v1alpha1', 'databases', 'peat-db', 'rolled')]])))
    expect(api.get('apps/v1', 'deployments', cns, 'compute-rolled').spec).toEqual(depBefore)
    expect(statusOf('rolled').step.cap).toBeUndefined()
  })

  test('a fixed-size database whose own request is as large in the step below is not stepped down for nothing: its compute is left as it is, as a wake leaves it', async () => {
    const run = await import('../src/control/databases-run')
    database('fixedbig', {}, undefined, { spec: { memory: { request: '4Gi', limit: '8Gi' } } })
    await start('fixedbig')
    const asked = podSpec('fixedbig').spec.containers[0].resources.requests.memory
    expect(asked).toBe('4096Mi')
    expect(stepMark('fixedbig').bottom).toBeGreaterThan(0)
    pendingPod('fixedbig', 60, unschedulable)
    const quiet = async (f: () => Promise<void>) => { const log = console.log; console.log = () => {}; try { await f() } finally { console.log = log } }
    const before = api.calls.length
    await quiet(() => run.stepDownStuck(api.all('pods').filter((p) => p.metadata.labels?.compute === 'fixedbig'), new Map([['fixedbig', api.get('peat.zabaca.com/v1alpha1', 'databases', 'peat-db', 'fixedbig')]])))
    expect(podSpec('fixedbig').spec.containers[0].resources.requests.memory).toBe(asked)
    expect(statusOf('fixedbig').step.cap).toBeUndefined()
    expect(api.calls.slice(before).some((c) => c.startsWith('PATCH') && c.includes('/deployments/compute-fixedbig'))).toBe(false)
  })

  test('a cap is cleared once the compute started with it is Ready, and not before', async () => {
    const run = await import('../src/control/databases-run')
    database('capwait', {}, undefined, { spec: { autoscale: { min: '512Mi', max: '8Gi' } }, status: { step: { held: '5120Mi' } } })
    await start('capwait')
    const at = statusOf('capwait').step.at
    const o = api.get('peat.zabaca.com/v1alpha1', 'databases', 'peat-db', 'capwait')
    api.put({ ...o, status: { ...o.status, step: { ...o.status.step, cap: 1 } } })
    const object = () => api.get('peat.zabaca.com/v1alpha1', 'databases', 'peat-db', 'capwait')
    const pod = pendingPod('capwait', 100, [{ type: 'Ready', status: 'False' }], { phase: 'Running' })
    await run.clearSpentCap(pod, object())
    expect(statusOf('capwait').step.cap).toBe(1)
    const ready = { ...pod, status: { ...pod.status, conditions: [{ type: 'Ready', status: 'True' }] } }
    // a pod of an older start is not the one the cap was for
    await run.clearSpentCap({ ...ready, metadata: { ...ready.metadata, annotations: { 'peat.zabaca.com/memory-step': JSON.stringify({ at: 'older', bottom: 2 ** 32, requestFloor: 2 ** 31 }) } } }, object())
    expect(statusOf('capwait').step.cap).toBe(1)
    await run.clearSpentCap(ready, object())
    expect(statusOf('capwait').step.cap).toBeUndefined()
    expect(statusOf('capwait').step.at).toBe(at)
  })
})

// ---- the warm rollover, over the API server in memory
// The Deployment controller, the kubelet and compute_ctl are what the tests stand in for: `world` makes the standby's pod when the Deployment's template carries a rollover's label, a promote makes it Ready, a terminate ends the old
// compute; psql in a pod answers by what it is asked. Time is the test's: the control layer's sleeps advance a clock, so a wait of minutes costs nothing.
describe('the warm rollover', () => {
  const tenant = 'e'.repeat(32), timeline = 'f'.repeat(32)
  let roll: typeof import('../src/control/rollover')
  let rollover: typeof import('../src/rollover')
  let compute: typeof import('../src/control/compute')
  let view: typeof import('../src/control/gateway-view')
  let hooks: typeof import('../src/control/hooks')
  const ctlCalls: { ip: string; method: string; path: string; body?: any }[] = []
  const psqlCalls: { pod: string; sql: string; db?: string }[] = []
  let clock = 0
  /** What the test's world does: what compute_ctl answers (by path), what psql answers, and whether the standby's pod ever appears. */
  const world = { databases: undefined as string | undefined, unloggedThrows: false, pendingSteps: 0, standbyScheduledFirst: false, standbyAppears: true, terminateThrows: false, terminateLsn: '0/5000010' as string | null, standbyPending: false, promoteStatus: 200, terminateStatus: 200, oldStatusAfterTerminate: 'terminated', quiet: '2|100', replay: '0/5000000', cacheState: 'QUJD', terminated: false, promoted: false, pgUp: false, unlogged: '0', terminateAt: 0, promoteAt: 0 }
  const OLD_IP = '192.0.2.61', NEW_IP = '192.0.2.62'
  const dbKey = ['peat.zabaca.com/v1alpha1', 'databases', 'peat-db', 'orders'] as const
  const dbObj = () => api.get(...dbKey)
  const status = () => dbObj().status.rollover
  const stored = () => JSON.parse(Buffer.from(api.get('v1', 'secrets', cns, 'compute-orders').data['config.json'], 'base64').toString())
  const secretKeys = () => Object.keys(api.get('v1', 'secrets', cns, 'compute-orders').data)
  const deployment = () => api.get('apps/v1', 'deployments', cns, 'compute-orders')
  /** The events raised on the Database: reason, message and type. */
  const events = () => api.all('events').filter((e) => e.involvedObject?.name === 'orders').map((e) => ({ reason: e.reason, message: e.message, type: e.type, uid: e.involvedObject.uid }))
  const podsNow = () => api.all('pods').filter((p) => p.metadata.labels?.compute === 'orders')
  const quietly = async <T>(f: () => Promise<T>): Promise<T> => { const log = console.log; console.log = () => {}; try { return await f() } finally { console.log = log } }
  const database = (spec: Record<string, unknown> = { memory: { limit: '768Mi' } }, annotations: Record<string, string> = {}, more: Record<string, unknown> = {}) => {
    api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'orders', namespace: 'peat-db', annotations }, spec, status: { tenant, timeline, pgVersion: 19, createdAt: new Date(Date.now() - 3_600_000).toISOString(), record: { mode: 'primary', root: true, port: 15011 }, awake: true, ...more } })
    const leaf = newLeaf(newCa(), ['orders.peat-db.svc'])
    api.put({ apiVersion: 'v1', kind: 'Secret', type: 'kubernetes.io/tls', metadata: { name: 'tls-orders', namespace: cns }, data: { 'tls.crt': Buffer.from(leaf.certPem).toString('base64'), 'tls.key': Buffer.from(leaf.keyPem).toString('base64') } })
    api.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'db-orders-login', namespace: platformNs }, data: { password: Buffer.from('s3cret').toString('base64') } })
  }
  let platformNs = ''
  /** The compute as a wake leaves it, and the pod its Deployment made: Ready, on machine-1. */
  /** The compute as the kubelet runs it; its settings stamp is an old one unless a test gives the platform's (the default is a stale compute, which the platform now rolls at once). */
  const awake = async (stamp = 'stale-stamp') => {
    const { getDb } = await import('../src/control/db-records')
    const { startCompute } = await import('../src/control/database')
    await quietly(async () => startCompute((await getDb('orders'))!))
    const tpl = deployment().spec.template
    api.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: 'compute-orders-old', namespace: cns, labels: tpl.metadata.labels, annotations: { ...tpl.metadata.annotations, [rollover.SETTINGS_ANNOTATION]: stamp }, uid: 'uid-old', creationTimestamp: new Date(Date.now() - 3_600_000).toISOString() }, spec: { ...tpl.spec, nodeName: 'machine-1' }, status: { phase: 'Running', podIP: OLD_IP, conditions: [{ type: 'Ready', status: 'True' }] } })
  }
  /** The kubelet and the Deployment controller, one step: the standby's pod appears once the template names a rollover, and is Ready once promoted. */
  const worldStep = () => {
    const id = deployment()?.spec?.template?.metadata?.labels?.['peat.zabaca.com/roll']
    const has = podsNow().find((p) => p.metadata.labels['peat.zabaca.com/roll'] === id && id)
    // a Deployment at no replicas makes no pod
    const replicas = deployment()?.spec?.replicas
    if (id && !has && replicas !== 0 && world.standbyAppears && world.standbyPending) {
      const tpl = deployment().spec.template
      api.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: `compute-orders-${id}`, namespace: cns, labels: tpl.metadata.labels, annotations: tpl.metadata.annotations, uid: `uid-${id}`, creationTimestamp: new Date(Date.now()).toISOString() }, spec: tpl.spec, status: { phase: 'Pending', conditions: [{ type: 'PodScheduled', status: 'False', reason: 'Unschedulable', message: '0/3 nodes are available: 3 Insufficient memory.' }] } })
    } else if (id && !has && replicas !== 0 && world.standbyAppears) {
      const tpl = deployment().spec.template
      api.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: `compute-orders-${id}`, namespace: cns, labels: tpl.metadata.labels, annotations: tpl.metadata.annotations, uid: `uid-${id}`, creationTimestamp: new Date(Date.now()).toISOString() }, spec: { ...tpl.spec, nodeName: 'machine-2' }, status: world.standbyScheduledFirst ? { phase: 'Pending', conditions: [{ type: 'PodScheduled', status: 'True' }] } : { phase: 'Running', podIP: NEW_IP, conditions: [{ type: 'Ready', status: 'False' }] } })
      world.pendingSteps = 0
    } else if (world.standbyScheduledFirst && has && has.status.phase === 'Pending' && has.spec.nodeName && ++world.pendingSteps >= 3) {
      // scheduled and starting: running a few seconds after
      api.put({ ...has, status: { phase: 'Running', podIP: NEW_IP, conditions: [{ type: 'Ready', status: 'False' }] } })
    }
    if (world.promoted) for (const p of podsNow()) if (p.metadata.labels['peat.zabaca.com/roll'] && p.status.podIP === NEW_IP) api.put({ ...p, status: { ...p.status, conditions: [{ type: 'Ready', status: 'True' }] } })
  }
  beforeAll(async () => {
    platformNs = (await import('../src/control/config')).NS
    set('ROLLOVER_STANDBY_WAIT_MS', '30000')
    roll = await import('../src/control/rollover')
    rollover = await import('../src/rollover')
    compute = await import('../src/control/compute')
    view = await import('../src/control/gateway-view')
    hooks = await import('../src/control/hooks')
  })
  beforeEach(async () => {
    api = new FakeKube()
    Object.assign(world, { databases: undefined, unloggedThrows: false, standbyScheduledFirst: false, standbyAppears: true, terminateThrows: false, terminateLsn: '0/5000010', standbyPending: false, promoteStatus: 200, terminateStatus: 200, oldStatusAfterTerminate: 'terminated', quiet: '2|100', replay: '0/5000000', cacheState: 'QUJD', terminated: false, promoted: false, pgUp: false, unlogged: '0' })
    ctlCalls.length = 0; psqlCalls.length = 0; clock = Date.now()
    compute.forgetComputeLocks()
    ;(await import('../src/control/db-records')).forgetDbs()
    api.put({ apiVersion: 'v1', kind: 'Node', metadata: { name: 'machine-1' }, status: { addresses: [{ type: 'InternalIP', address: '192.0.2.50' }], allocatable: { memory: '64Gi' } } })
    globalThis.fetch = (async (url: string | URL | Request) => {
      const u = String(url)
      if (u.includes(`/control/v1/tenant/${tenant}`)) return new Response(JSON.stringify({ shards: [{ node_attached: 1 }] }))
      if (u.includes(`/v1/tenant/${tenant}/timeline/${timeline}`) && u.includes('safekeeper-w1-0')) return new Response(JSON.stringify({ mconf: { members: [{ host: 'sk-1', pg_port: 5454 }], generation: 1 } }))
      if (u.includes(`/v1/tenant/${tenant}/timeline/${timeline}`) && u.includes('sk-1')) return new Response(JSON.stringify({ commit_lsn: '0/5000000' }))
      return Promise.reject(new Error(`no network in this test: ${u}`))
    }) as unknown as typeof fetch
    roll.io.now = () => clock
    roll.io.watchMs = 1000
    roll.io.sleep = async (ms: number) => { clock += ms; worldStep() }
    roll.io.crash = () => { throw new Error('the control layer ended here') }
    roll.io.ctl = async (ip, method, path, body) => {
      ctlCalls.push({ ip, method, path, body })
      if (path === '/status') return { status: 200, json: { status: ip === OLD_IP && world.terminated ? world.oldStatusAfterTerminate : 'running' } }
      if (path === '/lfc/prewarm') return { status: 200, json: {} }
      // the old compute stops whatever it answers (a compute_ctl that is stopping may answer an error, or not answer at all): its readiness goes, and only a 200 with the log position is a proof of it
      if (path === '/terminate') {
        world.terminateAt = clock; world.terminated = true
        const o = api.get('v1', 'pods', cns, 'compute-orders-old'); if (o) api.put({ ...o, status: { ...o.status, conditions: [{ type: 'Ready', status: 'False' }] } })
        if (world.terminateThrows) throw new Error('no answer')
        if (world.terminateStatus === 200) return { status: 200, json: world.terminateLsn ? { lsn: world.terminateLsn } : {} }
        return { status: world.terminateStatus, json: { error: 'no' } }
      }
      if (path === '/promote') { world.promoteAt = clock; if (world.promoteStatus === 200) { world.promoted = true; worldStep(); return { status: 200, json: { status: 'completed' } } } return { status: world.promoteStatus, json: { status: 'failed' } } }
      if (path === '/configure') { world.promoted = true; worldStep(); return { status: 200, json: {} } }
      return { status: 404, json: {} }
    }
    roll.io.psql = async (pod, sql, _timeout, db) => {
      psqlCalls.push({ pod, sql, db })
      if (world.unloggedThrows && sql.includes('relpersistence')) throw new Error('canceling statement due to lock timeout')
      if (sql.includes('pg_stat_activity')) return `${world.quiet}\n`
      if (sql.includes('from pg_database')) return `${Buffer.from(world.databases ?? 'app').toString('hex')}\n`
      if (sql.includes('get_local_cache_state')) return `${world.cacheState}\n`
      if (sql.includes('prewarm_local_cache')) return '\n'
      if (sql.includes('get_prewarm_info')) return '12|12|0|0\n'
      if (sql.includes('pg_last_wal_replay_lsn')) return `${world.replay}\n`
      if (sql.includes('relpersistence')) return 'public.t|t\n'.repeat(Number(world.unlogged)) + 'public.empty|f\n'
      if (sql.includes('pg_is_in_recovery')) return world.pgUp ? '1\n' : '0\n'
      return ''
    }
    const log = console.log
    console.log = () => {}
    try { await leader.leaderTick() } finally { console.log = log }
    expect(leader.isLeader).toBe(true)
  })
  const verdict = async (extra: Record<string, unknown> = {}) => {
    const o = dbObj()
    const pod = podsNow().find((p) => p.metadata.name === 'compute-orders-old')
    return roll.verdictFor({ ...o, spec: { ...o.spec, ...extra } }, pod, [o], clock, { nodes: new Map(api.all('nodes').map((n) => [n.metadata.name, n])) })
  }
  const start = async (trigger: 'command' | 'step' | 'release' | 'resize' = 'command', extra: { growth?: boolean } = {}) => {
    const o = dbObj()
    const pod = podsNow().find((p) => p.metadata.name === 'compute-orders-old')
    if (trigger === 'command') api.put({ ...o, spec: { ...o.spec, requests: { rollover: 'asked-1' } } })
    const o2 = dbObj()
    await quietly(() => roll.rollOver(o2, pod, { kind: 'start', trigger, why: `a test's ${trigger}`, ...extra }))
  }

  test('a rollover: the standby is made beside the old compute from a spec of its own, the old one is stopped before the standby is promoted at the position it stopped at, and the Deployment ends as it was but for the new pod', async () => {
    database()
    await awake()
    const beforeTemplate = structuredClone(deployment().spec.template)
    const configBefore = api.get('v1', 'secrets', cns, 'compute-orders').data['config.json']
    let seenDuring: { keys: string[]; strategy: any; config: string } | undefined
    const realCtl = roll.io.ctl
    roll.io.ctl = async (ip, method, path, body, t) => {
      if (path === '/terminate') seenDuring = { keys: secretKeys(), strategy: deployment().spec.strategy, config: api.get('v1', 'secrets', cns, 'compute-orders').data['config.json'] }
      return realCtl(ip, method, path, body, t)
    }
    await start()
    // the standby had a spec of its own (a replica on the primary's timeline) and the primary's was never changed meanwhile
    expect(seenDuring!.keys.some((k) => /^standby-r-[0-9a-f]{12}\.json$/.test(k))).toBe(true)
    expect(seenDuring!.config).toBe(configBefore)
    expect(seenDuring!.strategy.rollingUpdate).toEqual({ maxSurge: 1, maxUnavailable: 0 })
    // the order: the old compute stops, then the standby is promoted, at the position the old one answered
    const calls = ctlCalls.filter((c) => c.method === 'POST').map((c) => `${c.ip} ${c.path}`)
    expect(calls).toEqual([`${NEW_IP} /lfc/prewarm`, `${OLD_IP} /terminate`, `${NEW_IP} /promote`])
    expect(world.promoteAt).toBeGreaterThanOrEqual(world.terminateAt)
    const promote = ctlCalls.find((c) => c.path === '/promote')!.body
    expect(promote.wal_flush_lsn).toBe('0/5000010')
    expect(promote.spec.mode).toBe('Primary')
    expect(promote.spec.safekeeper_connstrings).toEqual(['sk-1:5454'])
    expect(promote.spec.cluster.postgresql_conf).not.toContain('#')
    // the cache was carried: the old compute's state read, the standby's prewarmed with it
    expect(psqlCalls.some((c) => c.pod === 'compute-orders-old' && c.sql.includes('get_local_cache_state'))).toBe(true)
    // all of it: the old compute's own `neon.file_cache_prewarm_limit` (the cache across a sleep) bounds a list asked for with no maximum, and a rollover carries more than that
    expect(psqlCalls.find((c) => c.pod === 'compute-orders-old' && c.sql.includes('get_local_cache_state'))!.sql).toContain(`neon.get_local_cache_state(${CARRY_ALL_CHUNKS})`)
    expect(psqlCalls.some((c) => c.pod.startsWith('compute-orders-r-') && c.sql.includes("decode('QUJD', 'base64')"))).toBe(true)
    // the end: the stored spec is the new compute's, the keys are gone, the Deployment is as every compute has it, the status says what happened
    const s = status()
    expect(s).toMatchObject({ phase: 'done', kind: 'command', sessionsCut: 2, completed: s.id })
    expect(s.pods).toBeUndefined()
    expect(s.cache).toContain('12 of 12 pages carried')
    expect(typeof s.gapMs).toBe('number')
    expect(stored().spec.mode).toBe('Primary')
    expect(stored().spec.cluster.postgresql_conf).toContain('# peat:')
    expect(secretKeys().filter((k) => k !== 'config.json')).toEqual([])
    expect(deployment().spec.strategy.rollingUpdate).toEqual({ maxSurge: 1, maxUnavailable: 1 })
    expect(deployment().spec.template.metadata.labels['peat.zabaca.com/roll']).toBe(s.id)
    expect(deployment().spec.template.spec.containers[0].env.find((e: any) => e.name === 'ROLL').value).toBe(s.id)
    expect(JSON.stringify(deployment().spec.template.spec.containers[0].args)).not.toContain('config.json')
    expect(beforeTemplate.metadata.labels['peat.zabaca.com/roll']).toBeUndefined()
    // answered, so that the request is not run again
    expect(dbObj().status.answered.rollover).toBe('asked-1')
  })

  test('the pooled address: the poolers hold the database\'s transactions once the moment is chosen and before the old compute is stopped, and let them go after the switch, once each', async () => {
    database()
    await awake()
    const order: string[] = []
    const [realPause, realResume] = [roll.io.pausePool, roll.io.resumePool]
    const realCtl = roll.io.ctl
    roll.io.ctl = async (ip, method, path, body, t) => { if (path === '/terminate') order.push('terminate'); if (path === '/promote') order.push('promote'); return realCtl(ip, method, path, body, t) }
    roll.io.pausePool = async (name, maxMs) => { order.push(`pause ${name} ${maxMs}`); order.push(`door ${dbObj().status.rollover.phase}`); return { poolers: 2, paused: 2, ended: 1, ms: 40, failed: 0 } }
    roll.io.resumePool = async (name) => { order.push(`resume ${name} ${dbObj().status.rollover.phase}`) }
    try {
      await start()
    } finally { roll.io.ctl = realCtl; roll.io.pausePool = realPause; roll.io.resumePool = realResume }
    // held with the door shut and the standby caught up, right before the old compute is asked to stop; released once the standby serves
    expect(order).toEqual(['pause orders 5000', 'door switching', 'terminate', 'promote', 'resume orders done'])
    // the status tells what the hold did
    expect(status().message).toContain('the pooled address held its transactions 40 ms (1 still running after 5 s ended)')
  })

  test('the pooled address: a pooler that cannot be reached does not stop the rollover, and a rollover put off before the old compute was touched releases the hold at once', async () => {
    database()
    await awake()
    const order: string[] = []
    const [realPause, realResume] = [roll.io.pausePool, roll.io.resumePool]
    roll.io.pausePool = async () => { order.push('pause'); return null }
    roll.io.resumePool = async () => { order.push(`resume ${dbObj().status.rollover.phase}`) }
    try {
      await start()
      expect(status().phase).toBe('done')
      expect(order).toEqual(['pause', 'resume done'])
    } finally { roll.io.pausePool = realPause; roll.io.resumePool = realResume }
  })

  test('the standby is not the database\'s compute: no row, address, current-compute answer or hook treats it as one while the rollover is under way, and the address of the database is withheld for the switch', async () => {
    database()
    await awake()
    const standby = (phase: string) => api.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: 'compute-orders-new', namespace: cns, labels: { app: 'peat-compute', compute: 'orders', tenant, 'peat.zabaca.com/roll': 'r-aaaaaaaaaaaa' }, uid: 'uid-new', creationTimestamp: new Date(Date.now() + 1000).toISOString() }, spec: { nodeName: 'machine-2' }, status: { phase: 'Running', podIP: NEW_IP, conditions: [{ type: 'Ready', status: phase === 'ready' ? 'True' : 'False' }] } })
    const withRollover = (r: Record<string, unknown>) => api.put({ ...dbObj(), status: { ...dbObj().status, rollover: r } })
    standby('notready')
    withRollover({ id: 'r-aaaaaaaaaaaa', phase: 'preparing', oldPod: 'compute-orders-old', standbyPod: 'compute-orders-new' })
    ;(await import('../src/control/db-records')).forgetDbs(); view.forgetClusters(); view.forgetAddrs()
    // the newest pod is the standby, yet the compute is the old pod, and the row reads it ready
    expect((await compute.livePod('orders'))?.metadata.name).toBe('compute-orders-old')
    expect((await view.clusterOne('orders')).status).toMatchObject({ readyInstances: 1, currentPrimary: 'compute-orders-old' })
    expect((await view.computeAddrs())['orders']).toBe(OLD_IP)
    // the switch: the database has no address (a connection waits at the gateway), and a hook is asked again later
    withRollover({ id: 'r-aaaaaaaaaaaa', phase: 'switching', oldPod: 'compute-orders-old', standbyPod: 'compute-orders-new' })
    ;(await import('../src/control/db-records')).forgetDbs(); view.forgetClusters(); view.forgetAddrs()
    expect((await view.computeAddrs())['orders']).toBeUndefined()
    expect((await view.clusterOne('orders')).status.readyInstances).toBe(1)
    await expect(hooks.repoint(tenant, 2)).rejects.toThrow('being rolled over')
    await expect(hooks.resafekeepers(tenant, timeline, 2, ['sk-2'])).rejects.toThrow('being rolled over')
    // once the standby serves it is the compute
    withRollover({ id: 'r-aaaaaaaaaaaa', phase: 'done', completed: 'r-aaaaaaaaaaaa', oldPod: 'compute-orders-old' })
    standby('ready')
    ;(await import('../src/control/db-records')).forgetDbs(); view.forgetClusters(); view.forgetAddrs()
    expect((await compute.livePod('orders'))?.metadata.name).toBe('compute-orders-new')
    expect((await view.computeAddrs())['orders']).toBe(NEW_IP)
  })

  test('a rollover into a higher step: the standby and the new compute have the step\'s buffer and connection limit, and the status step says so', async () => {
    database({ memory: { limit: '768Mi' } })
    await awake()
    expect(stored().spec.cluster.postgresql_conf).toContain('max_connections=100\n')
    // the owner asks for 8 GiB: a step above the one the compute runs in
    api.put({ ...dbObj(), spec: { memory: { request: '4Gi', limit: '8Gi' } } })
    const v = await verdict()
    expect(v).toMatchObject({ kind: 'start', trigger: 'step' })
    const o = dbObj(), pod = podsNow()[0]
    await quietly(() => roll.rollOver(o, pod, v as any))
    expect(status().phase).toBe('done')
    const conf = stored().spec.cluster.postgresql_conf as string
    expect(conf).toMatch(/shared_buffers=\d{4,}MB\n/)
    expect(conf).not.toContain('shared_buffers=128MB')
    expect(Number(/max_connections=(\d+)/.exec(conf)![1])).toBeGreaterThan(100)
    expect(ctlCalls.find((c) => c.path === '/promote')!.body.spec.cluster.postgresql_conf).toContain(`shared_buffers=${/shared_buffers=(\d+MB)/.exec(conf)![1]}`)
    expect(dbObj().status.step.maxConnections).toBe(Number(/max_connections=(\d+)/.exec(conf)![1]))
    expect(JSON.parse(deployment().spec.template.metadata.annotations['peat.zabaca.com/memory-step']).bottom).toBeGreaterThan(0)
  })

  test('a new connection limit above the replicas\' own puts the awake replicas to sleep, so that they wake on it', async () => {
    database({ memory: { limit: '768Mi' } }, {}, { step: { maxConnections: 100 } })
    api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'orders-ro', namespace: 'peat-db' }, spec: { replicaOf: 'orders' }, status: { tenant, timeline, pgVersion: 19, awake: true, record: { mode: 'replica', root: false, parent: 'orders', from: 'orders', port: 15012 } } })
    await awake()
    api.put({ apiVersion: 'apps/v1', kind: 'Deployment', metadata: { name: 'compute-orders-ro', namespace: cns, labels: { 'peat-compute-deploy': 'true', compute: 'orders-ro' } }, spec: { replicas: 1, template: { metadata: { labels: {} }, spec: {} } } })
    api.put({ ...dbObj(), spec: { memory: { request: '4Gi', limit: '8Gi' } } })
    await quietly(async () => { const v = await verdict(); await roll.rollOver(dbObj(), podsNow().find((p) => p.metadata.name === 'compute-orders-old'), v as any) })
    expect(status().phase).toBe('done')
    expect(api.get('apps/v1', 'deployments', cns, 'compute-orders-ro').spec.replicas).toBe(0)
  })

  test('a rollover that raised the connection limit and was finished by another control layer puts the awake replicas to sleep too', async () => {
    const config = await import('../src/control/config')
    database({ memory: { limit: '8Gi' } }, {}, { step: { maxConnections: 100 } })
    api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'orders-ro', namespace: 'peat-db' }, spec: { replicaOf: 'orders' }, status: { tenant, timeline, pgVersion: 19, awake: true, record: { mode: 'replica', root: false, parent: 'orders', from: 'orders', port: 15012 } } })
    await awake()
    api.put({ apiVersion: 'apps/v1', kind: 'Deployment', metadata: { name: 'compute-orders-ro', namespace: cns, labels: { 'peat-compute-deploy': 'true', compute: 'orders-ro' } }, spec: { replicas: 1, template: { metadata: { labels: {} }, spec: {} } } })
    // the old compute's record (the start above wrote the 8 GiB compute's own): it ran with 100 connections, and the standby the first layer made has more
    api.put({ ...dbObj(), status: { ...dbObj().status, step: { ...dbObj().status.step, maxConnections: 100 } } })
    ;(await import('../src/control/db-records')).forgetDbs()
    const at = new Date(Date.now() - 600_000).toISOString()
    api.put({ apiVersion: 'v1', kind: 'Node', metadata: { name: 'machine-2', labels: { [config.PEAT_LABEL]: config.PEAT_LABEL_VALUE } }, status: { addresses: [{ type: 'InternalIP', address: '192.0.2.51' }], allocatable: { memory: '64Gi' } } })
    api.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: 'compute-orders-sb', namespace: cns, labels: { app: 'peat-compute', compute: 'orders', tenant, 'peat.zabaca.com/roll': 'r-bbbbbbbbbbbb' }, annotations: { 'peat.zabaca.com/memory-step': JSON.stringify({ at, bottom: 4 * 1024 ** 3, requestFloor: 0, top: 8 * 1024 ** 3 }) }, uid: 'uid-sb', creationTimestamp: at }, spec: { nodeName: 'machine-2', containers: [{ name: 'compute', resources: { limits: { memory: '8192Mi' } } }] }, status: { phase: 'Running', podIP: NEW_IP, conditions: [{ type: 'Ready', status: 'True' }] } })
    const o = dbObj()
    api.put({ ...o, status: { ...o.status, rollover: { id: 'r-bbbbbbbbbbbb', kind: 'command', phase: 'switching', oldPod: 'compute-orders-old', standbyPod: 'compute-orders-sb', terminateAskedAt: new Date(clock).toISOString() } } })
    ;(await import('../src/control/db-records')).forgetDbs()
    await quietly(() => roll.resumeRollover(dbObj()))
    expect(status().phase).toBe('done')
    expect(dbObj().status.step.maxConnections).toBeGreaterThan(100)
    expect(api.get('apps/v1', 'deployments', cns, 'compute-orders-ro').spec.replicas).toBe(0)
  })

  test('the Deployment a rollover patches gives the standby its own database\'s machine as a preference, and the old pod, which the Deployment made without it, is not touched by that', async () => {
    database()
    await awake()
    expect(deployment().spec.template.spec.affinity).toBeUndefined()
    let during: any
    const realCtl = roll.io.ctl
    roll.io.ctl = async (ip, method, path, body, t) => { if (path === '/lfc/prewarm') during = structuredClone(deployment().spec.template.spec.affinity); return realCtl(ip, method, path, body, t) }
    await start()
    expect(status().phase).toBe('done')
    expect(during.podAffinity.preferredDuringSchedulingIgnoredDuringExecution).toEqual([{ weight: 100, podAffinityTerm: { topologyKey: 'kubernetes.io/hostname', labelSelector: { matchLabels: { app: 'peat-compute', compute: 'orders' } } } }])
    expect(during.podAffinity.requiredDuringSchedulingIgnoredDuringExecution).toBeUndefined()
    // the old pod was made before the rollover and keeps what it was made with
    expect(podsNow().find((p) => p.metadata.name === 'compute-orders-old')!.spec.affinity).toBeUndefined()
  })

  test('the standby never runs: the rollover is put back after the wait, the Deployment is as it was, the old compute was never touched, and it counts toward the database\'s own stop only, never the platform\'s', async () => {
    database()
    await awake()
    world.standbyAppears = false
    const before = structuredClone(deployment().spec)
    await start('step')
    expect(status().phase).toBe('failed')
    expect(status().failures).toBe(1)
    // not a failure of the switch: the platform's stop reads this, and it is not there
    expect(status().switchFailedAt).toBeUndefined()
    expect(events().map((e) => e.reason)).toEqual(['RolloverFailed'])
    expect(status().message).toContain('the standby was not running in 30 s')
    expect(status().message).toContain("counts toward this database's own stop (1 of 3 in a day), not the platform's")
    expect(deployment().spec.template).toEqual(before.template)
    expect(deployment().spec.strategy).toEqual(before.strategy)
    expect(ctlCalls.some((c) => c.path === '/terminate')).toBe(false)
    expect(podsNow().map((p) => p.metadata.name)).toEqual(['compute-orders-old'])
    expect(secretKeys().filter((k) => k !== 'config.json')).toEqual([])
    expect(status().pods).toBeUndefined()
    expect(Date.parse(status().putOffUntil)).toBeGreaterThan(clock)
  })

  test('a standby that never runs, three times in a day, stops the database\'s own automatic rollovers and says so once as an event; the platform is not stopped by it, and a person can still ask', async () => {
    database()
    await awake()
    world.standbyAppears = false
    for (let i = 0; i < 3; i++) {
      // each failed try is put off; the next one starts after the put-off
      clock += 16 * 60_000
      await start('step')
    }
    expect(status()).toMatchObject({ phase: 'failed', failures: 3 })
    expect(status().switchFailedAt).toBeUndefined()
    expect((await verdict())).toMatchObject({ kind: 'stopped' })
    // told once, though the loop reads the list twice before its own write shows
    const o = dbObj(), pod = podsNow().find((p) => p.metadata.name === 'compute-orders-old')
    const v = await verdict()
    const stale = structuredClone(o)
    await quietly(async () => { await roll.noteWaiting(stale, v as any); await roll.noteWaiting(stale, v as any) })
    expect(events().filter((e) => e.reason === 'RolloverStopped')).toHaveLength(1)
    expect(dbObj().status.rollover.stoppedAt).toBeDefined()
    expect(rollover.platformStop([dbObj()], 0, clock)).toBeNull()
    // a person's request goes on: the stop is for what starts by itself
    expect(await verdict({ requests: { rollover: 'asked-2' } })).toMatchObject({ kind: 'start', trigger: 'command' })
    void pod
  })

  test('a promotion that fails after the old compute was stopped: the standby is removed, the old pod is deleted so that a new compute is made from the stored spec, and the status says so', async () => {
    database()
    await awake()
    world.promoteStatus = 500
    const configBefore = api.get('v1', 'secrets', cns, 'compute-orders').data['config.json']
    await start()
    expect(status()).toMatchObject({ phase: 'failed', failures: 1 })
    expect(status().message).toContain('the standby was not promoted')
    expect(ctlCalls.filter((c) => c.method === 'POST').map((c) => c.path)).toEqual(['/lfc/prewarm', '/terminate', '/promote'])
    // the standby is gone, the old pod is gone (its Deployment makes the next from the stored spec, which is the primary's, untouched)
    expect(podsNow()).toEqual([])
    // the next compute is a start's, as any wake makes it: a primary's spec stored again, the template the Deployment had
    expect(stored().spec.mode).toBe('Primary')
    expect(deployment().spec.replicas).toBe(1)
    expect(deployment().spec.template.metadata.labels['peat.zabaca.com/roll']).toBeUndefined()
    expect(deployment().spec.strategy.rollingUpdate.maxUnavailable).toBe(1)
  })

  test('a promotion whose last step fails after Postgres was promoted (compute_ctl\'s reconfigure panics in the async runtime): the standby that is a writable primary is taken, and its spec is applied by /configure', async () => {
    database()
    await awake()
    world.promoteStatus = 500
    world.pgUp = true
    await start()
    expect(status().phase).toBe('done')
    expect(status().message).toContain('the spec was applied by /configure')
    expect(ctlCalls.filter((c) => c.method === 'POST').map((c) => c.path)).toEqual(['/lfc/prewarm', '/terminate', '/promote', '/configure'])
    const configure = ctlCalls.find((c) => c.path === '/configure')!.body
    expect(configure.spec.mode).toBe('Primary')
    expect(configure.spec.skip_pg_catalog_updates).toBe(true)
  })

  test('the pod of a rollover differs from a plain compute pod only in its label, its ROLL, its prelude and its readiness: the standby asks the control layer what it is, and is Ready only as a writable primary', async () => {
    const d: any = { name: 'orders', tenant, mode: 'primary', pg: 19 }
    const plan: any = { memory: { request: '512Mi', limit: '1Gi' }, autoscaled: false, cacheMb: 0, mark: undefined }
    const plain: any = compute.computePodTemplate(d, plan)
    const rolled: any = compute.computePodTemplate(d, plan, false, 'r-0123456789ab')
    const c = (t: any) => t.spec.containers[0]
    expect(rolled.metadata.labels['peat.zabaca.com/roll']).toBe('r-0123456789ab')
    expect(plain.metadata.labels['peat.zabaca.com/roll']).toBeUndefined()
    expect(c(rolled).env.find((e: any) => e.name === 'ROLL')).toEqual({ name: 'ROLL', value: 'r-0123456789ab' })
    expect(c(plain).env.find((e: any) => e.name === 'ROLL')).toBeUndefined()
    // the plain pod is told its config by the argument it always had; the rolled pod picks its file after it has been answered
    expect(c(plain).command[2]).not.toContain('/compute/standby')
    expect(c(plain).command[2]).not.toContain('--config=/config/$cfg')
    expect(c(rolled).command[2]).toContain('/compute/standby?name=%s&roll=%s')
    expect(c(rolled).command[2]).toContain('--config=/config/$cfg')
    expect(c(rolled).command[2]).toContain('standby-$ROLL.json')
    // a pod held back (answered `hold`) never reaches compute_ctl: the loop ends only on an answer that is not hold
    expect(c(rolled).command[2]).toContain(`!= '"as":"hold"'`)
    expect(c(rolled).readinessProbe.exec.command[2]).toContain('pg_is_in_recovery')
    expect(c(plain).readinessProbe.exec.command[2]).not.toContain('pg_is_in_recovery')
    // every pod says what settings it was made from, so that a settings change makes it stale
    expect(plain.metadata.annotations['peat.zabaca.com/settings']).toMatch(/^[0-9a-f]{8}$/)
    expect(rolled.metadata.annotations['peat.zabaca.com/settings']).toBe(plain.metadata.annotations['peat.zabaca.com/settings'])
  })
  test('the standby prefers the machine its own database\'s compute is on, and can be placed on any other: a preferred pod affinity to its own database\'s pods, never a required one, and none on a plain compute pod', async () => {
    const d: any = { name: 'orders', tenant, mode: 'primary', pg: 19 }
    const plan: any = { memory: { request: '512Mi', limit: '1Gi' }, autoscaled: false, cacheMb: 0, mark: undefined }
    const plain: any = compute.computePodTemplate(d, plan)
    const rolled: any = compute.computePodTemplate(d, plan, false, 'r-0123456789ab')
    expect(plain.spec.affinity).toBeUndefined()
    const affinity = rolled.spec.affinity
    // soft: a machine with no room for the standby (or one that is cordoned, or too small for the larger size) is left to the scheduler's other choices
    expect(Object.keys(affinity)).toEqual(['podAffinity'])
    expect(Object.keys(affinity.podAffinity)).toEqual(['preferredDuringSchedulingIgnoredDuringExecution'])
    const terms = affinity.podAffinity.preferredDuringSchedulingIgnoredDuringExecution
    expect(terms).toHaveLength(1)
    expect(terms[0].weight).toBe(100)
    // the machine of the compute being replaced: the pods of this database only, by machine
    expect(terms[0].podAffinityTerm).toEqual({ topologyKey: 'kubernetes.io/hostname', labelSelector: { matchLabels: { app: 'peat-compute', compute: 'orders' } } })
    // the rest of the placement is the plain pod's: the platform's machines only
    expect(rolled.spec.nodeSelector).toEqual(plain.spec.nodeSelector)
    expect(rolled.spec.tolerations).toEqual(plain.spec.tolerations)
  })
  test('the pageserver a start is pointed at is the one that serves the tenant, not the storage controller\'s intent while a migration is in flight', async () => {
    const cluster = await import('../src/control/cluster')
    const answers = new Map<number, number>()
    const bodies = new Map<number, unknown>()
    const active = { state: { slug: 'Active' }, attachment_status: { slug: 'attached' } }
    globalThis.fetch = (async (url: string | URL | Request) => {
      const u = String(url)
      if (u.includes(`/control/v1/tenant/${tenant}`)) return new Response(JSON.stringify({ shards: [{ node_attached: 2, node_secondary: [1] }] }))
      const m = /pageserver-w(\d)-0[^/]*:9898\/v1\/tenant\//.exec(u)
      if (m) { const st = answers.get(Number(m[1])) ?? 404; return new Response(st === 200 ? JSON.stringify(bodies.get(Number(m[1])) ?? active) : '{}', { status: st }) }
      return Promise.reject(new Error(`no network in this test: ${u}`))
    }) as unknown as typeof fetch
    // the intent (2) is still downloading and answers nothing; the secondary it is moving from (1) serves the tenant
    answers.set(1, 200)
    expect(await cluster.observedNode(tenant)).toBe(1)
    // the destination serves: it is the one
    answers.set(2, 200)
    expect(await cluster.observedNode(tenant)).toBe(2)
    // none answers (all down, or the question is refused): the intent, as before
    answers.clear()
    expect(await cluster.observedNode(tenant)).toBe(2)
    // a 200 is not serving: the pageserver answers 200 for a tenant that is still attaching or activating once its own wait ends, and only a tenant that is active and attached is the one
    answers.set(2, 200); answers.set(1, 200)
    bodies.set(2, { state: { slug: 'Attaching' }, attachment_status: { slug: 'attached' } })
    expect(await cluster.observedNode(tenant)).toBe(1)
    bodies.set(2, { state: { slug: 'Activating' }, attachment_status: { slug: 'maybe' } })
    bodies.set(1, { state: { slug: 'Active' }, attachment_status: { slug: 'attached' } })
    expect(await cluster.observedNode(tenant)).toBe(1)
  })
  test('the nodes the controller names are asked at once, and each is waited for as long as the pageserver waits for a tenant to activate: a restarted pageserver adds its wait once to a start, not once for each node, and is not read as down for taking longer than 3 s', async () => {
    const cluster = await import('../src/control/cluster')
    let open = 0, most = 0
    globalThis.fetch = (async (url: string | URL | Request) => {
      const u = String(url)
      if (u.includes(`/control/v1/tenant/${tenant}`)) return new Response(JSON.stringify({ shards: [{ node_attached: 2, node_secondary: [1, 3] }] }))
      if (/pageserver-w\d-0[^/]*:9898\/v1\/tenant\//.test(u)) {
        open++; most = Math.max(most, open)
        await new Promise((res) => setTimeout(res, 5))
        open--
        return new Response(JSON.stringify({ state: { slug: 'Active' }, attachment_status: { slug: 'attached' } }))
      }
      return Promise.reject(new Error(`no network in this test: ${u}`))
    }) as unknown as typeof fetch
    expect(await cluster.observedNode(tenant)).toBe(2)
    expect(most).toBe(3)
    expect(cluster.OBSERVE_WAIT_MS).toBeGreaterThan(5000)
  })
  test('a start does not wait for the slowest node: the intended node that serves is the answer at once, with a secondary\'s machine powered off (its ask only ends at the wait), and the secondaries are waited for only when the intended node does not serve', async () => {
    const cluster = await import('../src/control/cluster')
    const answers = new Map<number, number>()
    // node 1 is a machine that is off: its ask never answers and ends only when the caller gives up
    globalThis.fetch = (async (url: string | URL | Request, init?: RequestInit) => {
      const u = String(url)
      if (u.includes(`/control/v1/tenant/${tenant}`)) return new Response(JSON.stringify({ shards: [{ node_attached: 2, node_secondary: [1] }] }))
      const m = /pageserver-w(\d)-0[^/]*:9898\/v1\/tenant\//.exec(u)
      if (m && m[1] === '1') return new Promise<Response>((_, reject) => init?.signal?.addEventListener('abort', () => reject(new Error('timed out'))))
      if (m) return new Response(answers.get(Number(m[1])) === 200 ? JSON.stringify({ state: { slug: 'Active' }, attachment_status: { slug: 'attached' } }) : '{}', { status: answers.get(Number(m[1])) ?? 404 })
      return Promise.reject(new Error(`no network in this test: ${u}`))
    }) as unknown as typeof fetch
    answers.set(2, 200)
    const t0 = Date.now()
    expect(await cluster.observedNode(tenant)).toBe(2)
    expect(Date.now() - t0).toBeLessThan(1000)
  }, 20000)
  test('a fault is turned on by the control layer\'s own environment alone: a Database object that names one, drill or not, changes nothing, and the environment names a database that begins drill', async () => {
    database()
    await awake()
    const o = dbObj()
    const saved = process.env[rollover.FAULT_ENV]
    try {
      for (const fault of ['standby-stuck', 'promote', 'crash-preparing', 'crash-after-terminate']) {
        // the annotation a tenant can write (the old way a fault was asked for), on a database marked as a drill's, and the environment naming a database that is not a drill's
        api.put({ ...o, metadata: { ...o.metadata, annotations: { ...(o.metadata.annotations ?? {}), 'peat.zabaca.com/drill-rollover-fault': fault, 'peat.zabaca.com/drill': 'true' } } })
        process.env[rollover.FAULT_ENV] = `orders=${fault}`
        Object.assign(world, { terminated: false, promoted: false })
        await start()
        expect(status().phase, fault).toBe('done')
        // the next compute is made as the first was, for the next fault
        const done = dbObj()
        api.put({ ...done, status: { ...done.status, rollover: undefined } })
        await awake()
      }
    } finally { if (saved === undefined) delete process.env[rollover.FAULT_ENV]; else process.env[rollover.FAULT_ENV] = saved }
  })
  for (const [how, arrange] of [
    ['a refusal', () => { world.terminateStatus = 500 }],
    ['no answer', () => { world.terminateThrows = true }],
    ['an answer with no log position', () => { world.terminateLsn = null }],
  ] as [string, () => void][]) {
    test(`a stop that is not answered with the log position it stopped at (${how}) proves nothing: the standby is not promoted, the old pod and the standby are removed, and a new compute is started at once`, async () => {
      database()
      await awake()
      arrange()
      await start('step')
      expect(status()).toMatchObject({ phase: 'failed', failures: 1 })
      expect(status().message).toContain('did not answer its stop with the log position')
      expect(status().message).toContain('a new one was started at once')
      // a failure of the switch: counted against the database and told as an event
      expect(status().switchFailedAt).toBeDefined()
      expect(events()).toMatchObject([{ reason: 'RolloverFailed', type: 'Warning' }])
      expect(events()[0]!.message).toContain('did not answer its stop')
      expect(dbObj().status.awake).toBe(true)
      // asked once, never promoted over, never configured
      expect(ctlCalls.filter((c) => c.method === 'POST').map((c) => c.path)).toEqual(['/lfc/prewarm', '/terminate'])
      expect(podsNow()).toEqual([])
      expect(deployment().spec.replicas).toBe(1)
      expect(deployment().spec.template.metadata.labels['peat.zabaca.com/roll']).toBeUndefined()
      expect(deployment().spec.strategy.rollingUpdate.maxUnavailable).toBe(1)
      expect(secretKeys().filter((k) => k !== 'config.json')).toEqual([])
      expect(status().terminateAskedAt).toBeDefined()
    })
  }
  test('a wake that arrives during the cold way starts the compute the cold way starts: nothing waits for the pods to be gone, the status is the failure, and the database is awake', async () => {
    database()
    await awake()
    world.terminateStatus = 500
    // the old pod's end takes long (a machine that does not answer): it is asked and stays
    api.forced.set(`DELETE /api/v1/namespaces/${cns}/pods/compute-orders-old`, { status: 200, json: {} })
    // the gateways see the database asleep (its Deployment at no replicas) and call start, at every wait
    const { getDb } = await import('../src/control/db-records')
    const { startCompute } = await import('../src/control/database')
    const real = roll.io.sleep
    let wakes = 0
    roll.io.sleep = async (ms) => { await real(ms); if (world.terminated && deployment().spec.replicas === 0) { wakes++; await quietly(async () => startCompute((await getDb('orders'))!)) } }
    await start()
    expect(status().phase).toBe('failed')
    expect(status().message).not.toContain('were not all gone')
    expect(status().message).toContain('a new one was started at once')
    expect(deployment().spec.replicas).toBe(1)
    expect(dbObj().status.awake).toBe(true)
    expect(ctlCalls.some((c) => c.path === '/promote')).toBe(false)
    // the cold compute was started right after the stop: no wait of the rollover's own is left for a wake to land in
    expect(wakes).toBe(0)
  })

  test('a transaction that stays open: the switch waits for a quiet moment, then the rollover is put off with no failure counted, and the old compute is never touched', async () => {
    database()
    await awake()
    world.quiet = '3|60000'
    await start()
    expect(status().phase).toBe('waiting')
    expect(status().message).toContain('a transaction has been open for 60 s')
    expect(status().failures).toBeUndefined()
    expect(ctlCalls.some((c) => c.path === '/terminate')).toBe(false)
    expect(podsNow().map((p) => p.metadata.name)).toEqual(['compute-orders-old'])
    expect(deployment().spec.template.metadata.labels['peat.zabaca.com/roll']).toBeUndefined()
    // a quiet moment that comes within the wait is taken
    ;(await import('../src/control/db-records')).forgetDbs()
    api.put({ ...dbObj(), status: { ...dbObj().status, rollover: null }, spec: { ...dbObj().spec, requests: { rollover: 'asked-2' } } })
    world.quiet = '2|100'
    let n = 0
    const realPsql = roll.io.psql
    roll.io.psql = async (pod, sql, t, db) => (sql.includes('pg_stat_activity') && ++n < 4 ? '3|60000\n' : realPsql(pod, sql, t, db))
    await start()
    expect(status().phase).toBe('done')
  })

  /** The platform's machine as the cluster has it, cordoned or not (the label the control layer lists machines by). */
  const machine = async (name: string, spec: Record<string, unknown> = {}) => {
    const { PEAT_LABEL, PEAT_LABEL_VALUE } = await import('../src/control/config')
    api.put({ apiVersion: 'v1', kind: 'Node', metadata: { name, labels: { [PEAT_LABEL]: PEAT_LABEL_VALUE } }, spec, status: { addresses: [{ type: 'InternalIP', address: '192.0.2.50' }], allocatable: { memory: '64Gi' } } })
  }
  const budgets = () => api.all('poddisruptionbudgets')
  const tick = async () => { await quietly(() => roll.reconcileRollovers()); await Promise.all([...roll.rolloversRunning.values()]); ;(await import('../src/control/db-records')).forgetDbs() }

  test('a drain: the machine the compute is on is cordoned; each awake compute has a disruption budget that refuses its eviction, the compute rolls warm to another machine at once, with no wait for the hour or for the stops, and no event is raised', async () => {
    database({ memory: { limit: '768Mi' }, rollover: { automatic: false } })
    await awake()
    await machine('machine-1')
    // the budget is made as soon as the compute is awake, before any drain
    await tick()
    expect(budgets().map((b) => b.metadata.name)).toEqual(['compute-orders'])
    expect(budgets()[0].spec).toEqual({ minAvailable: 1, selector: { matchLabels: { app: 'peat-compute', compute: 'orders' } } })
    expect(status()?.phase).toBeUndefined()
    // kubectl drain: the machine is cordoned first. An opt-out of automatic rollovers, a platform stop and a rollover that ended well a minute ago do not hold it: a person is emptying the machine
    api.put({ ...dbObj(), status: { ...dbObj().status, rollover: { phase: 'done', kind: 'release', endedAt: new Date(clock - 60_000).toISOString(), switchFailedAt: new Date(clock).toISOString() } } })
    await machine('machine-1', { unschedulable: true })
    await tick()
    expect(status()).toMatchObject({ phase: 'done', kind: 'drain' })
    expect(status().why).toContain('its machine machine-1 is cordoned')
    expect(status().drainSince).toBeDefined()
    expect(ctlCalls.filter((c) => c.method === 'POST').map((c) => `${c.ip} ${c.path}`)).toEqual([`${NEW_IP} /lfc/prewarm`, `${OLD_IP} /terminate`, `${NEW_IP} /promote`])
    expect(events()).toEqual([])
    // the budget is still there: the drain goes on by itself once the old pod is gone
    expect(budgets()).toHaveLength(1)
  })

  test('a drain with no machine that has room: the owner reads why in the status, it is tried again within a minute, and at the end of the drain wait the budget is lifted, an event says so, and the drain goes on', async () => {
    database()
    await awake((await import('../src/control/config')).COMPUTE_SETTINGS_STAMP)
    await machine('machine-1', { unschedulable: true })
    world.standbyPending = true
    await tick()
    expect(status()).toMatchObject({ phase: 'waiting', kind: 'drain' })
    expect(status().message).toContain('no machine has room for the standby')
    expect(status().message).toContain('the drain of its machine waits for it until')
    expect(status().failures).toBeUndefined()
    expect(Date.parse(status().putOffUntil) - clock).toBeLessThanOrEqual(60_000)
    expect(budgets()).toHaveLength(1)
    // tried again within the minute: the verdict is a start after it, with the long wait, put-off and hour guards no part of it
    clock += 61_000
    expect(await verdict()).toMatchObject({ kind: 'start', trigger: 'drain' })
    // at the end of the wait (10 minutes since the machine was first seen emptied) the budget is lifted once no rollover of it is under way
    const since = Date.parse(status().drainSince)
    clock = since + 10 * 60_000 + 1000
    world.standbyPending = false
    world.standbyAppears = false
    await tick()
    expect(budgets()).toHaveLength(0)
    expect(events().filter((e) => e.reason === 'DrainGoesOn')).toHaveLength(1)
    expect(events().find((e) => e.reason === 'DrainGoesOn')!.message).toContain('its disruption budget is lifted')
    // a cordon alone: nothing says an eviction is coming, and the words say what an eviction would do, not that one is going on
    expect(events().find((e) => e.reason === 'DrainGoesOn')!.message).toContain('a cordon with no eviction leaves it where it is')
    // not made again while the drain is still there
    await tick()
    expect(budgets()).toHaveLength(0)
    // the drain over (the machine is open again): the budget comes back, and the mark is cleared
    await machine('machine-1')
    api.put({ ...dbObj(), status: { ...dbObj().status, rollover: { ...dbObj().status.rollover, phase: 'waiting', putOffUntil: null } } })
    await tick()
    expect(budgets()).toHaveLength(1)
    expect(status().drainSince).toBeUndefined()
  })

  const removalTaint = { key: 'ToBeDeletedByClusterAutoscaler', value: '1', effect: 'NoSchedule' }
  test('a drain of a machine that is being removed, past its wait, ends a long transaction: the rollover that was put off for one goes on, ending it, and an event on the Database says so', async () => {
    database()
    await awake()
    await machine('machine-1', { unschedulable: true, taints: [removalTaint] })
    world.quiet = '3|60000'
    await tick()
    // a transaction open for a minute: put off, as for any rollover, and the drain keeps waiting
    expect(status()).toMatchObject({ phase: 'waiting', kind: 'drain' })
    expect(status().message).toContain('a transaction has been open for 60 s')
    expect(ctlCalls.some((c) => c.path === '/terminate')).toBe(false)
    expect(events().filter((e) => e.reason === 'DrainForced')).toHaveLength(0)
    // past the wait it goes on: the transaction is ended by the switch (the old compute is stopped)
    clock = Date.parse(status().drainSince) + 10 * 60_000 + 1000
    api.put({ ...dbObj(), status: { ...dbObj().status, rollover: { ...dbObj().status.rollover, putOffUntil: null } } })
    await tick()
    expect(status().phase).toBe('done')
    expect(ctlCalls.some((c) => c.path === '/terminate')).toBe(true)
    const forced = events().filter((e) => e.reason === 'DrainForced')
    expect(forced).toHaveLength(1)
    expect(forced[0]!.message).toContain('a transaction open for 60 s was ended')
  })

  test('a plain cordon is never forced: after the drain wait the long transaction is still waited for, the budget is lifted, and nothing is cut', async () => {
    database()
    await awake()
    await machine('machine-1', { unschedulable: true, taints: [{ key: 'node.kubernetes.io/unschedulable', effect: 'NoSchedule' }] })
    world.quiet = '3|60000'
    await tick()
    expect(status()).toMatchObject({ phase: 'waiting', kind: 'drain' })
    clock = Date.parse(status().drainSince) + 10 * 60_000 + 1000
    api.put({ ...dbObj(), status: { ...dbObj().status, rollover: { ...dbObj().status.rollover, putOffUntil: null } } })
    await tick()
    expect(status().phase).toBe('waiting')
    expect(status().message).toContain('a transaction has been open for 60 s')
    expect(ctlCalls.some((c) => c.path === '/terminate')).toBe(false)
    expect(events().filter((e) => e.reason === 'DrainForced')).toHaveLength(0)
    // the budget is lifted all the same: it holds an eviction, and nobody has been seen to evict
    expect(budgets()).toHaveLength(0)
    // the wait is over and nothing forces it: it is tried again at the normal put-off, not every minute (each try makes a standby)
    expect(Date.parse(status().putOffUntil) - clock).toBeGreaterThan(10 * 60_000)
  })
  test('a drain still within its wait is tried again within a minute, and one forced by a removal tool at the end of its wait too', async () => {
    database()
    await awake()
    await machine('machine-1', { unschedulable: true, taints: [{ key: 'node.kubernetes.io/unschedulable', effect: 'NoSchedule' }] })
    world.quiet = '3|60000'
    await tick()
    expect(status()).toMatchObject({ phase: 'waiting', kind: 'drain' })
    expect(Date.parse(status().putOffUntil) - clock).toBeLessThanOrEqual(60_000)
  })

  test('a person\'s rollover under way keeps its budget with rollovers off for the platform: it ends, and the budget goes with the next pass', async () => {
    database()
    await awake((await import('../src/control/config')).COMPUTE_SETTINGS_STAMP)
    await machine('machine-1')
    await tick()
    expect(budgets()).toHaveLength(1)
    const { ROLLOVER } = await import('../src/control/config')
    const real = ROLLOVER.enabled
    ROLLOVER.enabled = false
    try {
      const o = dbObj()
      api.put({ ...o, status: { ...o.status, rollover: { id: 'r-aaaaaaaaaaaa', kind: 'command', phase: 'preparing', oldPod: 'compute-orders-old', pods: ['compute-orders-old'], nodes: ['machine-1'] } } })
      ;(await import('../src/control/db-records')).forgetDbs()
      // the budget is looked at before the rollover under way is gone on (a layer that finds it puts it back)
      await tick()
      expect(budgets()).toHaveLength(1)
      expect(['done', 'waiting', 'failed']).toContain(status().phase)
      await tick()
      expect(budgets()).toHaveLength(0)
    } finally { ROLLOVER.enabled = real }
  })

  test('a compute that loses its Ready for a moment keeps its budget; one not Ready for as long as the reconciler waits before it calls it stuck loses it', async () => {
    database()
    await awake((await import('../src/control/config')).COMPUTE_SETTINGS_STAMP)
    await machine('machine-1')
    await tick()
    expect(budgets()).toHaveLength(1)
    const notReady = (agoMs: number) => {
      const p = podsNow().find((x) => x.metadata.name === 'compute-orders-old')!
      api.put({ ...p, status: { ...p.status, conditions: [{ type: 'Ready', status: 'False', lastTransitionTime: new Date(Date.now() - agoMs).toISOString() }] } })
    }
    notReady(20_000)
    await tick()
    expect(budgets()).toHaveLength(1)
    notReady((compute.STUCK_S + 60) * 1000)
    await tick()
    expect(budgets()).toHaveLength(0)
  })

  test('a drain with rollovers switched off for the platform makes no budget: nothing would roll the compute, and a drain would wait for nothing', async () => {
    database()
    await awake((await import('../src/control/config')).COMPUTE_SETTINGS_STAMP)
    await machine('machine-1')
    await tick()
    expect(budgets()).toHaveLength(1)
    await machine('machine-1', { unschedulable: true })
    const { ROLLOVER } = await import('../src/control/config')
    const real = ROLLOVER.enabled
    ROLLOVER.enabled = false
    try { await tick() } finally { ROLLOVER.enabled = real }
    expect(budgets()).toHaveLength(0)
    expect(status()?.kind).toBeUndefined()
    expect(ctlCalls).toEqual([])
  })

  test('a compute the rollover does not handle has no budget either, and one made while it was handled is taken back: a replica, a database being moved, a closed one, one with a reset or a restore pending, a compute that is not Ready', async () => {
    database()
    await awake((await import('../src/control/config')).COMPUTE_SETTINGS_STAMP)
    await machine('machine-1')
    await tick()
    expect(budgets()).toHaveLength(1)
    const o = dbObj()
    const cases: [string, Record<string, unknown>][] = [
      ['moving', { move: { state: 'copying' } }],
      ['repoint pending', { repoint: { state: 'switching', request: 'r-1', kind: 'reset' } }],
    ]
    for (const [name, status2] of cases) {
      api.put({ ...o, status: { ...o.status, ...status2 } })
      await tick()
      expect(budgets(), name).toHaveLength(0)
      api.put({ ...o })
      await tick()
      expect(budgets(), `${name} over`).toHaveLength(1)
    }
    // closed
    api.put({ ...o, status: { ...o.status, phase: 'Closed' } })
    await tick()
    expect(budgets(), 'closed').toHaveLength(0)
    api.put({ ...o })
    // not Ready
    const pod = podsNow().find((p) => p.metadata.name === 'compute-orders-old')!
    api.put({ ...pod, status: { ...pod.status, conditions: [{ type: 'Ready', status: 'False' }] } })
    await tick()
    expect(budgets(), 'not ready').toHaveLength(0)
  })

  test('a budget is owned by the compute\'s Deployment, so that it goes with the compute (a namespace taken away, a database deleted)', async () => {
    database()
    await awake((await import('../src/control/config')).COMPUTE_SETTINGS_STAMP)
    await machine('machine-1')
    await tick()
    expect(budgets()[0].metadata.ownerReferences).toEqual([expect.objectContaining({ kind: 'Deployment', name: 'compute-orders' })])
  })

  test('a drain of a machine with a sleeping database on it starts nothing, makes no budget and writes nothing to its status', async () => {
    database()
    await machine('machine-1', { unschedulable: true })
    await tick()
    expect(budgets()).toHaveLength(0)
    expect(dbObj().status.rollover).toBeUndefined()
    expect(podsNow()).toEqual([])
    expect(api.get('apps/v1', 'deployments', cns, 'compute-orders')).toBeUndefined()
  })

  test('a budget of a database that is gone goes with it', async () => {
    database()
    await awake((await import('../src/control/config')).COMPUTE_SETTINGS_STAMP)
    await machine('machine-1')
    await tick()
    expect(budgets()).toHaveLength(1)
    api.objects.delete(['peat.zabaca.com/v1alpha1', 'peat-db', 'databases', 'orders'].join('|'))
    ;(await import('../src/control/db-records')).forgetDbs()
    await tick()
    expect(budgets()).toHaveLength(0)
  })

  // a stop that comes while the door is shut: the pods it removes do not answer, and a call to one waits for its own timeout (a minute) with every connection held at the gateway
  const stopsSoon = () => setTimeout(() => { const d = deployment(); api.put({ ...d, spec: { ...d.spec, replicas: 0 } }) }, 30)

  test('a stop while the door is shut and the old compute is being asked to stop ends the rollover at once: the door opens, and no compute is made for it', async () => {
    database()
    await awake()
    roll.io.watchMs = 20
    const real = roll.io.ctl
    roll.io.ctl = async (ip, method, path, body, t) => {
      if (path !== '/terminate') return real(ip, method, path, body, t)
      ctlCalls.push({ ip, method, path, body })
      stopsSoon()
      return new Promise(() => {})
    }
    const t0 = Date.now()
    await start('step')
    expect(Date.now() - t0).toBeLessThan(5000)
    expect(status().phase).toBe('waiting')
    expect(status().message).toContain('its compute was stopped')
    expect(status().message).not.toContain('a new one is started')
    expect(status().failures).toBeUndefined()
    expect(podsNow()).toEqual([])
    // the next connection wakes it: the rollover did not
    expect(deployment().spec.replicas).toBe(0)
    expect(ctlCalls.some((c) => c.path === '/promote')).toBe(false)
  })

  test('a stop while the door is shut and the standby catches up ends the rollover at once, before the old compute is asked to stop', async () => {
    database()
    await awake()
    roll.io.watchMs = 20
    const real = roll.io.psql
    roll.io.psql = async (pod, sql, t, db) => {
      if (!sql.includes('pg_last_wal_replay_lsn') || status()?.phase !== 'switching') return real(pod, sql, t, db)
      stopsSoon()
      return new Promise<string>(() => {})
    }
    const t0 = Date.now()
    await start('step')
    expect(Date.now() - t0).toBeLessThan(5000)
    expect(status().phase).toBe('waiting')
    expect(status().message).toContain('its compute was stopped')
    expect(ctlCalls.some((c) => c.path === '/terminate')).toBe(false)
    expect(deployment().spec.replicas).toBe(0)
  })

  // the watch's own reads: an API server that answers 5xx, 429 or nothing says nothing of the compute, and is never taken for a stop
  for (const [what, answer] of [['a 500', () => Promise.resolve({ status: 500, json: { message: 'etcd is away' } })], ['a 429', () => Promise.resolve({ status: 429, json: { message: 'too many requests' } })], ['no answer at all', () => Promise.reject(new Error('connection reset'))]] as const) {
    test(`an API server that gives ${what} while the old compute is asked to stop does not end the rollover, and counts nothing: the database stays awake on its new compute`, async () => {
      database()
      await awake()
      roll.io.watchMs = 10
      const request = api.request.bind(api)
      let failing = false, reads = 0
      api.request = (m: string, path: string, body?: unknown, ct?: string) => {
        if (failing && m === 'GET' && path.endsWith('/deployments/compute-orders')) { reads++; return answer() as any }
        return request(m, path, body, ct)
      }
      const real = roll.io.ctl
      roll.io.ctl = async (ip, method, path, body, t) => {
        if (path !== '/terminate') return real(ip, method, path, body, t)
        failing = true
        await new Promise((r) => setTimeout(r, 120))
        failing = false
        return real(ip, method, path, body, t)
      }
      await start('step')
      expect(reads).toBeGreaterThan(2)
      expect(status().phase).toBe('done')
      expect(status().failures).toBeUndefined()
      expect(status().switchFailedAt).toBeUndefined()
      expect(deployment().spec.replicas).toBe(1)
      expect(podsNow().length).toBeGreaterThan(0)
    })
  }

  test('a read that fails is not called a stop: where the rollover itself asks whether its compute is still wanted, it is put off with a message that says the read failed, and nothing is counted', async () => {
    database()
    await awake()
    const request = api.request.bind(api)
    let failNow = false
    api.request = (m: string, path: string, body?: unknown, ct?: string) => (failNow && m === 'GET' && path.endsWith('/deployments/compute-orders') ? Promise.resolve({ status: 503, json: {} } as any) : request(m, path, body, ct))
    const sleep = roll.io.sleep
    roll.io.sleep = async (ms) => { await sleep(ms); failNow = true }
    await start('step')
    expect(status().phase).toBe('waiting')
    expect(status().message).toContain('could not be read')
    expect(status().message).not.toContain('stopped')
    expect(status().failures).toBeUndefined()
    expect(status().switchFailedAt).toBeUndefined()
  })

  // the wait for the promoted standby: the Deployment or the pods that cannot be read are read again, never the cold way, never a counted failure
  for (const [what, read] of [['the Deployment cannot be read (a 503)', (m: string, path: string) => m === 'GET' && path.endsWith('/deployments/compute-orders')], ['the pods cannot be listed (a 500)', (m: string, path: string) => m === 'GET' && path.includes('/pods?labelSelector=')]] as const) {
    test(`${what} while the promoted standby is waited for: the rollover reads again, ends well, and no cold start, failure or put-off is made`, async () => {
      database()
      await awake()
      const request = api.request.bind(api)
      let failing = false, failed = 0
      api.request = (m: string, path: string, body?: unknown, ct?: string) => {
        if (failing && read(m, path) && failed < 6) { failed++; return Promise.resolve({ status: 503, json: { message: 'the API server is busy' } } as any) }
        return request(m, path, body, ct)
      }
      const real = roll.io.ctl
      roll.io.ctl = async (ip, method, path, body, t) => { const r = await real(ip, method, path, body, t); if (path === '/promote') failing = true; return r }
      await start('step')
      expect(failed).toBe(6)
      expect(status().phase).toBe('done')
      expect(status().failures).toBeUndefined()
      expect(status().switchFailedAt).toBeUndefined()
      expect(status().message).not.toContain('cold')
      expect(deployment().spec.replicas).toBe(1)
    })
  }
  test('the cluster cannot be read for the whole wait for the promoted standby: the standby itself is asked, and when it runs the rollover ends well and says so; when it does not, it is the cold way and a counted failure', async () => {
    for (const standbyRuns of [true, false]) {
      api = new FakeKube()
      ;(await import('../src/control/db-records')).forgetDbs()
      database()
      await awake()
      const request = api.request.bind(api)
      let failing = false
      api.request = (m: string, path: string, body?: unknown, ct?: string) => (failing && m === 'GET' && path.endsWith('/deployments/compute-orders') ? Promise.resolve({ status: 503, json: {} } as any) : request(m, path, body, ct))
      const real = roll.io.ctl
      roll.io.ctl = async (ip, method, path, body, t) => {
        if (path === '/status' && ip === NEW_IP && failing && !standbyRuns) return { status: 200, json: { status: 'starting' } }
        const r = await real(ip, method, path, body, t); if (path === '/promote') failing = true; return r
      }
      await start('step')
      if (standbyRuns) {
        expect(status().phase).toBe('done')
        expect(status().message).toContain('the cluster could not be read')
        expect(status().message).toContain('answers as running')
        expect(status().failures).toBeUndefined()
      } else {
        expect(status().phase).toBe('failed')
        expect(status().message).toContain('was not Ready')
        expect(status().failures).toBe(1)
      }
    }
  })

  test('a stop while the standby is being promoted ends the rollover at once: the door opens, no compute is made for it, and nothing is counted against the database or the platform', async () => {
    database()
    await awake()
    roll.io.watchMs = 20
    const real = roll.io.ctl
    roll.io.ctl = async (ip, method, path, body, t) => {
      if (path !== '/promote') return real(ip, method, path, body, t)
      ctlCalls.push({ ip, method, path, body })
      stopsSoon()
      return new Promise(() => {})
    }
    const t0 = Date.now()
    await start('step')
    expect(Date.now() - t0).toBeLessThan(5000)
    expect(ctlCalls.some((c) => c.path === '/terminate')).toBe(true)
    expect(status().phase).toBe('waiting')
    expect(status().message).toContain('its compute was stopped')
    expect(status().message).not.toContain('a new one is started')
    expect(status().failures).toBeUndefined()
    expect(status().switchFailedAt).toBeUndefined()
    expect(deployment().spec.replicas).toBe(0)
  })

  test('a stop while the standby carries the cache ends the rollover at once, whatever the calls to the pods it removed would have taken', async () => {
    database()
    await awake()
    roll.io.watchMs = 20
    const real = roll.io.psql
    roll.io.psql = async (pod, sql, t, db) => {
      if (!sql.includes('get_local_cache_state')) return real(pod, sql, t, db)
      stopsSoon()
      return new Promise<string>(() => {})
    }
    const t0 = Date.now()
    await start('step')
    expect(Date.now() - t0).toBeLessThan(5000)
    expect(status().phase).toBe('waiting')
    expect(status().message).toContain('its compute was stopped')
    expect(status().message).not.toContain('the cache was not carried')
    expect(ctlCalls.some((c) => c.path === '/terminate')).toBe(false)
    expect(deployment().spec.replicas).toBe(0)
  })

  test('a lagging standby is waited for like a long transaction', async () => {
    database()
    await awake()
    world.replay = '0/1000000'
    await start()
    expect(status().phase).toBe('waiting')
    expect(status().message).toContain('the standby is not caught up')
    expect(ctlCalls.some((c) => c.path === '/terminate')).toBe(false)
  })

  test('a stop of the database meanwhile ends the rollover: its compute is not kept or made again for it', async () => {
    database()
    await awake()
    const real = roll.io.sleep
    roll.io.sleep = async (ms) => { await real(ms); const d = deployment(); api.put({ ...d, spec: { ...d.spec, replicas: 0 } }) }
    await start('step')
    expect(status().phase).toBe('waiting')
    expect(status().message).toContain('its compute was stopped')
    expect(status().failures).toBeUndefined()
    // an end that is not a success is put off: the next loop does not start another at once
    expect(Date.parse(status().putOffUntil)).toBeGreaterThan(clock)
    expect(ctlCalls.some((c) => c.path === '/terminate')).toBe(false)
  })

  test('unlogged tables with rows: an automatic rollover does not run and says why, a person\'s needs the word and then says they came up empty', async () => {
    database()
    await awake()
    world.unlogged = '3'
    const before = structuredClone(deployment().spec)
    await start('release')
    expect(status()).toMatchObject({ phase: 'waiting', unlogged: 3 })
    expect(status().message).toContain('3 unlogged table(s) hold rows')
    expect(status().failures).toBeUndefined()
    expect(Date.parse(status().putOffUntil)).toBeGreaterThan(clock)
    // nothing was made: no standby, the Deployment untouched, the old compute never asked
    expect(deployment().spec).toEqual(before)
    expect(ctlCalls).toEqual([])
    // a person's request without the word is told the same, and asked to say it
    await start('command')
    expect(status()).toMatchObject({ phase: 'waiting', unlogged: 3 })
    expect(status().message).toContain('--unlogged')
    // a person's request leaves no put-off behind: the rollover an owner's resize starts next is not held by it
    expect(status().putOffUntil).toBeUndefined()
    expect(ctlCalls).toEqual([])
    // with it, it goes ahead
    const o = dbObj()
    api.put({ ...o, spec: { ...o.spec, requests: { rollover: 'asked-2 unlogged' } } })
    await quietly(() => roll.rollOver(dbObj(), podsNow().find((p) => p.metadata.name === 'compute-orders-old'), { kind: 'start', trigger: 'command', why: 'a test' }))
    expect(status().phase).toBe('done')
    expect(status().message).toContain('3 unlogged table(s) came up empty')
    expect(status().unlogged).toBeUndefined()
  })

  test('a check that cannot be made is a put-off, never a failure: a table a tenant holds locked fails the unlogged check at its lock timeout, the old compute is not touched, nothing is counted against the database or the platform, and the check carries a lock timeout and reads each database by a name that cannot be taken for a connection string', async () => {
    database()
    await awake()
    world.databases = "we=ird'db"
    world.unloggedThrows = true
    for (let i = 0; i < 3; i++) await start('step')
    expect(status().phase).toBe('waiting')
    expect(status().message).toContain('whether unlogged tables hold rows could not be read')
    expect(status().failures).toBeUndefined()
    expect(status().switchFailedAt).toBeUndefined()
    expect(events()).toEqual([])
    expect(ctlCalls).toEqual([])
    expect(podsNow().map((p) => p.metadata.name)).toEqual(['compute-orders-old'])
    // three such databases do not stop the platform's automatic rollovers
    expect(rollover.platformStop([dbObj(), { ...dbObj(), metadata: { name: 'b' } }, { ...dbObj(), metadata: { name: 'c' } }])).toBeNull()
    // the check waits for a lock 2 s and a statement 10 s, and is asked of the database by its own name
    const asked = psqlCalls.filter((c) => c.sql.includes('relpersistence'))
    expect(asked.length).toBeGreaterThan(0)
    expect(asked[0]!.sql).toContain("lock_timeout = '2s'")
    expect(asked[0]!.sql).toContain("statement_timeout = '10s'")
    expect(asked[0]!.db).toBe("we=ird'db")
    expect(rollover.psqlCommand("we=ird'db")).toContain("dbname='we=ird\\'db'")
  })

  test('the stop of a database stays until a rollover of it ends well: a person\'s request that is only put off does not clear it, nor does time; one that ends well does', async () => {
    database()
    await awake()
    const o = dbObj()
    const stoppedAt = new Date(clock - 5 * 86_400_000).toISOString()
    api.put({ ...o, status: { ...o.status, rollover: { phase: 'stopped', failures: 3, failuresSince: new Date(clock - 3_600_000).toISOString(), stoppedAt, message: 'stopped' } } })
    world.unlogged = '2'
    await start('command')
    // put off (unlogged rows, no flag): the stop and the failures are still the database's
    expect(status().phase).toBe('waiting')
    expect(status()).toMatchObject({ stoppedAt, failures: 3 })
    const v = await verdict({ memory: { limit: '8Gi' } })
    expect(v.kind).toBe('stopped')
    // one that ends well clears them
    world.unlogged = '0'
    const o2 = dbObj()
    api.put({ ...o2, spec: { ...o2.spec, requests: { rollover: 'asked-3' } } })
    await quietly(() => roll.rollOver(dbObj(), podsNow().find((p) => p.metadata.name === 'compute-orders-old'), { kind: 'start', trigger: 'command', why: 'a test' }))
    expect(status().phase).toBe('done')
    expect(status().stoppedAt).toBeUndefined()
    expect(status().failures).toBeUndefined()
  })

  test('a database whose failures reach the stop is told once as an event, and a failed switch that reaches it says so', async () => {
    database()
    await awake()
    const o = dbObj()
    api.put({ ...o, status: { ...o.status, rollover: { phase: 'failed', failures: 3, failuresSince: new Date(clock - 60_000).toISOString(), message: 'failed' } } })
    ;(await import('../src/control/db-records')).forgetDbs()
    await quietly(() => roll.reconcileRollovers())
    await quietly(() => roll.reconcileRollovers())
    expect(status().phase).toBe('stopped')
    expect(status().stoppedAt).toBeDefined()
    expect(events().map((e) => e.reason)).toEqual(['RolloverStopped'])
    expect(events()[0]!.message).toContain('until a person asks')
    expect(events()[0]!.uid).toBe(dbObj().metadata.uid)
  })

  test('the third failed switch in a day says that the database starts no more rollovers by itself', async () => {
    database()
    await awake()
    world.terminateStatus = 500
    const o = dbObj()
    api.put({ ...o, status: { ...o.status, rollover: { phase: 'failed', failures: 2, failuresSince: new Date(clock - 60_000).toISOString() } } })
    await start('step')
    expect(status()).toMatchObject({ phase: 'failed', failures: 3 })
    expect(events().map((e) => e.reason)).toEqual(['RolloverFailed'])
    expect(events()[0]!.message).toContain('starts no more rollovers by itself')
  })

  test('a failure of the switch of a person\'s request is told, and is not counted toward the platform\'s stop', async () => {
    database()
    await awake()
    world.terminateStatus = 500
    await start('command')
    expect(status()).toMatchObject({ phase: 'failed', failures: 1 })
    expect(status().switchFailedAt).toBeUndefined()
    expect(events().map((e) => e.reason)).toEqual(['RolloverFailed'])
  })

  test('a rollover that ended after the databases were listed is not resumed from the old list (the second finish would write its record over the first)', async () => {
    database()
    await awake()
    const db = await import('../src/control/db-records')
    api.put({ ...dbObj(), status: { ...dbObj().status, rollover: { id: 'r-aaaaaaaaaaaa', phase: 'preparing', oldPod: 'compute-orders-old', pods: ['compute-orders-old'], nodes: ['machine-1'] } } })
    db.forgetDbs()
    await db.listDbs()
    // the list now says the rollover is under way; the object says it is done
    api.put({ ...dbObj(), status: { ...dbObj().status, rollover: { id: 'r-aaaaaaaaaaaa', phase: 'done', oldPod: 'compute-orders-old', completed: 'r-aaaaaaaaaaaa', message: 'rolled over: its cache was carried' } } })
    await quietly(() => roll.reconcileRollovers())
    await Promise.all([...roll.rolloversRunning.values()])
    expect(status()).toMatchObject({ phase: 'done', message: 'rolled over: its cache was carried' })
  })

  test('a layer that restarts: before the old compute was asked to stop the rollover is put back; after it, a standby that serves has the spec applied as the normal path applies it and is finished, and one that does not is replaced by a new compute made once every pod is gone', async () => {
    database()
    await awake()
    const fresh = async () => { (await import('../src/control/db-records')).forgetDbs() }
    // preparing: put back
    api.put({ ...dbObj(), status: { ...dbObj().status, rollover: { id: 'r-aaaaaaaaaaaa', phase: 'preparing', oldPod: 'compute-orders-old', pods: ['compute-orders-old'], nodes: ['machine-1'] } } })
    await fresh()
    await quietly(() => roll.resumeRollover(dbObj()))
    expect(status().phase).toBe('waiting')
    expect(status().pods).toBeUndefined()
    expect(podsNow().map((p) => p.metadata.name)).toEqual(['compute-orders-old'])
    // switching, the old compute not yet asked to stop (the layer ended in the settle): put back, the old compute serves on
    api.put({ ...dbObj(), status: { ...dbObj().status, rollover: { id: 'r-aaaaaaaaaaaa', phase: 'switching', oldPod: 'compute-orders-old', standbyPod: 'compute-orders-x' } } })
    await fresh()
    await quietly(() => roll.resumeRollover(dbObj()))
    expect(status().phase).toBe('waiting')
    expect(podsNow().map((p) => p.metadata.name)).toEqual(['compute-orders-old'])
    expect(ctlCalls).toEqual([])
    // switching, the old compute asked to stop (whether it answered or not is not known) and the standby not serving: never put back to the old compute; the old pod and the standby are gone, a new compute is made
    const standbyPod = (name: string, ready: boolean) => api.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name, namespace: cns, labels: { app: 'peat-compute', compute: 'orders', tenant, 'peat.zabaca.com/roll': 'r-bbbbbbbbbbbb' }, uid: `uid-${name}`, creationTimestamp: new Date(clock).toISOString() }, spec: { nodeName: 'machine-2' }, status: { phase: 'Running', podIP: NEW_IP, conditions: [{ type: 'Ready', status: ready ? 'True' : 'False' }] } })
    const asked = { id: 'r-bbbbbbbbbbbb', phase: 'switching', oldPod: 'compute-orders-old', standbyPod: 'compute-orders-sb', terminateAskedAt: new Date(clock).toISOString() }
    standbyPod('compute-orders-sb', false)
    api.put({ ...dbObj(), status: { ...dbObj().status, rollover: asked } })
    await fresh()
    await quietly(() => roll.resumeRollover(dbObj()))
    expect(status().phase).toBe('failed')
    expect(podsNow()).toEqual([])
    expect(deployment().spec.replicas).toBe(1)
    expect(ctlCalls.some((c) => c.path === '/promote')).toBe(false)
    // switching, the standby promoted and Ready: its spec is applied (the promotion of compute_ctl may have ended before it did), then finished, the spec the stored one
    await awake()
    standbyPod('compute-orders-sb', true)
    api.put({ ...dbObj(), status: { ...dbObj().status, rollover: asked } })
    await fresh()
    ctlCalls.length = 0
    await quietly(() => roll.resumeRollover(dbObj()))
    expect(status()).toMatchObject({ phase: 'done', completed: 'r-bbbbbbbbbbbb' })
    expect(ctlCalls.filter((c) => c.method === 'POST').map((c) => c.path)).toEqual(['/configure'])
    expect(ctlCalls.find((c) => c.path === '/configure')!.ip).toBe(NEW_IP)
    expect(ctlCalls.find((c) => c.path === '/configure')!.body.spec.mode).toBe('Primary')
    expect(stored().spec.mode).toBe('Primary')
  })

  test('the loop: a request starts a rollover, one under way on the same machine makes another wait, and a database that is asleep, closed or being moved is left alone', async () => {
    database({ memory: { limit: '768Mi' }, requests: { rollover: 'now-1' } })
    await awake()
    // another database's rollover holds machine-1
    api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'other', namespace: 'peat-db' }, status: { rollover: { id: 'r-cccccccccccc', phase: 'preparing', nodes: ['machine-1', 'machine-2'], oldPod: 'x' } } })
    ;(await import('../src/control/db-records')).forgetDbs()
    await quietly(() => roll.reconcileRollovers())
    expect(status()).toMatchObject({ phase: 'waiting' })
    expect(status().message).toContain('another rollover on its machine machine-1')
    expect(ctlCalls).toEqual([])
    // it ends: the request starts the rollover
    api.put({ ...api.get('peat.zabaca.com/v1alpha1', 'databases', 'peat-db', 'other'), status: {} })
    ;(await import('../src/control/db-records')).forgetDbs()
    await quietly(() => roll.reconcileRollovers())
    await Promise.all(roll.rolloversRunning.values())
    expect(status().phase).toBe('done')
    expect(dbObj().status.answered.rollover).toBe('now-1')
    // answered: it does not run again
    ctlCalls.length = 0
    ;(await import('../src/control/db-records')).forgetDbs()
    await quietly(() => roll.reconcileRollovers())
    expect(ctlCalls).toEqual([])
  })
  /** A stale compute that is due (first seen stale more than a day ago): an automatic rollover the loop would start. */
  const dueStale = () => api.put({ ...dbObj(), status: { ...dbObj().status, rollover: { phase: 'waiting', staleSince: new Date(clock - 26 * 3_600_000).toISOString() } } })
  /** Another database whose rollover is under way, on machines this one is not on, so that only the platform's own limit can hold this one. */
  const otherRolling = (rollover: Record<string, unknown> = { id: 'r-cccccccccccc', phase: 'preparing', nodes: ['machine-8', 'machine-9'], oldPod: 'x' }) => api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'other', namespace: 'peat-db' }, status: { rollover } })
  const fresh = async () => { (await import('../src/control/db-records')).forgetDbs() }
  test('the platform starts one automatic rollover at a time: a due stale compute waits, saying so and not put off, while another database\'s rollover is under way on other machines, and starts as that one ends', async () => {
    database()
    await awake()
    dueStale()
    otherRolling()
    await fresh()
    await quietly(() => roll.reconcileRollovers())
    await Promise.all(roll.rolloversRunning.values())
    expect(status()).toMatchObject({ phase: 'waiting' })
    expect(status().message).toContain('another rollover on the platform')
    expect(status().putOffUntil).toBeUndefined()
    expect(status().staleSince).toBeDefined()
    expect(ctlCalls).toEqual([])
    expect(podsNow().map((p) => p.metadata.name)).toEqual(['compute-orders-old'])
    // its end: the next pass starts this one (nothing was put off, so nothing waits for the put-off)
    api.put({ ...api.get('peat.zabaca.com/v1alpha1', 'databases', 'peat-db', 'other'), status: { rollover: { id: 'r-cccccccccccc', phase: 'done', completed: 'r-cccccccccccc', endedAt: new Date(clock).toISOString() } } })
    await fresh()
    await quietly(() => roll.reconcileRollovers())
    await Promise.all(roll.rolloversRunning.values())
    expect(status()).toMatchObject({ phase: 'done', kind: 'release' })
  })
  test('a person\'s request is not held by another database\'s rollover on the platform', async () => {
    database({ memory: { limit: '768Mi' }, requests: { rollover: 'now-1' } })
    await awake()
    otherRolling()
    await fresh()
    await quietly(() => roll.reconcileRollovers())
    await Promise.all(roll.rolloversRunning.values())
    expect(status()).toMatchObject({ phase: 'done', kind: 'command' })
  })
  test('computes.rollover.concurrency lets that many automatic rollovers run together: with 2, one other under way does not hold a due one', async () => {
    const { ROLLOVER } = await import('../src/control/config')
    database()
    await awake()
    dueStale()
    otherRolling()
    await fresh()
    ROLLOVER.concurrency = 2
    try {
      await quietly(() => roll.reconcileRollovers())
      await Promise.all(roll.rolloversRunning.values())
    } finally { ROLLOVER.concurrency = 1 }
    expect(status()).toMatchObject({ phase: 'done', kind: 'release' })
  })
  test('a rollover this pass started counts at once, from its machine and its status both and never twice, so that the next database of the same pass waits; the one that is itself under way is not counted against itself', async () => {
    database()
    await awake()
    dueStale()
    await fresh()
    // held where it begins (its first look at the sessions), so that what the loop knows of it is read while it is under way
    let open!: () => void
    const gate = new Promise<void>((res) => { open = res })
    const realPsql = roll.io.psql
    roll.io.psql = async (pod, sql, t, db) => { if (sql.includes('pg_stat_activity')) await gate; return realPsql(pod, sql, t, db) }
    try {
      await quietly(() => roll.reconcileRollovers())
      expect(roll.rolloversUnderWay([], 'someone-else')).toBe(1)
      expect(status().phase).toBe('preparing')
      expect(roll.rolloversUnderWay([dbObj()], 'someone-else')).toBe(1)
      expect(roll.rolloversUnderWay([dbObj()], 'orders')).toBe(0)
      open()
      await Promise.all(roll.rolloversRunning.values())
    } finally { open(); roll.io.psql = realPsql }
    expect(status().phase).toBe('done')
    expect(roll.rolloversUnderWay([dbObj()], 'someone-else')).toBe(0)
  })
  test('a status that says under way for longer than a rollover takes, with no run behind it, holds no one back: a record a layer that is gone left must not stop every automatic rollover on the platform', () => {
    const under = (name: string, startedAt?: string) => ({ metadata: { namespace: 'peat-db', name }, status: { rollover: { phase: 'switching', id: 'r-cccccccccccc', ...(startedAt ? { startedAt } : {}) } } })
    const ago = (ms: number) => new Date(clock - ms).toISOString()
    expect(roll.rolloversUnderWay([under('a', ago(60_000)), under('b', ago(30 * 60_000))], 'z', clock)).toBe(2)
    expect(roll.rolloversUnderWay([under('a', ago(roll.UNDER_WAY_MAX_MS + 1000))], 'z', clock)).toBe(0)
    // one that says nothing of when it began is counted (it cannot be judged old)
    expect(roll.rolloversUnderWay([under('a')], 'z', clock)).toBe(1)
    // a database that is not under way is not counted, and neither is the one asking
    expect(roll.rolloversUnderWay([{ metadata: { namespace: 'peat-db', name: 'a' }, status: { rollover: { phase: 'done' } } }, under('z', ago(1000))], 'z', clock)).toBe(0)
  })
  test('a run that goes on longer than a rollover takes is seen: told once in the log and in a counter while it holds back the other automatic rollovers, and told again for no one when it ends; a status with no run behind it is told as no longer counted', async () => {
    const { counters } = await import('../src/control/watch')
    const told = async (f: () => void) => { const lines: string[] = []; const log = console.log; console.log = (...a: unknown[]) => { lines.push(a.join(' ')) }; try { f() } finally { console.log = log } return lines }
    database()
    await awake()
    dueStale()
    await fresh()
    let open!: () => void
    const gate = new Promise<void>((res) => { open = res })
    const realPsql = roll.io.psql
    roll.io.psql = async (pod, sql, t, db) => { if (sql.includes('pg_stat_activity')) await gate; return realPsql(pod, sql, t, db) }
    const before = counters['rollover_stuck_total'] ?? 0
    try {
      await quietly(() => roll.reconcileRollovers())
      expect(await told(() => roll.warnStuck([dbObj()], clock + 60_000))).toEqual([])
      const later = clock + roll.UNDER_WAY_MAX_MS + 60_000
      const lines = await told(() => roll.warnStuck([dbObj()], later))
      expect(lines).toHaveLength(1)
      expect(lines[0]).toContain('rollover peat-db/orders: its rollover has run for 61 min')
      expect(lines[0]).toContain('holds back every other automatic rollover')
      expect(counters['rollover_stuck_total']).toBe(before + 1)
      // once, not every pass
      expect(await told(() => roll.warnStuck([dbObj()], later + 2000))).toEqual([])
      expect(counters['rollover_stuck_total']).toBe(before + 1)
      open()
      await Promise.all(roll.rolloversRunning.values())
    } finally { open(); roll.io.psql = realPsql }
    expect(status().phase).toBe('done')
    expect(await told(() => roll.warnStuck([dbObj()], clock + 2 * roll.UNDER_WAY_MAX_MS))).toEqual([])
    // a status that says under way and no run is behind it: told once, and not counted
    const orphan = { metadata: { namespace: 'peat-db', name: 'gone' }, status: { rollover: { phase: 'switching', startedAt: new Date(clock - 2 * 3_600_000).toISOString() } } }
    const lines = await told(() => { roll.warnStuck([orphan], clock); roll.warnStuck([orphan], clock) })
    expect(lines).toHaveLength(1)
    expect(lines[0]).toContain('rollover peat-db/gone: its status has said a rollover is under way for 120 min and no run of this layer is behind it')
  })
  test('a database that is being reset or restored in place is left alone, a person\'s request too: its compute is about to be stopped and its timeline changed', async () => {
    database({ memory: { limit: '768Mi' }, requests: { rollover: 'now-1' } }, {}, { repoint: { kind: 'reset', request: 'r1', state: 'preparing' } })
    await awake()
    ;(await import('../src/control/db-records')).forgetDbs()
    await quietly(() => roll.reconcileRollovers())
    await Promise.all(roll.rolloversRunning.values())
    expect(status()).toBeUndefined()
    expect(ctlCalls).toEqual([])
    // it ended: the request starts the rollover
    api.put({ ...dbObj(), status: { ...dbObj().status, repoint: { kind: 'reset', request: 'r1', state: 'done' } } })
    ;(await import('../src/control/db-records')).forgetDbs()
    await quietly(() => roll.reconcileRollovers())
    await Promise.all(roll.rolloversRunning.values())
    expect(status().phase).toBe('done')
  })

  // ---- the fix round: each of these fails on the rollover as it was first written

  /** The lease taken by another pod: this one is no longer the acting control layer, as it sees at its next tick. */
  const loseLease = async () => {
    const lease = api.get('coordination.k8s.io/v1', 'leases', platformNs, 'peat-control-leader')
    api.put({ ...lease, spec: { ...lease.spec, holderIdentity: 'another-pod' } })
    await quietly(() => leader.leaderTick())
    expect(leader.isLeader).toBe(false)
  }
  const regainLease = async () => {
    const lease = api.get('coordination.k8s.io/v1', 'leases', platformNs, 'peat-control-leader')
    api.put({ ...lease, spec: { ...lease.spec, holderIdentity: leader.ME } })
    await quietly(() => leader.leaderTick())
    expect(leader.isLeader).toBe(true)
  }
  const afterSleeps = (n: number, act: () => Promise<void>) => {
    const real = roll.io.sleep
    let left = n
    roll.io.sleep = async (ms) => { await real(ms); if (left > 0 && --left === 0) await act() }
  }

  test('the pooled address: a standby that cannot catch up is put off before the poolers are held: they are never paused for a rollover that does not switch', async () => {
    database()
    await awake()
    const order: string[] = []
    const [realPause, realResume, real] = [roll.io.pausePool, roll.io.resumePool, roll.io.sleep]
    roll.io.sleep = async (ms) => { await real(ms); if (ms === roll.ROLLOVER_SETTLE_MS) world.replay = '0/1000000' }
    roll.io.pausePool = async () => { order.push('pause'); return null }
    roll.io.resumePool = async () => { order.push('resume') }
    try { await start('step') } finally { roll.io.sleep = real; roll.io.pausePool = realPause; roll.io.resumePool = realResume }
    expect(status().phase).toBe('waiting')
    expect(order).toEqual([])
  })
  test('a standby that cannot catch up with the writes that went on while the door was shut is not asked to take over: the old compute is not stopped, the rollover is put off with no failure counted', async () => {
    database()
    await awake()
    // caught up when the moment is chosen; behind by the time the door has been shut
    const real = roll.io.sleep
    roll.io.sleep = async (ms) => { await real(ms); if (ms === roll.ROLLOVER_SETTLE_MS) world.replay = '0/1000000' }
    await start('step')
    expect(status()).toMatchObject({ phase: 'waiting' })
    expect(status().message).toContain('could not catch up')
    expect(status().failures).toBeUndefined()
    expect(Date.parse(status().putOffUntil)).toBeGreaterThan(clock)
    expect(ctlCalls.some((c) => c.path === '/terminate')).toBe(false)
    expect(podsNow().map((p) => p.metadata.name)).toEqual(['compute-orders-old'])
    expect(deployment().spec.template.metadata.labels['peat.zabaca.com/roll']).toBeUndefined()
  })
  test('a standby a few bytes behind that is not replaying (a stalled replay) is not asked to take over either: it would not reach the position the old compute stops at', async () => {
    database()
    await awake()
    const real = roll.io.sleep
    roll.io.sleep = async (ms) => { await real(ms); if (ms === roll.ROLLOVER_SETTLE_MS) world.replay = '0/4FF0000' }
    await start('step')
    expect(status().phase).toBe('waiting')
    expect(status().message).toContain('its replay is not moving')
    expect(status().failures).toBeUndefined()
    expect(ctlCalls.some((c) => c.path === '/terminate')).toBe(false)
    expect(podsNow().map((p) => p.metadata.name)).toEqual(['compute-orders-old'])
  })
  test('a standby that catches up within a moment after the door is shut is asked to take over', async () => {
    database()
    await awake()
    const real = roll.io.sleep
    let n = 0
    roll.io.sleep = async (ms) => { await real(ms); if (ms === roll.ROLLOVER_SETTLE_MS) world.replay = '0/1000000'; else if (world.replay === '0/1000000' && ++n === 3) world.replay = '0/5000000' }
    await start()
    expect(status().phase).toBe('done')
  })

  test('a stop that this layer does not know of (its lease taken by another pod) while the standby is made ends the rollover where it is: nothing is cleaned up and nothing written, the acting layer goes on from the status', async () => {
    database()
    await awake()
    afterSleeps(1, loseLease)
    await start()
    // the standby, the rollover's template and the status are as the acting layer finds them
    expect(status().phase).toBe('preparing')
    expect(deployment().spec.template.metadata.labels['peat.zabaca.com/roll']).toBeDefined()
    expect(podsNow().length).toBe(2)
    expect(ctlCalls.some((c) => c.path === '/terminate')).toBe(false)
    await regainLease()
  })
  test('a lease lost in the switch: before the old compute is stopped nothing is touched, and after the promotion the end is not run by this layer, which the acting one finishes from the status', async () => {
    database()
    await awake()
    // lost with the door shut (the settle): the old compute is not asked to stop
    const real = roll.io.sleep
    roll.io.sleep = async (ms) => { await real(ms); if (ms === roll.ROLLOVER_SETTLE_MS) await loseLease() }
    await start()
    expect(status().phase).toBe('switching')
    expect(ctlCalls.some((c) => c.path === '/terminate')).toBe(false)
    expect(podsNow().length).toBe(2)
    // the acting layer finds it switching with the old compute never asked: put back
    await regainLease()
    ;(await import('../src/control/db-records')).forgetDbs()
    roll.io.sleep = real
    await quietly(() => roll.resumeRollover(dbObj()))
    expect(status().phase).toBe('waiting')
    expect(podsNow().map((p) => p.metadata.name)).toEqual(['compute-orders-old'])
  })
  test('a lease lost after the promotion: this layer does not write the end; the acting layer, finding the promoted standby Ready, applies its spec and finishes', async () => {
    database()
    await awake()
    const realCtl = roll.io.ctl
    roll.io.ctl = async (ip, method, path, body, t) => { const r = await realCtl(ip, method, path, body, t); if (path === '/promote') await loseLease(); return r }
    await start()
    expect(status().phase).toBe('switching')
    expect(status().terminateAskedAt).toBeDefined()
    expect(status().completed).toBeUndefined()
    // nothing was undone: the promoted standby is there and Ready
    expect(podsNow().length).toBe(2)
    await regainLease()
    roll.io.ctl = realCtl
    ;(await import('../src/control/db-records')).forgetDbs()
    ctlCalls.length = 0
    await quietly(() => roll.resumeRollover(dbObj()))
    expect(status().phase).toBe('done')
    expect(ctlCalls.some((c) => c.path === '/configure')).toBe(true)
  })

  test('the old compute replaced while the standby is made (its machine lost): the rollover is put back at once, so that the Deployment does not make the next compute from the rollover\'s template as a replica and leave the database with no writer', async () => {
    database()
    await awake()
    afterSleeps(1, async () => { await api.request('DELETE', `/api/v1/namespaces/${cns}/pods/compute-orders-old`) })
    await start()
    expect(status().phase).toBe('waiting')
    expect(status().message).toContain('was replaced meanwhile')
    expect(status().failures).toBeUndefined()
    expect(deployment().spec.template.metadata.labels['peat.zabaca.com/roll']).toBeUndefined()
    expect(podsNow().filter((p) => p.metadata.labels['peat.zabaca.com/roll'])).toEqual([])
    expect(ctlCalls.some((c) => c.path === '/terminate' || c.path === '/promote')).toBe(false)
  })

  // ---- an upgrade in the middle of a rollover (2026-12-14): the clean-up is refused by the admission policy, and the surge pod it leaves blocks every later rollover
  //
  // The API server's judgement of the compute policy's second validation (the one that refused the clean-up) is played here from the policy the operator renders, read back from the object: the list of images
  // it names, and the rule that a change keeping every image of a compute is not judged on them. The install test applies the real policy to a real API server (.github/peat/install-test.sh).
  const BEFORE_RELEASE = 'ghcr.io/zabaca/peat/compute-pg19:release-0'
  /** The policy as the operator renders it for the platform at `release-a`, after an upgrade from `release-0` (the fix) or as it rendered it before (no earlier release): the images it names. */
  const policyImages = (afterUpgrade: boolean): string[] => {
    const before = { ...r.images, release: 'release-0', compute: { 18: 'ghcr.io/zabaca/peat/compute-pg18:release-0', 19: BEFORE_RELEASE } }
    const policy = render(r, makeMissing({}), undefined, undefined, afterUpgrade ? computeImagesOf({ fromImages: before, toImages: r.images }) : []).find((m) => m.metadata.name === 'peat-control-computes-of-the-compute-images' && m.kind === 'ValidatingAdmissionPolicy')!
    const list = /variables\.keepsImages \|\| .*?c\.image in \[([^\]]*)\]/.exec((policy.spec as any).validations[1].expression)![1]!
    return list.split(',').map((x) => x.trim().replace(/^'|'$/g, ''))
  }
  /** The API server refusing (422) what the policy refuses of the control layer's account: a compute Deployment made to hold an image the policy does not name, unless it keeps the images it had. */
  const judging = (allowed: string[]) => {
    // a policy replaces the one before it (the operator renders one at a time), so it is put over the API server itself, never over an earlier policy
    const request = ((api as any).unjudged ??= api.request.bind(api)) as typeof api.request
    const imagesOf = (t: any): string[] => [...(t?.spec?.containers ?? []), ...(t?.spec?.initContainers ?? [])].map((c: any) => c.image)
    api.request = (m: string, path: string, body?: unknown, ct?: string) => {
      const name = /\/apis\/apps\/v1\/namespaces\/[^/]+\/deployments\/([^/?]+)$/.exec(path)?.[1]
      const ops = ct === 'application/json-patch+json' && Array.isArray(body) ? (body as any[]) : []
      const made = ops.find((o) => o.path === '/spec/template')?.value ?? (name && m !== 'GET' && m !== 'DELETE' ? (body as any)?.spec?.template : undefined)
      if (name && made) {
        const live = api.get('apps/v1', 'deployments', cns, name)
        const keeps = !!live && JSON.stringify(imagesOf(live.spec?.template)) === JSON.stringify(imagesOf(made))
        if (!keeps && !imagesOf(made).every((i) => allowed.includes(i))) return Promise.resolve({ status: 422, json: { message: `ValidatingAdmissionPolicy 'peat-control-computes-of-the-compute-images' with binding 'peat-control-computes-of-the-compute-images' denied request: the control layer's account may make a Deployment only of the platform's compute images (a change that keeps a compute's images is not judged on them)` } })
      }
      return request(m, path, body, ct) as any
    }
  }
  /** The compute as an upgrade left it: made on the release before, so its Deployment and its pod hold that release's image, and the control layer now names the new one. */
  const onTheReleaseBefore = () => {
    const dep = deployment()
    for (const c of dep.spec.template.spec.containers) c.image = BEFORE_RELEASE
    api.put(dep)
    const pod = api.get('v1', 'pods', cns, 'compute-orders-old')
    for (const c of pod.spec.containers) c.image = BEFORE_RELEASE
    api.put(pod)
  }
  const containerImages = (t: any): string[] => t.spec.containers.map((c: any) => c.image)
  /** The acting layer ended while the standby is made, and the other replica put the rollover back: what the layer taking over finds and does (the log of a drain of 2026-12-14). */
  const endedWhileTheStandbyIsMade = async () => {
    afterSleeps(1, loseLease)
    await start('release')
    expect(status().phase).toBe('preparing')
    expect(podsNow().length).toBe(2)
    await regainLease()
    ;(await import('../src/control/db-records')).forgetDbs()
    roll.io.sleep = async (ms: number) => { clock += ms; worldStep() }
    await quietly(() => roll.resumeRollover(dbObj()))
  }
  const asked = (n: string) => { api.put({ ...dbObj(), spec: { ...dbObj().spec, requests: { rollover: n } } }); return (async () => (await import('../src/control/db-records')).forgetDbs())() }

  test('an upgrade, a rollover started, the acting control layer ended while the standby is made: the clean-up is admitted, the database ends with one Ready compute and no surge pod, and a later rollover starts and ends', async () => {
    database()
    await awake()
    onTheReleaseBefore()
    judging(policyImages(true))
    const before = structuredClone(deployment().spec.template)
    await endedWhileTheStandbyIsMade()
    // the clean-up was admitted: no refusal in the status, the Deployment holds the template it had (the release before's image, no rollover's label), and the rollover's keys are gone
    expect(status().phase).toBe('waiting')
    expect(status().message).not.toContain('the cleanup did not finish')
    expect(deployment().spec.template).toEqual(before)
    expect(containerImages(deployment().spec.template)).toEqual([BEFORE_RELEASE])
    expect(secretKeys().filter((k) => k !== 'config.json')).toEqual([])
    // one compute, Ready, and no surge pod (the Deployment makes none: its template is the old pod's)
    worldStep()
    expect(podsNow().map((p) => p.metadata.name)).toEqual(['compute-orders-old'])
    expect(podsNow().every((p) => p.status.conditions.some((c: any) => c.type === 'Ready' && c.status === 'True'))).toBe(true)
    // a later rollover (a person's) starts and ends: the compute is replaced by one of the new release's image
    await asked('again-1')
    await tick()
    expect(status()).toMatchObject({ phase: 'done', kind: 'command' })
    expect(containerImages(deployment().spec.template)).toEqual([r.images.compute[19]])
    expect(secretKeys().filter((k) => k !== 'config.json')).toEqual([])
  })

  test('the same sequence under the policy as it was (the previous release not named): the clean-up is refused and the Deployment keeps the rollover\'s template, which is the state the defect left', async () => {
    database()
    await awake()
    onTheReleaseBefore()
    judging(policyImages(false))
    await endedWhileTheStandbyIsMade()
    expect(status().message).toContain('the cleanup did not finish')
    expect(status().message).toContain('422')
    expect(deployment().spec.template.metadata.labels['peat.zabaca.com/roll']).toBeDefined()
    expect(secretKeys().filter((k) => k !== 'config.json').length).toBe(2)
  })

  describe('a pod a rollover left behind, never Ready (the Deployment kept the abandoned template)', () => {
    /** The state the refused clean-up left: the Deployment on the rollover's template and strategy, its keys in the Secret, the old compute serving, and the surge pod of the template, newest and never Ready. */
    let template: any
    const leftBehind = async () => {
      onTheReleaseBefore()
      template = structuredClone(deployment().spec.template)
      judging(policyImages(false))
      await endedWhileTheStandbyIsMade()
      worldStep()
      const surge = podsNow().filter((p) => p.metadata.labels['peat.zabaca.com/roll'])
      expect(surge.length).toBe(1)
      expect(surge[0]!.status.conditions[0]).toMatchObject({ type: 'Ready', status: 'False' })
      return surge[0]!.metadata.name as string
    }
    /** The operator has rendered the policy as it now does (the clean-up is admitted). */
    const policyFixed = () => judging(policyImages(true))

    test('it is no compute of the database: the compute is the old pod, the gateways read it Ready, and no stuck replacement judges it', async () => {
      database()
      await awake()
      const surge = await leftBehind()
      ;(await import('../src/control/db-records')).forgetDbs(); view.forgetClusters(); view.forgetAddrs()
      expect((await compute.livePod('orders'))?.metadata.name).toBe('compute-orders-old')
      expect((await view.clusterOne('orders')).status).toMatchObject({ readyInstances: 1, currentPrimary: 'compute-orders-old' })
      expect((await view.computeAddrs())['orders']).toBe(OLD_IP)
      expect(rollover.rolloverOwns(podsNow().find((p) => p.metadata.name === surge), dbObj().status.rollover)).toBe(true)
      expect(rollover.currentDuringRollover(podsNow().find((p) => p.metadata.name === surge), dbObj().status.rollover)).toBe(false)
    })

    test('the loop takes it back before anything starts: the Deployment is put back, the pod removed and the keys gone, and a person\'s rollover then starts and ends', async () => {
      database()
      await awake()
      await leftBehind()
      policyFixed()
      await asked('again-1')
      const before = ctlCalls.length
      await tick()
      expect(secretKeys().filter((k) => k !== 'config.json')).toEqual([])
      expect(status()).toMatchObject({ phase: 'done', kind: 'command' })
      // the rollover it then ran made its standby after the Deployment was right, so its saved template was the compute's own and not the abandoned one
      expect(ctlCalls.length).toBeGreaterThan(before)
      expect(deployment().spec.template.metadata.labels['peat.zabaca.com/roll']).toBe(status().id)
      expect(deployment().spec.strategy.rollingUpdate).toEqual({ maxSurge: 1, maxUnavailable: 1 })
    })

    test('with no rollover asked, one pass leaves the database as a compute alone: the Deployment on its own template, one Ready pod, no keys', async () => {
      database()
      await awake()
      const surge = await leftBehind()
      policyFixed()
      const lines: string[] = []
      const log = console.log
      console.log = (...a: unknown[]) => { lines.push(a.join(' ')) }
      try { await roll.reconcileRollovers(); await Promise.all([...roll.rolloversRunning.values()]) } finally { console.log = log }
      expect(lines.some((l) => l.includes('rollover peat-db/orders: the pods of the rollover') && l.includes('were never Ready'))).toBe(true)
      expect(deployment().spec.template).toEqual(template)
      expect(secretKeys().filter((k) => k !== 'config.json')).toEqual([])
      worldStep()
      expect(podsNow().map((p) => p.metadata.name)).toEqual(['compute-orders-old'])
      expect(podsNow().some((p) => p.metadata.name === surge)).toBe(false)
      expect(watch.counters['rollover_leftovers_cleared_total']).toBeGreaterThan(0)
    })

    test('while the Deployment cannot be put back (the policy still refuses it) no rollover starts, nothing is torn down, and the status says why', async () => {
      database()
      await awake()
      const surge = await leftBehind()
      await asked('again-1')
      const calls = ctlCalls.length
      await tick()
      expect(status().message).toContain('an earlier rollover left its template in the compute\'s Deployment and it could not be put back')
      expect(status().message).toContain('no rollover of it starts until it is')
      // no standby was made for the person's request, the old compute serves on, the surge pod is left for the Deployment to hold
      expect(ctlCalls.length).toBe(calls)
      expect(podsNow().some((p) => p.metadata.name === 'compute-orders-old')).toBe(true)
      expect(status().phase).not.toBe('preparing')
      expect(podsNow().some((p) => p.metadata.name === surge)).toBe(true)
    })

    test('a pod that is Ready under the label of a rollover that is over is a compute that serves (a status that was lost): nothing of that rollover is touched', async () => {
      database()
      await awake()
      const surge = await leftBehind()
      policyFixed()
      // the surge pod serves, as a promoted standby does whose rollover's status is gone
      const p = podsNow().find((x) => x.metadata.name === surge)!
      api.put({ ...p, status: { ...p.status, conditions: [{ type: 'Ready', status: 'True' }] } })
      const dep = structuredClone(deployment().spec.template)
      await tick()
      expect(deployment().spec.template).toEqual(dep)
      expect(podsNow().some((x) => x.metadata.name === surge)).toBe(true)
      expect(secretKeys().filter((k) => k !== 'config.json').length).toBe(2)
    })

    test('a Deployment that holds the abandoned template with no copy of what it was in the Secret is left as it is: nothing is removed, and the status says so', async () => {
      database()
      await awake()
      const surge = await leftBehind()
      policyFixed()
      const secret = api.get('v1', 'secrets', cns, 'compute-orders')
      for (const k of Object.keys(secret.data)) if (k.startsWith('before-')) delete secret.data[k]
      api.put(secret)
      await tick()
      expect(status().message).toContain('the copy of what it was before is not in the compute\'s Secret')
      expect(deployment().spec.template.metadata.labels['peat.zabaca.com/roll']).toBeDefined()
      expect(podsNow().some((p) => p.metadata.name === surge)).toBe(true)
    })

    for (const code of [500, 429]) {
      test(`the API server failing for a moment (HTTP ${code} reading the Deployment) is no sign it is gone: nothing is removed and the copy's keys stay, and the next pass, when it answers, puts the Deployment back`, async () => {
        database()
        await awake()
        const surge = await leftBehind()
        policyFixed()
        const keys = secretKeys().filter((k) => k !== 'config.json')
        expect(keys.length).toBe(2)
        const cleared = watch.counters['rollover_leftovers_cleared_total'] ?? 0
        api.forced.set(`GET /apis/apps/v1/namespaces/${cns}/deployments/compute-orders`, { status: code, json: {} })
        await tick()
        expect(status().message).toContain(`HTTP ${code}`)
        expect(status().message).toContain('no rollover of it starts until it is')
        // the template was not restored, so the pod of it is still there to be taken back, and the copy that restores it is still kept
        expect(deployment().spec.template.metadata.labels['peat.zabaca.com/roll']).toBeDefined()
        expect(podsNow().some((p) => p.metadata.name === surge)).toBe(true)
        expect(secretKeys().filter((k) => k !== 'config.json')).toEqual(keys)
        expect(watch.counters['rollover_leftovers_cleared_total'] ?? 0).toBe(cleared)
        // the API server answers again: the Deployment is put back as it was, and the pod and the keys go
        api.forced.delete(`GET /apis/apps/v1/namespaces/${cns}/deployments/compute-orders`)
        await tick()
        expect(deployment().spec.template).toEqual(template)
        expect(secretKeys().filter((k) => k !== 'config.json')).toEqual([])
        expect(podsNow().some((p) => p.metadata.name === surge)).toBe(false)
      })
    }

    test('a Deployment that is gone (404) has no template to put back: the pods of the rollover and its keys are removed', async () => {
      database()
      await awake()
      const surge = await leftBehind()
      policyFixed()
      api.forced.set(`GET /apis/apps/v1/namespaces/${cns}/deployments/compute-orders`, { status: 404, json: {} })
      await tick()
      expect(status().message ?? '').not.toContain('could not be put back')
      expect(podsNow().some((p) => p.metadata.name === surge)).toBe(false)
      expect(secretKeys().filter((k) => k !== 'config.json')).toEqual([])
    })

    test('a compute started since the Deployment was read (a wake made its own template) is not overwritten: the patch is made only while the template is still the rollover\'s, and nothing is removed', async () => {
      database()
      await awake()
      const surge = await leftBehind()
      policyFixed()
      const request = api.request.bind(api)
      let woke = false
      api.request = (m: string, path: string, body?: unknown, ct?: string) => {
        // between the read and the patch, a wake makes its own template (no rollover's label)
        if (m === 'PATCH' && ct === 'application/json-patch+json' && path.endsWith('/deployments/compute-orders') && !woke) {
          woke = true
          const dep = deployment()
          delete dep.spec.template.metadata.labels['peat.zabaca.com/roll']
          dep.spec.template.metadata.labels['woke'] = 'yes'
          api.put(dep)
        }
        return request(m, path, body, ct) as any
      }
      await tick()
      expect(woke).toBe(true)
      expect(deployment().spec.template.metadata.labels['woke']).toBe('yes')
      expect(deployment().spec.template.metadata.labels['peat.zabaca.com/roll']).toBeUndefined()
      expect(podsNow().some((p) => p.metadata.name === surge)).toBe(true)
      expect(secretKeys().filter((k) => k !== 'config.json').length).toBe(2)
    })

    test('the same refusal met pass after pass is told once in the log, and again when its message changes', async () => {
      database()
      await awake()
      await leftBehind()
      const lines: string[] = []
      const log = console.log
      console.log = (...a: unknown[]) => { lines.push(a.join(' ')) }
      try { for (let i = 0; i < 3; i++) { await roll.reconcileRollovers(); await Promise.all([...roll.rolloversRunning.values()]); (await import('../src/control/db-records')).forgetDbs() } } finally { console.log = log }
      expect(lines.filter((l) => l.includes('could not be put back')).length).toBe(1)
    })
  })

  test('what fails after the status says done is told and not undone: the promoted compute that serves is never taken down, and the old template is not put back', async () => {
    database()
    await awake()
    const realCtl = roll.io.ctl
    roll.io.ctl = async (ip, method, path, body, t) => {
      const r = await realCtl(ip, method, path, body, t)
      // the Deployment cannot be patched from here on, nor its Secret's keys removed
      if (path === '/promote') { api.forced.set(`PATCH /apis/apps/v1/namespaces/${cns}/deployments/compute-orders`, { status: 500, json: {} }); api.forced.set(`PATCH /api/v1/namespaces/${cns}/secrets/compute-orders`, { status: 500, json: {} }) }
      return r
    }
    await start()
    expect(status().phase).toBe('done')
    expect(status().message).toContain('rolled over to')
    // the standby that was promoted is still there, and is the Deployment's template
    expect(podsNow().some((p) => p.metadata.labels['peat.zabaca.com/roll'] && p.status.conditions?.some((x: any) => x.type === 'Ready' && x.status === 'True'))).toBe(true)
    expect(deployment().spec.template.metadata.labels['peat.zabaca.com/roll']).toBe(status().completed)
  })
  test('a spec that cannot be stored does not take the promoted compute down either: the rollover ends and says so', async () => {
    database()
    await awake()
    const realCtl = roll.io.ctl
    roll.io.ctl = async (ip, method, path, body, t) => { const r = await realCtl(ip, method, path, body, t); if (path === '/promote') api.forced.set(`PATCH /api/v1/namespaces/${cns}/secrets/compute-orders`, { status: 500, json: {} }); return r }
    await start()
    expect(status().phase).toBe('done')
    expect(status().message).toContain('its spec could not be stored')
    expect(podsNow().length).toBe(2)
  })

  test('no machine has room for the standby: after the scheduler\'s refusal has stood for 30 s the rollover is put off, with no failure counted, to be tried again after the put-off; a stale mark is kept', async () => {
    database()
    await awake()
    world.standbyPending = true
    const o = dbObj()
    api.put({ ...o, status: { ...o.status, rollover: { phase: 'waiting', staleSince: new Date(clock - 26 * 3_600_000).toISOString() } } })
    await start('release')
    expect(status()).toMatchObject({ phase: 'waiting' })
    expect(status().message).toContain('no machine has room for the standby')
    expect(status().failures).toBeUndefined()
    expect(Date.parse(status().putOffUntil) - clock).toBeLessThanOrEqual(900_000)
    expect(Date.parse(status().putOffUntil) - clock).toBeGreaterThan(800_000)
    // a release rollover that is put off is tried again after the put-off, not `staleAfter` after it was first seen stale again
    expect(status().staleSince).toBeDefined()
    expect(deployment().spec.template.metadata.labels['peat.zabaca.com/roll']).toBeUndefined()
    expect(podsNow().map((p) => p.metadata.name)).toEqual(['compute-orders-old'])
  })

  test('a resize that no machine can hold is not tried again every put-off for ever: it counts toward the database\'s own stop, with an event, and never toward the platform\'s', async () => {
    database()
    await awake()
    world.standbyPending = true
    await start('resize')
    expect(status()).toMatchObject({ phase: 'failed', failures: 1 })
    expect(status().message).toContain('no machine has room for the standby')
    expect(status().message).toContain("counts toward this database's own stop")
    expect(status().switchFailedAt).toBeUndefined()
    expect(events().filter((e) => e.reason === 'RolloverFailed')).toHaveLength(1)
  })

  test('the standby\'s machine is in the status as soon as it is chosen, while the standby is not yet running, so that no other rollover passes the one-a-machine check for it', async () => {
    database()
    await awake()
    world.standbyPending = false
    let seen: string[] | undefined
    const realSleep = roll.io.sleep
    let n = 0
    // the standby's pod is scheduled (a machine named) but not running for the first three seconds
    world.standbyScheduledFirst = true
    roll.io.sleep = async (ms) => { await realSleep(ms); if (++n === 2) seen = status()?.nodes }
    await start()
    expect(seen).toEqual(['machine-1', 'machine-2'])
    expect(status().phase).toBe('done')
  })

  describe('a database inside its range that needs more than the top of its step', () => {
    /** An awake database with a range, its compute made from the platform's settings now, and what its size loop has written: it held `heldMi` for 15 minutes in the period this compute started (or in an earlier one). */
    const ranged = async (range = { min: '512Mi', max: '4Gi' }, heldMi: number | null = 1280, fromThisPeriod = true, spec: Record<string, unknown> = {}) => {
      const config = await import('../src/control/config')
      database({ autoscale: range, ...spec })
      await awake()
      const made = podsNow().find((p) => p.metadata.name === 'compute-orders-old')!
      // the old compute started an hour ago, as its pod's creation says: a mark made in the same millisecond as the standby's would be taken for it (the tests that tell the two marks apart failed one run in several)
      const mark = { ...JSON.parse(made.metadata.annotations['peat.zabaca.com/memory-step']), at: new Date(Date.now() - 3_600_000).toISOString() }
      const at = mark.at
      api.put({ ...made, metadata: { ...made.metadata, annotations: { ...made.metadata.annotations, [rollover.SETTINGS_ANNOTATION]: config.COMPUTE_SETTINGS_STAMP, 'peat.zabaca.com/memory-step': JSON.stringify(mark) } } })
      const o = dbObj()
      api.put({ ...o, status: { ...o.status, step: { ...o.status.step, at, ...(heldMi !== null ? { held: `${heldMi}Mi`, heldAt: fromThisPeriod ? at : 'an earlier start' } : {}) } } })
      ;(await import('../src/control/db-records')).forgetDbs()
      return { at, mark }
    }
    test('it needed more than its step\'s top for 15 minutes in the period of this compute and its most allows more: a step, by growth', async () => {
      const { mark } = await ranged()
      expect(mark.top).toBe(1024 ** 3)
      const v = await verdict()
      expect(v).toMatchObject({ kind: 'start', trigger: 'step', growth: true })
      expect((v as any).why).toBe('it needed 1280Mi for 15 minutes, above the top of its step (1024Mi), and its most allows a higher one')
    })
    test('not for what it needed up to the top, what an earlier period needed (its start already took its step from that), a fixed size, a most inside the step, or a compute with no step mark', async () => {
      await ranged(undefined, 1024)
      expect(await verdict()).toEqual({ kind: 'none' })
      api = new FakeKube(); await ranged(undefined, 1280, false)
      expect(await verdict()).toEqual({ kind: 'none' })
      api = new FakeKube(); await ranged({ min: '512Mi', max: '1Gi' }, 1280)
      expect(await verdict()).toEqual({ kind: 'none' })
      api = new FakeKube(); await ranged(undefined, null)
      expect(await verdict()).toEqual({ kind: 'none' })
      // a fixed size: its owner's size, not its use, says its step
      api = new FakeKube(); database({ memory: { limit: '768Mi' } }); await awake()
      const madeFixed = podsNow().find((p) => p.metadata.name === 'compute-orders-old')!
      api.put({ ...madeFixed, metadata: { ...madeFixed.metadata, annotations: { ...madeFixed.metadata.annotations, [rollover.SETTINGS_ANNOTATION]: (await import('../src/control/config')).COMPUTE_SETTINGS_STAMP } } })
      const o = dbObj(); api.put({ ...o, status: { ...o.status, step: { ...o.status.step, held: '3Gi', heldAt: o.status.step.at } } })
      expect(await verdict()).toEqual({ kind: 'none' })
      // a compute made before marks: never judged below its owner's step
      api = new FakeKube(); await ranged()
      const made = podsNow().find((p) => p.metadata.name === 'compute-orders-old')!
      const { 'peat.zabaca.com/memory-step': _m, ...rest } = made.metadata.annotations
      api.put({ ...made, metadata: { ...made.metadata, annotations: rest } })
      expect(await verdict()).toEqual({ kind: 'none' })
    })
    test('the step it goes to is the one that holds what it needed (a jump of two steps is one rollover), within its most', async () => {
      await ranged({ min: '512Mi', max: '16Gi' }, 6 * 1024)
      expect(await verdict()).toMatchObject({ kind: 'start', growth: true })
      const { sizeFor } = compute
      expect((await sizeFor({ namespace: 'peat-db', name: 'orders' })).step.step).toMatchObject({ bottom: 4 * 1024 ** 3, top: 8 * 1024 ** 3 })
      api = new FakeKube(); await ranged({ min: '512Mi', max: '3Gi' }, 6 * 1024)
      expect((await sizeFor({ namespace: 'peat-db', name: 'orders' })).step.step).toMatchObject({ bottom: 2 * 1024 ** 3, top: 4 * 1024 ** 3 })
    })
    test('the platform\'s step-up switch: off, it takes the step at its next start (a drill database is stepped whatever it says), and the status says so', async () => {
      const { ROLLOVER } = await import('../src/control/config')
      await ranged()
      ROLLOVER.stepUp = false
      try {
        expect(await verdict()).toEqual({ kind: 'none' })
        await tick()
        expect(dbObj().status.step.next).toContain('step-up switch is off')
        expect(dbObj().status.step.next).toContain('computes.rollover.stepUp')
        expect(status()).toBeUndefined()
      } finally { ROLLOVER.stepUp = true }
    })
    test('no machine can place the step above: no rollover, and the status says why', async () => {
      const config = await import('../src/control/config')
      await ranged()
      api.put({ apiVersion: 'v1', kind: 'Node', metadata: { name: 'machine-1', labels: { [config.PEAT_LABEL]: config.PEAT_LABEL_VALUE } }, status: { addresses: [{ type: 'InternalIP', address: '192.0.2.50' }], allocatable: { memory: '400Mi' } } })
      await tick()
      expect(status()).toBeUndefined()
      expect(dbObj().status.step.next).toMatch(/above the top of its step \(1024Mi\), but no step above can be started: no machine can hold it \(the largest gives 400Mi\)/)
    })
    test('its owner\'s opt-out: it takes the step at its next start, and the status says how to do it now', async () => {
      await ranged(undefined, 1280, true, { rollover: { automatic: false } })
      expect(await verdict()).toEqual({ kind: 'none' })
      await tick()
      expect(dbObj().status.step.next).toContain('turned automatic rollovers off')
      expect(status()).toBeUndefined()
    })
    test('quiet hours put it off, and the status says it is coming and what holds it; they end, and it goes; no standby is made while it waits', async () => {
      const { QUIET_HOURS } = await import('../src/control/config')
      const at = new Date(clock), hh = (h: number) => `${String((at.getUTCHours() + h + 24) % 24).padStart(2, '0')}:${String(at.getUTCMinutes()).padStart(2, '0')}`
      await ranged()
      QUIET_HOURS.push({ start: hh(-1), end: hh(1) })
      try {
        await tick()
        expect(podsNow().map((p) => p.metadata.name)).toEqual(['compute-orders-old'])
        expect(status()).toMatchObject({ phase: 'waiting' })
        expect(status().message).toContain('quiet hours')
        expect(dbObj().status.step.next).toMatch(/^it needed 1280Mi for 15 minutes, above the top of its step \(1024Mi\): it steps up next; waits for the end of the platform's quiet hours/)
      } finally { QUIET_HOURS.length = 0 }
      clock += 120_000
      await tick()
      expect(status()).toMatchObject({ phase: 'done', kind: 'step' })
      expect(dbObj().status.step.next ?? null).toBeNull()
    })
    test('the rollover: the standby starts in the step it needs, never with less memory than the compute it replaces holds, the period\'s held is carried, and one of the day\'s step-ups is counted', async () => {
      await ranged()
      // autoscale had grown the compute in place past its step (1280Mi of need in 1536Mi)
      const made = podsNow().find((p) => p.metadata.name === 'compute-orders-old')!
      api.put({ ...made, spec: { ...made.spec, containers: made.spec.containers.map((c: any) => ({ ...c, resources: { requests: c.resources?.requests, limits: { memory: '1536Mi' } } })) } })
      await tick()
      expect(status()).toMatchObject({ phase: 'done', kind: 'step', stepUps: 1 })
      expect(status().why).toContain('it needed 1280Mi for 15 minutes')
      const standbyTpl = deployment().spec.template
      expect(standbyTpl.spec.containers[0].resources.limits.memory).toBe('1536Mi')
      const mark = JSON.parse(standbyTpl.metadata.annotations['peat.zabaca.com/memory-step'])
      expect(mark).toMatchObject({ bottom: 1024 ** 3, top: 2 * 1024 ** 3 })
      const step = dbObj().status.step
      expect(step).toMatchObject({ bottom: '1024Mi', top: '2048Mi', held: '1280Mi', heldAt: mark.at, at: mark.at })
      expect(step.next ?? null).toBeNull()
      // the sleep right after: the next start takes the step it grew into, not the one it began in
      const next = await compute.sizeFor({ namespace: 'peat-db', name: 'orders' })
      expect(next.step.step).toMatchObject({ bottom: 1024 ** 3, top: 2 * 1024 ** 3 })
    })
    test('a rollover of a compute autoscale grew to 3 GiB (nothing held yet): the standby is made in the step that holds it, and nothing steps it up again', async () => {
      await ranged({ min: '512Mi', max: '8Gi' }, null)
      const made = podsNow().find((p) => p.metadata.name === 'compute-orders-old')!
      api.put({ ...made, spec: { ...made.spec, containers: made.spec.containers.map((c: any) => ({ ...c, resources: { requests: c.resources?.requests, limits: { memory: '3Gi' } } })) } })
      await start('command')
      expect(status()).toMatchObject({ phase: 'done', kind: 'command' })
      const tpl = deployment().spec.template
      expect(tpl.spec.containers[0].resources.limits.memory).toBe('3072Mi')
      expect(JSON.parse(tpl.metadata.annotations['peat.zabaca.com/memory-step'])).toMatchObject({ bottom: 2 * 1024 ** 3, top: 4 * 1024 ** 3 })
      expect(dbObj().status.step).toMatchObject({ bottom: '2048Mi', top: '4096Mi' })
      expect(stored().spec.cluster.postgresql_conf).not.toContain('shared_buffers=128MB')
      // the compute it made needs nothing above its step: no second rollover
      const o = dbObj()
      api.put({ ...o, status: { ...o.status, step: { ...o.status.step, held: '3Gi', heldAt: o.status.step.at } } })
      ;(await import('../src/control/db-records')).forgetDbs()
      clock += 2 * 3_600_000
      expect(await verdict()).toEqual({ kind: 'none' })
    })
    test('a rollover of a compute a short spike grew to 3 GiB, whose own period measured 600Mi: the standby is made in the first step (the memory is kept, the step is not lifted), and the next start is in it', async () => {
      await ranged({ min: '512Mi', max: '8Gi' }, 600)
      const made = podsNow().find((p) => p.metadata.name === 'compute-orders-old')!
      api.put({ ...made, spec: { ...made.spec, containers: made.spec.containers.map((c: any) => ({ ...c, resources: { requests: c.resources?.requests, limits: { memory: '3Gi' } } })) } })
      await start('command')
      expect(status()).toMatchObject({ phase: 'done', kind: 'command' })
      const tpl = deployment().spec.template
      expect(tpl.spec.containers[0].resources.limits.memory).toBe('3072Mi')
      expect(JSON.parse(tpl.metadata.annotations['peat.zabaca.com/memory-step'])).toMatchObject({ bottom: 0, top: 1024 ** 3 })
      expect(dbObj().status.step).toMatchObject({ bottom: '0Mi', top: '1024Mi', held: '600Mi' })
      expect((await compute.sizeFor({ namespace: 'peat-db', name: 'orders' })).step.step).toMatchObject({ bottom: 0, top: 1024 ** 3 })
    })
    test('a rollover of a compute grown to 3 GiB in its first 15 minutes (the status holds the last period\'s 600Mi, not its own): the standby is made in the step that holds the limit', async () => {
      await ranged({ min: '512Mi', max: '8Gi' }, 600, false)
      const made = podsNow().find((p) => p.metadata.name === 'compute-orders-old')!
      api.put({ ...made, spec: { ...made.spec, containers: made.spec.containers.map((c: any) => ({ ...c, resources: { requests: c.resources?.requests, limits: { memory: '3Gi' } } })) } })
      await start('command')
      expect(status()).toMatchObject({ phase: 'done', kind: 'command' })
      expect(JSON.parse(deployment().spec.template.metadata.annotations['peat.zabaca.com/memory-step'])).toMatchObject({ bottom: 2 * 1024 ** 3, top: 4 * 1024 ** 3 })
    })
    test('a step-up ended by another control layer than the one that began it still counts toward the day\'s and carries the need', async () => {
      await ranged()
      const mark = JSON.parse(podsNow().find((p) => p.metadata.name === 'compute-orders-old')!.metadata.annotations['peat.zabaca.com/memory-step'])
      const standby = JSON.stringify({ at: new Date(clock).toISOString(), bottom: 1024 ** 3, requestFloor: 0, top: 2 * 1024 ** 3 })
      api.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: 'compute-orders-sb', namespace: cns, labels: { app: 'peat-compute', compute: 'orders', tenant, 'peat.zabaca.com/roll': 'r-bbbbbbbbbbbb' }, annotations: { 'peat.zabaca.com/memory-step': standby }, uid: 'uid-sb', creationTimestamp: new Date(clock).toISOString() }, spec: { nodeName: 'machine-2', containers: [{ name: 'compute', resources: { limits: { memory: '1024Mi' } } }] }, status: { phase: 'Running', podIP: NEW_IP, conditions: [{ type: 'Ready', status: 'True' }] } })
      const o = dbObj()
      api.put({ ...o, status: { ...o.status, rollover: { id: 'r-bbbbbbbbbbbb', kind: 'step', phase: 'switching', oldPod: 'compute-orders-old', standbyPod: 'compute-orders-sb', terminateAskedAt: new Date(clock).toISOString(), growth: true, carriesHeld: true, stepUps: 1, stepUpsSince: new Date(clock - 3_600_000).toISOString() } } })
      ;(await import('../src/control/db-records')).forgetDbs()
      await quietly(() => roll.resumeRollover(dbObj()))
      expect(status()).toMatchObject({ phase: 'done', stepUps: 2 })
      expect(status().growth ?? null).toBeNull()
      expect(Date.parse(status().stepUpsSince)).toBe(clock - 3_600_000)
      const step = dbObj().status.step
      expect(step).toMatchObject({ bottom: '1024Mi', top: '2048Mi', held: '1280Mi' })
      expect(step.heldAt).toBe(step.at)
      expect(mark.at).not.toBe(step.at)
    })
    /** A step-up begun by one control layer and ended by another: the standby's pod, made by the first layer an hour ago (its mark's time), the status as `switching` leaves it, and this layer taking it over. */
    const resumed = async (standbyAtMs: number) => {
      const config = await import('../src/control/config')
      await ranged()
      const standbyAt = new Date(standbyAtMs).toISOString()
      const standby = JSON.stringify({ at: standbyAt, bottom: 1024 ** 3, requestFloor: 0, top: 2 * 1024 ** 3 })
      api.put({ apiVersion: 'v1', kind: 'Node', metadata: { name: 'machine-2', labels: { [config.PEAT_LABEL]: config.PEAT_LABEL_VALUE } }, status: { addresses: [{ type: 'InternalIP', address: '192.0.2.51' }], allocatable: { memory: '64Gi' } } })
      api.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: 'compute-orders-sb', namespace: cns, labels: { app: 'peat-compute', compute: 'orders', tenant, 'peat.zabaca.com/roll': 'r-bbbbbbbbbbbb' }, annotations: { 'peat.zabaca.com/memory-step': standby }, uid: 'uid-sb', creationTimestamp: standbyAt }, spec: { nodeName: 'machine-2', containers: [{ name: 'compute', resources: { limits: { memory: '1536Mi' } } }] }, status: { phase: 'Running', podIP: NEW_IP, conditions: [{ type: 'Ready', status: 'True' }] } })
      const o = dbObj()
      api.put({ ...o, status: { ...o.status, rollover: { id: 'r-bbbbbbbbbbbb', kind: 'step', phase: 'switching', oldPod: 'compute-orders-old', standbyPod: 'compute-orders-sb', terminateAskedAt: new Date(clock).toISOString(), growth: true, carriesHeld: true } } })
      ;(await import('../src/control/db-records')).forgetDbs()
      await quietly(() => roll.resumeRollover(dbObj()))
      return { standbyAt, pod: podsNow().find((p) => p.metadata.name === 'compute-orders-sb')! }
    }
    test('a step-up ended by another control layer records its step under the standby\'s own mark time, so the standby\'s carried need is its own', async () => {
      const { standbyAt, pod } = await resumed(Date.now() - 600_000)
      expect(status()).toMatchObject({ phase: 'done' })
      const step = dbObj().status.step
      // the time the plan of the layer that ended it was made (now) is not what the status says: the standby's mark is
      expect(step.at).toBe(standbyAt)
      expect(step.heldAt).toBe(standbyAt)
      expect(step).toMatchObject({ bottom: '1024Mi', top: '2048Mi', held: '1280Mi' })
      expect(roll.heldNow(dbObj(), pod)).toBe(1280 * 2 ** 20)
    })
    test('a need measured by the size loop after a resumed step-up is recorded (it would be dropped if the status named another time than the standby\'s mark)', async () => {
      const { standbyAt } = await resumed(Date.now() - 600_000)
      expect(dbObj().status.step.at).toBe(standbyAt)
      // 16 minutes of the loop's clock, a minute apart, at 1800 MiB of working memory (above the carried 1280Mi): the standby's limit is 1536Mi, so what it held is counted up to it
      kubelet = async () => ({ node: { memory: { availableBytes: 0 } }, pods: [{ podRef: { name: 'compute-orders-sb', namespace: cns }, containers: [{ name: 'compute', memory: { workingSetBytes: 1500 * 2 ** 20 } }] }] })
      const sizes = await import('../src/control/databases-run')
      const real = Date.now
      let t = real()
      Date.now = () => t
      try { for (let m = 0; m <= 16; m++) { await quietly(() => sizes.reconcileSizes()); t += 60_000 } } finally { Date.now = real; kubelet = async () => { throw new Error('no network in this test') } }
      expect(dbObj().status.step).toMatchObject({ held: '1536Mi', heldAt: standbyAt })
    })
    test('a rollover never gives a running database a lower connection limit than its old compute had: a compute grown into 2 to 4 GiB (400 connections) that held 600Mi rolls into the first step with its 400, and a wake from sleep after it goes lower', async () => {
      await ranged({ min: '512Mi', max: '8Gi' }, 600)
      const made = podsNow().find((p) => p.metadata.name === 'compute-orders-old')!
      api.put({ ...made, spec: { ...made.spec, containers: made.spec.containers.map((c: any) => ({ ...c, resources: { requests: c.resources?.requests, limits: { memory: '3Gi' } } })) } })
      // the old compute runs in the 2 to 4 GiB step an upgrade rolled it into: 400 connections
      const o = dbObj()
      api.put({ ...o, status: { ...o.status, step: { ...o.status.step, bottom: '2048Mi', top: '4096Mi', maxConnections: 400 } } })
      ;(await import('../src/control/db-records')).forgetDbs()
      await start('command')
      expect(status()).toMatchObject({ phase: 'done', kind: 'command' })
      // the step is the first one (the memory is kept, the buffer is the first step's), the connection limit is not lowered
      expect(JSON.parse(deployment().spec.template.metadata.annotations['peat.zabaca.com/memory-step'])).toMatchObject({ bottom: 0, top: 1024 ** 3 })
      expect(stored().spec.cluster.postgresql_conf).toContain('max_connections=400\n')
      expect(stored().spec.cluster.postgresql_conf).toContain('shared_buffers=128MB')
      expect(dbObj().status.step).toMatchObject({ bottom: '0Mi', top: '1024Mi', maxConnections: 400, held: '600Mi' })
      // a wake from sleep takes the step's own: nothing is connected then
      expect((await compute.sizeFor({ namespace: 'peat-db', name: 'orders' })).maxConnections).toBe(100)
    })
    test('a resumed rollover keeps the connection limit of the compute it replaced too: the standby the first layer made had it', async () => {
      await ranged({ min: '512Mi', max: '8Gi' }, 600)
      const o = dbObj()
      api.put({ ...o, status: { ...o.status, step: { ...o.status.step, maxConnections: 400 } } })
      const config = await import('../src/control/config')
      const standbyAt = new Date(Date.now() - 600_000).toISOString()
      api.put({ apiVersion: 'v1', kind: 'Node', metadata: { name: 'machine-2', labels: { [config.PEAT_LABEL]: config.PEAT_LABEL_VALUE } }, status: { addresses: [{ type: 'InternalIP', address: '192.0.2.51' }], allocatable: { memory: '64Gi' } } })
      api.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: 'compute-orders-sb', namespace: cns, labels: { app: 'peat-compute', compute: 'orders', tenant, 'peat.zabaca.com/roll': 'r-bbbbbbbbbbbb' }, annotations: { 'peat.zabaca.com/memory-step': JSON.stringify({ at: standbyAt, bottom: 0, requestFloor: 0, top: 1024 ** 3 }) }, uid: 'uid-sb', creationTimestamp: standbyAt }, spec: { nodeName: 'machine-2', containers: [{ name: 'compute', resources: { limits: { memory: '1024Mi' } } }] }, status: { phase: 'Running', podIP: NEW_IP, conditions: [{ type: 'Ready', status: 'True' }] } })
      const o2 = dbObj()
      api.put({ ...o2, status: { ...o2.status, rollover: { id: 'r-bbbbbbbbbbbb', kind: 'command', phase: 'switching', oldPod: 'compute-orders-old', standbyPod: 'compute-orders-sb', terminateAskedAt: new Date(clock).toISOString(), carriesHeld: true } } })
      ;(await import('../src/control/db-records')).forgetDbs()
      await quietly(() => roll.resumeRollover(dbObj()))
      expect(status()).toMatchObject({ phase: 'done' })
      expect(dbObj().status.step).toMatchObject({ maxConnections: 400, at: standbyAt })
      expect(stored().spec.cluster.postgresql_conf).toContain('max_connections=400\n')
    })
    test('a drill database is stepped whatever the switch says: by its marked name and annotation, not by a name that only begins drill', async () => {
      const { ROLLOVER } = await import('../src/control/config')
      ROLLOVER.stepUp = false
      try {
        await ranged()
        const o = dbObj(), pod = podsNow().find((p) => p.metadata.name === 'compute-orders-old')
        const named = { ...o, metadata: { ...o.metadata, name: 'drill-x' } }
        const marked = { ...named, metadata: { ...named.metadata, annotations: { ...(o.metadata.annotations ?? {}), 'peat.zabaca.com/drill': 'true' } } }
        const nodes = new Map(api.all('nodes').map((n) => [n.metadata.name, n]))
        expect(roll.verdictFor(named, pod, [named], clock, { nodes })).toEqual({ kind: 'none' })
        expect(roll.verdictFor(marked, pod, [marked], clock, { nodes })).toMatchObject({ kind: 'start', growth: true })
      } finally { ROLLOVER.stepUp = true }
    })
    test('a day\'s step-ups: the third is the last, the day\'s count starts at the first, and the status says why the fourth waits', async () => {
      const { ROLLOVER } = await import('../src/control/config')
      await ranged({ min: '512Mi', max: '64Gi' }, 1280)
      const o = dbObj()
      api.put({ ...o, status: { ...o.status, rollover: { phase: 'done', kind: 'step', endedAt: new Date(clock - 2 * 3_600_000).toISOString(), stepUps: ROLLOVER.stepUpsPerDay, stepUpsSince: new Date(clock - 5 * 3_600_000).toISOString() } } })
      ;(await import('../src/control/db-records')).forgetDbs()
      await tick()
      expect(podsNow().map((p) => p.metadata.name)).toEqual(['compute-orders-old'])
      expect(status().phase).toBe('waiting')
      expect(dbObj().status.step.next).toMatch(/it steps up next; it has stepped up 3 times in a day/)
      // a person asks: it goes, and takes the step it needs
      const o2 = dbObj()
      api.put({ ...o2, spec: { ...o2.spec, requests: { rollover: 'asked-2' } } })
      await tick()
      expect(status()).toMatchObject({ phase: 'done', kind: 'command' })
      expect(JSON.parse(deployment().spec.template.metadata.annotations['peat.zabaca.com/memory-step']).top).toBe(2 * 1024 ** 3)
    })
    test('no flapping: it steps up once, and once it has the step it needs nothing starts again; what it needed is still its own at the next sleep', async () => {
      await ranged()
      await tick()
      expect(status()).toMatchObject({ phase: 'done', kind: 'step' })
      const standby = podsNow().find((p) => p.metadata.name !== 'compute-orders-old')!
      // the new compute is the one that serves; the loop finds no reason for another
      const completed = status().completed
      clock += 2 * 3_600_000
      for (let i = 0; i < 3; i++) { clock += 60_000; await tick() }
      expect(status().completed).toBe(completed)
      expect(await roll.verdictFor(dbObj(), standby, [dbObj()], clock, {})).toEqual({ kind: 'none' })
    })
    test('stepping up never happens to a sleeping database, and a database that stopped needing the memory is not stepped down: both wait for the next start', async () => {
      await ranged(undefined, 700)
      await tick()
      expect(status()).toBeUndefined()
      expect(dbObj().status.step.next ?? null).toBeNull()
    })
  })

  test('a quiet-hours window that begins while a release rollover is preparing puts it off and removes the standby, with nothing counted; a person\'s request switches at once, whatever the hour', async () => {
    const { QUIET_HOURS } = await import('../src/control/config')
    const at = new Date(clock), hh = (h: number) => `${String((at.getUTCHours() + h + 24) % 24).padStart(2, '0')}:${String(at.getUTCMinutes()).padStart(2, '0')}`
    database()
    await awake()
    try {
      // the window begins once the standby is running and the switch would wait for a moment
      const real = roll.io.sleep
      let begun = false
      roll.io.sleep = async (ms) => { await real(ms); if (!begun && podsNow().length === 2) { begun = true; QUIET_HOURS.push({ start: hh(-1), end: hh(1) }) } }
      const before = structuredClone(deployment().spec)
      await start('release')
      expect(begun).toBe(true)
      expect(status().phase).toBe('waiting')
      expect(status().message).toContain('quiet hours began')
      expect(status().failures).toBeUndefined()
      expect(ctlCalls.some((c) => c.path === '/terminate')).toBe(false)
      // the standby is not kept running until they end: it is gone, and the Deployment is as it was
      expect(podsNow().map((p) => p.metadata.name)).toEqual(['compute-orders-old'])
      expect(deployment().spec.template).toEqual(before.template)
      // a person's request: the window is on and it switches at once
      roll.io.sleep = real
      let switched = 0
      const realCtl = roll.io.ctl
      roll.io.ctl = async (ip, method, path, body, t) => { if (path === '/terminate') switched = clock; return realCtl(ip, method, path, body, t) }
      const began2 = clock
      await start('command')
      expect(status().phase).toBe('done')
      expect(switched - began2).toBeLessThan(60_000)
    } finally { QUIET_HOURS.length = 0 }
  })

  test('a compute started under the 4 times wider steps is not replaced when the default becomes 2: it is judged against the step it started in, and takes its new step at its next start or when its owner asks for more than that step holds', async () => {
    const config = await import('../src/control/config')
    const { STEP_ANNOTATION } = await import('../src/steps')
    const Gi = 1024 ** 3
    database({ memory: { limit: '3Gi' } })
    await awake()
    // the compute as the 4x table made it: 1 to 4 GiB, a mark that does not name its top (marks did not then)
    const made = podsNow().find((p) => p.metadata.name === 'compute-orders-old')
    const legacy = { at: new Date(clock).toISOString(), bottom: 1 * Gi, requestFloor: 512 * 1024 ** 2 }
    api.put({ ...made, metadata: { ...made.metadata, annotations: { ...made.metadata.annotations, [STEP_ANNOTATION]: JSON.stringify(legacy), [rollover.SETTINGS_ANNOTATION]: config.COMPUTE_SETTINGS_STAMP } } })
    expect(config.STEP_SETTINGS.width).toBe(2)
    // 3 GiB is step 3 of today's table (2 to 4), above the legacy compute's own bottom, and it is not above the step the compute runs in: nothing starts
    expect(await verdict()).toEqual({ kind: 'none' })
    await quietly(() => roll.reconcileRollovers())
    await Promise.all(roll.rolloversRunning.values())
    expect(dbObj().status.rollover).toBeUndefined()
    expect(podsNow().map((p) => p.metadata.name)).toEqual(['compute-orders-old'])
    // more than that step holds: the owner's resize goes as it always did
    expect(await verdict({ memory: { limit: '5Gi' } })).toMatchObject({ kind: 'start', trigger: 'step' })
    // a compute started under 2x names its top, and is judged the same way
    api.put({ ...podsNow()[0], metadata: { ...podsNow()[0].metadata, annotations: { ...podsNow()[0].metadata.annotations, [STEP_ANNOTATION]: JSON.stringify({ ...legacy, bottom: 2 * Gi, top: 4 * Gi }) } } })
    expect(await verdict()).toEqual({ kind: 'none' })
    expect(await verdict({ memory: { limit: '5Gi' } })).toMatchObject({ kind: 'start', trigger: 'step' })
    expect(await verdict({ memory: { limit: '4Gi' } })).toEqual({ kind: 'none' })
  })

  test('a compute with no step mark (made by a release older than the memory steps) is never rolled for a step, whatever its owner\'s size: it is left to the stale path, and the rollover it then has makes its mark', async () => {
    const config = await import('../src/control/config')
    const { STEP_ANNOTATION } = await import('../src/steps')
    for (const memory of [{ limit: '2Gi' }, { limit: '4Gi' }, { limit: '8Gi' }]) {
      api = new FakeKube()
      ;(await import('../src/control/db-records')).forgetDbs()
      database({ memory })
      await awake()
      const made = podsNow().find((p) => p.metadata.name === 'compute-orders-old')!
      const { [STEP_ANNOTATION]: _mark, ...rest } = made.metadata.annotations ?? {}
      // the compute as the older release made it: no mark; its image and settings are the platform's now, as they are after the upgrade has carried them
      api.put({ ...made, metadata: { ...made.metadata, annotations: { ...rest, [rollover.SETTINGS_ANNOTATION]: config.COMPUTE_SETTINGS_STAMP } } })
      expect(await verdict(), JSON.stringify(memory)).toEqual({ kind: 'none' })
      await quietly(() => roll.reconcileRollovers())
      await Promise.all(roll.rolloversRunning.values())
      expect(dbObj().status.rollover, JSON.stringify(memory)).toBeUndefined()
      expect(podsNow().map((p) => p.metadata.name)).toEqual(['compute-orders-old'])
    }
    // one that is also stale (its settings were not recorded) is the release path's, and is not a step: it is rolled at once, as the default `staleAfter` of 0s says
    api = new FakeKube()
    ;(await import('../src/control/db-records')).forgetDbs()
    database({ memory: { limit: '4Gi' } })
    await awake()
    const made = podsNow().find((p) => p.metadata.name === 'compute-orders-old')!
    const { [STEP_ANNOTATION]: _m, [rollover.SETTINGS_ANNOTATION]: _s, ...rest } = made.metadata.annotations ?? {}
    api.put({ ...made, metadata: { ...made.metadata, annotations: rest } })
    expect(await verdict()).toMatchObject({ kind: 'start', trigger: 'release' })
  })

  test('a larger size no machine can place is not the owner\'s step: the compute started in the step that fits is in it, and no rollover starts for the step above, not once and not again', async () => {
    const config = await import('../src/control/config')
    // one machine of 3 GiB
    api.put({ apiVersion: 'v1', kind: 'Node', metadata: { name: 'machine-1', labels: { [config.PEAT_LABEL]: config.PEAT_LABEL_VALUE } }, status: { addresses: [{ type: 'InternalIP', address: '192.0.2.50' }], allocatable: { memory: '3Gi' } } })
    database({ memory: { limit: '20Gi' } })
    await awake()
    // a compute made from the platform's settings now: only its step is in question
    const made = podsNow().find((p) => p.metadata.name === 'compute-orders-old')
    api.put({ ...made, metadata: { ...made.metadata, annotations: { ...made.metadata.annotations, [rollover.SETTINGS_ANNOTATION]: config.COMPUTE_SETTINGS_STAMP } } })
    const o = dbObj(), pod = podsNow().find((p) => p.metadata.name === 'compute-orders-old')
    const { ownersStepBottom } = roll
    const { markOf, startedTop } = await import('../src/steps')
    const running = markOf(pod)!.bottom
    // the step its owner's size gives where it is placed is the one it runs in; the step above is only the owner's where no machine limits it
    expect(ownersStepBottom(o, 3 * 1024 ** 3)).toBe(running)
    expect(ownersStepBottom(o)).toBeGreaterThanOrEqual(startedTop(markOf(pod)))
    expect(roll.verdictFor(o, pod, [o], clock, { placeable: 3 * 1024 ** 3 })).toEqual({ kind: 'none' })
    // the loop, as it runs (it reads the machines itself), starts nothing
    await quietly(() => roll.reconcileRollovers())
    await Promise.all(roll.rolloversRunning.values())
    expect(dbObj().status.rollover).toBeUndefined()
    expect(ctlCalls).toEqual([])
  })

  test('an owner\'s opt-out: no automatic rollover starts for the database, and its request still does', async () => {
    database({ memory: { limit: '768Mi' }, rollover: { automatic: false } })
    await awake()
    expect(await verdict()).toEqual({ kind: 'none' })
    expect(await verdict({ requests: { rollover: 'now' } })).toMatchObject({ kind: 'start', trigger: 'command' })
    database({ memory: { limit: '768Mi' } })
    expect((await verdict()).kind).not.toBe('none')
  })

  test('three failures in a day stop a database\'s automatic rollovers until a person asks, and the stop is still there a day later', async () => {
    database({ memory: { limit: '768Mi' } })
    await awake()
    const o = dbObj()
    api.put({ ...o, status: { ...o.status, rollover: { phase: 'failed', failures: 3, failuresSince: new Date(clock - 3_600_000).toISOString(), endedAt: new Date(clock - 60_000).toISOString(), kind: 'release' } } })
    ;(await import('../src/control/db-records')).forgetDbs()
    await quietly(() => roll.reconcileRollovers())
    expect(status().phase).toBe('stopped')
    clock += 25 * 3_600_000
    ;(await import('../src/control/db-records')).forgetDbs()
    await quietly(() => roll.reconcileRollovers())
    await Promise.all(roll.rolloversRunning.values())
    expect(status().phase).toBe('stopped')
    expect(ctlCalls).toEqual([])
    // a person asks: it goes, and the failures are cleared
    api.put({ ...dbObj(), spec: { ...dbObj().spec, requests: { rollover: 'person-1' } } })
    ;(await import('../src/control/db-records')).forgetDbs()
    await quietly(() => roll.reconcileRollovers())
    await Promise.all(roll.rolloversRunning.values())
    expect(status()).toMatchObject({ phase: 'done' })
    expect(status().failures).toBeUndefined()
  })
  test('automatic rollovers fail on three different databases in a row: every database\'s automatic rollover waits, saying so, and a person\'s request goes', async () => {
    database({ memory: { limit: '768Mi' } })
    await awake()
    for (const n of ['a', 'b', 'c']) api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: n, namespace: 'peat-db' }, status: { rollover: { phase: 'failed', kind: 'release', endedAt: new Date(clock - 60_000).toISOString(), switchFailedAt: new Date(clock - 60_000).toISOString() } } })
    ;(await import('../src/control/db-records')).forgetDbs()
    await quietly(() => roll.reconcileRollovers())
    expect(status()).toMatchObject({ phase: 'waiting' })
    expect(status().message).toContain('every automatic rollover is stopped')
    expect(ctlCalls).toEqual([])
    api.put({ ...dbObj(), spec: { ...dbObj().spec, requests: { rollover: 'person-2' } } })
    ;(await import('../src/control/db-records')).forgetDbs()
    await quietly(() => roll.reconcileRollovers())
    await Promise.all(roll.rolloversRunning.values())
    expect(status().phase).toBe('done')
  })
})

// ---- a reset to the parent and a restore in place, driven through the database loop over the API server in memory
// The storage controller and the pageserver are the test's (what was asked of them is kept, and what they answer is set), and so are the stop and the start of the compute (a stop waits for
// its pods to be gone, and a start needs a whole compute's world: both have their own tests above). Everything else runs as it does: the loop, the decisions, the mark, the records, the hold.
describe('a reset to the parent and a restore in place', () => {
  const tenant = '1'.repeat(32), parentTl = '2'.repeat(32), childTl = '3'.repeat(32)
  const DB = 'peat.zabaca.com/v1alpha1'
  let run: typeof import('../src/control/databases-run')
  let repoint: typeof import('../src/control/repoint-run')
  let records: typeof import('../src/control/db-records')
  let database: typeof import('../src/control/database')
  let realIo: typeof import('../src/control/repoint-run')['repointIo']
  let calls: typeof import('../src/control/calls')
  /** The clock the storage controller's waits read: moved by hand. */
  let clock = 0
  let ns = ''
  /** What the storage answers and what it was asked. `phases` is the database's phase as the storage saw it at each ask, `doorAtStop` as the compute's stop saw it. */
  const world = { createStatus: 201, createSays: 'the storage controller is away', exists: new Set<string>(), created: [] as any[], deleted: [] as string[], lsnOf: new Map<string, { kind: string; lsn?: string }>(), stops: [] as string[], starts: [] as any[], phases: [] as string[], doorAtStop: [] as string[], stopFails: false, stopThenFails: false }
  const obj = (name: string) => api.get(DB, 'databases', 'shop', name)
  const put = (name: string, spec: Record<string, unknown>, status: Record<string, unknown>) => api.put({ apiVersion: DB, kind: 'Database', metadata: { name, namespace: 'shop', finalizers: ['peat.zabaca.com/storage'] }, spec, status: { tenant, pgVersion: 19, createdAt: '2026-12-01T00:00:00.000Z', phase: 'Ready', awake: false, ...status } })
  const ask = (name: string, requests: Record<string, unknown>) => api.put({ ...obj(name), spec: { ...obj(name).spec, requests } })
  const cm = (name: string) => api.get('v1', 'configmaps', ns, name)
  const held = () => api.all('configmaps').filter((c) => c.metadata.labels?.['peat-held'] === 'true').map((c) => `${c.data.name}@${c.data.timeline}`)
  /** A compute's stored spec, as a start writes it: the timeline it is told to serve. */
  const specFor = (name: string, timeline: string) => api.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: `compute-${name}`, namespace: cns }, data: { 'config.json': Buffer.from(JSON.stringify({ spec: { timeline_id: timeline } })).toString('base64') } })
  const servedBy = (name: string): string => JSON.parse(Buffer.from(api.get('v1', 'secrets', cns, `compute-${name}`).data['config.json'], 'base64').toString()).spec.timeline_id
  const quietly = async <T>(f: () => Promise<T>): Promise<T> => { const log = console.log; console.log = () => {}; try { return await f() } finally { console.log = log } }
  /** One pass of the database loop, and what it started in the background run to its end. */
  const pass = async () => {
    records.forgetDbs()
    await quietly(async () => { await run.reconcileDatabases(); for (let i = 0; i < 20_000 && repoint.repointsRunning.size; i++) await new Promise((res) => setTimeout(res, 1)) })
    expect(repoint.repointsRunning.size).toBe(0)
  }
  const family = (child: Record<string, unknown> = {}, parent: Record<string, unknown> = {}) => {
    put('orders', {}, { timeline: parentTl, record: { mode: 'primary', root: true, parent: '', from: '', port: 15020 }, ...parent })
    put('orders-dev', { parent: 'orders' }, { timeline: childTl, record: { mode: 'primary', root: false, parent: 'orders', from: 'orders', port: 15021 }, ...child })
  }
  beforeAll(async () => {
    run = await import('../src/control/databases-run')
    repoint = await import('../src/control/repoint-run')
    records = await import('../src/control/db-records')
    database = await import('../src/control/database')
    realIo = { ...repoint.repointIo }
    calls = await import('../src/control/calls')
    ns = (await import('../src/control/config')).NS
  })
  beforeEach(async () => {
    api = new FakeKube()
    Object.assign(world, { createStatus: 201, createSays: 'the storage controller is away', exists: new Set(), created: [], deleted: [], lsnOf: new Map(), stops: [], starts: [], phases: [], doorAtStop: [], stopFails: false, stopThenFails: false })
    Object.assign(repoint.repointIo, realIo)
    clock = 1_800_000_000_000
    calls.storageBusy.now = () => clock
    calls.storageBusy.asked.clear()
    Object.assign(database.goneWait, { looks: 40, everyMs: 500 })
    await quietly(() => leader.leaderTick())
    expect(leader.isLeader).toBe(true)
    globalThis.fetch = (async (url: string | URL | Request, init?: RequestInit) => {
      const u = String(url), method = init?.method ?? 'GET'
      const answer = (status: number, body: unknown) => new Response(JSON.stringify(body), { status })
      if (u.includes(`/control/v1/tenant/${tenant}`)) return answer(200, { shards: [{ node_attached: 1 }] })
      const lookup = /\/timeline\/([0-9a-f]{32})\/get_lsn_by_timestamp/.exec(u)
      if (lookup) return answer(200, world.lsnOf.get(lookup[1]!) ?? { kind: 'past' })
      if (method === 'POST' && u.endsWith(`/v1/tenant/${tenant}/timeline`)) {
        world.phases.push(String(obj('orders-dev')?.status?.phase ?? obj('orders')?.status?.phase))
        if (world.createStatus >= 300) return answer(world.createStatus, { msg: world.createSays })
        world.created.push(JSON.parse(String(init?.body)))
        return answer(201, {})
      }
      const gone = /\/v1\/tenant\/[0-9a-f]{32}\/timeline\/([0-9a-f]{32})$/.exec(u)
      if (method === 'DELETE' && gone) { world.deleted.push(gone[1]!); world.exists.delete(gone[1]!); return answer(202, {}) }
      // the pageserver's own word on whether a timeline exists
      if (method === 'GET' && gone && u.includes(':9898/')) return world.exists.has(gone[1]!) || world.created.some((c) => c.new_timeline_id === gone[1]) ? answer(200, { timeline_id: gone[1] }) : answer(404, { msg: 'not found' })
      throw new Error(`no answer in this test for ${method} ${u}`)
    }) as unknown as typeof fetch
    const io = repoint.repointIo
    io.sleep = async () => {}
    io.stop = async (name: string) => { world.stops.push(name); world.doorAtStop.push(String(obj(name).status.phase)); if (world.stopFails) throw new Error('the compute could not be stopped'); const dep = api.get('apps/v1', 'deployments', cns, `compute-${name}`); if (dep) api.put({ ...dep, spec: { ...dep.spec, replicas: 0 } }); if (world.stopThenFails) throw new Error('the compute was stopped, and something after it failed') }
    io.start = async (d: any) => { world.starts.push(d); specFor(d.name, d.timeline); api.put({ apiVersion: 'apps/v1', kind: 'Deployment', metadata: { name: `compute-${d.name}`, namespace: cns, labels: { 'peat-pg': String(d.pg) } }, spec: { replicas: 1 } }); return `compute-${d.name}` }
  })

  test('a reset: the child names a new timeline made from its parent\'s head and keeps its tenant, port and name; it is shut only for the switch; the timeline it left is held; a compute that served serves again', async () => {
    family({ awake: true })
    api.put({ apiVersion: 'apps/v1', kind: 'Deployment', metadata: { name: 'compute-orders-dev', namespace: cns, labels: { 'peat-pg': '19' } }, spec: { replicas: 1 } })
    ask('orders-dev', { reset: 'r1' })
    await pass()
    const s = obj('orders-dev').status
    expect(world.created).toEqual([{ new_timeline_id: s.timeline, ancestor_timeline_id: parentTl, pg_version: 19 }])
    expect(s.timeline).not.toBe(childTl)
    expect(s).toMatchObject({ tenant, phase: 'Ready', awake: true, pgVersion: 19, answered: { reset: 'r1' }, record: { mode: 'primary', root: false, parent: 'orders', port: 15021 }, repoint: { kind: 'reset', request: 'r1', state: 'done', source: 'orders', fromTimeline: childTl, toTimeline: s.timeline } })
    expect(cm('db-orders-dev').data).toMatchObject({ timeline: s.timeline, tenant, port: '15021' })
    // the door: open while the replacement was made, shut when the compute was stopped
    expect(world.phases).toEqual(['Ready'])
    expect(world.doorAtStop).toEqual(['Resetting'])
    expect(world.stops).toEqual(['orders-dev'])
    expect(world.starts.map((d) => d.timeline)).toEqual([s.timeline])
    expect(held()).toEqual([`orders-dev@${childTl}`])
    expect(cm('repoint-orders-dev')).toBeUndefined()
    expect(obj('orders').status.timeline).toBe(parentTl)
    // answered: the next pass does nothing more
    await pass()
    expect(world.created).toHaveLength(1)
  })

  test('an awake database\'s switch, with the real stop of its compute, is made in one pass: the stop does not write the database asleep on its own, after the record versions were read', async () => {
    family({ awake: true })
    api.put({ apiVersion: 'apps/v1', kind: 'Deployment', metadata: { name: 'compute-orders-dev', namespace: cns, labels: { 'peat-pg': '19' } }, spec: { replicas: 1 } })
    repoint.repointIo.stop = realIo.stop
    // a write of `awake: false` alone is the stop's own, made without waiting: it can land between the reading of the record versions and the record's write, which then fences itself
    const real = api.request.bind(api)
    const alone: unknown[] = []
    api.request = async (m: string, path: string, body?: unknown, ct?: string) => { if (m === 'PATCH' && path.endsWith('/databases/orders-dev/status') && JSON.stringify(body) === '{"status":{"awake":false}}') alone.push(body); return real(m, path, body, ct) }
    ask('orders-dev', { reset: 'r1' })
    await pass()
    api.request = real
    expect(alone).toEqual([])
    const s = obj('orders-dev').status
    expect(s).toMatchObject({ phase: 'Ready', answered: { reset: 'r1' }, repoint: { state: 'done' } })
    expect(s.timeline).not.toBe(childTl)
    expect(world.deleted).toEqual([])
    expect(held()).toEqual([`orders-dev@${childTl}`])
  })

  test('a reset asked again while the first is being tried again: the first is given up (its unused timeline removed), the second runs, and the database is never left shut', async () => {
    family()
    world.createStatus = 500
    ask('orders-dev', { reset: 'r1' })
    await pass()
    expect(obj('orders-dev').status.repoint).toMatchObject({ request: 'r1', state: 'recoverable-failure' })
    await pass()
    const first = obj('orders-dev').status.repoint.toTimeline
    // the storage answers again, and a person asks again (the first never came back)
    world.createStatus = 201
    ask('orders-dev', { reset: 'r2' })
    for (let i = 0; i < 4; i++) await pass()
    const s = obj('orders-dev').status
    expect(s.answered).toMatchObject({ reset: 'r2' })
    expect(s.repoint).toMatchObject({ kind: 'reset', request: 'r2', state: 'done' })
    expect(s.phase).toBe('Ready')
    expect(s.timeline).not.toBe(childTl)
    expect(s.timeline).not.toBe(first)
    expect(world.created.map((c) => c.new_timeline_id)).toEqual([s.timeline])
    expect(world.deleted).toEqual([first])
    expect(cm('repoint-orders-dev')).toBeUndefined()
  })

  test('while a reset is only being prepared, and failing, the database is not shut: it serves on its old timeline', async () => {
    family()
    world.createStatus = 500
    ask('orders-dev', { reset: 'r1' })
    await pass()
    await pass()
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', timeline: childTl, repoint: { state: 'recoverable-failure' } })
    expect(records.recordOf(obj('orders-dev'))!.closed).toBe(false)
    expect(world.stops).toEqual([])
  })

  test('a request asked after the switch began and before the record was switched takes its place too: nothing of the database had changed, so the first is given up, never gone on with by the newer one', async () => {
    family()
    world.stopFails = true
    ask('orders-dev', { reset: 'r1' })
    await pass()
    // the stop failed: the door is open again on the old timeline, and the operation is tried again
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', timeline: childTl, repoint: { request: 'r1', state: 'recoverable-failure' } })
    expect(cm('repoint-orders-dev').data.phase).toBe('switching')
    const first = cm('repoint-orders-dev').data.newTimeline
    ask('orders-dev', { reset: 'r2' })
    world.stopFails = false
    await pass()
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', timeline: childTl, answered: { reset: 'r1' }, repoint: { request: 'r1', state: 'refused' } })
    expect(world.deleted).toEqual([first])
    await pass()
    const s = obj('orders-dev').status
    expect(s).toMatchObject({ phase: 'Ready', answered: { reset: 'r2' }, repoint: { request: 'r2', state: 'done', fromTimeline: childTl } })
    expect(s.timeline).not.toBe(first)
    expect(held()).toEqual([`orders-dev@${childTl}`])
  })

  test('a switch that fails after its stop writes the database asleep with its failure: the status does not keep awake: true with no compute running', async () => {
    family({ awake: true })
    api.put({ apiVersion: 'apps/v1', kind: 'Deployment', metadata: { name: 'compute-orders-dev', namespace: cns, labels: { 'peat-pg': '19' } }, spec: { replicas: 1 } })
    world.stopThenFails = true
    ask('orders-dev', { reset: 'r1' })
    await pass()
    expect(world.stops).toEqual(['orders-dev'])
    expect(api.get('apps/v1', 'deployments', cns, 'compute-orders-dev').spec.replicas).toBe(0)
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', timeline: childTl, awake: false, repoint: { request: 'r1', state: 'recoverable-failure' } })
  })

  test('a switch given up after its stop writes `awake` from the compute\'s Deployment in the give-up\'s own write: asleep when it is stopped, awake when something started it again', async () => {
    for (const compute of [0, 1]) {
      api = new FakeKube()
      family({ awake: true })
      api.put({ apiVersion: 'apps/v1', kind: 'Deployment', metadata: { name: 'compute-orders-dev', namespace: cns, labels: { 'peat-pg': '19' } }, spec: { replicas: 1 } })
      world.stopThenFails = true
      ask('orders-dev', { reset: 'r1' })
      await pass()
      world.stopThenFails = false
      // a wake of the database, which the door (open again) allows, may have started it again before the give-up
      const dep = api.get('apps/v1', 'deployments', cns, 'compute-orders-dev')
      api.put({ ...dep, spec: { ...dep.spec, replicas: compute } })
      ask('orders-dev', { reset: 'r2' })
      const written: any[] = []
      const real = api.request.bind(api)
      api.request = async (m: string, path: string, body?: unknown, ct?: string) => { if (m === 'PATCH' && path.endsWith('/databases/orders-dev/status') && /given up/.test(String((body as any)?.status?.message ?? ''))) written.push(body); return real(m, path, body, ct) }
      await pass()
      api.request = real
      expect(written).toHaveLength(1)
      expect(written[0].status.awake).toBe(compute === 1)
      expect(obj('orders-dev').status).toMatchObject({ answered: { reset: 'r1' }, repoint: { request: 'r1', state: 'refused' } })
    }
  })

  test('a give-up that finds the switch was made says nothing of a give-up in the status: its claim is taken back and the operation is carried to its end', async () => {
    family()
    world.stopFails = true
    ask('orders-dev', { reset: 'r1' })
    await pass()
    const first = cm('repoint-orders-dev').data.newTimeline
    ask('orders-dev', { reset: 'r2' })
    world.stopFails = false
    // the first operation's switch lands between the give-up's claim and its read of the record
    const real = api.request.bind(api)
    let switched = false
    api.request = async (m: string, path: string, body?: unknown, ct?: string) => {
      if (!switched && m === 'PATCH' && path.endsWith('/databases/orders-dev/status') && /settled|given up/.test(String((body as any)?.status?.message ?? ''))) { switched = true; await real('PATCH', path, { status: { timeline: first } }, ct) }
      return real(m, path, body, ct)
    }
    await pass()
    api.request = real
    expect(switched).toBe(true)
    expect(obj('orders-dev').status.message).not.toContain('given up')
    expect(cm('repoint-orders-dev').data.givenUp ?? '').toBe('')
    expect(world.deleted).toEqual([])
  })

  test('a request asked once the record names the new timeline waits: the one under way is carried to its end first (the timeline it left held, its compute, its answer), then the newer one runs', async () => {
    family({ awake: true })
    api.put({ apiVersion: 'apps/v1', kind: 'Deployment', metadata: { name: 'compute-orders-dev', namespace: cns, labels: { 'peat-pg': '19' } }, spec: { replicas: 1 } })
    const start = repoint.repointIo.start
    repoint.repointIo.start = async () => { throw new Error('no machine has room') }
    ask('orders-dev', { reset: 'r1' })
    await pass()
    const first = cm('repoint-orders-dev').data.newTimeline
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Resetting', timeline: first, repoint: { request: 'r1', state: 'recoverable-failure' } })
    repoint.repointIo.start = start
    ask('orders-dev', { reset: 'r2' })
    await pass()
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', timeline: first, answered: { reset: 'r1' }, repoint: { request: 'r1', state: 'done' } })
    await pass()
    const s = obj('orders-dev').status
    expect(s).toMatchObject({ phase: 'Ready', answered: { reset: 'r2' }, repoint: { request: 'r2', state: 'done', fromTimeline: first } })
    expect(world.deleted).toEqual([])
    expect(held().sort()).toEqual([`orders-dev@${childTl}`, `orders-dev@${first}`].sort())
  })

  test('a switch that stops half way (its compute stopped, its record not written) is gone on with by the next pass: the same replacement timeline, and the compute that served is started again', async () => {
    family({ awake: true })
    api.put({ apiVersion: 'apps/v1', kind: 'Deployment', metadata: { name: 'compute-orders-dev', namespace: cns, labels: { 'peat-pg': '19' } }, spec: { replicas: 1 } })
    await pass() // the records are written from the statuses
    api.forcedOnce.set(`PUT /api/v1/namespaces/${ns}/configmaps/db-orders-dev`, { status: 500, json: { message: 'the API server is away' } })
    ask('orders-dev', { reset: 'r1' })
    await pass()
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', timeline: childTl, repoint: { state: 'recoverable-failure' } })
    expect(api.get('apps/v1', 'deployments', cns, 'compute-orders-dev').spec.replicas).toBe(0)
    const replacement = cm('repoint-orders-dev').data.newTimeline
    await pass()
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', awake: true, timeline: replacement, answered: { reset: 'r1' }, repoint: { state: 'done' } })
    expect(world.created.map((c) => c.new_timeline_id)).toEqual([replacement])
    expect(world.starts.map((d) => d.timeline)).toEqual([replacement])
  })

  test('a door that could not be shut (the status was not written) stops the switch there: the compute is not stopped and the record is not switched', async () => {
    family({ awake: true })
    api.put({ apiVersion: 'apps/v1', kind: 'Deployment', metadata: { name: 'compute-orders-dev', namespace: cns, labels: { 'peat-pg': '19' } }, spec: { replicas: 1 } })
    // the first write of the status (preparing) goes through, the second (the door) does not
    const real = api.request.bind(api)
    let writes = 0
    api.request = async (m: string, path: string, body?: unknown, ct?: string) => m === 'PATCH' && path.endsWith('/databases/orders-dev/status') && (body as any)?.status?.phase === 'Resetting' && writes++ === 0 ? { status: 500, json: { message: 'the API server is away' } } : real(m, path, body, ct)
    ask('orders-dev', { reset: 'r1' })
    await pass()
    expect(world.stops).toEqual([])
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', timeline: childTl, repoint: { state: 'recoverable-failure' } })
    await pass()
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', answered: { reset: 'r1' }, repoint: { state: 'done' } })
    expect(world.doorAtStop).toEqual(['Resetting'])
  })

  test('a reset after the parent moved to Postgres 19: the child takes the parent\'s version with its data (its record, and its compute made anew), never an 18 compute on a 19 timeline', async () => {
    family({ pgVersion: 18, awake: true }, { pgVersion: 19 })
    api.put({ apiVersion: 'apps/v1', kind: 'Deployment', metadata: { name: 'compute-orders-dev', namespace: cns, labels: { 'peat-pg': '18' } }, spec: { replicas: 1 } })
    ask('orders-dev', { reset: 'r1' })
    await pass()
    const s = obj('orders-dev').status
    expect(s.repoint).toMatchObject({ state: 'done' })
    expect(world.created).toEqual([{ new_timeline_id: s.timeline, ancestor_timeline_id: parentTl, pg_version: 19 }])
    // the version its timeline was made with is the version its record names and its compute is started as
    expect(s.pgVersion).toBe(19)
    expect(cm('db-orders-dev').data.pg).toBe('19')
    expect(world.starts.map((d) => d.pg)).toEqual([19])
    expect(api.calls).toContain(`DELETE /apis/apps/v1/namespaces/${cns}/deployments/compute-orders-dev`)
    expect(api.get('apps/v1', 'deployments', cns, 'compute-orders-dev').metadata.labels['peat-pg']).toBe('19')
    // the timeline it left is held as the 18 timeline it was
    expect(api.all('configmaps').find((c) => c.metadata.labels?.['peat-held'] === 'true')!.data).toMatchObject({ timeline: childTl, pg: '18' })
  })

  test('a child whose own spec names a version is not changed behind it: the reset is refused, nothing is made and the database serves on', async () => {
    family({ pgVersion: 18 }, { pgVersion: 19 })
    api.put({ ...obj('orders-dev'), spec: { parent: 'orders', pgVersion: 18, requests: { reset: 'r1' } } })
    await pass()
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', timeline: childTl, pgVersion: 18, answered: { reset: 'r1' }, repoint: { state: 'refused' } })
    expect(obj('orders-dev').status.message).toContain("a reset takes the parent's version")
    expect(world.created).toEqual([])
  })

  test('a restore in place of a root: made from its own history at the moment asked; the timeline it left stays as its history (not held: a hold would wait for the database for good); a later restore to an earlier moment is made from that history', async () => {
    put('orders', {}, { timeline: parentTl, record: { mode: 'primary', root: true, parent: '', from: '', port: 15020 } })
    world.lsnOf.set(parentTl, { kind: 'present', lsn: '0/5000000' })
    ask('orders', { restore: { id: 'r1', source: 'orders', at: '2026-12-01T09:30:00.000Z' } })
    await pass()
    const first = obj('orders').status
    expect(first).toMatchObject({ phase: 'Ready', answered: { restore: 'r1' }, record: { root: true, port: 15020 }, repoint: { kind: 'restore', state: 'done', at: '2026-12-01T09:30:00.000Z', lsn: '0/5000000', fromTimeline: parentTl } })
    expect(world.created).toEqual([{ new_timeline_id: first.timeline, ancestor_timeline_id: parentTl, ancestor_start_lsn: '0/5000000', pg_version: 19 }])
    expect(world.doorAtStop).toEqual(['Restoring'])
    expect(held()).toEqual([])
    expect(first.message).toContain('stays as its history')
    expect(cm(`restored-${first.timeline}`).data).toMatchObject({ database: 'orders', tenant, from: parentTl, to: first.timeline, lsn: '0/5000000', state: 'done' })
    // an earlier moment: the restored timeline begins after it (the pageserver says past), so it is looked up, and branched, on the timeline the first restore left
    world.lsnOf.set(first.timeline, { kind: 'past' })
    world.lsnOf.set(parentTl, { kind: 'present', lsn: '0/3000000' })
    ask('orders', { restore: { id: 'r2', source: 'orders', at: '2026-12-01T08:00:00.000Z' } })
    await pass()
    const second = obj('orders').status
    expect(second).toMatchObject({ phase: 'Ready', answered: { restore: 'r2' }, repoint: { state: 'done', lsn: '0/3000000', fromTimeline: first.timeline } })
    expect(world.created[1]).toEqual({ new_timeline_id: second.timeline, ancestor_timeline_id: parentTl, ancestor_start_lsn: '0/3000000', pg_version: 19 })
    // the first restore's timeline is no history of the second's: it is held, and goes when its hold is over
    expect(held()).toEqual([`orders@${first.timeline}`])
  })

  test('a restore in place that keeps what it replaces: the timeline it left is a database of its own under the name asked for (asleep, its own address and port, the root\'s login); the restored database is as without it, and nothing is held', async () => {
    put('orders', {}, { timeline: parentTl, record: { mode: 'primary', root: true, parent: '', from: '', port: 15020 } })
    world.lsnOf.set(parentTl, { kind: 'present', lsn: '0/5000000' })
    ask('orders', { restore: { id: 'r1', source: 'orders', at: '2026-12-01T09:30:00.000Z', preserveAs: 'orders-before' } })
    await pass()
    const s = obj('orders').status
    expect(s).toMatchObject({ phase: 'Ready', answered: { restore: 'r1' }, record: { root: true, port: 15020 }, repoint: { kind: 'restore', state: 'done', lsn: '0/5000000', fromTimeline: parentTl, preservedAs: 'orders-before' } })
    expect(s.timeline).not.toBe(parentTl)
    expect(s.message).toContain('what it replaced is kept as the database orders-before')
    const kept = obj('orders-before')
    // the object is a branch's, marked as the copy of orders' restore, released from the mark that kept the loop away while its record was written
    expect(kept.spec).toEqual({ pgVersion: 19, parent: 'orders' })
    expect(kept.metadata.annotations).toEqual({ 'peat.zabaca.com/preserved-by': 'orders' })
    expect(kept.metadata.finalizers).toEqual(['peat.zabaca.com/storage'])
    // exactly the state it replaced: the timeline orders had, in its tenant, asleep
    expect(kept.status).toMatchObject({ tenant, timeline: parentTl, pgVersion: 19, phase: 'Ready', awake: false, record: { mode: 'primary', root: false, parent: 'orders', from: 'orders' } })
    // a route of its own, not orders'
    expect(kept.status.record.port).toBeNumber()
    expect(kept.status.record.port).not.toBe(15020)
    expect(cm('db-orders-before').data).toMatchObject({ tenant, timeline: parentTl, parent: 'orders', from: 'orders', root: 'false', mode: 'primary', namespace: 'shop', port: String(kept.status.record.port) })
    expect(api.get('v1', 'services', (await import('../src/control/config')).DB_NS, 'orders-before')).toBeDefined()
    // no hold: the timeline is named by a database, and it is the new one's ancestor
    expect(held()).toEqual([])
    expect(world.created).toEqual([{ new_timeline_id: s.timeline, ancestor_timeline_id: parentTl, ancestor_start_lsn: '0/5000000', pg_version: 19 }])
    // a pass later nothing changes: not made again, not asked again
    await pass()
    expect(world.created).toHaveLength(1)
    expect(obj('orders-before').status.timeline).toBe(parentTl)
    expect(cm('repoint-orders')).toBeUndefined()
  })

  test('the way back: a restore of the database whose source is the copy it kept puts the name on a new timeline made from the copy as it stands; the copy stays, and what the way back replaces is held, or kept in its turn', async () => {
    put('orders', {}, { timeline: parentTl, record: { mode: 'primary', root: true, parent: '', from: '', port: 15020 } })
    world.lsnOf.set(parentTl, { kind: 'present', lsn: '0/5000000' })
    ask('orders', { restore: { id: 'r1', source: 'orders', at: '2026-12-01T09:30:00.000Z', preserveAs: 'orders-before' } })
    await pass()
    const restored = obj('orders').status
    // without a name to keep what it replaces, the way back holds it (as a second restore does): the writes since the restore are not lost the moment it is asked
    ask('orders', { restore: { id: 'r2', source: 'orders-before' } })
    await pass()
    const back = obj('orders').status
    expect(back).toMatchObject({ phase: 'Ready', answered: { restore: 'r2' }, record: { root: true, port: 15020 }, repoint: { kind: 'restore', state: 'done', source: 'orders-before', fromTimeline: restored.timeline } })
    expect(back.repoint.at).toBeUndefined()
    expect(back.repoint.preservedAs).toBeUndefined()
    // a branch of the copy's head: no moment asked for, so none is sent
    expect(world.created[1]).toEqual({ new_timeline_id: back.timeline, ancestor_timeline_id: parentTl, pg_version: 19 })
    expect(back.timeline).not.toBe(restored.timeline)
    expect(held()).toEqual([`orders@${restored.timeline}`])
    expect(obj('orders-before').status).toMatchObject({ timeline: parentTl, phase: 'Ready' })
    // asked to keep what it replaces, the way back keeps it as a database in its turn (the way back from the way back)
    ask('orders', { restore: { id: 'r3', source: 'orders-before', preserveAs: 'orders-after' } })
    await pass()
    const third = obj('orders').status
    expect(third).toMatchObject({ answered: { restore: 'r3' }, repoint: { state: 'done', preservedAs: 'orders-after', fromTimeline: back.timeline } })
    expect(obj('orders-after').status).toMatchObject({ timeline: back.timeline, record: { parent: 'orders', from: 'orders' } })
    expect(held()).toEqual([`orders@${restored.timeline}`])
    expect(obj('orders-before').status.timeline).toBe(parentTl)
  })

  test('a restore of a database with a parent keeps what it replaced the same way: not held, named by the copy, the copy of a branch using the root\'s login', async () => {
    family()
    world.lsnOf.set(childTl, { kind: 'present', lsn: '0/7000000' })
    ask('orders-dev', { restore: { id: 'r1', source: 'orders-dev', at: '2026-12-01T09:30:00.000Z', preserveAs: 'orders-dev-before' } })
    await pass()
    expect(obj('orders-dev').status).toMatchObject({ answered: { restore: 'r1' }, repoint: { state: 'done', preservedAs: 'orders-dev-before', fromTimeline: childTl } })
    expect(obj('orders-dev-before').status).toMatchObject({ tenant, timeline: childTl, record: { root: false, parent: 'orders', from: 'orders-dev' } })
    expect(obj('orders-dev-before').spec).toEqual({ pgVersion: 19, parent: 'orders-dev' })
    expect(held()).toEqual([])
    // the same restore without a name holds what it replaced, as a reset does
    family()
    ask('orders-dev', { restore: { id: 'r2', source: 'orders-dev', at: '2026-12-01T09:30:00.000Z' } })
    await pass()
    expect(held()).toEqual([`orders-dev@${childTl}`])
  })

  test('a name taken after the request was read (a person\'s Database made meanwhile): no copy is made and nothing of that Database is touched; the timeline is held, the status says so, and the database is not left shut', async () => {
    family()
    world.lsnOf.set(childTl, { kind: 'present', lsn: '0/7000000' })
    const stop = repoint.repointIo.stop
    repoint.repointIo.stop = async (name: string) => { await stop(name); put('orders-dev-before', {}, { timeline: 'f'.repeat(32), record: { mode: 'primary', root: true, parent: '', from: '', port: 15099 } }) }
    ask('orders-dev', { restore: { id: 'r1', source: 'orders-dev', at: '2026-12-01T09:30:00.000Z', preserveAs: 'orders-dev-before' } })
    await pass()
    const s = obj('orders-dev').status
    expect(s).toMatchObject({ phase: 'Ready', answered: { restore: 'r1' }, repoint: { state: 'done' } })
    expect(s.repoint.preservedAs).toBeUndefined()
    expect(s.message).toContain('orders-dev-before was taken before the switch ended, so no copy was made')
    expect(held()).toEqual([`orders-dev@${childTl}`])
    expect(obj('orders-dev-before').status.timeline).toBe('f'.repeat(32))
    expect(obj('orders-dev-before').metadata.annotations).toBeUndefined()
  })

  test('a copy that could not be made after the switch is tried again with the same timeline and made once: the database stays on the new timeline, shut, until it is', async () => {
    family()
    world.lsnOf.set(childTl, { kind: 'present', lsn: '0/7000000' })
    api.forcedOnce.set(`POST ${(await import('../src/records')).DB_API}/namespaces/shop/databases`, { status: 500, json: { message: 'the API server is away' } })
    ask('orders-dev', { restore: { id: 'r1', source: 'orders-dev', at: '2026-12-01T09:30:00.000Z', preserveAs: 'orders-dev-before' } })
    await pass()
    const failed = obj('orders-dev').status
    expect(failed).toMatchObject({ phase: 'Restoring', repoint: { state: 'recoverable-failure' } })
    expect(failed.timeline).not.toBe(childTl)
    expect(held()).toEqual([])
    expect(obj('orders-dev-before')).toBeUndefined()
    await pass()
    const s = obj('orders-dev').status
    expect(s).toMatchObject({ phase: 'Ready', timeline: failed.timeline, answered: { restore: 'r1' }, repoint: { state: 'done', preservedAs: 'orders-dev-before' } })
    expect(obj('orders-dev-before').status.timeline).toBe(childTl)
    expect(world.created).toHaveLength(1)
    expect(held()).toEqual([])
    expect(api.all('databases').filter((o) => o.metadata.name === 'orders-dev-before')).toHaveLength(1)
  })

  test('a restore that cannot keep its copy is refused before anything changes: the name is taken, so the database is never shut and no timeline is made', async () => {
    put('orders', {}, { timeline: parentTl, record: { mode: 'primary', root: true, parent: '', from: '', port: 15020 } })
    put('orders-before', {}, { timeline: 'f'.repeat(32), record: { mode: 'primary', root: true, parent: '', from: '', port: 15099 } })
    world.lsnOf.set(parentTl, { kind: 'present', lsn: '0/5000000' })
    ask('orders', { restore: { id: 'r1', source: 'orders', at: '2026-12-01T09:30:00.000Z', preserveAs: 'orders-before' } })
    await pass()
    expect(obj('orders').status).toMatchObject({ phase: 'Ready', timeline: parentTl, answered: { restore: 'r1' }, repoint: { state: 'refused' } })
    expect(obj('orders').status.message).toContain("preserveAs orders-before is already a database's name")
    expect(world.created).toEqual([])
    expect(world.stops).toEqual([])
    expect(obj('orders-before').status.timeline).toBe('f'.repeat(32))
  })

  test('a moment the history does not hold: the restore is refused, nothing is switched and the database was never shut', async () => {
    put('orders', {}, { timeline: parentTl, record: { mode: 'primary', root: true, parent: '', from: '', port: 15020 } })
    world.lsnOf.set(parentTl, { kind: 'future' })
    ask('orders', { restore: { id: 'r1', source: 'orders', at: '2026-12-01T09:30:00.000Z' } })
    await pass()
    expect(obj('orders').status).toMatchObject({ phase: 'Ready', timeline: parentTl, answered: { restore: 'r1' }, repoint: { state: 'refused' } })
    expect(world.created).toEqual([])
    expect(world.stops).toEqual([])
    expect(cm('repoint-orders')).toBeUndefined()
  })

  test('a warm rollover of its compute under way: the switch waits for it with the door open, and goes on when it has ended', async () => {
    family({ awake: true, rollover: { id: 'r-aaaaaaaaaaaa', phase: 'switching', oldPod: 'compute-orders-dev-old' } })
    let clock = 0
    ;repoint.repointIo.now = () => clock
    ;repoint.repointIo.sleep = async (ms: number) => { clock += ms }
    ask('orders-dev', { reset: 'r1' })
    await pass()
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', timeline: childTl, repoint: { request: 'r1', state: 'switching' } })
    expect(obj('orders-dev').status.message).toContain('waiting for the rollover of its compute to end')
    expect(world.stops).toEqual([])
    api.put({ ...obj('orders-dev'), status: { ...obj('orders-dev').status, rollover: { id: 'r-aaaaaaaaaaaa', phase: 'done' } } })
    await pass()
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', answered: { reset: 'r1' }, repoint: { state: 'done' } })
    expect(world.stops).toEqual(['orders-dev'])
    ;repoint.repointIo.now = () => Date.now()
  })

  test('a status written again from the platform\'s record counts a restore in place as answered: the database is not restored a second time', async () => {
    put('orders', { requests: { restore: { id: 'r1', source: 'orders', at: '0/5000000' }, stop: 's1' } }, {})
    api.put({ ...obj('orders'), status: undefined })
    api.put({ apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: 'db-orders', namespace: ns, labels: { 'peat-record': 'true' } }, data: { tenant, timeline: parentTl, parent: '', from: '', root: 'true', mode: 'primary', port: '15020', created: '2026-12-01T00:00:00.000Z', pg: '19', namespace: 'shop' } })
    await pass()
    expect(obj('orders').status).toMatchObject({ timeline: parentTl, answered: { restore: 'r1', stop: 's1' } })
    await pass()
    expect(world.created).toEqual([])
    expect(obj('orders').status.timeline).toBe(parentTl)
  })

  test('a database deleted while its reset is being prepared takes the unused replacement timeline with it, and leaves no mark for a later database of its name', async () => {
    family()
    world.createStatus = 500
    ask('orders-dev', { reset: 'r1' })
    await pass()
    // the timeline was made after all (the answer was lost), and the database is deleted
    const made = cm('repoint-orders-dev').data.newTimeline
    api.put({ ...obj('orders-dev'), metadata: { ...obj('orders-dev').metadata, deletionTimestamp: '2026-12-02T00:00:00.000Z' } })
    await pass()
    expect(world.deleted).toEqual([made])
    expect(cm('repoint-orders-dev')).toBeUndefined()
    expect(held()).toEqual([`orders-dev@${childTl}`])
  })

  // ---- a mark is its request's own
  const staleTl = '9'.repeat(32)
  /** A reset `r1` of orders-dev as an earlier control layer left it: its mark at a stage, and the record on the old timeline or already on the replacement. */
  const leftAt = async (phase: 'preparing' | 'switching' | 'switched' | 'retained', recordOn: 'old' | 'new') => {
    family()
    await pass() // the records are written from the statuses
    const old = records.recordOf(obj('orders-dev'))!
    api.put({ apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: 'repoint-orders-dev', namespace: ns }, data: { kind: 'reset', request: 'r1', source: 'orders', at: '', oldTimeline: childTl, newTimeline: staleTl, oldRecord: JSON.stringify(old), awake: 'false', phase, startedAt: '2026-12-01T00:00:00.000Z', ...(phase === 'preparing' ? {} : { ancestor: parentTl, pg: '19' }) } })
    world.exists.add(staleTl)
    if (recordOn === 'new') {
      api.put({ ...obj('orders-dev'), status: { ...obj('orders-dev').status, timeline: staleTl } })
      api.put({ ...cm('db-orders-dev'), data: { ...cm('db-orders-dev').data, timeline: staleTl } })
    }
    api.put({ ...obj('orders-dev'), spec: { ...obj('orders-dev').spec, requests: { reset: 'r1' } } })
    records.forgetDbs()
  }
  const STAGES = [['preparing', 'old'], ['switching', 'old'], ['switching', 'new'], ['switched', 'new'], ['retained', 'new']] as const
  for (const [phase, recordOn] of STAGES) {
    test(`a status written again from the record while a reset's mark is at ${phase} (the record on the ${recordOn} timeline) ends the reset there, and a later request never switches the database to the mark's timeline`, async () => {
      await leftAt(phase, recordOn)
      api.put({ ...obj('orders-dev'), status: undefined })
      await pass()
      // ended by what the record names: given up on the old timeline (its replacement removed), finished on the new one (the timeline it left held)
      expect(cm('repoint-orders-dev')).toBeUndefined()
      expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', timeline: recordOn === 'old' ? childTl : staleTl, answered: { reset: 'r1' }, repoint: { request: 'r1', state: recordOn === 'old' ? 'refused' : 'done' } })
      expect(world.deleted).toEqual(recordOn === 'old' ? [staleTl] : [])
      // (a mark at `retained` says the timeline it left was held already: this test's world holds no such hold)
      const heldByIt = recordOn === 'new' && phase !== 'retained' ? [`orders-dev@${childTl}`] : []
      expect(held()).toEqual(heldByIt)
      expect(world.stops).toEqual([])
      // days later, writes later: a new reset is made from its parent's head as it is then
      const before = obj('orders-dev').status.timeline
      ask('orders-dev', { reset: 'r2' })
      await pass()
      await pass()
      const s = obj('orders-dev').status
      expect(s).toMatchObject({ phase: 'Ready', answered: { reset: 'r2' }, repoint: { request: 'r2', state: 'done', fromTimeline: before } })
      expect(world.created.map((c) => c.new_timeline_id)).toEqual([s.timeline])
      expect(s.timeline).not.toBe(staleTl)
      expect(held().sort()).toEqual([...heldByIt, `orders-dev@${before}`].sort())
    })
  }

  test('a mark left at its switch by a status rebuilt before this version (the request reads answered, nothing under way) is not gone on with by the next request: it is given up, and the database never names its timeline', async () => {
    await leftAt('switching', 'old')
    api.put({ ...obj('orders-dev'), status: { ...obj('orders-dev').status, answered: { reset: 'r1' } } })
    await pass()
    expect(cm('repoint-orders-dev').data.newTimeline).toBe(staleTl) // nothing reads a mark while nothing is asked
    const seen: string[] = []
    const real = api.request.bind(api)
    api.request = async (m: string, path: string, body?: unknown, ct?: string) => { const r = await real(m, path, body, ct); const t = obj('orders-dev')?.status?.timeline; if (t && seen.at(-1) !== t) seen.push(t); return r }
    ask('orders-dev', { reset: 'r2' })
    for (let i = 0; i < 3; i++) await pass()
    const s = obj('orders-dev').status
    expect(s).toMatchObject({ phase: 'Ready', answered: { reset: 'r2' }, repoint: { request: 'r2', state: 'done', fromTimeline: childTl } })
    expect(seen).toEqual([childTl, s.timeline])
    expect(world.deleted).toEqual([staleTl])
    expect(held()).toEqual([`orders-dev@${childTl}`])
  })

  test('the mark is written only on the version this control layer read: one another control layer wrote since (a leader change in the middle) stops the operation there, and the next pass reads it again', async () => {
    family()
    const real = api.request.bind(api)
    let touched = false
    api.request = async (m: string, path: string, body?: unknown, ct?: string) => {
      if (m === 'PATCH' && path.endsWith('/configmaps/repoint-orders-dev') && !touched) { touched = true; api.put({ ...cm('repoint-orders-dev'), data: { ...cm('repoint-orders-dev').data, startedAt: 'written by another' } }) }
      return real(m, path, body, ct)
    }
    ask('orders-dev', { reset: 'r1' })
    await pass()
    expect(cm('repoint-orders-dev').data).toMatchObject({ phase: 'preparing', startedAt: 'written by another' })
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', timeline: childTl, repoint: { state: 'recoverable-failure' } })
    expect(world.stops).toEqual([])
    await pass()
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', answered: { reset: 'r1' }, repoint: { state: 'done' } })
  })

  // ---- the compute after the switch
  /** What a real start needs of the cluster and the storage: a machine, the database's certificate, its root's login, the safekeepers' answers. Answers what puts the storage's answers back. */
  const computeWorld = () => {
    api.put({ apiVersion: 'v1', kind: 'Node', metadata: { name: 'machine-1' }, status: { addresses: [{ type: 'InternalIP', address: '192.0.2.50' }], allocatable: { memory: '64Gi' } } })
    const leaf = newLeaf(newCa(), ['orders-dev.peat-db.svc'])
    api.put({ apiVersion: 'v1', kind: 'Secret', type: 'kubernetes.io/tls', metadata: { name: 'tls-orders-dev', namespace: cns }, data: { 'tls.crt': Buffer.from(leaf.certPem).toString('base64'), 'tls.key': Buffer.from(leaf.keyPem).toString('base64') } })
    api.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'db-orders-login', namespace: ns }, data: { password: Buffer.from('s3cret').toString('base64') } })
    const storage = globalThis.fetch
    globalThis.fetch = (async (url: string | URL | Request, init?: RequestInit) => {
      const u = String(url)
      if (/\/v1\/tenant\/[0-9a-f]{32}\/timeline\/[0-9a-f]{32}$/.test(u) && u.includes('safekeeper-w1-0')) return new Response(JSON.stringify({ mconf: { members: [{ host: 'sk-1', pg_port: 5454 }], generation: 1 } }))
      if (/\/v1\/tenant\/[0-9a-f]{32}\/timeline\/[0-9a-f]{32}$/.test(u) && u.includes('sk-1')) return new Response(JSON.stringify({ commit_lsn: '0/5000000' }))
      return storage(url, init)
    }) as unknown as typeof fetch
    return () => { globalThis.fetch = storage }
  }
  /**
   * A client's wake of orders-dev by the real start, begun now (it reads the database as it is now) and held at one of its own steps until let go: where it first writes its compute's spec,
   * or earlier, where it reads the database's certificate (everything it writes is then still to come). Only that one request is held: the reset's own start goes through.
   */
  const heldWake = async (at: 'its spec write' | 'its certificate read') => {
    const real = api.request.bind(api)
    let open = () => {}
    const gate = new Promise<void>((res) => { open = res })
    let reached = false
    api.request = async (m: string, path: string, body?: unknown, ct?: string) => {
      const here = at === 'its spec write' ? m !== 'GET' && path.includes('/secrets') && (path + JSON.stringify(body ?? '')).includes('compute-orders-dev') : m === 'GET' && path.endsWith('/secrets/tls-orders-dev')
      if (!reached && here) { reached = true; await gate }
      return real(m, path, body, ct)
    }
    const wake = quietly(async () => database.startCompute((await records.getDb('orders-dev'))!))
    wake.catch(() => {}) // looked at by the test, when it has let it go
    for (let i = 0; i < 2000 && !reached; i++) await new Promise((res) => setTimeout(res, 1))
    expect(reached).toBe(true)
    return { wake, letGo: () => open() }
  }

  test('a wake from before the door was shut that lands after the stop (the real start, held at its spec write until the stop is over): its compute, told the old timeline, is found and stopped before the reset is said done', async () => {
    family()
    const putBack = computeWorld()
    await pass() // the records are written from the statuses
    // asleep, as a wake from sleep finds it
    await quietly(async () => database.startCompute((await records.getDb('orders-dev'))!))
    await quietly(() => database.stopCompute('orders-dev', true))
    expect(servedBy('orders-dev')).toBe(childTl)
    // a client wakes it: the start reads the database (open, on its old timeline) and is held where it writes its compute's spec
    const { wake, letGo } = await heldWake('its spec write')
    let holding = true
    // the reset's own stop and start are the real ones; when the stop is over the wake's writes land
    repoint.repointIo.start = realIo.start
    repoint.repointIo.stop = async (name: string) => { world.stops.push(name); await realIo.stop(name); if (holding) { holding = false; letGo(); await wake } }
    ask('orders-dev', { reset: 'r1' })
    await pass()
    const s = obj('orders-dev').status
    expect(s).toMatchObject({ phase: 'Ready', answered: { reset: 'r1' }, repoint: { state: 'done' } })
    expect(s.timeline).not.toBe(childTl)
    // nothing is up on the timeline the database left: the wake's compute was stopped (a second stop), and the next wake writes the spec for the new one
    expect(world.stops).toEqual(['orders-dev', 'orders-dev'])
    expect(api.get('apps/v1', 'deployments', cns, 'compute-orders-dev').spec.replicas).toBe(0)
    expect(s.awake).toBe(false)
    await quietly(async () => database.startCompute((await records.getDb('orders-dev'))!))
    expect(servedBy('orders-dev')).toBe(s.timeline)
    putBack()
  })

  test('a slow wake of a database that was asleep, landing after the whole reset is over (the real start, held at its spec write): the start reads the database again once its compute is up, stops the compute it made for the old timeline and is refused', async () => {
    family()
    const putBack = computeWorld()
    await pass()
    await quietly(async () => database.startCompute((await records.getDb('orders-dev'))!))
    await quietly(() => database.stopCompute('orders-dev', true))
    const { wake, letGo } = await heldWake('its spec write')
    repoint.repointIo.start = realIo.start
    repoint.repointIo.stop = realIo.stop
    ask('orders-dev', { reset: 'r1' })
    await pass()
    const s = obj('orders-dev').status
    // the reset found nothing up and started nothing: it was asleep, and no look of the reset's own can see what comes after it
    expect(s).toMatchObject({ phase: 'Ready', awake: false, answered: { reset: 'r1' }, repoint: { state: 'done' } })
    expect(api.get('apps/v1', 'deployments', cns, 'compute-orders-dev').spec.replicas).toBe(0)
    letGo()
    await expect(wake).rejects.toBeInstanceOf(database.StaleDb)
    expect(api.get('apps/v1', 'deployments', cns, 'compute-orders-dev').spec.replicas).toBe(0)
    // the client's next try reads the database as it is
    await quietly(async () => database.startCompute((await records.getDb('orders-dev'))!))
    expect(servedBy('orders-dev')).toBe(s.timeline)
    expect(api.get('apps/v1', 'deployments', cns, 'compute-orders-dev').spec.replicas).toBe(1)
    putBack()
  })

  test('a slow wake of a database the reset started again, whose write of the spec (read before the reset, the old timeline in it) lands over the new one: the compute is stopped and the wake refused, not left to start on the old timeline next time', async () => {
    family()
    const putBack = computeWorld()
    await pass()
    await quietly(async () => database.startCompute((await records.getDb('orders-dev'))!))
    const { wake, letGo } = await heldWake('its spec write')
    repoint.repointIo.start = realIo.start
    repoint.repointIo.stop = realIo.stop
    ask('orders-dev', { reset: 'r1' })
    await pass()
    const s = obj('orders-dev').status
    expect(s).toMatchObject({ phase: 'Ready', awake: true, answered: { reset: 'r1' }, repoint: { state: 'done' } })
    expect(servedBy('orders-dev')).toBe(s.timeline)
    letGo()
    await expect(wake).rejects.toBeInstanceOf(database.StaleDb)
    expect(api.get('apps/v1', 'deployments', cns, 'compute-orders-dev').spec.replicas).toBe(0)
    await quietly(async () => database.startCompute((await records.getDb('orders-dev'))!))
    expect(servedBy('orders-dev')).toBe(s.timeline)
    putBack()
  })

  test('a slow wake that wrote nothing of the old timeline (held before its first write; it finds the reset\'s compute up and keeps its spec) leaves that compute alone: a healthy database is not stopped', async () => {
    family()
    const putBack = computeWorld()
    await pass()
    await quietly(async () => database.startCompute((await records.getDb('orders-dev'))!))
    const { wake, letGo } = await heldWake('its certificate read')
    repoint.repointIo.start = realIo.start
    repoint.repointIo.stop = realIo.stop
    ask('orders-dev', { reset: 'r1' })
    await pass()
    const s = obj('orders-dev').status
    expect(s).toMatchObject({ phase: 'Ready', awake: true, answered: { reset: 'r1' }, repoint: { state: 'done' } })
    letGo()
    await wake
    expect(servedBy('orders-dev')).toBe(s.timeline)
    expect(api.get('apps/v1', 'deployments', cns, 'compute-orders-dev').spec.replicas).toBe(1)
    putBack()
  })

  /** What a wake that read the Deployment at zero replicas, and lands after another start made the compute, does to the Deployment's pod template: true when it replaced the template under that compute. Watches only what is asked after it is called. */
  const watchTemplate = () => {
    const real = api.request.bind(api)
    const state = { replaced: false }
    api.request = async (m: string, path: string, body?: unknown, ct?: string) => {
      const at = () => JSON.stringify(api.get('apps/v1', 'deployments', cns, 'compute-orders-dev')?.spec?.template)
      const watching = m === 'PATCH' && path.endsWith('/deployments/compute-orders-dev') && JSON.stringify(body ?? '').includes('/spec/template')
      const before = watching ? at() : ''
      const answer = await real(m, path, body, ct)
      if (watching && at() !== before) state.replaced = true
      return answer
    }
    return state
  }

  test('a slow wake that read the Deployment asleep, landing after the reset started the compute on the new timeline: it does not replace the pod template under that compute (a pod made from it would read the spec the wake wrote, the old timeline), and its late write is found and the compute stopped', async () => {
    family()
    const putBack = computeWorld()
    await pass()
    await quietly(async () => database.startCompute((await records.getDb('orders-dev'))!))
    await quietly(() => database.stopCompute('orders-dev', true))
    // a client's wake read the Deployment at zero replicas and is held where it writes its spec; another wake then made the compute, and the reset found it awake
    const { wake, letGo } = await heldWake('its spec write')
    await quietly(async () => database.startCompute((await records.getDb('orders-dev'))!))
    repoint.repointIo.start = realIo.start
    repoint.repointIo.stop = realIo.stop
    ask('orders-dev', { reset: 'r1' })
    await pass()
    const s = obj('orders-dev').status
    expect(s).toMatchObject({ phase: 'Ready', awake: true, answered: { reset: 'r1' }, repoint: { state: 'done' } })
    expect(servedBy('orders-dev')).toBe(s.timeline)
    expect(api.get('apps/v1', 'deployments', cns, 'compute-orders-dev').spec.replicas).toBe(1)
    const watched = watchTemplate()
    letGo()
    await expect(wake).rejects.toBeInstanceOf(database.StaleDb)
    expect(watched.replaced).toBe(false)
    // the wake's spec was the old timeline's: the compute is stopped and the next start writes the new one
    expect(api.get('apps/v1', 'deployments', cns, 'compute-orders-dev').spec.replicas).toBe(0)
    await quietly(async () => database.startCompute((await records.getDb('orders-dev'))!))
    expect(servedBy('orders-dev')).toBe(s.timeline)
    putBack()
  })

  test('two wakes of one asleep database that both read the Deployment at zero: the later one leaves the first one\'s pod template and the step it recorded alone, and is answered as started', async () => {
    family()
    const putBack = computeWorld()
    await pass()
    await quietly(async () => database.startCompute((await records.getDb('orders-dev'))!))
    await quietly(() => database.stopCompute('orders-dev', true))
    const { wake, letGo } = await heldWake('its spec write')
    await quietly(async () => database.startCompute((await records.getDb('orders-dev'))!))
    const template = JSON.stringify(api.get('apps/v1', 'deployments', cns, 'compute-orders-dev').spec.template)
    const step = JSON.stringify(obj('orders-dev').status.step)
    const watched = watchTemplate()
    letGo()
    expect(await wake).toBe('compute-orders-dev')
    expect(watched.replaced).toBe(false)
    expect(JSON.stringify(api.get('apps/v1', 'deployments', cns, 'compute-orders-dev').spec.template)).toBe(template)
    expect(JSON.stringify(obj('orders-dev').status.step)).toBe(step)
    expect(api.get('apps/v1', 'deployments', cns, 'compute-orders-dev').spec.replicas).toBe(1)
    putBack()
  })

  test('a start that takes up a compute told the old timeline (the spec a late wake wrote is kept by a start that finds the Deployment up) is corrected: stopped, started again, and done only once the spec names the new timeline', async () => {
    family({ awake: true })
    api.put({ apiVersion: 'apps/v1', kind: 'Deployment', metadata: { name: 'compute-orders-dev', namespace: cns, labels: { 'peat-pg': '19' } }, spec: { replicas: 1 } })
    const start = repoint.repointIo.start
    let n = 0
    repoint.repointIo.start = async (d: any) => { const name = await start(d); if (n++ === 0) specFor(d.name, childTl); return name }
    ask('orders-dev', { reset: 'r1' })
    await pass()
    const s = obj('orders-dev').status
    expect(s).toMatchObject({ phase: 'Ready', awake: true, answered: { reset: 'r1' }, repoint: { state: 'done' } })
    expect(servedBy('orders-dev')).toBe(s.timeline)
    expect(world.stops).toEqual(['orders-dev', 'orders-dev'])
    expect(world.starts.map((d) => d.timeline)).toEqual([s.timeline, s.timeline])
  })

  test('a compute found on the old timeline a second time fails the operation, said, with the database shut and that compute stopped; the next pass goes on from there', async () => {
    family({ awake: true })
    api.put({ apiVersion: 'apps/v1', kind: 'Deployment', metadata: { name: 'compute-orders-dev', namespace: cns, labels: { 'peat-pg': '19' } }, spec: { replicas: 1 } })
    const start = repoint.repointIo.start
    let wrong = true
    repoint.repointIo.start = async (d: any) => { const name = await start(d); if (wrong) specFor(d.name, childTl); return name }
    ask('orders-dev', { reset: 'r1' })
    await pass()
    const failed = obj('orders-dev').status
    expect(failed).toMatchObject({ phase: 'Resetting', repoint: { request: 'r1', state: 'recoverable-failure' } })
    expect(failed.message).toContain('twice found on timeline')
    expect(failed.answered?.reset).toBeUndefined()
    expect(api.get('apps/v1', 'deployments', cns, 'compute-orders-dev').spec.replicas).toBe(0)
    wrong = false
    await pass()
    const s = obj('orders-dev').status
    expect(s).toMatchObject({ phase: 'Ready', awake: true, answered: { reset: 'r1' }, repoint: { state: 'done' } })
    expect(servedBy('orders-dev')).toBe(s.timeline)
  })

  test('a compute that has not gone when the stop gives up waiting (a pod on a machine that is off) is an error, said: the timeline is not switched under it, and the door opens again', async () => {
    family({ awake: true })
    Object.assign(database.goneWait, { looks: 3, everyMs: 1 })
    repoint.repointIo.stop = realIo.stop
    api.put({ apiVersion: 'apps/v1', kind: 'Deployment', metadata: { name: 'compute-orders-dev', namespace: cns, labels: { 'peat-pg': '19' } }, spec: { replicas: 1 } })
    api.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: 'compute-orders-dev-x', namespace: cns, labels: { app: 'peat-compute', compute: 'orders-dev' } }, spec: {}, status: { phase: 'Running' } })
    api.forced.set(`DELETE /api/v1/namespaces/${cns}/pods/compute-orders-dev-x`, { status: 200, json: {} }) // asked to go, and still there
    ask('orders-dev', { reset: 'r1' })
    await pass()
    const s = obj('orders-dev').status
    expect(s).toMatchObject({ phase: 'Ready', timeline: childTl, repoint: { request: 'r1', state: 'recoverable-failure' } })
    expect(s.message).toContain('had not gone')
    expect(cm('db-orders-dev').data.timeline).toBe(childTl)
    // the machine is back and the pod goes
    api.forced.clear()
    await pass()
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', answered: { reset: 'r1' }, repoint: { state: 'done' } })
  })

  test('a start handed a record of a timeline the database has left is refused before anything is made (the caller reads again)', async () => {
    family()
    await pass()
    const d = (await records.getDb('orders-dev'))!
    await expect(quietly(() => database.startCompute({ ...d, timeline: staleTl }))).rejects.toBeInstanceOf(database.StaleDb)
    expect(api.get('apps/v1', 'deployments', cns, 'compute-orders-dev')).toBeUndefined()
    expect(api.get('v1', 'secrets', cns, 'compute-orders-dev')).toBeUndefined()
  })

  // ---- the replacement timeline: still being made, refused, or there
  test('a replacement the storage is still making (the storage controller passes the pageserver\'s 429 on as a 409, and the pageserver does not have the timeline yet) is waited for, never refused and never taken for made: the same timeline is asked for again', async () => {
    family()
    Object.assign(world, { createStatus: 409, createSays: 'node 1 (pageserver-1.example) 429 Too Many Requests: 429 Too Many Requests: Timeline is already being created' })
    ask('orders-dev', { reset: 'r1' })
    await pass()
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', timeline: childTl, repoint: { request: 'r1', state: 'preparing' } })
    expect(obj('orders-dev').status.message).toContain('still making the replacement timeline')
    expect(obj('orders-dev').status.answered?.reset).toBeUndefined()
    const asked = cm('repoint-orders-dev').data.newTimeline
    expect(cm('repoint-orders-dev').data.phase).toBe('preparing')
    expect(world.stops).toEqual([])
    // the pageserver's own 429, should it ever reach the control layer as it is
    world.createStatus = 429
    await pass()
    expect(obj('orders-dev').status).toMatchObject({ timeline: childTl, repoint: { state: 'preparing' } })
    world.createStatus = 201
    await pass()
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', timeline: asked, answered: { reset: 'r1' }, repoint: { state: 'done' } })
    expect(world.deleted).toEqual([])
  })

  test('a 409 for a timeline the pageserver has (an earlier ask made it and its answer was lost) is the timeline made; a 409 that passes on a point the history does not hold (406), with no timeline there, is a refusal', async () => {
    family()
    Object.assign(world, { createStatus: 409, createSays: 'node 1 (pageserver-1.example) 409 Conflict: 409 Conflict: timeline already exists with different parameters' })
    ask('orders-dev', { reset: 'r1' })
    const real = api.request.bind(api)
    // the timeline is there by the time the mark names it
    api.request = async (m: string, path: string, body?: unknown, ct?: string) => { const r = await real(m, path, body, ct); const made = cm('repoint-orders-dev')?.data?.newTimeline; if (made) world.exists.add(made); return r }
    await pass()
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', answered: { reset: 'r1' }, repoint: { state: 'done' } })
    api.request = real
    // a restore to a log position the pageserver waited for in vain
    put('orders-x', {}, { timeline: 'a'.repeat(32), record: { mode: 'primary', root: true, parent: '', from: '', port: 15030 } })
    world.exists.clear()
    world.createSays = 'node 1 (pageserver-1.example) 406 Not Acceptable: 406 Not Acceptable: Timed out while waiting for WAL record at LSN 9/0 to arrive'
    ask('orders-x', { restore: { id: 'x1', source: 'orders-x', at: '9/0' } })
    await pass()
    expect(obj('orders-x').status).toMatchObject({ phase: 'Ready', timeline: 'a'.repeat(32), answered: { restore: 'x1' }, repoint: { state: 'refused' } })
    expect(obj('orders-x').status.message).toContain('the restore point is unavailable')
    expect(world.stops).toEqual(['orders-dev'])
    expect(cm('repoint-orders-x')).toBeUndefined()
  })

  test('a refusal removes the replacement timeline an earlier try made (its answer was lost): nothing names it once its mark is gone', async () => {
    put('orders', {}, { timeline: parentTl, record: { mode: 'primary', root: true, parent: '', from: '', port: 15020 } })
    world.lsnOf.set(parentTl, { kind: 'present', lsn: '0/5000000' })
    world.createStatus = 500
    ask('orders', { restore: { id: 'r1', source: 'orders', at: '2026-12-01T09:30:00.000Z' } })
    await pass()
    expect(obj('orders').status.repoint).toMatchObject({ state: 'recoverable-failure' })
    const made = cm('repoint-orders').data.newTimeline
    world.exists.add(made) // made after all
    // the moment is no longer one the history gives
    world.lsnOf.set(parentTl, { kind: 'future' })
    await pass()
    expect(obj('orders').status).toMatchObject({ phase: 'Ready', timeline: parentTl, answered: { restore: 'r1' }, repoint: { state: 'refused' } })
    expect(world.deleted).toEqual([made])
    expect(cm('repoint-orders')).toBeUndefined()
  })

  test('a 409 of the storage controller\'s own (no pageserver\'s status in it: a shard split under way) with no timeline there is asked again, not a refusal', async () => {
    family()
    Object.assign(world, { createStatus: 409, createSays: 'Tenant is splitting shard' })
    ask('orders-dev', { reset: 'r1' })
    await pass()
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', timeline: childTl, repoint: { request: 'r1', state: 'recoverable-failure' } })
    expect(obj('orders-dev').status.answered?.reset).toBeUndefined()
    const asked = cm('repoint-orders-dev').data.newTimeline
    world.createStatus = 201
    clock += 2000 // its wait is over
    await pass()
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', timeline: asked, answered: { reset: 'r1' }, repoint: { state: 'done' } })
  })

  test('the storage controller\'s own 409 is asked again with a growing wait, not every pass: a pass that comes sooner asks nothing, and the status says which try it is and when the next is', async () => {
    family()
    Object.assign(world, { createStatus: 409, createSays: 'Tenant is splitting shard' })
    ask('orders-dev', { reset: 'r1' })
    await pass()
    expect(world.phases).toHaveLength(1)
    expect(obj('orders-dev').status.repoint.message).toContain('try 1 of 8, asked again in 2 s')
    // passes inside the wait do not reach the storage controller, and say when the next ask is
    for (let i = 0; i < 3; i++) { clock += 500; await pass() }
    expect(world.phases).toHaveLength(1)
    expect(obj('orders-dev').status.repoint).toMatchObject({ state: 'recoverable-failure' })
    expect(obj('orders-dev').status.repoint.message).toContain('the next ask is at')
    // the wait doubles, up to the longest
    const waits: number[] = []
    for (let try_ = 2; try_ <= 7; try_++) { clock += 61_000; await pass(); expect(world.phases).toHaveLength(try_); waits.push(Number(/asked again in (\d+) s/.exec(obj('orders-dev').status.repoint.message)![1]) * 1000) }
    expect(waits).toEqual([4000, 8000, 16_000, 32_000, 60_000, 60_000].slice(0, waits.length))
  })

  test('after its last try the reset ends refused with the reason and the replacement removed, the database serving on its old timeline; a make made from a parent in the same trouble is asked again by the same waits and says which try it is', async () => {
    family()
    Object.assign(world, { createStatus: 409, createSays: 'Tenant is splitting shard' })
    ask('orders-dev', { reset: 'r1' })
    for (let i = 0; i < 8; i++) { await pass(); clock += 61_000 }
    expect(world.phases).toHaveLength(8)
    const s = obj('orders-dev').status
    expect(s).toMatchObject({ phase: 'Ready', timeline: childTl, answered: { reset: 'r1' }, repoint: { state: 'refused' } })
    expect(s.repoint.message).toContain('try 8 of 8, given up for now')
    expect(s.repoint.message).toContain('ask again once its shards are settled')
    expect(cm('repoint-orders-dev')).toBeUndefined()
    // a new database made from the parent: its status names the try
    put('orders-new', { parent: 'orders' }, {})
    api.put({ ...obj('orders-new'), status: undefined })
    await pass()
    expect(obj('orders-new').status.message).toContain('try 1 of 8')
    clock += 2001
    await pass()
    expect(obj('orders-new').status.message).toContain('try 2 of 8')
  })

  test('a database just made is not Ready: its record is written and it stays Creating, saying its login is being published, until the operator makes it Ready', async () => {
    family()
    put('orders-new', { parent: 'orders' }, {})
    api.put({ ...obj('orders-new'), status: undefined })
    await pass()
    const s = obj('orders-new').status
    expect(s).toMatchObject({ phase: 'Creating', message: 'made: its login is being published to its namespace', awake: false, tenant, record: { parent: 'orders', root: false } })
    expect(s.loginSecret).toBeUndefined()
    // the loop leaves it as it is (nothing to make, close or open), and a gateway still serves it (its record is written)
    await pass()
    expect(obj('orders-new').status).toMatchObject({ phase: 'Creating', message: 'made: its login is being published to its namespace' })
    expect(records.recordOf(obj('orders-new'))).toMatchObject({ name: 'orders-new', closed: false })
  })

  // ---- the stored record and the status, written one after the other
  test('a switch whose stored record was written and whose status was not: the stored record is written again from the status at once, so the two never stay apart', async () => {
    family()
    await pass()
    const real = api.request.bind(api)
    let failed = 0
    api.request = async (m: string, path: string, body?: unknown, ct?: string) => m === 'PATCH' && path.endsWith('/databases/orders-dev/status') && (body as any)?.status?.timeline && (body as any).status.timeline !== childTl && failed++ === 0 ? { status: 500, json: { message: 'the API server is away' } } : real(m, path, body, ct)
    ask('orders-dev', { reset: 'r1' })
    await pass()
    expect(failed).toBe(1)
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', timeline: childTl, repoint: { state: 'recoverable-failure' } })
    expect(cm('db-orders-dev').data.timeline).toBe(childTl)
    await pass()
    const s = obj('orders-dev').status
    expect(s).toMatchObject({ phase: 'Ready', answered: { reset: 'r1' }, repoint: { state: 'done' } })
    expect(cm('db-orders-dev').data.timeline).toBe(s.timeline)
  })

  test('given up with the stored record on the replacement and the status on the old timeline (the split, left as it was): the stored record is written again from the status and the replacement removed, so a status written again from the record does not put the database on it', async () => {
    await leftAt('switching', 'old')
    api.put({ ...cm('db-orders-dev'), data: { ...cm('db-orders-dev').data, timeline: staleTl } })
    api.put({ ...obj('orders-dev'), status: { ...obj('orders-dev').status, answered: { reset: 'r1' } } })
    ask('orders-dev', { reset: 'r2' })
    // one pass, by hand: the give-up of r1 and nothing after it (the next pass would run r2 and write the record anyway)
    records.forgetDbs()
    await quietly(() => repoint.runRepoint('shop', 'orders-dev', { kind: 'reset', request: 'r2', source: 'orders' }))
    expect(cm('repoint-orders-dev')).toBeUndefined()
    expect(cm('db-orders-dev').data.timeline).toBe(childTl)
    expect(world.deleted).toEqual([staleTl])
    // the status is lost and written again from the stored record
    api.put({ ...obj('orders-dev'), status: undefined })
    await pass()
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', timeline: childTl })
    expect(world.created).toEqual([])
  })

  // ---- two control layers and one mark
  test('a give-up claims the mark first, on the version it was read at: when another control layer wrote the mark since, nothing is removed and the next pass reads again', async () => {
    family()
    world.createStatus = 500
    ask('orders-dev', { reset: 'r1' })
    await pass()
    const first = cm('repoint-orders-dev').data.newTimeline
    world.exists.add(first)
    const real = api.request.bind(api)
    let touched = false
    api.request = async (m: string, path: string, body?: unknown, ct?: string) => {
      if (m === 'PATCH' && path.endsWith('/configmaps/repoint-orders-dev') && (body as any)?.data?.givenUp && !touched) { touched = true; api.put({ ...cm('repoint-orders-dev'), data: { ...cm('repoint-orders-dev').data, startedAt: 'written by another' } }) }
      return real(m, path, body, ct)
    }
    world.createStatus = 201
    ask('orders-dev', { reset: 'r2' })
    await pass()
    expect(touched).toBe(true)
    expect(world.deleted).toEqual([])
    expect(cm('repoint-orders-dev').data).toMatchObject({ request: 'r1', newTimeline: first })
    expect(cm('repoint-orders-dev').data.givenUp).toBeUndefined()
    for (let i = 0; i < 3; i++) await pass()
    expect(world.deleted).toEqual([first])
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', answered: { reset: 'r2' }, repoint: { request: 'r2', state: 'done' } })
  })

  test('a control layer that lost the lead in the middle of its switch does not switch the record after the new one gave the operation up: its write of the mark, just before the record, is refused, and the give-up is finished', async () => {
    family({ awake: true })
    api.put({ apiVersion: 'apps/v1', kind: 'Deployment', metadata: { name: 'compute-orders-dev', namespace: cns, labels: { 'peat-pg': '19' } }, spec: { replicas: 1 } })
    await pass()
    const stop = repoint.repointIo.stop
    let taken = false
    // while this one stops the compute, another takes the lead and claims the mark for a give-up
    repoint.repointIo.stop = async (name: string) => { await stop(name); if (!taken) { taken = true; api.put({ ...cm('repoint-orders-dev'), data: { ...cm('repoint-orders-dev').data, givenUp: 'a later request took its place before the database was switched', quiet: 'false' } }) } }
    ask('orders-dev', { reset: 'r1' })
    await pass()
    const made = cm('repoint-orders-dev').data.newTimeline
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', timeline: childTl, repoint: { request: 'r1', state: 'recoverable-failure' } })
    expect(cm('db-orders-dev').data.timeline).toBe(childTl)
    // the give-up is finished by the next pass, whatever is asked: the mark's operation is never gone on with
    await pass()
    expect(cm('repoint-orders-dev')).toBeUndefined()
    expect(world.deleted).toEqual([made])
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', timeline: childTl, answered: { reset: 'r1' }, repoint: { request: 'r1', state: 'refused' } })
    expect(cm('db-orders-dev').data.timeline).toBe(childTl)
  })

  // the write of the record, when the new control layer's give-up comes between the old one's mark write and its record write (the one race the mark alone cannot close)
  describe('a control layer past its write of the mark, and a new one that gives the operation up in the same moments', () => {
    /** The old control layer's switch, with the new one's give-up (a newer request) run once, in full, just before the write `before` picks. */
    const interleaved = async (before: (m: string, path: string, body: any) => boolean) => {
      family({ awake: true })
      api.put({ apiVersion: 'apps/v1', kind: 'Deployment', metadata: { name: 'compute-orders-dev', namespace: cns, labels: { 'peat-pg': '19' } }, spec: { replicas: 1 } })
      const real = api.request.bind(api)
      let fired = false
      api.request = async (m: string, path: string, body?: unknown, ct?: string) => {
        if (!fired && before(m, path, body)) {
          fired = true
          // another control layer took the lead and reads the mark as it is now (the old one's write of it is in)
          expect(cm('repoint-orders-dev').data.switchAt).toBeDefined()
          records.forgetDbs()
          await runRepointQuietly('r2')
        }
        return real(m, path, body, ct)
      }
      ask('orders-dev', { reset: 'r1' })
      await pass()
      api.request = real
      expect(fired).toBe(true)
    }
    const runRepointQuietly = (request: string) => quietly(() => repoint.runRepoint('shop', 'orders-dev', { kind: 'reset', request, source: 'orders' }))
    const consistent = () => {
      const made = world.created[0]?.new_timeline_id
      expect(world.deleted).toEqual([made])
      expect(obj('orders-dev').status.timeline).toBe(childTl)
      expect(cm('db-orders-dev').data.timeline).toBe(childTl)
      expect(cm('repoint-orders-dev')).toBeUndefined()
    }
    test('before its write of the stored record: the write is refused, the database stays on its old timeline in both places, and the replacement is removed', async () => {
      await interleaved((m, path, body) => m === 'PUT' && path.endsWith('/configmaps/db-orders-dev') && body?.data?.timeline !== childTl)
      consistent()
    })
    test('between its write of the stored record and of the status: the status write is refused and the stored record is put back, so the two never name a timeline that was removed', async () => {
      await interleaved((m, path, body) => m === 'PATCH' && path.endsWith('/databases/orders-dev/status') && body?.status?.timeline && body.status.timeline !== childTl)
      consistent()
    })
    test('and the database is not left shut: its answer is the refusal, and a newer request then runs on the old timeline', async () => {
      await interleaved((m, path, body) => m === 'PATCH' && path.endsWith('/databases/orders-dev/status') && body?.status?.timeline && body.status.timeline !== childTl)
      expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', timeline: childTl, answered: { reset: 'r1' }, repoint: { request: 'r1', state: 'refused' } })
      await pass()
      expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', timeline: childTl })
      expect(world.created).toHaveLength(1)
    })
  })

  test('the mark is removed only as it was read: one another control layer wrote since stays, and the next request finds it ended and removes it', async () => {
    family()
    const real = api.request.bind(api)
    let touched = false
    api.request = async (m: string, path: string, body?: unknown, ct?: string) => {
      if (m === 'DELETE' && path.endsWith('/configmaps/repoint-orders-dev') && !touched) { touched = true; api.put({ ...cm('repoint-orders-dev'), data: { ...cm('repoint-orders-dev').data, startedAt: 'written by another' } }) }
      return real(m, path, body, ct)
    }
    ask('orders-dev', { reset: 'r1' })
    await pass()
    expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', answered: { reset: 'r1' }, repoint: { state: 'done' } })
    expect(cm('repoint-orders-dev').data.startedAt).toBe('written by another')
    const first = obj('orders-dev').status.timeline
    ask('orders-dev', { reset: 'r2' })
    await pass()
    const s = obj('orders-dev').status
    expect(s).toMatchObject({ phase: 'Ready', answered: { reset: 'r2' }, repoint: { request: 'r2', state: 'done', fromTimeline: first } })
    expect(cm('repoint-orders-dev')).toBeUndefined()
  })

  // ---- a pod that will never go
  test('a compute pod told to go on a machine the control layer has found dead counts as gone: the switch is made, and the database is not shut and stopped again on every pass', async () => {
    const { nodeStates } = await import('../src/control/watch')
    family({ awake: true })
    Object.assign(database.goneWait, { looks: 3, everyMs: 1 })
    repoint.repointIo.stop = realIo.stop
    api.put({ apiVersion: 'apps/v1', kind: 'Deployment', metadata: { name: 'compute-orders-dev', namespace: cns, labels: { 'peat-pg': '19' } }, spec: { replicas: 1 } })
    api.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: 'compute-orders-dev-x', namespace: cns, labels: { app: 'peat-compute', compute: 'orders-dev' }, deletionTimestamp: '2026-12-01T00:00:00Z' }, spec: { nodeName: 'machine-9' }, status: { phase: 'Running' } })
    api.forced.set(`DELETE /api/v1/namespaces/${cns}/pods/compute-orders-dev-x`, { status: 200, json: {} }) // told to go, and its machine never says it went
    nodeStates.set('machine-9', { name: 'machine-9', ip: '192.0.2.59', fails: 3, oks: 0, dead: true })
    try {
      ask('orders-dev', { reset: 'r1' })
      await pass()
      const s = obj('orders-dev').status
      expect(s).toMatchObject({ phase: 'Ready', answered: { reset: 'r1' }, repoint: { state: 'done' } })
      expect(s.timeline).not.toBe(childTl)
      // the same pod on a machine that answers is not gone: the switch is not made under it
      nodeStates.get('machine-9')!.dead = false
      ask('orders-dev', { reset: 'r2' })
      await pass()
      expect(obj('orders-dev').status).toMatchObject({ phase: 'Ready', timeline: s.timeline, repoint: { request: 'r2', state: 'recoverable-failure' } })
      expect(obj('orders-dev').status.message).toContain('had not gone')
    } finally { nodeStates.delete('machine-9'); api.forced.clear() }
  })
})

describe('the machines probed with the platform\'s: witnesses', () => {
  // The machines answer on the kubelet's port of 127.0.0.1 (a listener here) or fail (127.0.0.2, where nothing listens). The listener takes a free port and the probe of 10250 is turned to it, so that two runs
  // on one machine do not meet. The nodes are read once in ten seconds,
  // so one set of machines runs the whole test and a witness is made to fail by its address in the state the program keeps.
  const UP = '127.0.0.1', DOWN = '127.0.0.2'
  const nodeOf = (name: string, ip: string, labelled: boolean) => ({ apiVersion: 'v1', kind: 'Node', metadata: { name, labels: labelled ? { 'example.com/pool': 'db' } : {} }, spec: {}, status: { addresses: [{ type: 'InternalIP', address: ip }] } })
  const patches = () => api.calls.filter((c) => c.startsWith('PATCH /api/v1/nodes/'))
  const lines: string[] = []
  const rounds = async (n: number) => { const log = console.log; console.log = (...a: unknown[]) => { lines.push(a.map(String).join(' ')) }; try { for (let i = 0; i < n; i++) await watch.probeNodes() } finally { console.log = log } }
  test('the keeper\'s machine and the controller\'s are read by name and counted, never declared dead and never tainted; a platform machine is, once two machines and two witnesses weigh it', async () => {
    const listener = Bun.listen({ hostname: UP, port: 0, socket: { open() {}, data() {}, close() {}, error() {} } })
    const spec = await import('../src/storage-spec')
    const real = { ...spec }
    mock.module('../src/storage-spec', () => ({ ...real, tcpUp: (host: string, port: number, ms: number) => real.tcpUp(host, port === 10250 ? listener.port : port, ms) }))
    try {
      const config = await import('../src/control/config')
      expect(config.WITNESS_MACHINES).toEqual(['outside-1', 'control-plane-1'])
      api = new FakeKube()
      const log = console.log; console.log = () => {}
      try { await leader.leaderTick() } finally { console.log = log }
      expect(leader.isLeader).toBe(true)
      // the machine of the platform that fails first, and the witnesses that answer
      for (const [n, ip, labelled] of [['machine-1', UP, true], ['machine-2', DOWN, true], ['outside-1', UP, false], ['control-plane-1', UP, false]] as const) api.put(nodeOf(n, ip, labelled))
      for (const n of ['machine-1', 'machine-2']) watch.nodeStates.delete(n)
      await rounds(2)
      expect([...watch.nodeStates.keys()].sort()).toEqual(['machine-1', 'machine-2'])
      expect([...watch.witnessStates.keys()].sort()).toEqual(['control-plane-1', 'outside-1'])
      expect(watch.nodeStates.get('machine-2')!.dead).toBe(false)
      await rounds(1)
      expect(watch.nodeStates.get('machine-2')).toMatchObject({ dead: true, tainted: true })
      expect(watch.nodeStates.get('machine-1')!.dead).toBe(false)
      // only the platform machine is tainted, and no witness is patched at all
      expect(patches().filter((c) => !c.endsWith('/machine-1') && !c.endsWith('/machine-2'))).toEqual([])
      expect(api.get('v1', 'nodes', null, 'machine-1').spec.taints ?? []).toEqual([])
      expect(api.get('v1', 'nodes', null, 'machine-2').spec.taints).toEqual([{ key: 'peat.zabaca.com/dead', value: expect.any(String), effect: 'NoSchedule' }])
      // a witness that fails: nothing more is declared, and it is never one of the machines declared
      api.get('v1', 'nodes', null, 'control-plane-1').status.addresses[0].address = DOWN // (read again within ten seconds or not: the same answer)
      watch.witnessStates.get('control-plane-1')!.ip = DOWN
      watch.nodeStates.get('machine-2')!.dead = false
      watch.nodeStates.get('machine-2')!.fails = 0
      await rounds(4)
      expect(watch.nodeStates.get('machine-2')!.dead).toBe(false)
      expect(watch.witnessStates.get('control-plane-1')!.fails).toBeGreaterThanOrEqual(3)
      // told once that it does not answer, and never each probe
      expect(lines.filter((l) => l.includes('witness control-plane-1') && l.includes('does not answer'))).toHaveLength(1)
      expect(lines.filter((l) => l.includes('witness outside-1'))).toEqual([])
      expect(patches().filter((c) => c.includes('outside-1') || c.includes('control-plane-1'))).toEqual([])
    } finally { mock.module('../src/storage-spec', () => real); listener.stop(true); for (const n of [...watch.nodeStates.keys()]) watch.nodeStates.delete(n); for (const n of [...watch.witnessStates.keys()]) watch.witnessStates.delete(n) }
  }, 30_000)
})

describe('the kubelet\'s probe while the API server does not answer', () => {
  // The program is loaded in a process of its own, with an API server that never answers, and its handler is asked as from a pod's or a
  // machine's address (a call from loopback is not looked up at all). The probe gives 1 s to answer (timeoutSeconds, its default).
  const script = `
    const { mock } = require('bun:test')
    const real = await import('./src/control/cluster')
    mock.module('./src/control/cluster', () => ({ ...real, kube: () => new Promise(() => {}) }))
    let handler
    Bun.serve = (o) => { handler = o.fetch; return { stop() {}, pendingRequests: 0 } }
    await import('./src/control')
    const ask = (path, address) => Promise.race([
      handler(new Request('http://peat-control:8080' + path), { requestIP: () => ({ address }) }).then(async (res) => res.status + ' ' + await res.text()),
      Bun.sleep(1000).then(() => 'no answer in 1 s'),
    ])
    const got = await Promise.all([ask('/healthz', '192.0.2.7'), ask('/healthz', '::ffff:192.0.2.7'), ask('/clusters', '192.0.2.7')])
    console.log(JSON.stringify(got))
    process.exit(0)
  `
  test('/healthz is answered at once, before the caller is looked up; a route that needs the lookup waits for it', () => {
    const vars = Object.fromEntries(controlEnv(r).filter((e) => e.value !== undefined).map((e) => [e.name, e.value!]))
    const out = Bun.spawnSync([process.execPath, '-e', script], { cwd: join(import.meta.dir, '..'), env: { ...vars, KEY_DIR: dir }, stdout: 'pipe', stderr: 'pipe', timeout: 10_000 })
    if (out.exitCode !== 0) throw new Error(out.stderr.toString())
    expect(JSON.parse(out.stdout.toString().trim().split('\n').at(-1)!)).toEqual(['200 {"ok":true}', '200 {"ok":true}', 'no answer in 1 s'])
  })
})

describe('the control layer on named machines: what each pod reads from its environment', () => {
  // The program is loaded as a pod loads it, in a process of its own: the environment the operator renders for the Deployment, and the machine
  // the scheduler put this pod on (NODE_NAME, which the pod's spec fills in from `spec.nodeName`).
  const on = (() => {
    const p = { ...platform, spec: { ...platform.spec, control: { outside: { machines: ['control-plane-1', 'vm-1'] } } } }
    const c = specOf(p as any)
    if (!('spec' in c)) throw new Error(c.errors.join('; '))
    return resolve(p as any, c.spec, { pageservers: [{ id: 1, node: 'machine-1' }, { id: 2, node: 'machine-2' }], safekeepers: [{ id: 1, node: 'machine-1' }, { id: 2, node: 'machine-2' }, { id: 3, node: 'outside-1' }], controller: 'control-plane-1' })
  })()
  const podOn = (node: string | undefined, env: Record<string, string> = {}, rendered = controlEnv(on)): { witnesses: string[]; off: boolean; wait: number } => {
    const vars = Object.fromEntries(rendered.filter((e) => e.value !== undefined).map((e) => [e.name, e.value!]))
    const script = "const c = await import('./src/control/config'); const l = await import('./src/control/leader'); console.log(JSON.stringify({ witnesses: c.WITNESS_MACHINES, off: c.OFF_PLATFORM, wait: l.LEASE_WAIT_S }))"
    const out = Bun.spawnSync([process.execPath, '-e', script], { cwd: join(import.meta.dir, '..'), env: { ...vars, KEY_DIR: dir, ...(node ? { NODE_NAME: node } : {}), ...env }, stdout: 'pipe', stderr: 'pipe' })
    if (out.exitCode !== 0) throw new Error(out.stderr.toString())
    return JSON.parse(out.stdout.toString())
  }
  test('the machines named are no witnesses, and a pod on one is off the platform: it counts the witnesses only while a platform machine answers it, as the machines it probes are on its own side of a cut as it is', () => {
    // the keeper's machine and the controller's are still probed (and told when they stop answering), except the machine the pod is on, which always answers its own probe
    expect(podOn('control-plane-1').witnesses).toEqual(['outside-1'])
    expect(podOn('vm-1').witnesses).toEqual(['outside-1', 'control-plane-1'])
    // neither names the other control machine: it would answer exactly when this pod is cut from the platform
    for (const node of ['control-plane-1', 'vm-1']) { expect(podOn(node).witnesses).not.toContain('vm-1'); expect(podOn(node).off).toBe(true) }
    // a control layer on the platform's machines (no machine named): the witnesses are counted, as before
    expect(podOn('machine-1', {}, controlEnv(r)).off).toBe(false)
    expect(podOn('machine-1', {}, controlEnv(r)).witnesses).toEqual(['outside-1', 'control-plane-1'])
  })
  test('the cut, and the loss, as a pod on a control machine reads them: with every platform machine failing and every witness answering nothing is declared; with one platform machine of two lost, the lost one is', () => {
    // the program as a pod on vm-1 reads it (the keeper's and the controller's machines answer: they are on its side), against the machines it probes as the platform's
    const pod = podOn('vm-1')
    const state = () => ({ m: [{ fails: 0, oks: 0, dead: false }, { fails: 0, oks: 0, dead: false }], w: [...pod.witnesses, 'a-third-witness'].map(() => ({ fails: 0, oks: 0, down: false })) })
    const rounds = (s: ReturnType<typeof state>, platformAnswers: boolean[], offPlatform: boolean) => {
      const declared: unknown[] = []
      for (let i = 0; i < 6; i++) declared.push(...judgeProbes(s.m, s.w, { platform: platformAnswers, witnesses: s.w.map(() => true) }, 3, offPlatform).declared)
      return declared
    }
    // the total cut
    expect(rounds(state(), [false, false], pod.off)).toEqual([])
    // the same cut read as a pod on the platform's machines does (witnesses counted) is what would have declared both
    expect(rounds(state(), [false, false], false)).toHaveLength(2)
    // a lost machine, the other answering: declared (the platform of two machines, the keepers and the controller outside)
    const lost = state()
    expect(rounds(lost, [true, false], pod.off)).toEqual([lost.m[1]])
  })
  test('the first machine named is preferred to act: its pod waits for nothing and the other waits the few seconds more; with none named nobody waits', () => {
    expect(podOn('control-plane-1').wait).toBe(0)
    expect(podOn('vm-1').wait).toBe(5)
    expect(podOn('vm-1', { LEASE_PREFER_WAIT_S: '8' }).wait).toBe(8)
    expect(leader.LEASE_WAIT_S).toBe(0)
    expect(Object.keys(Object.fromEntries(controlEnv(r).map((e) => [e.name, 1])))).not.toContain('CONTROL_PREFERRED_MACHINE')
  })
  test('the pure rule: none preferred, or this pod on the preferred machine, no wait; any other machine, the wait', () => {
    expect(leaseWaitS('', 'vm-1', 5)).toBe(0)
    expect(leaseWaitS('cp-1', 'cp-1', 5)).toBe(0)
    expect(leaseWaitS('cp-1', 'vm-1', 5)).toBe(5)
    expect(leaseWaitS('cp-1', '', 5)).toBe(5)
  })
})

describe('the lease of the acting control layer, with a machine preferred', () => {
  const NSP = 'peat'
  const realNow = Date.now
  let now = 0
  const lease = () => api.get('coordination.k8s.io/v1', 'leases', NSP, 'peat-control-leader')
  const holdAt = (holder: string) => api.put({ apiVersion: 'coordination.k8s.io/v1', kind: 'Lease', metadata: { name: 'peat-control-leader', namespace: NSP }, spec: { holderIdentity: holder, leaseDurationSeconds: 10 } })
  const take = (holder: string, waitS: number) => leader.acquireLease(NSP, 'peat-control-leader', holder, 10, waitS)
  beforeEach(() => { api = new FakeKube(); leader.leaseSeen.clear(); leader.leaseMissingSince.clear(); now = 1_000_000; Date.now = () => now })
  afterEach(() => { Date.now = realNow })
  afterAll(async () => { api = new FakeKube(); leader.leaseSeen.clear(); const log = console.log; console.log = () => {}; try { await leader.leaderTick(0) } finally { console.log = log } })

  test('no lease yet: the pod on another machine waits, the preferred pod makes it at once, and the waiting one then finds it held', async () => {
    expect(await take('on-vm', 5)).toBe(false)
    now += 2000
    expect(await take('on-vm', 5)).toBe(false)
    expect(lease()).toBeUndefined()
    expect(await take('on-cp', 0)).toBe(true)
    expect(lease().spec.holderIdentity).toBe('on-cp')
    now += 3000
    expect(await take('on-vm', 5)).toBe(false)
    expect(lease().spec.holderIdentity).toBe('on-cp')
  })
  test('the preferred machine\'s pod is not there: the other makes the lease when the wait is over', async () => {
    expect(await take('on-vm', 5)).toBe(false)
    now += 4900
    expect(await take('on-vm', 5)).toBe(false)
    now += 200
    expect(await take('on-vm', 5)).toBe(true)
    expect(lease().spec.holderIdentity).toBe('on-vm')
  })
  test('a lease whose holder has gone: the preferred pod takes it when it is stale, the other only after the wait besides', async () => {
    holdAt('gone')
    // the preferred pod's own clock: stale after 10 s
    expect(await take('on-cp', 0)).toBe(false)
    now += 10_000
    expect(await take('on-cp', 0)).toBe(false)
    now += 100
    expect(await take('on-cp', 0)).toBe(true)
    // the other pod, in its own process (its own memory of what it saw), alone: not at 10 s, not at 14.9, at 15.1
    holdAt('gone')
    leader.leaseSeen.clear()
    now += 1000
    expect(await take('on-vm', 5)).toBe(false)
    now += 14_900
    expect(await take('on-vm', 5)).toBe(false)
    now += 200
    expect(await take('on-vm', 5)).toBe(true)
    expect(lease().spec.holderIdentity).toBe('on-vm')
  })
  test('a pod that holds the lease keeps it whichever machine it is on: it renews at once, and nothing is handed back to the preferred pod', async () => {
    expect(await take('on-vm', 0)).toBe(true)
    for (let i = 0; i < 20; i++) {
      now += 2000
      expect(await take('on-vm', 5)).toBe(true)
      // the preferred pod comes back and contends at every tick: the lease is held, renewed, and it stays where it is
      expect(await take('on-cp', 0)).toBe(false)
    }
    expect(lease().spec.holderIdentity).toBe('on-vm')
  })
  test('the election tick takes the wait it is given: with none made, a pod that waits is not the acting one until the wait is over', async () => {
    const log = console.log; console.log = () => {}
    try {
      await leader.leaderTick(5)
      expect(leader.isLeader).toBe(false)
      expect(lease()).toBeUndefined()
      now += 5100
      await leader.leaderTick(5)
      expect(leader.isLeader).toBe(true)
      expect(lease().spec.holderIdentity).toBe(leader.ME)
    } finally { console.log = log }
  })
  describe('a lease given up (the acting pod told to stop)', () => {
    const quiet = async <T>(f: () => Promise<T>): Promise<T> => { const log = console.log; console.log = () => {}; try { return await f() } finally { console.log = log } }
    afterEach(() => { leader.election.stopping = false })
    test('the holder empties the lease and stops acting; it is released only by the pod that holds it', async () => {
      await quiet(() => leader.leaderTick(0))
      expect(leader.isLeader).toBe(true)
      expect(await quiet(() => leader.releaseLease(NSP, 'peat-control-leader', 'someone-else'))).toBe(false)
      expect(lease().spec.holderIdentity).toBe(leader.ME)
      leader.election.stopping = false
      expect(await quiet(() => leader.releaseLease(NSP, 'peat-control-leader', leader.ME))).toBe(true)
      expect(lease().spec.holderIdentity).toBe('')
      expect(leader.isLeader).toBe(false)
      expect(leader.leaseHeld()).toBe(false)
    })
    test('a pod that is going does not take the lease back at its next tick', async () => {
      await quiet(() => leader.leaderTick(0))
      await quiet(() => leader.releaseLease())
      now += 2000
      await quiet(() => leader.leaderTick(0))
      expect(leader.isLeader).toBe(false)
      expect(lease().spec.holderIdentity).toBe('')
    })
    test('a renew in flight when the pod is told to stop does not make it the acting one again: it returns after the release, and the pod is not acting and the lease stays given up', async () => {
      await quiet(() => leader.leaderTick(0))
      expect(leader.isLeader).toBe(true)
      // the next renew is made on the API server at once, but its answer is held (a slow link back): the release overtakes it
      const real = api.request.bind(api)
      let free!: () => void
      const gate = new Promise<void>((res) => { free = res })
      let held = false
      api.request = async (m: string, path: string, body?: unknown, ct?: string) => { const r = await real(m, path, body, ct); if (m === 'PUT' && !held) { held = true; await gate } return r }
      now += 2000
      const renewing = quiet(() => leader.leaderTick(0))
      await new Promise((res) => setTimeout(res, 20))
      expect(held).toBe(true)
      expect(lease().spec.holderIdentity).toBe(leader.ME)
      // the release is slow too: its own calls are answered after a pause
      const released = quiet(() => leader.releaseLease())
      await new Promise((res) => setTimeout(res, 20))
      free()
      expect(await released).toBe(true)
      await renewing
      expect(leader.isLeader).toBe(false)
      expect(leader.leaseHeld()).toBe(false)
      expect(lease().spec.holderIdentity).toBe('')
      api.request = real
    })
    test('a tick that takes the lease after the release (it began before the pod was told to stop) gives it up again, and no write of a pod that is stopping takes a lease', async () => {
      expect(await quiet(() => take(leader.ME, 0))).toBe(true)
      leader.election.stopping = true
      holdAt('')
      expect(await quiet(() => take(leader.ME, 0))).toBe(false)
      expect(lease().spec.holderIdentity).toBe('')
      // another holder's lease is not this pod's concern
      expect(await quiet(() => take('on-cp', 0))).toBe(true)
      leader.election.stopping = false
    })
    test('the other pod takes an empty lease at its first look when it is the preferred one, and the pod of another machine after the wait, neither after the ten seconds', async () => {
      holdAt('')
      // the preferred pod: at once
      expect(await take('on-cp', 0)).toBe(true)
      expect(lease().spec.holderIdentity).toBe('on-cp')
      // the other pod, in a process of its own: not at the first look, not at 4.9 s, at 5 s (and 5 s is half of the ten a held lease takes, plus the wait)
      holdAt(''); leader.leaseSeen.clear()
      expect(await take('on-vm', 5)).toBe(false)
      now += 4900
      expect(await take('on-vm', 5)).toBe(false)
      now += 100
      expect(await take('on-vm', 5)).toBe(true)
      expect(lease().spec.holderIdentity).toBe('on-vm')
    })
    test('a lease with a holder that has not renewed is still waited out for the ten seconds: only an empty one is taken at once', async () => {
      holdAt('gone')
      expect(await take('on-cp', 0)).toBe(false)
      now += 5000
      expect(await take('on-cp', 0)).toBe(false)
      now += 5100
      expect(await take('on-cp', 0)).toBe(true)
    })
    test('the end to end: the acting pod is told to stop and gives the lease up inside the time it has, the process exits, and the other pod acts at its next tick', async () => {
      await quiet(() => leader.leaderTick(0))
      const term: Record<string, () => void> = {}
      let exited: number | undefined
      leader.releaseOnTerm({ stop() {}, pendingRequests: 0 }, { proc: { once: (sig, f) => { term[sig] = f } }, exit: (c) => { exited = c } })
      term['SIGTERM']!()
      for (let i = 0; i < 50 && exited === undefined; i++) await new Promise((res) => setTimeout(res, 10))
      expect(exited).toBe(0)
      expect(lease().spec.holderIdentity).toBe('')
      now += 2000
      expect(await take('on-cp', 0)).toBe(true)
    })
    test('an API server that does not answer does not keep the pod: it exits when the time it gives is over, the lease as it was', async () => {
      await quiet(() => leader.leaderTick(0))
      const real = api.request.bind(api)
      api.request = () => new Promise(() => {})
      let exited: number | undefined
      leader.releaseOnTerm({ stop() {}, pendingRequests: 0 }, { proc: { once: (_s, f) => f() }, exit: (c) => { exited = c }, graceMs: 50 })
      for (let i = 0; i < 50 && exited === undefined; i++) await new Promise((res) => setTimeout(res, 10))
      api.request = real
      expect(exited).toBe(0)
      expect(lease().spec.holderIdentity).toBe(leader.ME)
    })
    test('a call being served when the pod is told to stop is finished before the process exits (a wake cut half way is not tried again by a gateway), and no new call is taken', async () => {
      await quiet(() => leader.leaderTick(0))
      let release!: () => void
      const slow = new Promise<void>((res) => { release = res })
      const server = Bun.serve({ port: 0, async fetch() { await slow; return new Response('woken') } })
      try {
        const inFlight = realFetch(`http://localhost:${server.port}/db/x/start`)
        await new Promise((res) => setTimeout(res, 50))
        expect(server.pendingRequests).toBe(1)
        const term: Record<string, () => void> = {}
        let exited: number | undefined
        leader.releaseOnTerm(server, { proc: { once: (sig, f) => { term[sig] = f } }, exit: (c) => { exited = c }, drainMs: 5000 })
        term['SIGTERM']!()
        await new Promise((res) => setTimeout(res, 300))
        // the lease is given up, the call is still held, the process is still there, and a new call is refused
        expect(lease().spec.holderIdentity).toBe('')
        expect(exited).toBeUndefined()
        await expect(realFetch(`http://localhost:${server.port}/healthz`)).rejects.toThrow()
        release()
        expect(await (await inFlight).text()).toBe('woken')
        for (let i = 0; i < 50 && exited === undefined; i++) await new Promise((res) => setTimeout(res, 20))
        expect(exited).toBe(0)
      } finally { release(); server.stop(true) }
    })
    test('a call that never finishes holds the exit for the time given and no longer', async () => {
      let exited: number | undefined
      const t0 = performance.now()
      leader.releaseOnTerm({ stop() {}, pendingRequests: 1 }, { proc: { once: (_s, f) => f() }, exit: (c) => { exited = c }, graceMs: 20, drainMs: 300 })
      await new Promise((res) => setTimeout(res, 150))
      expect(exited).toBeUndefined()
      for (let i = 0; i < 50 && exited === undefined; i++) await new Promise((res) => setTimeout(res, 20))
      expect(exited).toBe(0)
      expect(performance.now() - t0).toBeGreaterThanOrEqual(290)
    })
    test('the program wires it: control.ts asks for it once, after the election starts', () => {
      const src = controlSource()
      expect(src.match(/releaseOnTerm\(server\)/g)).toHaveLength(1)
      expect(src.indexOf("loop('leader election'")).toBeLessThan(src.indexOf('releaseOnTerm(server)'))
    })
  })
  test('the default is the election as it was: no wait, the lease is made at the first look', async () => {
    const log = console.log; console.log = () => {}
    try { await leader.leaderTick(); expect(leader.isLeader).toBe(true) } finally { console.log = log }
    expect(await take('another', 0)).toBe(false)
  })
})

describe('the acting control layer: the renew deadline and the label the Service selects by', () => {
  const NSP = 'peat'
  const realNow = Date.now
  let now = 0
  const lease = () => api.get('coordination.k8s.io/v1', 'leases', NSP, 'peat-control-leader')
  const holdAt = (holder: string) => api.put({ apiVersion: 'coordination.k8s.io/v1', kind: 'Lease', metadata: { name: 'peat-control-leader', namespace: NSP }, spec: { holderIdentity: holder, leaseDurationSeconds: 10 } })
  const pod = (name: string, labelled = false) => api.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name, namespace: NSP, labels: { app: 'peat-control', ...(labelled ? { 'peat.zabaca.com/acting': 'true' } : {}) } }, spec: { nodeName: 'cp-1' }, status: { phase: 'Running' } })
  const labelOf = (name: string) => api.get('v1', 'pods', NSP, name).metadata.labels['peat.zabaca.com/acting']
  const quiet = async <T>(f: () => Promise<T>): Promise<T> => { const log = console.log; console.log = () => {}; try { return await f() } finally { console.log = log } }
  const tick = (wait = 0) => quiet(() => leader.leaderTick(wait))
  const label = (enabled = true) => quiet(() => leader.actingLabelTick(enabled))
  const patches = () => api.calls.filter((c) => c.startsWith('PATCH /api/v1/namespaces/peat/pods/'))
  beforeEach(() => { api = new FakeKube(); leader.leaseSeen.clear(); leader.leaseMissingSince.clear(); now = 1_000_000; Date.now = () => now })
  afterEach(() => { Date.now = realNow })
  afterAll(async () => { api = new FakeKube(); leader.leaseSeen.clear(); await quiet(() => leader.leaderTick(0)) })

  describe('the renew deadline', () => {
    test('the holder stops leading once its last renew began more than the deadline ago, and not before: every reader of isLeader sees it, and a move\'s next step is refused', async () => {
      await tick()
      expect(leader.isLeader).toBe(true)
      now += leader.RENEW_DEADLINE_MS
      expect(leader.leaseHeld()).toBe(true)
      expect(() => leader.leading('a move')).not.toThrow()
      now += 1
      expect(() => leader.leading('a move')).toThrow(leader.NotLeading)
      expect(leader.isLeader).toBe(false)
    })
    test('the deadline is before the other pod may take the lease: 7 s of the 10, so the two never act at once', async () => {
      expect(leader.RENEW_DEADLINE_MS).toBe(7000)
      await tick()
      const renewed = now
      // the other pod saw the renew when it was made, and takes the lease only once it has not changed for ten seconds on its own clock
      expect(await leader.acquireLease(NSP, 'peat-control-leader', 'other', 10, 0)).toBe(false)
      now = renewed + leader.RENEW_DEADLINE_MS + 1
      expect(leader.leaseHeld()).toBe(false)
      expect(await leader.acquireLease(NSP, 'peat-control-leader', 'other', 10, 0)).toBe(false)
      now = renewed + 10_001
      expect(await leader.acquireLease(NSP, 'peat-control-leader', 'other', 10, 0)).toBe(true)
    })
    test('a tick that is still waiting on the API server (a call may take 15 s) does not keep the pod acting: the deadline ends it before the tick returns', async () => {
      await tick()
      expect(leader.isLeader).toBe(true)
      // the next renew's first call does not return
      const real = api.request.bind(api)
      let release!: () => void
      const hung = new Promise<void>((res) => { release = res })
      api.request = async (m: string, path: string, body?: unknown, ct?: string) => { await hung; return real(m, path, body, ct) }
      const waiting = tick()
      now += 8000
      expect(leader.leaseHeld()).toBe(false)
      expect(() => leader.leading('a rollover')).toThrow(leader.NotLeading)
      release()
      await waiting
      // the call went through, but it began 8 s ago: it is the pod's lease still and not the acting pod yet; the next quick tick makes it so
      expect(lease().spec.holderIdentity).toBe(leader.ME)
      expect(leader.isLeader).toBe(false)
      api.request = real
      await tick()
      expect(leader.isLeader).toBe(true)
    })
    test('a renew every tick keeps the pod acting for as long as it goes on, with the clock moving as the election does', async () => {
      for (let i = 0; i < 30; i++) { await tick(); expect(leader.leaseHeld()).toBe(true); now += 2000 }
    })
  })

  describe('the label of the acting pod (control.outside)', () => {
    test('the acting pod puts the label on itself and no other pod has it', async () => {
      pod(leader.ME); pod('control-other')
      await tick()
      expect(await label()).toEqual([`${leader.ME} labelled`])
      expect(labelOf(leader.ME)).toBe('true')
      expect(labelOf('control-other')).toBeUndefined()
      // the next second changes nothing
      api.calls.length = 0
      expect(await label()).toEqual([])
      expect(patches()).toEqual([])
    })
    test('a pod that loses the lease takes the label off itself at once, and never touches another pod\'s', async () => {
      pod(leader.ME); pod('control-other')
      await tick(); await label()
      // the other pod takes the lease (this pod could not renew), and has put its own label on
      holdAt('control-other'); leader.leaseSeen.clear()
      await tick(5)
      expect(leader.isLeader).toBe(false)
      api.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: 'control-other', namespace: NSP, labels: { app: 'peat-control', 'peat.zabaca.com/acting': 'true' } }, spec: {}, status: {} })
      expect(await label()).toEqual([`${leader.ME} unlabelled`])
      expect(labelOf(leader.ME)).toBeUndefined()
      expect(labelOf('control-other')).toBe('true')
    })
    test('a failover moves the label: the new acting pod labels itself first and then takes it off the pod that cannot (a pod cut off from the API server keeps a label it cannot remove)', async () => {
      // the old acting pod, `control-old`, is cut off: its label stays on the pod. This pod takes the lease when it has gone stale.
      pod('control-old', true); pod(leader.ME)
      holdAt('control-old')
      await tick()
      expect(leader.isLeader).toBe(false)
      expect(await label()).toEqual([])
      expect(labelOf('control-old')).toBe('true')
      now += 10_001
      await tick()
      expect(leader.isLeader).toBe(true)
      api.calls.length = 0
      expect(await label()).toEqual([`${leader.ME} labelled`, 'control-old unlabelled'])
      expect(patches().map((c) => c.split('/').pop())).toEqual([leader.ME, 'control-old'])
      expect(labelOf(leader.ME)).toBe('true')
      expect(labelOf('control-old')).toBeUndefined()
    })
    test('a pod that is not acting never takes off another pod\'s label, a stale label on itself included only when it is its own', async () => {
      pod(leader.ME, true); pod('control-other', true)
      holdAt('control-other')
      await tick()
      expect(leader.isLeader).toBe(false)
      expect(await label()).toEqual([`${leader.ME} unlabelled`])
      expect(labelOf('control-other')).toBe('true')
    })
    test('a pod whose container restarted keeps the label on the pod object, and finds it again from there, not from memory: it is taken off while it is not the acting one', async () => {
      pod(leader.ME, true); pod('control-other')
      holdAt('control-other')
      await tick()
      expect(await label()).toEqual([`${leader.ME} unlabelled`])
      expect(labelOf(leader.ME)).toBeUndefined()
    })
    test('a pod whose container restarted in the acting pod keeps its label until its first renew has returned: nothing is taken off before the election has ticked', async () => {
      pod(leader.ME, true); pod('control-other')
      holdAt(leader.ME)
      now += leader.RENEW_DEADLINE_MS + 1; leader.leaseHeld(); leader.election.ticked = false
      expect(leader.isLeader).toBe(false)
      expect(await label()).toEqual([])
      expect(labelOf(leader.ME)).toBe('true')
      // the first renew returns, the lease is still its own: the label stays
      await tick()
      expect(leader.isLeader).toBe(true)
      expect(await label()).toEqual([])
      expect(labelOf(leader.ME)).toBe('true')
    })
    test('a restarted pod whose lease went to the other meanwhile loses its label when its first tick says so', async () => {
      pod(leader.ME, true); pod('control-other', true)
      holdAt('control-other')
      // (this program's memory is a fresh container's: not acting, and its election has not ticked)
      await tick(); leader.election.ticked = false
      expect(leader.isLeader).toBe(false)
      expect(await label()).toEqual([])
      await tick()
      expect(await label()).toEqual([`${leader.ME} unlabelled`])
      expect(labelOf('control-other')).toBe('true')
    })
    test('the acting pod that loses the lease between two patches does not patch another pod after it: the lease is looked at again before each', async () => {
      pod(leader.ME); pod('stale-a', true); pod('stale-b', true)
      await tick()
      const real = api.request.bind(api)
      // the first patch is slow: by the time it returns the last renew is older than the deadline
      api.request = async (m: string, path: string, body?: unknown, ct?: string) => { const r = await real(m, path, body, ct); if (m === 'PATCH') now += leader.RENEW_DEADLINE_MS + 1; return r }
      const did = await label()
      api.request = real
      expect(did).toEqual([`${leader.ME} labelled`])
      expect(labelOf('stale-a')).toBe('true')
      expect(labelOf('stale-b')).toBe('true')
    })
    test('the renew deadline takes the label off too: an acting pod that cannot renew has no label a second later, with no tick returning', async () => {
      pod(leader.ME); pod('control-other')
      await tick(); await label()
      expect(labelOf(leader.ME)).toBe('true')
      now += leader.RENEW_DEADLINE_MS + 1
      expect(await label()).toEqual([`${leader.ME} unlabelled`])
      expect(labelOf(leader.ME)).toBeUndefined()
    })
    test('a pod that is going is not labelled, and a label it carries is not a reason to patch it', async () => {
      pod('control-old', true)
      api.get('v1', 'pods', NSP, 'control-old').metadata.deletionTimestamp = '2026-12-01T00:00:00Z'
      pod(leader.ME)
      await tick()
      expect(await label()).toEqual([`${leader.ME} labelled`])
      expect(labelOf('control-old')).toBe('true')
    })
    test('without control.outside nothing is read or labelled: the election is as it was', async () => {
      pod(leader.ME)
      await tick()
      api.calls.length = 0
      expect(await label(false)).toEqual([])
      expect(await leader.actingLabelTick()).toEqual([])
      expect(api.calls).toEqual([])
      expect(labelOf(leader.ME)).toBeUndefined()
    })
  })
})

describe('the pooled address, on the control layer\'s side', () => {
  const tenant = 'e'.repeat(32), timeline = 'f'.repeat(32)
  let pooling: typeof import('../src/control/pooling')
  let lookup: typeof import('../src/control/lookup')
  let database: typeof import('../src/control/database')
  let pooledSuffix = ''
  let platformNs = ''
  const dbNs = 'peat-db'
  const orders = () => api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'orders', namespace: dbNs }, spec: {}, status: { tenant, timeline, pgVersion: 19, createdAt: new Date().toISOString(), record: { mode: 'primary', root: true, parent: '', from: '', port: 15001 } } })
  beforeEach(async () => {
    api = new FakeKube()
    pooling = await import('../src/control/pooling')
    lookup = await import('../src/control/lookup')
    database = await import('../src/control/database')
    pooledSuffix = (await import('../src/pooling')).POOLED_SUFFIX
    platformNs = (await import('../src/control/config')).NS
    ;(await import('../src/control/db-records')).forgetDbs()
    const log = console.log; console.log = () => {}
    try { await leader.leaderTick() } finally { console.log = log }
  })

  test('the pooler\'s login is made on the first ask and is the same after; the gateways get the authority\'s certificate and a key, never the secret the databases\' passwords come from', async () => {
    expect(pooling.poolingOffered()).toBe(true)
    const a = await pooling.poolerLogin()
    const b = await pooling.poolerLogin()
    expect(b).toEqual(a)
    expect(a.ca).toContain('BEGIN CERTIFICATE')
    expect(a.key).toMatch(/^[0-9a-f]{48}$/)
    const secret = Buffer.from(api.get('v1', 'secrets', platformNs, pooling.POOLER_SECRET).data.password, 'base64').toString()
    expect(secret).toMatch(/^[0-9a-f]{48}$/)
    expect(JSON.stringify(a)).not.toContain(secret)
    expect(a.key).toBe(pooling.poolerKeyOf(secret))
  })

  test('each database has its own password for the pooler, made from the platform\'s secret: the same every time, different between databases and between secrets', () => {
    const p = pooling.poolerPasswordOf
    expect(p('s1', 'orders')).toBe(p('s1', 'orders'))
    expect(p('s1', 'orders')).not.toBe(p('s1', 'accounts'))
    expect(p('s1', 'orders')).not.toBe(p('s2', 'orders'))
    expect(p('s1', 'orders')).toMatch(/^[0-9a-f]{48}$/)
    expect(p('s1', 'orders')).not.toBe(pooling.poolerKeyOf('s1'))
  })

  test('a pooled name\'s certificate is the platform authority\'s, for the database\'s pooled names alone, kept in memory (nothing stored), and made for no database that does not exist', async () => {
    orders()
    const c = (await pooling.pooledCert('orders'))!
    const x = new X509Certificate(c.cert)
    expect(x.subjectAltName).toContain('DNS:orders-pooled.peat-db.svc')
    expect(x.subjectAltName).not.toContain('DNS:orders.peat-db.svc')
    const ca = new X509Certificate((await pooling.poolerLogin()).ca)
    expect(x.verify(ca.publicKey)).toBe(true)
    expect(await pooling.pooledCert('orders')).toEqual(c)
    expect(await pooling.pooledCert('nobody')).toBeNull()
    // no Secret holds it
    expect(api.all('secrets').some((sec) => JSON.stringify(sec).includes(c.key.slice(40, 80)))).toBe(false)
  })

  test('a database\'s verifier is the same at every start of its compute when its salt is kept (the pooler keeps keys a client\'s login proved, which a verifier with a new salt would refuse); a salt is random, and kept in the login Secret', async () => {
    const compute = await import('../src/control/compute')
    const salt = Buffer.from('0123456789abcdef')
    expect(compute.scram('hunter2', 4096, salt)).toBe(compute.scram('hunter2', 4096, salt))
    expect(compute.scram('hunter2', 4096, salt)).not.toBe(compute.scram('hunter3', 4096, salt))
    // the salt is not a function of the password: a stored verifier does not let a guess be checked in one step against a salt known beforehand, and two databases with one password differ
    expect(compute.scram('hunter2')).not.toBe(compute.scram('hunter2'))
    expect(compute.scram('hunter2', 4096, salt)).toMatch(/^SCRAM-SHA-256\$4096:[A-Za-z0-9+/=]{24}\$[A-Za-z0-9+/=]{44}:[A-Za-z0-9+/=]{44}$/)
    expect(lookup.scramMatches('hunter2', compute.scram('hunter2', 4096, salt))).toBe(true)
    // a login Secret without a salt is given one, once; the salt it holds is the one every later start uses
    api.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'db-saltless-login', namespace: platformNs }, data: { password: Buffer.from('pw').toString('base64') } })
    const first = await compute.loginSalt('saltless')
    expect(first).toHaveLength(16)
    expect((await compute.loginSalt('saltless')).toString('hex')).toBe(first.toString('hex'))
    expect(Buffer.from(api.get('v1', 'secrets', platformNs, 'db-saltless-login').data.salt, 'base64').toString('hex')).toBe(first.toString('hex'))
    expect(Buffer.from(api.get('v1', 'secrets', platformNs, 'db-saltless-login').data.password, 'base64').toString()).toBe('pw')
  })

  test('a stored verifier is matched to its password, a real one from Postgres; another password or a verifier of another kind is not', () => {
    const real = 'SCRAM-SHA-256$4096:Ti7ytHdbRBSfTm0nAQiVCQ==$SvVlcKJSBwM8kAo0DW29U8yHsRbzwe63Nw8D4FfUnC8=:UODPuP9UzwcDkND0mRGjmiZ4+cyaoeivOy7ulUd4wqM='
    expect(lookup.scramMatches('hunter2', real)).toBe(true)
    expect(lookup.scramMatches('hunter3', real)).toBe(false)
    expect(lookup.scramMatches('hunter2', 'md5abcdef')).toBe(false)
  })

  test('the lookup the database\'s own login makes: a role of that database that can only log in and call one function, which reads one user\'s verifier and is callable by no one else; its password is sent as a verifier, never as itself', async () => {
    const { scram } = await import('../src/control/compute')
    const password = pooling.poolerPasswordOf('secret', 'orders')
    const verifier = scram(password)
    const sql = lookup.lookupSql('peat_pool_orders', verifier).join(';\n')
    expect(sql).toContain(`create role peat_pool_orders login password '${verifier}'`)
    expect(sql).toContain(`alter role peat_pool_orders login password '${verifier}'`)
    expect(sql).not.toContain(password)
    expect(sql).toContain('security definer')
    expect(sql).toContain('revoke all on function peat_pool.lookup(text) from public')
    expect(sql).toContain('grant execute on function peat_pool.lookup(text) to peat_pool_orders')
    expect(sql).toContain('where s.usename operator(pg_catalog.=) u')
    expect(sql).not.toMatch(/superuser|createrole|createdb/i)
    // a plain password, or anything that is not a verifier, is never put into a statement
    expect(() => lookup.lookupSql('peat_pool_orders', password)).toThrow()
    expect(() => lookup.lookupSql('peat_pool_orders', "SCRAM-SHA-256$4096:x$y:z'; drop table t; --")).toThrow()
  })

  test('an upgrade refuses no one: a database whose function an earlier release wrote is served as it is, and the next sweep writes this release\'s', async () => {
    const name = 'earlier'
    api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name, namespace: dbNs }, spec: {}, status: { tenant, timeline, pgVersion: 19, awake: true, createdAt: new Date().toISOString(), record: { mode: 'primary', root: true, parent: '', from: '', port: 15080 } } })
    ;(await import('../src/control/db-records')).forgetDbs()
    api.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: `db-${name}-login`, namespace: platformNs }, data: { password: Buffer.from('pw').toString('base64') } })
    const cns = (await import('../src/control/config')).CNS
    api.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: `compute-${name}-x`, namespace: cns, labels: { app: 'peat-compute', compute: name } }, spec: {}, status: { phase: 'Running', podIP: '192.0.2.20', conditions: [{ type: 'Ready', status: 'True' }] } })
    await pooling.poolerLogin()
    const master = Buffer.from(api.get('v1', 'secrets', platformNs, pooling.POOLER_SECRET).data.password, 'base64').toString()
    const { scram } = await import('../src/control/compute')
    const verifier = scram(pooling.poolerPasswordOf(master, name))
    // in place of the connection to the database: the check answers with a function that is there, is not this release's, and whose role is right (the statements themselves run in test/lookup-postgres.test.ts)
    const ran: string[] = []
    const real = Bun.SQL
    ;(Bun as any).SQL = class {
      async unsafe(q: string) { ran.push(q); return q === lookup.checkSql('peat_pool_earlier') ? [{ functions: 1, current: 0, verifier }] : [] }
      async close() {}
    }
    try {
      expect(await pooling.readyForPooling(name)).toMatchObject({ ok: true, port: 15080 })
      expect(ran.some((q) => q.startsWith('create or replace function'))).toBe(false)
      await Promise.all(await pooling.makeLookups())
      expect(ran.filter((q) => q.startsWith('create or replace function'))).toHaveLength(1)
    } finally { (Bun as any).SQL = real }
  })

  test('nothing is written to a database for a client that has not logged in: the readying a pooled client waits for only reads, and the lookup is made by the sweep alone', () => {
    expect(pooling.readyForPooling.toString()).not.toContain('ensureLookup')
    expect(pooling.readyForPooling.toString()).toContain('readLookup')
    expect(pooling.readyForPooling.toString()).not.toContain('writeLookup')
    expect(pooling.readLookup.toString()).not.toContain('writeLookup')
    expect(lookup.lookupState.toString()).not.toContain('lookupSql')
    expect(pooling.makeLookups.toString()).toContain('ensureLookup')
  })

  test('the sweep runs as the tenant\'s own login and trusts nothing the tenant can set for it: its session sets its own search path first, its checks qualify every name and operator, and each database is a task of its own with a short budget', () => {
    const src = pooling.asApp.toString()
    expect(src.indexOf('set search_path = pg_catalog')).toBeGreaterThan(-1)
    expect(src.indexOf('set search_path = pg_catalog')).toBeLessThan(src.indexOf('set lock_timeout'))
    expect(src.indexOf('set search_path = pg_catalog')).toBeLessThan(src.indexOf('run(sql)'))
    // no `=` between names in the check: each is `operator(pg_catalog.=)`, and every function and relation is in pg_catalog
    const sql = lookup.checkSql('peat_pool_orders')
    expect(sql).not.toMatch(/[^(]\s=\s/)
    expect(sql).toContain('operator(pg_catalog.=)')
    expect(sql).not.toMatch(/(?<!pg_catalog\.)\bcount\(/)
    expect(lookup.lookupSql('peat_pool_orders', 'SCRAM-SHA-256$4096:c2FsdA==$a2V5:a2V5')[0]).toContain('operator(pg_catalog.=)')
    expect(pooling.LOOKUP_BUDGET_MS).toBeLessThanOrEqual(10_000)
    // a database\'s lookup is a task started and not waited for in the loop over the databases
    const sweep = pooling.makeLookups.toString()
    expect(sweep).toContain('tasks.push')
    expect(sweep).not.toMatch(/await ensureLookup[^]*\n\s*for\b/)
  })

  test('the sweep goes on after the database it started last and waits longer after each failure in a row: 40 hostile databases of one owner cannot keep every place ahead of a new database', () => {
    expect(pooling.lookupBackoffMs(1)).toBe(15_000)
    expect(pooling.lookupBackoffMs(2)).toBe(30_000)
    expect(pooling.lookupBackoffMs(3)).toBe(60_000)
    expect(pooling.lookupBackoffMs(20)).toBe(300_000)
    // the circle: after `b`, then round
    expect(pooling.lookupOrder(['c', 'a', 'b', 'd'], 'b', new Set(), new Map(), 0)).toEqual(['c', 'd', 'a', 'b'])
    expect(pooling.lookupOrder(['c', 'a', 'b', 'd'], 'd', new Set(), new Map(), 0)).toEqual(['a', 'b', 'c', 'd'])
    expect(pooling.lookupOrder(['a', 'b', 'c'], '', new Set(['b']), new Map([['c', { at: 0, n: 1 }]]), 5_000)).toEqual(['a'])
    expect(pooling.lookupOrder(['a', 'b', 'c'], '', new Set(), new Map([['c', { at: 0, n: 1 }]]), 20_000)).toEqual(['a', 'b', 'c'])
    // a simulation of the passes (every 5 s): 40 hostile databases named h01..h40 that fail 10 s after they start, and a new database `z-new` that sorts after all of them; 16 places
    const hostile = Array.from({ length: 40 }, (_, i) => `h${String(i + 1).padStart(2, '0')}`)
    const names = [...hostile, 'z-new']
    const busy = new Map<string, number>() // name -> when its task ends
    const failed = new Map<string, { at: number; n: number }>()
    let after = ''
    let started: number | null = null
    for (let t = 0; t < 120_000 && started === null; t += 5_000) {
      for (const [n, end] of busy) if (end <= t) { busy.delete(n); if (n !== 'z-new') failed.set(n, { at: t, n: (failed.get(n)?.n ?? 0) + 1 }) }
      for (const n of pooling.lookupOrder(names, after, new Set(busy.keys()), failed, t)) {
        if (busy.size >= 16) break
        busy.set(n, t + (n === 'z-new' ? 1_000 : 10_000))
        after = n
        if (n === 'z-new') started = t
      }
    }
    expect(started).not.toBeNull()
    expect(started!).toBeLessThanOrEqual(20_000) // behind three rounds of the hostile ones (16 places, 10 s each), not behind them for ever
  })

  test('a client that has not logged in is told only that the pooled address is not ready, never why', () => {
    const src = pooling.readyForPooling.toString()
    expect(src).not.toMatch(/error: `[^`]*(cannot start|was not Ready)/)
    expect(src.match(/error: NOT_READY/g)?.length).toBe(3)
  })

  test('a name that is a database\'s own, ending in -pooled, keeps its direct address and has no pooled one; the database before it has none either, and nothing of the other\'s is touched', async () => {
    const mk = (name: string) => api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name, namespace: dbNs }, spec: {}, status: { tenant, timeline, pgVersion: 19, createdAt: new Date().toISOString(), record: { mode: 'primary', root: true, port: 15040, tenant, timeline, created: new Date().toISOString(), pg: 19 } } })
    ;(await import('../src/control/db-records')).forgetDbs()
    mk('legacy-pooled'); mk('legacy')
    ;(await import('../src/control/db-records')).forgetDbs()
    expect(await pooling.hasPooledAddress('legacy-pooled')).toBe(false)
    expect(await pooling.hasPooledAddress('legacy')).toBe(false)
    expect(await pooling.pooledCert('legacy-pooled')).toBeNull()
    expect(await pooling.pooledCert('legacy')).toBeNull()
    expect(await pooling.readyForPooling('legacy-pooled')).toMatchObject({ ok: false, status: 409 })
    expect(await pooling.readyForPooling('legacy')).toMatchObject({ ok: false, status: 409 })
    await database.applyNames('legacy-pooled'); await database.applyNames('legacy')
    expect(api.get('v1', 'services', dbNs, 'legacy-pooled').metadata.labels['peat-pooled']).toBeUndefined()
    expect(api.get('v1', 'services', dbNs, 'legacy').spec.type).toBe('ExternalName')
    // the sweep that makes the pooled names leaves them: it neither makes `legacy-pooled` a pooled name nor takes it away
    api.put({ apiVersion: 'v1', kind: 'Service', metadata: { name: 'legacy-pooled', namespace: dbNs, labels: { 'peat-route': 'true', 'peat-pooled': 'true' } }, spec: { type: 'ExternalName', externalName: 'x.example.svc' } })
    await database.reconcilePooledNames()
    expect(api.get('v1', 'services', dbNs, 'legacy-pooled')).toBeDefined()
    expect(api.get('v1', 'services', dbNs, 'legacy-pooled').metadata.labels['peat-pooled']).toBeUndefined()
    // and the pooler's admin console's name has no pooled address either
    mk('pgbouncer'); ;(await import('../src/control/db-records')).forgetDbs()
    expect(await pooling.hasPooledAddress('pgbouncer')).toBe(false)
  })

  test('a database made from its record (a restore into a new cluster) is given its own name, and a name that is there, or a database that is being deleted, is left as it is', async () => {
    const forget = async () => (await import('../src/control/db-records')).forgetDbs()
    const mk = (name: string, more: Record<string, unknown> = {}) => api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name, namespace: dbNs, ...more }, spec: {}, status: { tenant, timeline, pgVersion: 19, createdAt: new Date().toISOString(), record: { mode: 'primary', root: true, parent: '', from: '', port: 15101 }, phase: 'Ready' } })
    const calls = await import('../src/control/calls')
    mk('restored'); mk('kept'); mk('going', { deletionTimestamp: new Date().toISOString(), finalizers: ['peat.zabaca.com/database'] })
    api.put({ apiVersion: 'v1', kind: 'Service', metadata: { name: 'kept', namespace: dbNs, labels: { 'peat-route': 'true', mine: 'yes' } }, spec: { type: 'ExternalName', externalName: 'x.example.svc' } })
    await forget()
    await calls.reconcileNames()
    expect(api.get('v1', 'services', dbNs, 'restored').spec.type).toBe('ExternalName')
    expect(api.get('v1', 'services', dbNs, 'kept').metadata.labels.mine).toBe('yes')
    expect(api.get('v1', 'services', dbNs, 'going')).toBeUndefined()
  })

  test('a database that opted out (spec.pooled: false) has no pooled address: no name, no certificate, no readying, and an existing pooled name is taken away; the others keep theirs', async () => {
    const mk = (name: string, spec: Record<string, unknown>) => api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name, namespace: dbNs }, spec, status: { tenant, timeline, pgVersion: 19, createdAt: new Date().toISOString(), record: { mode: 'primary', root: true, port: 15050, tenant, timeline, created: new Date().toISOString() } } })
    const forget = async () => (await import('../src/control/db-records')).forgetDbs()
    mk('keeper', { pooled: false }); mk('other', {})
    await forget()
    expect(await pooling.hasPooledAddress('keeper')).toBe(false)
    expect(await pooling.hasPooledAddress('other')).toBe(true)
    expect(await pooling.pooledCert('keeper')).toBeNull()
    expect(await pooling.readyForPooling('keeper')).toMatchObject({ ok: false, status: 409 })
    await database.applyNames('keeper'); await database.applyNames('other')
    expect(api.get('v1', 'services', dbNs, 'keeper').spec.type).toBe('ExternalName')
    expect(api.get('v1', 'services', dbNs, `keeper${pooledSuffix}`)).toBeUndefined()
    expect(api.get('v1', 'services', dbNs, `other${pooledSuffix}`)).toBeDefined()
    // a pooled name made before the owner opted out goes at the sweep
    api.put({ apiVersion: 'v1', kind: 'Service', metadata: { name: `keeper${pooledSuffix}`, namespace: dbNs, labels: { 'peat-route': 'true', 'peat-pooled': 'true' } }, spec: { type: 'ExternalName', externalName: 'x.example.svc' } })
    await database.reconcilePooledNames()
    expect(api.get('v1', 'services', dbNs, `keeper${pooledSuffix}`)).toBeUndefined()
    expect(api.get('v1', 'services', dbNs, `other${pooledSuffix}`)).toBeDefined()
  })

  test('on a platform whose certificates come from an issuer: a pooled name\'s certificate is asked of that issuer (no key of its own needed), taken from its Secret, and a client of the pooled name verifies it with the issuer\'s certificate; an opt-out or a removed database takes the Certificate and its Secret away', async () => {
    const forget = async () => (await import('../src/control/db-records')).forgetDbs()
    const mk = (name: string, spec: Record<string, unknown> = {}) => api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name, namespace: dbNs }, spec, status: { tenant, timeline, pgVersion: 19, createdAt: new Date().toISOString(), record: { mode: 'primary', root: true, port: 15080, tenant, timeline, created: new Date().toISOString() } } })
    const cert = (n: string) => api.get('cert-manager.io/v1', 'certificates', cns, `pooled-tls-${n}`)
    const secret = (n: string) => api.get('v1', 'secrets', cns, `pooled-tls-${n}`)
    /** What cert-manager does: signs the Certificate's names with the issuer's key, and writes the Secret the Certificate names. */
    const issue = (n: string) => {
      const asked = cert(n)
      const leaf = newLeaf(authority, asked.spec.dnsNames)
      api.put({ apiVersion: 'v1', kind: 'Secret', type: 'kubernetes.io/tls', metadata: { name: asked.spec.secretName, namespace: cns }, data: { 'tls.crt': Buffer.from(leaf.certPem).toString('base64'), 'tls.key': Buffer.from(leaf.keyPem).toString('base64'), 'ca.crt': Buffer.from(authority.certPem).toString('base64') } })
      return leaf
    }
    // the issuer's key is never here: only its certificate is mounted (as the operator renders it)
    renameSync(join(dir, 'tls.key'), join(dir, 'tls.key.away'))
    process.env['CERT_ISSUER'] = 'ClusterIssuer/ca-issuer'
    try {
      expect(pooling.poolingOffered()).toBe(true)
      mk('orders'); mk('keeper', { pooled: false })
      await forget()
      await database.applyNames('orders'); await database.applyNames('keeper')
      // the pooled name and its Certificate, from the issuer the databases' own come from, for the pooled names alone
      expect(api.get('v1', 'services', dbNs, `orders${pooledSuffix}`)).toBeDefined()
      expect(cert('orders').spec).toMatchObject({ secretName: 'pooled-tls-orders', issuerRef: { name: 'ca-issuer', kind: 'ClusterIssuer' }, dnsNames: ['orders-pooled.peat-db.svc', 'orders-pooled.peat-db.svc.cluster.local'] })
      expect(cert('orders').metadata.labels['peat-pooled-cert']).toBe('true')
      // a database that opted out has no Certificate, no name and no certificate to give
      expect(cert('keeper')).toBeUndefined()
      expect(api.get('v1', 'services', dbNs, `keeper${pooledSuffix}`)).toBeUndefined()
      expect(await pooling.pooledCert('keeper')).toBeNull()
      // not issued yet: no certificate (the gateway asks again at the next connection); asking again does not make a second Certificate
      expect(await pooling.pooledCert('orders')).toBeNull()
      expect(api.all('certificates').filter((c) => c.metadata.name === 'pooled-tls-orders')).toHaveLength(1)
      expect(await pooling.pooledCert('nobody')).toBeNull()
      // issued: the gateway gets it, the one the issuer signed
      const leaf = issue('orders')
      expect(await pooling.pooledCert('orders')).toEqual({ cert: leaf.certPem, key: leaf.keyPem })
      // a client of the pooled name verifies it with the issuer's certificate (peat-ca) and the pooled name, as sslmode=verify-full does, and not another database's name
      const served = (await pooling.pooledCert('orders'))!
      const server = createTlsServer({ cert: served.cert, key: served.key }, (sock) => { sock.end('ok') })
      await new Promise<void>((res) => server.listen(0, '127.0.0.1', () => res()))
      try {
        const port = (server.address() as { port: number }).port
        const dial = (servername: string) => new Promise<string>((res) => { const s = tlsConnect({ host: '127.0.0.1', port, servername, ca: authority.certPem }, () => { s.destroy(); res('verified') }); s.on('error', (e) => res(String(e.message))) })
        expect(await dial('orders-pooled.peat-db.svc')).toBe('verified')
        expect(await dial('orders.peat-db.svc')).toContain('does not match')
      } finally { server.close() }
      // the sweep keeps what a database has, and takes the rest: a Certificate and Secret of a database that is gone, and (for a database opted out later) its own
      issue('orders')
      mk('gone'); await forget(); await database.applyNames('gone'); issue('gone')
      api.objects.delete([...api.objects.keys()].find((k) => k.endsWith('|databases|gone') && k.includes(dbNs))!); await forget()
      await database.reconcilePooledNames()
      expect(cert('orders')).toBeDefined(); expect(secret('orders')).toBeDefined()
      expect(cert('gone')).toBeUndefined(); expect(secret('gone')).toBeUndefined(); expect(api.get('v1', 'services', dbNs, `gone${pooledSuffix}`)).toBeUndefined()
      mk('orders', { pooled: false }); await forget()
      await database.reconcilePooledNames()
      expect(cert('orders')).toBeUndefined(); expect(secret('orders')).toBeUndefined(); expect(api.get('v1', 'services', dbNs, `orders${pooledSuffix}`)).toBeUndefined()
      // the setting off: every pooled name and Certificate goes, and none is made
      mk('orders'); await forget(); await database.applyNames('orders'); issue('orders')
      process.env['POOLER_ENABLED'] = 'false'
      try {
        expect(pooling.poolingOffered()).toBe(false)
        await database.reconcilePooledNames()
        expect(cert('orders')).toBeUndefined(); expect(secret('orders')).toBeUndefined()
        await database.applyNames('orders')
        expect(cert('orders')).toBeUndefined()
      } finally { process.env['POOLER_ENABLED'] = 'true' }
      // a platform that signs its own has no pooled Certificate: with the issuer gone and the key still away, the pooled address is not offered
      delete process.env['CERT_ISSUER']
      expect(pooling.poolingOffered()).toBe(false)
    } finally {
      delete process.env['CERT_ISSUER']
      renameSync(join(dir, 'tls.key.away'), join(dir, 'tls.key'))
    }
  })

  describe('a database\'s certificate that this layer signs: kept while it is under the authority in use, and made again only when it is not', () => {
    const secretOf = (leaf: { certPem: string; keyPem: string }, name = 'orders') => api.put({ apiVersion: 'v1', kind: 'Secret', type: 'kubernetes.io/tls', metadata: { name: `tls-${name}`, namespace: cns }, data: { 'tls.crt': Buffer.from(leaf.certPem).toString('base64'), 'tls.key': Buffer.from(leaf.keyPem).toString('base64') } })
    const crt = (name = 'orders') => Buffer.from(api.get('v1', 'secrets', cns, `tls-${name}`).data['tls.crt'], 'base64').toString()
    const run = async () => { const log = console.log; console.log = () => {}; try { await database.ensureCertificate('orders') } finally { console.log = log } }
    const names = ['orders.peat-db.svc']
    test('a certificate under the operator\'s own authority, in date, is never made again, however old its key id or name look', async () => {
      const { newLeaf: leafOf } = await import('../src/operator/keys')
      const mine = leafOf(authority, names)
      secretOf(mine)
      await run()
      expect(crt()).toBe(mine.certPem)
    })
    test('a certificate an older operator signed under a supplied authority of another name, in date, is made again, now issued by that authority; and the one made then is kept', async () => {
      const { issuedUnder } = await import('../src/operator/keys')
      const supplied = newCa(new Date(), 3650, { commonName: 'Example Lab Root CA', organization: 'Example Lab', key: 'p384' })
      // what the older code made: signed in the operator's own authority's name, whatever authority was given
      const old = newLeaf(authority, names)
      expect(issuedUnder(old.certPem, supplied.certPem)).toBe(false)
      expect(issuedUnder(old.certPem, authority.certPem)).toBe(true)
      secretOf(old)
      writeFileSync(join(dir, 'tls.crt'), supplied.certPem); writeFileSync(join(dir, 'tls.key'), supplied.keyPem)
      try {
        await run()
        expect(crt()).not.toBe(old.certPem)
        expect(issuedUnder(crt(), supplied.certPem)).toBe(true)
        expect(new X509Certificate(crt()).checkIssued(new X509Certificate(supplied.certPem))).toBeTruthy()
        expect(new X509Certificate(crt()).verify(new X509Certificate(supplied.certPem).publicKey)).toBe(true)
        const made = crt()
        await run()
        expect(crt()).toBe(made)
      } finally { writeFileSync(join(dir, 'tls.crt'), authority.certPem); writeFileSync(join(dir, 'tls.key'), authority.keyPem) }
    })
    test('on a platform whose certificates come from an issuer, an existing Secret and Certificate are never touched by this check', async () => {
      process.env['CERT_ISSUER'] = 'ClusterIssuer/ca-issuer'
      try {
        const other = newLeaf(newCa(new Date(), 3650, { commonName: 'Some Other Root' }), names)
        secretOf(other)
        await run()
        expect(crt()).toBe(other.certPem)
        expect(api.get('cert-manager.io/v1', 'certificates', cns, 'tls-orders')).toBeDefined()
      } finally { delete process.env['CERT_ISSUER'] }
    })
  })

  test('a refused Database of the same name in another namespace (spec.pooled false, no record) is not its owner\'s word: the real database keeps its pooled name, certificate, readying and lookup', async () => {
    const forget = async () => (await import('../src/control/db-records')).forgetDbs()
    api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'orders', namespace: dbNs }, spec: {}, status: { tenant, timeline, pgVersion: 19, createdAt: new Date().toISOString(), record: { mode: 'primary', root: true, port: 15070 } } })
    // tenant B's: refused because the name is taken, and left as a Failed object with no record
    api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'orders', namespace: 'tenant-b' }, spec: { pooled: false }, status: { phase: 'Failed', message: 'a database named orders exists in another namespace' } })
    await forget()
    await database.applyNames('orders')
    expect(api.get('v1', 'services', dbNs, `orders${pooledSuffix}`)).toBeDefined()
    expect(await pooling.hasPooledAddress('orders')).toBe(true)
    expect(await pooling.pooledCert('orders')).not.toBeNull()
    await database.reconcilePooledNames()
    expect(api.get('v1', 'services', dbNs, `orders${pooledSuffix}`)).toBeDefined()
    // the same for what else is read by a database's name: the four loops that key their objects by name read the objects that hold a record
    for (const f of [(await import('../src/control/hooks')).repoint, (await import('../src/control/databases-run')).reconcileSizes, (await import('../src/control/gateway-view')).clusters, (await import('../src/control/watch')).reconcileComputes]) {
      expect(String(f)).toContain('recordObjects()')
      expect(String(f)).not.toMatch(/new Map\(\(await dbObjects\(\)\)/)
    }
  })

  test('with the pooler switched off (gateways.pooler.enabled false) the control layer offers no pooled address and writes nothing for it: no Secret, no pooled Service, no login in any database; the pooled Services there are taken away', async () => {
    const mk = (name: string) => api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name, namespace: dbNs }, spec: {}, status: { tenant, timeline, pgVersion: 19, createdAt: new Date().toISOString(), record: { mode: 'primary', root: true, port: 15060, tenant, timeline, created: new Date().toISOString() } } })
    mk('offdb'); ;(await import('../src/control/db-records')).forgetDbs()
    await database.applyNames('offdb')
    expect(api.get('v1', 'services', dbNs, `offdb${pooledSuffix}`)).toBeDefined()
    const logins = () => api.get('v1', 'secrets', platformNs, 'pooler-login') ? 1 : 0
    process.env['POOLER_ENABLED'] = 'false'
    try {
      expect(pooling.poolingOffered()).toBe(false)
      expect(pooling.poolingSwitchedOff()).toBe(true)
      const before = logins()
      // nothing is made: no Secret, no certificate, no readying, no lookup, no pause
      await expect(pooling.poolerLogin()).rejects.toThrow()
      expect(await pooling.pooledCert('offdb')).toBeNull()
      expect(await pooling.readyForPooling('offdb')).toMatchObject({ ok: false, status: 501 })
      expect(await pooling.makeLookups()).toEqual([])
      expect(await pooling.pausePools('offdb', 1000, (async () => { throw new Error('no call is made') }) as any)).toMatchObject({ poolers: 0, failed: 0 })
      expect(logins()).toBe(before)
      // a database made now has no pooled Service, and the one it had is taken away at the sweep
      mk('newdb'); ;(await import('../src/control/db-records')).forgetDbs()
      await database.applyNames('newdb')
      expect(api.get('v1', 'services', dbNs, `newdb${pooledSuffix}`)).toBeUndefined()
      await database.reconcilePooledNames()
      expect(api.get('v1', 'services', dbNs, `offdb${pooledSuffix}`)).toBeUndefined()
      expect(api.get('v1', 'services', dbNs, 'offdb').spec.type).toBe('ExternalName')
    } finally { delete process.env['POOLER_ENABLED'] }
    // on again: the names come back
    expect(pooling.poolingOffered()).toBe(true)
    await database.reconcilePooledNames()
    expect(api.get('v1', 'services', dbNs, `offdb${pooledSuffix}`)).toBeDefined()
  })

  test('a database has its two names, and the pooled one goes with it when its database goes', async () => {
    orders()
    await database.applyNames('orders')
    expect(api.get('v1', 'services', dbNs, 'orders').spec.type).toBe('ExternalName')
    const pooled = api.get('v1', 'services', dbNs, `orders${pooledSuffix}`)
    expect(pooled.spec.externalName).toBe(api.get('v1', 'services', dbNs, 'orders').spec.externalName)
    expect(pooled.metadata.labels['peat-pooled']).toBe('true')
  })

  test('a replica has no pooled address: no name, no certificate, and the pooler is told so', async () => {
    api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'orders-r', namespace: dbNs }, spec: { replicaOf: 'orders' }, status: { tenant, timeline, pgVersion: 19, createdAt: new Date().toISOString(), record: { mode: 'replica', root: false, parent: 'orders', from: 'orders', port: 15002 } } })
    await database.applyNames('orders-r', true)
    expect(api.get('v1', 'services', dbNs, 'orders-r')).toBeDefined()
    expect(api.get('v1', 'services', dbNs, `orders-r${pooledSuffix}`)).toBeUndefined()
    await database.reconcilePooledNames()
    expect(api.get('v1', 'services', dbNs, `orders-r${pooledSuffix}`)).toBeUndefined()
    expect(await pooling.pooledCert('orders-r')).toBeNull()
    expect(await pooling.readyForPooling('orders-r')).toMatchObject({ ok: false, status: 409 })
  })

  test('every minute the pooled names are brought to the databases there are: one made for a database without it, one removed whose database is gone', async () => {
    orders()
    api.put({ apiVersion: 'v1', kind: 'Service', metadata: { name: `gone${pooledSuffix}`, namespace: dbNs, labels: { 'peat-pooled': 'true' } }, spec: { type: 'ExternalName', externalName: 'x.example.svc' } })
    await database.reconcilePooledNames()
    expect(api.get('v1', 'services', dbNs, `orders${pooledSuffix}`)).toBeDefined()
    expect(api.get('v1', 'services', dbNs, `gone${pooledSuffix}`)).toBeUndefined()
  })

  test('the poolers are asked to hold a database at every gateway that is Ready, with the bound; one that fails is counted and does not stop the others, and the release goes to all', async () => {
    const gw = (name: string, ip: string, ready = true) => api.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name, namespace: 'peat-gateway', labels: { app: 'peat-gateway' } }, status: { podIP: ip, conditions: [{ type: 'Ready', status: ready ? 'True' : 'False' }] } })
    gw('g1', '192.0.2.71'); gw('g2', '192.0.2.72'); gw('g3', '192.0.2.73', false)
    const seen: string[] = []
    const keys = new Set<string>()
    const call = (async (url: string | URL | Request, init?: RequestInit) => {
      seen.push(`${init?.method} ${String(url)}`)
      keys.add(String((init?.headers as Record<string, string>)?.['x-peat-pool-key']))
      if (String(url).includes('192.0.2.72')) throw new Error('refused')
      return new Response(JSON.stringify({ paused: true, ended: 2, ms: 30 }))
    }) as unknown as typeof fetch
    const r = await pooling.pausePools('orders', 5000, call)
    expect(r).toMatchObject({ poolers: 2, paused: 1, ended: 2, failed: 1 })
    expect(seen.sort()).toEqual(['POST http://192.0.2.71:9090/pool/orders/pause?maxMs=5000', 'POST http://192.0.2.72:9090/pool/orders/pause?maxMs=5000'])
    seen.length = 0
    await pooling.resumePools('orders', call)
    expect(seen.sort()).toEqual(['POST http://192.0.2.71:9090/pool/orders/resume', 'POST http://192.0.2.72:9090/pool/orders/resume'])
    // every call carries the key the gateways were given with the pooler's login (and nothing else does)
    expect([...keys]).toEqual([(await pooling.poolerLogin()).key])
  })
})

// ---- the gateway ports taken (control/gateway-view.ts), over the same API server in memory
describe('the gateway ports taken, on /metrics', () => {
  test('the claims and the records, each port once, of the whole range', async () => {
    const { routePortUsage } = await import('../src/control/gateway-view')
    ;(await import('../src/control/db-records')).forgetDbs()
    api = new FakeKube()
    const claim = (port: number) => api.put({ apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: `port-${port}`, namespace: 'peat', labels: { 'peat-port': 'true' } }, data: { owner: 'x', timeline: 'b'.repeat(32) } })
    claim(15010); claim(20000)
    api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'orders', namespace: 'peat-db' }, status: { tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), pgVersion: 19, record: { mode: 'primary', root: true, port: 20000 } } })
    expect(await routePortUsage()).toEqual(['peat_control_route_ports_used 2', 'peat_control_route_ports_total 17758'])
  })
})

// ---- the cache's hot set across a sleep (src/lfc.ts, src/control/lfc.ts), over the same API server in memory; the calls to a pod's compute_ctl are replaced
describe('the cache\'s hot set across a sleep', () => {
  let lfc: typeof import('../src/control/lfc')
  let compute: typeof import('../src/control/compute')
  let cluster: typeof import('../src/control/cluster')
  let records: typeof import('../src/control/db-records')
  const tenant = 'a'.repeat(32), timeline = 'b'.repeat(32)
  let lfcIoWas: Pick<typeof import('../src/control/lfc')['lfcIo'], 'now' | 'sleep' | 'ctl'>
  let lfcStoreWas: typeof import('../src/control/store')['objectStore']
  let leaderMod: typeof import('../src/control/leader')
  let objectStoreOf: typeof import('../src/control/store')['objectStore']
  let platformNs = ''
  beforeAll(async () => {
    lfc = await import('../src/control/lfc')
    compute = await import('../src/control/compute')
    cluster = await import('../src/control/cluster')
    records = await import('../src/control/db-records')
    leaderMod = await import('../src/control/leader')
    objectStoreOf = (await import('../src/control/store')).objectStore
    platformNs = (await import('../src/control/config')).NS
    lfcIoWas = { now: lfc.lfcIo.now, sleep: lfc.lfcIo.sleep, ctl: lfc.lfcIo.ctl }
    lfcStoreWas = { ...objectStoreOf }
  })
  afterAll(() => { Object.assign(lfc.lfcIo, lfcIoWas); Object.assign(objectStoreOf, lfcStoreWas) })

  // The object store, in memory, as the lists use it (objectStoreOf). A test makes it not answer (`down`), refuse writes (`failWrites`), say it wrote and keep nothing (`dropWrites`), or give back
  // bytes that are not the ones it was given (`corruptReads`); `log` is the order its calls came in, `onGet` runs as a read begins (to put something else in between).
  const store = { objects: new Map<string, Uint8Array>(), puts: 0, log: [] as string[], down: false, failWrites: false, dropWrites: false, corruptReads: false, onGet: undefined as undefined | ((key: string) => void), beforeConditional: undefined as undefined | ((key: string) => void) }
  beforeEach(() => {
    Object.assign(store, { puts: 0, log: [], down: false, failWrites: false, dropWrites: false, corruptReads: false, onGet: undefined, beforeConditional: undefined })
    lfc.lfcMigration.secretsLeft = true
    store.objects.clear()
    Object.assign(objectStoreOf, {
      async get(key: string) {
        store.log.push(`get ${key}`); store.onGet?.(key)
        if (store.down) throw new Error('the store does not answer')
        const v = store.objects.get(key)
        return v ? (store.corruptReads ? v.slice(0, v.length - 1) : v.slice()) : null
      },
      async put(key: string, bytes: Uint8Array) {
        store.log.push(`put ${key}`)
        if (store.down || store.failWrites) throw new Error('the store refused the write')
        store.puts++
        if (!store.dropWrites) store.objects.set(key, bytes.slice())
      },
      // a write that holds only when no object has the key, as the store's If-None-Match does; `beforeConditional` runs just before the check (a save landing between a look and the write)
      async putIfAbsent(key: string, bytes: Uint8Array) {
        store.log.push(`putIfAbsent ${key}`); store.beforeConditional?.(key)
        if (store.down || store.failWrites) throw new Error('the store refused the write')
        if (store.objects.has(key)) return false
        store.puts++
        if (!store.dropWrites) store.objects.set(key, bytes.slice())
        return true
      },
      async delete(key: string) {
        store.log.push(`delete ${key}`)
        if (store.down) throw new Error('the store does not answer')
        store.objects.delete(key)
      },
    })
  })
  const keyOf = (name: string) => lfcObjectKey(process.env['S3_PREFIX']!, name)
  const b64 = (v: Uint8Array | string) => Buffer.from(v).toString('base64')
  /** A Secret as the release before the store made it: the labels and the three entries, nothing more. */
  const oldSecret = (name: string, tl = timeline, state: Uint8Array = new Uint8Array(200).fill(5)) =>
    api.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: `lfc-${name}`, namespace: cns, labels: { 'peat-lfc-state': 'true', compute: name } }, data: { state: b64(state), timeline: b64(tl), at: b64('2026-12-01T00:00:00.000Z') } })
  const bytes = (n: number, fill = 7) => new Uint8Array(n).fill(fill)
  const listOf = async (res: Response) => new Uint8Array(await res.arrayBuffer())
  const leaderTickOf = () => leaderMod.leaderTick()
  const leaderMe = () => leaderMod.ME
  const quiet = async <T>(f: () => Promise<T>): Promise<T> => { const log = console.log; console.log = () => {}; try { return await f() } finally { console.log = log } }
  const lfcDatabase = (name = 'orders', t = tenant, tl = timeline) => (records.forgetDbs(), api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name, namespace: 'peat-db' }, status: { tenant: t, timeline: tl, pgVersion: 19, createdAt: new Date(Date.now() - 3_600_000).toISOString(), record: { mode: 'primary', root: true, port: 15010 } } }))
  const secretOf = (name: string) => api.get('v1', 'secrets', cns, `lfc-${name}`)
  const dataOf = (name: string, key: string) => Buffer.from(secretOf(name).data[key], 'base64')

  describe('the spec a compute is started with', () => {
    const start = { memoryLimit: '1Gi', sharedBuffers: '128MB', maxConnections: 100, cacheMb: 1024 }
    const d: any = { name: 'orders', namespace: 'peat-db', tenant, timeline, mode: 'primary', pg: 19, root: true, parent: '', port: 15010 }
    const jwk = { kty: 'OKP' }
    const specOf_ = (over: Partial<typeof start> = {}, standby = false): any => compute.computeSpec(d, 'pw', 'ps', { members: ['sk-1:5454'], generation: 1 }, jwk, { ...start, ...over }, standby).spec
    test('it names the control layer as its endpoint storage with its tenant token, reads at start and saves on a timer, and its Postgres bounds both', () => {
      const spec = specOf_()
      expect(spec.endpoint_storage_addr).toBe(`peat-control.${r.names.namespace}.svc:8080`)
      expect(spec.autoprewarm).toBe(true)
      expect(spec.offload_lfc_interval_seconds).toBe(300)
      expect(spec.endpoint_storage_token).toBe(spec.storage_auth_token)
      expect(spec.cluster.postgresql_conf).toContain(`neon.file_cache_prewarm_limit=${LFC_PREWARM_CHUNKS}\n`)
      // the address and the ids join as compute_ctl joins them (`http://{addr}/{tenant}/{timeline}/{endpoint}/lfc_state`): the control layer's route reads that path
      const url = `http://${spec.endpoint_storage_addr}/${spec.tenant_id}/${spec.timeline_id}/${spec.endpoint_id}/lfc_state`
      expect(LFC_PATH.test(new URL(url).pathname)).toBe(true)
    })
    test('the write lag limits are on, for a primary and for the standby that becomes one: Neon skips them while neon.max_cluster_size is negative, its default', () => {
      const replica: any = compute.computeSpec({ ...d, mode: 'replica' }, 'pw', 'ps', { members: ['sk-1:5454'], generation: 1 }, jwk, start, true).spec
      for (const spec of [specOf_(), replica]) {
        expect(spec.cluster.postgresql_conf).toContain('max_replication_write_lag=')
        expect(spec.cluster.postgresql_conf).toContain('neon.max_cluster_size=0\n')
      }
    })
    test('the token is the database\'s tenant token and no other\'s', () => {
      const header = `Bearer ${specOf_().endpoint_storage_token}`
      expect(cluster.tenantTokenOk(header, tenant)).toBe(true)
      expect(cluster.tenantTokenOk(header, 'c'.repeat(32))).toBe(false)
      expect(cluster.tenantTokenOk(null, tenant)).toBe(false)
      // a token of another scope, signed by the same key, is not one
      expect(cluster.tenantTokenOk(`Bearer ${cluster.scoped('admin').authorization!.replace('Bearer ', '')}`, tenant)).toBe(false)
      // nor is one this layer did not sign
      const forged = header.split('.'); forged[2] = Buffer.from('x'.repeat(64)).toString('base64url')
      expect(cluster.tenantTokenOk(forged.join('.'), tenant)).toBe(false)
    })
    test('no cache, no lines; a rollover\'s standby has none (the old compute\'s pages are carried to it another way)', () => {
      for (const spec of [specOf_({ cacheMb: 0 }), specOf_({}, true)]) {
        expect(spec.autoprewarm).toBeUndefined()
        expect(spec.endpoint_storage_addr).toBeUndefined()
        expect(spec.offload_lfc_interval_seconds).toBeUndefined()
        expect(spec.cluster.postgresql_conf).not.toContain('prewarm_limit')
      }
    })
  })

  describe('the control layer as compute_ctl\'s endpoint storage', () => {
    const path = (name = 'orders', t = tenant, tl = timeline) => `/${t}/${tl}/peat-${name}/lfc_state`
    const token = (t = tenant) => `Bearer ${cluster.tenantToken(t)}`
    const call = (method: 'GET' | 'PUT', p: string, o: { auth?: string | null; body?: BodyInit | null; headers?: Record<string, string> } = {}) =>
      lfc.lfcStateCall(new Request(`http://peat-control${p}`, { method, headers: { ...(o.auth === null ? {} : { authorization: o.auth ?? token() }), ...(o.headers ?? {}) }, body: o.body ?? undefined }), p)
    beforeEach(() => { api = new FakeKube(); lfcDatabase() })

    test('nothing saved yet is a 404, which compute_ctl takes as the first start of a database', async () => {
      expect((await call('GET', path())).status).toBe(404)
    })
    test('a list saved is the list given back, whole, and a second save replaces it; it is one object in the store and nothing in the cluster\'s etcd', async () => {
      const first = Uint8Array.from({ length: 5000 }, (_, i) => i % 251)
      expect((await call('PUT', path(), { body: first })).status).toBe(200)
      const got = await call('GET', path())
      expect(got.status).toBe(200)
      expect(await listOf(got)).toEqual(first)
      const second = bytes(300, 9)
      expect((await call('PUT', path(), { body: second })).status).toBe(200)
      expect(await listOf(await call('GET', path()))).toEqual(second)
      // one object, under the folder of the safekeepers' prefix, named by the database alone, holding the timeline it was taken on and then the list
      expect([...store.objects.keys()]).toEqual([keyOf('orders')])
      expect(keyOf('orders')).toMatch(new RegExp(`^${process.env['S3_PREFIX']}/${LFC_FOLDER}/orders$`))
      expect(unframeList(store.objects.get(keyOf('orders'))!)).toEqual({ timeline, state: second })
      // and not one Secret, nor any other object, was made in the cluster for it
      expect(api.calls.filter((c) => /^(POST|PUT|PATCH) /.test(c) && /secrets/.test(c))).toEqual([])
      expect(secretOf('orders')).toBeUndefined()
    })
    test('the same list saved again is not written again; a changed one, or the same one on another timeline, is', async () => {
      const list = Uint8Array.from({ length: 3000 }, (_, i) => i % 199)
      expect((await call('PUT', path(), { body: list })).status).toBe(200)
      const before = store.puts
      expect((await call('PUT', path(), { body: list })).status).toBe(200)
      expect(store.puts).toBe(before)
      expect((await call('PUT', path(), { body: bytes(10, 3) })).status).toBe(200)
      expect(store.puts).toBe(before + 1)
      expect(await listOf(await call('GET', path()))).toEqual(bytes(10, 3))
      // the same bytes under another timeline are another list
      lfcDatabase('orders', tenant, 'c'.repeat(32))
      expect((await call('PUT', path('orders', tenant, 'c'.repeat(32)), { body: bytes(10, 3) })).status).toBe(200)
      expect(store.puts).toBe(before + 2)
      expect(unframeList(store.objects.get(keyOf('orders'))!)?.timeline).toBe('c'.repeat(32))
    })
    test('a call with no token, a token for another tenant, or a token of another scope is refused and writes nothing', async () => {
      expect((await call('PUT', path(), { auth: null, body: bytes(10) })).status).toBe(401)
      expect((await call('PUT', path(), { auth: token('c'.repeat(32)), body: bytes(10) })).status).toBe(401)
      expect((await call('PUT', path(), { auth: cluster.scoped('admin').authorization!, body: bytes(10) })).status).toBe(401)
      expect((await call('GET', path(), { auth: null })).status).toBe(401)
      expect(store.objects.size).toBe(0)
      expect(store.puts).toBe(0)
    })
    test('a path that is not the database\'s (another timeline, another tenant, a database that is not there) is a 404 and writes nothing', async () => {
      lfcDatabase('shop', 'd'.repeat(32), 'e'.repeat(32))
      for (const p of [path('orders', tenant, 'c'.repeat(32)), path('nobody'), path('shop')]) expect((await call('PUT', p, { body: bytes(10) })).status, p).toBe(404)
      // the token of one database's tenant, the path of another's: the token does not fit the path
      expect((await call('PUT', path('shop', 'd'.repeat(32), 'e'.repeat(32)), { auth: token(tenant), body: bytes(10) })).status).toBe(401)
      expect(store.puts).toBe(0)
    })
    test('a list taken on a timeline the database has left is not given back', async () => {
      await call('PUT', path(), { body: bytes(100) })
      expect((await call('GET', path())).status).toBe(200)
      // a reset or a restore in place moves the database to another timeline
      lfcDatabase('orders', tenant, 'c'.repeat(32))
      expect((await call('GET', path('orders', tenant, 'c'.repeat(32)))).status).toBe(404)
      // and the list of the new timeline replaces it
      expect((await call('PUT', path('orders', tenant, 'c'.repeat(32)), { body: bytes(50) })).status).toBe(200)
      expect(unframeList(store.objects.get(keyOf('orders'))!)?.timeline).toBe('c'.repeat(32))
    })
    test('a list over the bound is refused, by its declared length and by what actually arrives, and the one kept stays', async () => {
      await call('PUT', path(), { body: bytes(100, 1) })
      const big = bytes(LFC_STATE_MAX_BYTES + 1)
      expect((await call('PUT', path(), { body: big })).status).toBe(413)
      // no declared length: a stream that runs past the bound is cut at it
      const stream = new ReadableStream<Uint8Array>({ start(c) { for (let i = 0; i < 8; i++) c.enqueue(bytes(Math.ceil(big.length / 4))); c.close() } })
      expect((await call('PUT', path(), { body: stream })).status).toBe(413)
      expect(unframeList(store.objects.get(keyOf('orders'))!)?.state).toEqual(bytes(100, 1))
      // the bound itself is allowed
      expect((await call('PUT', path(), { body: bytes(LFC_STATE_MAX_BYTES) })).status).toBe(200)
    })
    test('an empty list is refused, and what is not a GET or a PUT is not served', async () => {
      expect((await call('PUT', path(), { body: bytes(0) })).status).toBe(400)
      expect((await lfc.lfcStateCall(new Request(`http://peat-control${path()}`, { method: 'DELETE', headers: { authorization: token() } }), path())).status).toBe(404)
    })
    test('a store that does not answer is a 502, never a 404 or a 200, and the list kept stays', async () => {
      await call('PUT', path(), { body: bytes(100, 1) })
      store.down = true
      expect((await quiet(() => call('GET', path()))).status).toBe(502)
      expect((await quiet(() => call('PUT', path(), { body: bytes(100, 2) }))).status).toBe(502)
      store.down = false
      expect(await listOf(await call('GET', path()))).toEqual(bytes(100, 1))
      // a store that took no write (a refused key, a full bucket) is the same: the compute is told, and keeps its timer
      store.failWrites = true
      expect((await quiet(() => call('PUT', path(), { body: bytes(100, 2) }))).status).toBe(502)
      store.failWrites = false
      expect(await listOf(await call('GET', path()))).toEqual(bytes(100, 1))
    })
    test('a deleted database\'s list goes with it: its object, and its Secret if one is left', async () => {
      await call('PUT', path(), { body: bytes(10) })
      oldSecret('orders')
      expect(store.objects.size).toBe(1)
      await lfc.forgetLfcState('orders')
      expect(store.objects.size).toBe(0)
      expect(secretOf('orders')).toBeUndefined()
      // and forgetting what is not there is nothing; a store that is down does not stop the rest of the deletion
      await lfc.forgetLfcState('orders')
      oldSecret('orders'); store.down = true
      await quiet(() => lfc.forgetLfcState('orders'))
      expect(secretOf('orders')).toBeUndefined()
    })
  })

  describe('the Secrets an earlier release kept are moved to the store', () => {
    const path = (name = 'orders', t = tenant, tl = timeline) => `/${t}/${tl}/peat-${name}/lfc_state`
    const token = (t = tenant) => `Bearer ${cluster.tenantToken(t)}`
    const call = (method: 'GET' | 'PUT', p: string, body?: BodyInit) => lfc.lfcStateCall(new Request(`http://peat-control${p}`, { method, headers: { authorization: token() }, body }), p)
    const list = Uint8Array.from({ length: 4000 }, (_, i) => (i * 7) % 251)
    const secretDeletes = (name = 'orders') => api.calls.filter((c) => c === `DELETE /api/v1/namespaces/${cns}/secrets/lfc-${name}`)
    const frame = (state = list, tl = timeline) => frameList(tl, state)
    beforeEach(async () => {
      api = new FakeKube(); lfcDatabase()
      await quiet(() => leaderTickOf())
    })

    test('a Secret is moved: written to the store, read back, and only then deleted, and the database is served the same list from the store', async () => {
      oldSecret('orders', timeline, list)
      expect(await quiet(() => lfc.migrateLfcSecret('orders'))).toBe('moved')
      expect(store.objects.get(keyOf('orders'))).toEqual(frame())
      expect(secretOf('orders')).toBeUndefined()
      // the order: the write, the read back, then the delete (the store was read after it was written, and before the Secret went)
      expect(store.log).toEqual([`get ${keyOf("orders")}`, `putIfAbsent ${keyOf("orders")}`, `get ${keyOf("orders")}`])
      expect(secretDeletes()).toHaveLength(1)
      expect(await listOf(await call('GET', path()))).toEqual(list)
      // moving what is not there is nothing
      expect(await lfc.migrateLfcSecret('orders')).toBe('none')
    })
    test('the Secret is deleted only after the read-back matches: a store that took no write, one that gives back other bytes, a write that failed, a store that does not answer: the Secret stays, untouched', async () => {
      const kept = () => { expect(secretDeletes()).toEqual([]); expect(dataOf('orders', 'state')).toEqual(Buffer.from(list)); expect(dataOf('orders', 'timeline').toString()).toBe(timeline) }
      oldSecret('orders', timeline, list)
      // the store says it wrote and has nothing
      store.dropWrites = true
      expect(await quiet(() => lfc.migrateLfcSecret('orders'))).toBe('not written')
      kept()
      store.dropWrites = false
      // the store gives back a list that is not the one written (a cut one)
      store.corruptReads = true
      expect(await quiet(() => lfc.migrateLfcSecret('orders'))).toBe('kept')
      kept()
      store.corruptReads = false
      store.objects.clear()
      // the write fails
      store.failWrites = true
      await expect(quiet(() => lfc.migrateLfcSecret('orders'))).rejects.toThrow()
      kept()
      store.failWrites = false
      // the store does not answer at all
      store.down = true
      await expect(quiet(() => lfc.migrateLfcSecret('orders'))).rejects.toThrow()
      kept()
      store.down = false
      // and when it all works, the same Secret moves
      expect(await quiet(() => lfc.migrateLfcSecret('orders'))).toBe('moved')
      expect(secretOf('orders')).toBeUndefined()
    })
    test('a Secret is deleted only at the version that was read: one written again meanwhile stays', async () => {
      oldSecret('orders', timeline, list)
      // an earlier release's pod saves again while the store is being read back
      let gets = 0
      store.onGet = () => { if (++gets === 2) oldSecret('orders', timeline, bytes(50, 9)) }
      expect(await quiet(() => lfc.migrateLfcSecret('orders'))).toBe('changed')
      expect(dataOf('orders', 'state')).toEqual(Buffer.from(bytes(50, 9)))
      store.onGet = undefined
    })
    test('an object already in the store is never written over: another list is a newer one and the Secret stays; the same list lets the Secret go with no write', async () => {
      oldSecret('orders', timeline, list)
      store.objects.set(keyOf('orders'), frame(bytes(77, 4)))
      expect(await quiet(() => lfc.migrateLfcSecret('orders'))).toBe('kept')
      expect(store.puts).toBe(0)
      expect(store.objects.get(keyOf('orders'))).toEqual(frame(bytes(77, 4)))
      expect(secretDeletes()).toEqual([])
      store.objects.set(keyOf('orders'), frame())
      expect(await quiet(() => lfc.migrateLfcSecret('orders'))).toBe('moved')
      expect(store.puts).toBe(0)
      expect(secretOf('orders')).toBeUndefined()
    })
    test('a Secret that is not a list of ours (no timeline, no list) is left as it is', async () => {
      api.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'lfc-orders', namespace: cns, labels: { 'peat-lfc-state': 'true', compute: 'orders' } }, data: { state: Buffer.from('xx').toString('base64') } })
      expect(await quiet(() => lfc.migrateLfcSecret('orders'))).toBe('unreadable')
      api.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'lfc-orders', namespace: cns, labels: { 'peat-lfc-state': 'true', compute: 'orders' } }, data: { state: '', timeline: Buffer.from(timeline).toString('base64') } })
      expect(await quiet(() => lfc.migrateLfcSecret('orders'))).toBe('unreadable')
      expect(secretDeletes()).toEqual([])
      expect(store.puts).toBe(0)
    })
    test('until it is moved, a database is served its list from the Secret (and only for the timeline the Secret holds)', async () => {
      oldSecret('orders', timeline, list)
      expect(await listOf(await call('GET', path()))).toEqual(list)
      expect(store.puts).toBe(0)
      lfcDatabase('orders', tenant, 'c'.repeat(32))
      expect((await call('GET', path('orders', tenant, 'c'.repeat(32)))).status).toBe(404)
    })
    test('a list a compute saves between the look at the store and the write is never written over: the conditional write is refused, and the Secret stays', async () => {
      oldSecret('orders', timeline, list)
      const newer = frame(bytes(60, 8))
      // the compute's save lands after the migration saw no object and before it writes
      store.beforeConditional = (key) => { store.objects.set(key, newer) }
      expect(await quiet(() => lfc.migrateLfcSecret('orders'))).toBe('superseded')
      expect(store.objects.get(keyOf('orders'))).toEqual(newer)
      expect(secretDeletes()).toEqual([])
      expect(secretOf('orders')).toBeDefined()
      // the migration only ever writes with the condition: no plain write of the store was made
      expect(store.log.filter((l) => l.startsWith('put '))).toEqual([])
      // and a later save of the database supersedes the Secret and removes it
      store.beforeConditional = undefined
      expect((await call('PUT', path(), bytes(10, 2))).status).toBe(200)
      expect(secretOf('orders')).toBeUndefined()
    })
    test('a Secret the API server cannot give is a 502, not "nothing saved": only a 404 says there is none', async () => {
      api.forced.set(`GET /api/v1/namespaces/${cns}/secrets/lfc-orders`, { status: 500, json: { message: 'etcd is away' } })
      expect((await quiet(() => call('GET', path()))).status).toBe(502)
      api.forced.clear()
      expect((await call('GET', path())).status).toBe(404)
      // with an object in the store there is no need of the Secret, whatever the API server says
      store.objects.set(keyOf('orders'), frame())
      api.forced.set(`GET /api/v1/namespaces/${cns}/secrets/lfc-orders`, { status: 500, json: {} })
      expect(await listOf(await call('GET', path()))).toEqual(list)
    })
    test('a store that cannot be read gives the list from the Secret when there is one, so a warm database does not go cold; with none, a 502', async () => {
      oldSecret('orders', timeline, list)
      store.down = true
      expect(await listOf(await quiet(() => call('GET', path())))).toEqual(list)
      // a Secret of another timeline is not given back: the store is what could not be read, so it is a 502
      lfcDatabase('orders', tenant, 'c'.repeat(32))
      expect((await quiet(() => call('GET', path('orders', tenant, 'c'.repeat(32))))).status).toBe(502)
      lfcDatabase('orders', tenant, timeline)
      // no Secret: nothing to give
      await api.request('DELETE', `/api/v1/namespaces/${cns}/secrets/lfc-orders`)
      expect((await quiet(() => call('GET', path()))).status).toBe(502)
      store.down = false
      expect((await call('GET', path())).status).toBe(404)
    })
    test('once a listing has found no Secret, a call does not ask the API server for one: an unreadable store is then a 502, and a save asks for none', async () => {
      lfc.lfcMigration.secretsLeft = false
      oldSecret('orders', timeline, list) // one the last listing did not see (made since): not looked for
      const asked = () => api.calls.filter((c) => c === `GET /api/v1/namespaces/${cns}/secrets/lfc-orders`).length
      expect((await call('GET', path())).status).toBe(404)
      store.down = true
      expect((await quiet(() => call('GET', path()))).status).toBe(502)
      store.down = false
      expect((await call('PUT', path(), bytes(10, 2))).status).toBe(200)
      expect(asked()).toBe(0)
      expect(secretOf('orders')).toBeDefined()
    })
    test('a list saved by a database whose Secret is still there removes the Secret once the store gives back what was written, and not before', async () => {
      oldSecret('orders', timeline, list)
      store.dropWrites = true
      expect((await quiet(() => call('PUT', path(), bytes(10, 2)))).status).toBe(200)
      expect(secretDeletes()).toEqual([])
      expect(secretOf('orders')).toBeDefined()
      store.dropWrites = false
      expect((await call('PUT', path(), bytes(10, 2))).status).toBe(200)
      expect(secretOf('orders')).toBeUndefined()
      expect(unframeList(store.objects.get(keyOf('orders'))!)?.state).toEqual(bytes(10, 2))
      // one written again by an earlier release's pod between the read and the delete is left for the migration
      oldSecret('orders', timeline, list)
      let gets = 0
      store.onGet = () => { if (++gets === 2) oldSecret('orders', timeline, bytes(50, 9)) }
      expect((await call('PUT', path(), bytes(10, 3))).status).toBe(200)
      store.onGet = undefined
      expect(dataOf('orders', 'state')).toEqual(Buffer.from(bytes(50, 9)))
    })

    describe('the pass of the acting control layer', () => {
      const names = (n: number) => Array.from({ length: n }, (_, i) => `db${String(i).padStart(2, '0')}`)
      beforeEach(() => { lfc.lfcIo.now = () => clock; clock = 5_000_000 })
      let clock = 0
      const withDatabases = (ns: string[]) => { for (const n of ns) lfcDatabase(n, tenant, timeline); records.forgetDbs() }
      test('every Secret is moved, by name only: the listing asks for metadata, not for the lists', async () => {
        const dbs = names(3)
        withDatabases(dbs)
        for (const n of dbs) oldSecret(n, timeline, list)
        const asked: (string | undefined)[] = []
        const request = api.request.bind(api)
        api.request = async (m: string, p: string, ...rest: any[]) => { if (m === 'GET' && p.includes('/secrets?')) asked.push(p); return (request as any)(m, p, ...rest) }
        await quiet(() => lfc.migrateLfcSecrets())
        expect(asked).toHaveLength(1)
        expect(asked[0]).toContain('labelSelector=peat-lfc-state%3Dtrue')
        for (const n of dbs) { expect(secretOf(n)).toBeUndefined(); expect(store.objects.get(keyOf(n))).toEqual(frame()) }
        api.request = request
        // a second pass finds nothing and does nothing
        const puts = store.puts
        await lfc.migrateLfcSecrets()
        expect(store.puts).toBe(puts)
      })
      test('a pass moves a bounded number, and the rest are moved by the next', async () => {
        const dbs = names(25)
        withDatabases(dbs)
        for (const n of dbs) oldSecret(n, timeline, list)
        await quiet(() => lfc.migrateLfcSecrets())
        expect(dbs.filter((n) => !secretOf(n))).toHaveLength(20)
        await quiet(() => lfc.migrateLfcSecrets())
        expect(dbs.filter((n) => !secretOf(n))).toHaveLength(25)
      })
      test('a pod that is not the acting control layer moves nothing', async () => {
        withDatabases(['orders'])
        oldSecret('orders', timeline, list)
        const lease = api.get('coordination.k8s.io/v1', 'leases', platformNs, 'peat-control-leader')
        api.put({ ...lease, spec: { ...lease.spec, holderIdentity: 'another-pod' } })
        await quiet(() => leaderTickOf())
        await lfc.migrateLfcSecrets()
        expect(secretOf('orders')).toBeDefined()
        expect(store.puts).toBe(0)
        const again = api.get('coordination.k8s.io/v1', 'leases', platformNs, 'peat-control-leader')
        api.put({ ...again, spec: { ...again.spec, holderIdentity: leaderMe() } })
        await quiet(() => leaderTickOf())
      })
      test('a Secret whose database is not there is left (its list is of no use and is not copied), and does not hold up the rest', async () => {
        withDatabases(['orders'])
        oldSecret('gone', timeline, list)
        oldSecret('orders', timeline, list)
        await quiet(() => lfc.migrateLfcSecrets())
        expect(secretOf('gone')).toBeDefined()
        expect(store.objects.has(keyOf('gone'))).toBe(false)
        expect(secretOf('orders')).toBeUndefined()
      })
      test('a store that does not answer ends the pass at the first, leaves every Secret, and is tried again after a while', async () => {
        const dbs = names(3)
        withDatabases(dbs)
        for (const n of dbs) oldSecret(n, timeline, list)
        store.down = true
        await quiet(() => lfc.migrateLfcSecrets())
        for (const n of dbs) expect(secretOf(n), n).toBeDefined()
        expect(secretDeletes('db00')).toEqual([])
        // not at once: the one that failed waits, and the pass goes on to the next
        store.down = false
        await quiet(() => lfc.migrateLfcSecrets())
        expect(secretOf('db00')).toBeDefined()
        expect(secretOf('db01')).toBeUndefined()
        clock += 301_000
        await quiet(() => lfc.migrateLfcSecrets())
        expect(secretOf('db00')).toBeUndefined()
      })
      test('a Secret that stays (the store holds a newer list) is not asked about again for an hour', async () => {
        withDatabases(['orders'])
        oldSecret('orders', timeline, list)
        store.objects.set(keyOf('orders'), frame(bytes(5, 1)))
        await quiet(() => lfc.migrateLfcSecrets())
        const reads = api.calls.filter((c) => c.endsWith('/secrets/lfc-orders')).length
        await quiet(() => lfc.migrateLfcSecrets())
        expect(api.calls.filter((c) => c.endsWith('/secrets/lfc-orders')).length).toBe(reads)
        expect(secretOf('orders')).toBeDefined()
        clock += 3_601_000
        await quiet(() => lfc.migrateLfcSecrets())
        expect(api.calls.filter((c) => c.endsWith('/secrets/lfc-orders')).length).toBeGreaterThan(reads)
      })
      test('every pod\'s listing tells the calls whether a Secret may be left; only the acting pod moves them', async () => {
        withDatabases(['ledger'])
        await quiet(() => lfc.migrateLfcSecrets())
        expect(lfc.lfcMigration.secretsLeft).toBe(false)
        oldSecret('ledger', timeline, list)
        const lease = api.get('coordination.k8s.io/v1', 'leases', platformNs, 'peat-control-leader')
        api.put({ ...lease, spec: { ...lease.spec, holderIdentity: 'another-pod' } })
        await quiet(() => leaderTickOf())
        await lfc.migrateLfcSecrets()
        expect(lfc.lfcMigration.secretsLeft).toBe(true)
        expect(secretOf('ledger')).toBeDefined()
        const again = api.get('coordination.k8s.io/v1', 'leases', platformNs, 'peat-control-leader')
        api.put({ ...again, spec: { ...again.spec, holderIdentity: leaderMe() } })
        await quiet(() => leaderTickOf())
        await quiet(() => lfc.migrateLfcSecrets())
        expect(secretOf('ledger')).toBeUndefined()
        await lfc.migrateLfcSecrets()
        expect(lfc.lfcMigration.secretsLeft).toBe(false)
      })
      test('a failure of the API server and one of the store are counted apart', async () => {
        const { counters } = await import('../src/control/watch')
        const was = { kube: counters['lfc_state_kube_errors_total'] ?? 0, store: counters['lfc_state_store_errors_total'] ?? 0 }
        withDatabases(['audit'])
        oldSecret('audit', timeline, list)
        api.forced.set(`GET /api/v1/namespaces/${cns}/secrets/lfc-audit`, { status: 500, json: {} })
        await quiet(() => lfc.migrateLfcSecrets())
        expect(counters['lfc_state_kube_errors_total'] ?? 0).toBe(was.kube + 1)
        expect(counters['lfc_state_store_errors_total'] ?? 0).toBe(was.store)
        api.forced.clear()
        clock += 301_000
        store.down = true
        await quiet(() => lfc.migrateLfcSecrets())
        expect(counters['lfc_state_kube_errors_total'] ?? 0).toBe(was.kube + 1)
        expect(counters['lfc_state_store_errors_total'] ?? 0).toBe(was.store + 1)
        expect(secretOf('audit')).toBeDefined()
      })
      test('with the cache lists off, nothing is moved', async () => {
        withDatabases(['orders'])
        oldSecret('orders', timeline, list)
        const config = await import('../src/control/config')
        const was = config.LFC_STATE.enabled
        ;(config.LFC_STATE as any).enabled = false
        try { await lfc.migrateLfcSecrets() } finally { (config.LFC_STATE as any).enabled = was }
        expect(secretOf('orders')).toBeDefined()
        expect(store.puts).toBe(0)
      })
    })
  })

  describe('the save as a compute is put to sleep', () => {
    const ip = '192.0.2.7'
    type Reply = { status: number; json: any }
    let calls: string[]
    let clock: number
    let replies: Record<string, Reply[]>
    beforeEach(() => {
      api = new FakeKube(); lfcDatabase()
      calls = []; clock = 1_000_000
      replies = {}
      api.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: 'compute-orders-1', namespace: cns, uid: 'u1', labels: { app: 'peat-compute', compute: 'orders' }, creationTimestamp: new Date(clock - 600_000).toISOString() }, spec: { nodeName: 'machine-1' }, status: { phase: 'Running', podIP: ip, conditions: [{ type: 'Ready', status: 'True' }] } })
      lfc.lfcIo.now = () => clock
      lfc.lfcIo.sleep = async (ms: number) => { clock += ms }
      lfc.lfcIo.ctl = async (_ip, method, p) => {
        calls.push(`${method} ${p}`)
        const next = replies[`${method} ${p}`]?.shift()
        if (!next) throw new Error(`no reply set for ${method} ${p}`)
        return next
      }
    })
    const reply = (key: string, ...r: Reply[]) => { replies[key] = r }
    test('the compute is asked to save, and the stop waits for it to say it has', async () => {
      reply('GET /lfc/prewarm', { status: 200, json: { status: 'completed' } })
      reply('POST /lfc/offload', { status: 202, json: {} })
      reply('GET /lfc/offload', { status: 200, json: { status: 'offloading' } }, { status: 200, json: { status: 'completed' } })
      expect(await lfc.saveBeforeStop('orders')).toBe('saved')
      expect(calls).toEqual(['GET /lfc/prewarm', 'POST /lfc/offload', 'GET /lfc/offload', 'GET /lfc/offload'])
    })
    test('a compute still prewarming is not asked: its cache is part filled, and the list kept is the better one', async () => {
      reply('GET /lfc/prewarm', { status: 200, json: { status: 'prewarming' } })
      expect(await lfc.saveBeforeStop('orders')).toContain('prewarm is still running')
      expect(calls).toEqual(['GET /lfc/prewarm'])
    })
    test('a save that does not end in time, one compute_ctl refuses, a compute that does not answer: the stop goes on, and says why', async () => {
      reply('GET /lfc/prewarm', { status: 200, json: { status: 'not_prewarmed' } })
      reply('POST /lfc/offload', { status: 202, json: {} })
      reply('GET /lfc/offload', ...Array.from({ length: 100 }, () => ({ status: 200, json: { status: 'offloading' } })))
      expect(await lfc.saveBeforeStop('orders')).toBe('not saved in time')
      expect(clock - 1_000_000).toBeLessThanOrEqual(3000 + 200)
      reply('GET /lfc/prewarm', { status: 200, json: { status: 'skipped' } })
      reply('POST /lfc/offload', { status: 429, json: {} })
      expect(await lfc.saveBeforeStop('orders')).toBe('compute_ctl answered 429')
      reply('GET /lfc/prewarm', { status: 200, json: { status: 'skipped' } })
      reply('POST /lfc/offload', { status: 202, json: {} })
      reply('GET /lfc/offload', { status: 200, json: { status: 'failed' } })
      expect(await lfc.saveBeforeStop('orders')).toBe('not saved (failed)')
      replies = {}
      expect(await lfc.saveBeforeStop('orders')).toContain('not saved (')
    })
    test('the whole save is bounded from its start: a slow read of the pod, or a compute_ctl that never answers, ends it at the bound, and nothing more is asked after', async () => {
      const slow = api.request.bind(api)
      api.request = async (m: string, path: string, ...rest: any[]) => { if (path.includes('/pods?')) await new Promise((res) => setTimeout(res, 300)); return (slow as any)(m, path, ...rest) }
      const t0 = Date.now()
      expect(await lfc.saveBeforeStop('orders', 60)).toBe('not saved in time')
      expect(Date.now() - t0).toBeLessThan(250)
      await new Promise((res) => setTimeout(res, 400))
      expect(calls).toEqual([]) // the late read of the pod found the bound passed and asked the compute nothing
      api.request = slow
      lfc.lfcIo.ctl = async (_ip, method, p) => { calls.push(`${method} ${p}`); return new Promise(() => {}) }
      const t1 = Date.now()
      expect(await lfc.saveBeforeStop('orders', 60)).toBe('not saved in time')
      expect(Date.now() - t1).toBeLessThan(250)
      expect(calls).toEqual(['GET /lfc/prewarm'])
    })
    test('the bound is well inside the stopping mark\'s life', async () => {
      const { LFC_SAVE_HARD_MS } = await import('../src/lfc')
      const database = await import('../src/control/database')
      expect(LFC_SAVE_HARD_MS).toBeLessThan(15_000 / 2)
      expect(database.isStopping({ status: { stopping: new Date(Date.now() - LFC_SAVE_HARD_MS - 4000).toISOString() } })).toBe(true)
    })
    test('a database with no compute, or one not Ready, is not asked', async () => {
      expect(await lfc.saveBeforeStop('nobody')).toBe('no compute to ask')
      api.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: 'compute-orders-1', namespace: cns, uid: 'u1', labels: { app: 'peat-compute', compute: 'orders' }, creationTimestamp: new Date(clock - 600_000).toISOString() }, spec: { nodeName: 'machine-1' }, status: { phase: 'Running', podIP: ip, conditions: [{ type: 'Ready', status: 'False' }] } })
      expect(await lfc.saveBeforeStop('orders')).toBe('no compute to ask')
      expect(calls).toEqual([])
    })
  })

  describe('a prewarm that runs too long', () => {
    let calls: string[]
    let clock: number
    let state: string
    const pod = (uid: string, startedAgoMs: number, over: Record<string, any> = {}) => ({ metadata: { uid, labels: { compute: 'orders' } }, status: { phase: 'Running', podIP: '192.0.2.7', containerStatuses: [{ name: 'compute', state: { running: { startedAt: new Date(clock - startedAgoMs).toISOString() } } }], ...over } })
    beforeEach(() => {
      calls = []; clock = Date.parse('2026-12-13T10:00:00Z'); state = 'prewarming'
      lfc.forgetPrewarmsExcept(new Set())
      lfc.lfcIo.now = () => clock
      lfc.lfcIo.ctl = async (_ip, method, p) => { calls.push(`${method} ${p}`); return { status: 200, json: method === 'GET' ? { status: state } : {} } }
    })
    test('left alone inside its time, cancelled once it has run past it, and not asked about again', async () => {
      const p = pod('u1', 5000)
      expect(await lfc.limitPrewarm(p)).toBeNull() // first seen prewarming
      clock += 60_000
      expect(await lfc.limitPrewarm(p)).toBeNull()
      expect(calls.filter((c) => c.startsWith('DELETE'))).toEqual([])
      clock += 61_000
      expect(await lfc.limitPrewarm(p)).toBe('cancelled')
      expect(calls.filter((c) => c.startsWith('DELETE'))).toEqual(['DELETE /lfc/prewarm'])
      const asked = calls.length
      clock += 5000
      expect(await lfc.limitPrewarm(p)).toBeNull()
      expect(calls).toHaveLength(asked)
    })
    test('one that finishes in time is let be and then not looked at again', async () => {
      const p = pod('u2', 5000)
      expect(await lfc.limitPrewarm(p)).toBeNull()
      state = 'completed'
      clock += 20_000
      expect(await lfc.limitPrewarm(p)).toBeNull()
      const asked = calls.length
      clock += 200_000
      expect(await lfc.limitPrewarm(p)).toBeNull()
      expect(calls).toHaveLength(asked)
      expect(calls.some((c) => c.startsWith('DELETE'))).toBe(false)
    })
    test('a pod that started before the prewarm could still be running, a pod with no address and one not Running are not asked', async () => {
      expect(await lfc.limitPrewarm(pod('u3', 10 * 60_000))).toBeNull()
      expect(await lfc.limitPrewarm(pod('u4', 5000, { podIP: undefined }))).toBeNull()
      expect(await lfc.limitPrewarm(pod('u5', 5000, { phase: 'Pending' }))).toBeNull()
      expect(calls).toEqual([])
    })
    test('a compute that does not answer is looked at again, and a pod\'s record goes with the pod', async () => {
      lfc.lfcIo.ctl = async () => { throw new Error('refused') }
      const p = pod('u6', 5000)
      expect(await lfc.limitPrewarm(p)).toBeNull()
      expect(await lfc.limitPrewarm(p)).toBeNull()
      lfc.lfcIo.ctl = async (_ip, method, path) => { calls.push(`${method} ${path}`); return { status: 200, json: { status: 'prewarming' } } }
      expect(await lfc.limitPrewarm(p)).toBeNull()
      clock += 130_000
      expect(await lfc.limitPrewarm(p)).toBe('cancelled')
      lfc.forgetPrewarmsExcept(new Set())
      calls.length = 0
      // the same uid seen again (it never is): looked at afresh
      expect(await lfc.limitPrewarm(pod('u6', 5000))).toBeNull()
      expect(calls).toEqual(['GET /lfc/prewarm'])
    })
  })
})

describe('the retirement gate reads the cluster', () => {
  type Reply = { status: number; json?: any }
  /** A cluster of what the gate reads: pods by name, StatefulSets by name, the Nodes there are, ConfigMaps by name. */
  const cluster = (o: { pods?: Record<string, any>; sts?: Record<string, any>; nodes?: string[]; maps?: Record<string, any> }) => (async (_m: string, path: string): Promise<Reply> => {
    const take = (table: Record<string, any> | undefined, key: string): Reply => (table && key in table ? { status: 200, json: table[key] } : { status: 404 })
    let m: RegExpMatchArray | null
    if ((m = path.match(/\/pods\/(.+)$/))) return take(o.pods, m[1]!)
    if ((m = path.match(/\/statefulsets\/(.+)$/))) return take(o.sts, m[1]!)
    if ((m = path.match(/\/nodes\/(.+)$/))) return (o.nodes ?? []).includes(decodeURIComponent(m[1]!)) ? { status: 200, json: {} } : { status: 404 }
    if ((m = path.match(/\/configmaps\/(.+)$/))) return take(o.maps, m[1]!)
    return { status: 404 }
  }) as any
  const gate = async (id: number, k: any) => (await import('../src/control/safekeepers')).retirementGate(id, k)
  const pending = (machine: string) => ({ spec: { nodeSelector: { 'kubernetes.io/hostname': machine } } })
  const stsOf = (machine: string) => ({ spec: { template: { spec: { nodeSelector: { 'kubernetes.io/hostname': machine } } } } })

  test('the gap after the cluster removed the pod of a deleted Node and before the next pod exists: the StatefulSet says where it was, so a forced retirement is held', async () => {
    const gap = await gate(4, cluster({ sts: { 'safekeeper-w4': stsOf('lost-machine') }, nodes: ['other'] }))
    expect(gap.allow).toBe(false)
    // the same gap with the machine read from the pod only (what it was) is not seen
    const podOnly = await gate(4, cluster({ pods: { 'safekeeper-w4-0': pending('lost-machine') }, nodes: ['other'] }))
    expect(podOnly.allow).toBe(false)
  })

  test('a member with neither a pod nor a StatefulSet (the old members of a rebuilt cluster) is allowed, as is one whose Node is there', async () => {
    expect(await gate(1, cluster({ nodes: ['other'] }))).toEqual({ allow: true })
    expect(await gate(1, cluster({ pods: { 'safekeeper-w1-0': pending('here') }, nodes: ['here'] }))).toEqual({ allow: true })
    expect(await gate(1, cluster({ sts: { 'safekeeper-w1': stsOf('here') }, nodes: ['here'] }))).toEqual({ allow: true })
  })

  test('with the replacement Ready it is allowed, and with the mark alone it is held', async () => {
    const maps = { 'sk-replacement-4': { data: { newId: '7' } } }
    const ready = { 'safekeeper-w7-0': { status: { conditions: [{ type: 'Ready', status: 'True' }] } } }
    const notReady = { 'safekeeper-w7-0': { status: { conditions: [{ type: 'Ready', status: 'False' }] } } }
    expect(await gate(4, cluster({ sts: { 'safekeeper-w4': stsOf('gone') }, nodes: [], maps, pods: ready }))).toEqual({ allow: true })
    const waiting = await gate(4, cluster({ sts: { 'safekeeper-w4': stsOf('gone') }, nodes: [], maps, pods: notReady }))
    expect(!waiting.allow && waiting.waitingFor).toContain('member 7')
    expect((await gate(4, cluster({ maps: { 'sk-nodegone-4': { data: {} } } }))).allow).toBe(false)
  })
})

describe('the pod of a retired safekeeper left on a machine that does not answer', () => {
  const NS = 'peat'
  const long = () => new Date(Date.now() - 120_000).toISOString()
  /** A safekeeper's pod as the StatefulSet's controller makes it: owned by the StatefulSet of that UID. */
  const pod = (id: number, o: { owner?: string | null; deleting?: string; uid?: string } = {}) => ({ apiVersion: 'v1', kind: 'Pod', metadata: { name: `safekeeper-w${id}-0`, namespace: NS, uid: o.uid ?? `pod-${id}`, labels: { app: 'safekeeper', 'node-id': String(id) },
    ...(o.owner === null ? {} : { ownerReferences: [{ apiVersion: 'apps/v1', kind: 'StatefulSet', name: `safekeeper-w${id}`, uid: o.owner ?? `sts-${id}`, controller: true, blockOwnerDeletion: true }] }), ...(o.deleting ? { deletionTimestamp: o.deleting } : {}) }, spec: { nodeName: 'm' } })
  const sts = (id: number, uid = `sts-${id}`) => ({ apiVersion: 'apps/v1', kind: 'StatefulSet', metadata: { name: `safekeeper-w${id}`, namespace: NS, uid }, spec: {} })
  const member = (id: number, scheduling_policy = 'Active') => ({ id, scheduling_policy })
  const sweep = async (k: FakeKube, list: object[], request: FakeKube['request'] = (m, path, body) => k.request(m, path, body)) =>
    (await import('../src/control/safekeepers')).removeLeftoverPods(list, request)
  const left = (k: FakeKube) => k.all('pods').map((p) => p.metadata.name).sort()
  const names = (...ids: number[]) => ids.map((id) => `safekeeper-w${id}-0`)

  test('its object is removed once overdue, so that the disruption budget can count; no other pod is', async () => {
    const k = new FakeKube()
    // 2: retired, its StatefulSet gone. 4: never registered, its StatefulSet gone. 5: retired, but not yet overdue. 6: retired, its own StatefulSet still there. 7: retired, not being deleted.
    for (const p of [pod(2, { deleting: long() }), pod(4, { deleting: long() }), pod(5, { deleting: new Date().toISOString() }), pod(6, { deleting: long() }), pod(7)]) k.put(p)
    k.put(sts(6))
    await sweep(k, [member(2, 'Decomissioned'), member(5, 'Decomissioned'), member(6, 'Decomissioned'), member(7, 'Decomissioned')])
    expect(left(k)).toEqual(names(5, 6, 7))
  })

  test('a replacement tried again takes the id and name of the attempt before: that attempt\'s pod, owned by the StatefulSet that was, is removed', async () => {
    const k = new FakeKube()
    k.put(pod(4, { owner: 'sts-first', deleting: long() }))
    k.put(sts(4, 'sts-second'))
    await sweep(k, [member(1), member(2), member(3)])
    expect(left(k)).toEqual([])
  })

  test('a member that is healthy, activating or cut off is never touched', async () => {
    const k = new FakeKube()
    // 1: healthy. 2: activating, a member by the controller's list, cut off and evicted, its StatefulSet made again: the list alone keeps it. 3: cut off and evicted, its StatefulSet gone
    // (a person removed it): the list alone. 4: paused, the same. 5: a new member, not listed yet, running. 6: the same, its pod being restarted under its own StatefulSet. 7: a new
    // member not listed yet, its pod saying no owner while a StatefulSet of the name is there. 8: a pod orphaned and running, its StatefulSet made again.
    for (const p of [pod(1), pod(2, { owner: 'sts-old', deleting: long() }), pod(3, { deleting: long() }), pod(4, { deleting: long() }), pod(5), pod(6, { deleting: long() }), pod(7, { owner: null, deleting: long() }), pod(8, { owner: 'sts-old' })]) k.put(p)
    for (const id of [1, 2, 5, 6, 7, 8]) k.put(sts(id))
    await sweep(k, [member(1), member(2, 'Activating'), member(3), member(4, 'Pause')])
    expect(left(k)).toEqual(names(1, 2, 3, 4, 5, 6, 7, 8))
    expect(k.calls.filter((c) => c.startsWith('DELETE'))).toEqual([])
  })

  test('a StatefulSet that cannot be read decides nothing', async () => {
    const k = new FakeKube()
    k.put(pod(4, { deleting: long() }))
    for (const status of [403, 500]) {
      k.forced.set(`GET /apis/apps/v1/namespaces/${NS}/statefulsets/safekeeper-w4`, { status, json: {} })
      await sweep(k, [])
      expect(left(k)).toEqual(names(4))
    }
  })

  test('the delete is of the very pod that was read: one made again under the name meanwhile stays', async () => {
    const k = new FakeKube()
    k.put(pod(4, { deleting: long() }))
    await sweep(k, [], (m, path, body) => {
      if (m === 'DELETE') k.put(pod(4, { uid: 'pod-4-again' }))
      return k.request(m, path, body)
    })
    expect(k.get('v1', 'pods', NS, 'safekeeper-w4-0')?.metadata.uid).toBe('pod-4-again')
  })

  test('the control layer looks for one at each safekeeper pass', () => {
    const control = controlSource()
    expect(control.slice(control.indexOf('async function skWatch'), control.indexOf('const gauges: Record'))).toContain('await removeLeftoverPods(list.json as any[])')
  })
})

// ---- an operator's retirement of a safekeeper (POST /sk/<id>/decommission), driven through the handler the route calls
// The members are played on the network: `up` are those that answer this pod, `ready` those whose pod Kubernetes shows Ready (its own machine
// asks them the same /v1/status). Every call is without force unless it says so.
describe('a retirement of a safekeeper: what it takes for a member to be lost', () => {
  let ns = '', suffix = ''
  let up = new Set<number>(), knows = new Map<number, number[]>(), retired: number[] = [], settled = 0, sets: number[] = []
  let decommission: (id: number, force?: boolean) => Promise<{ status: number; body: any }>
  let outside: typeof fetch
  const node = (id: number) => `machine-${id}`
  type Member = { id: number; up?: boolean; ready?: boolean; lost?: boolean; askedMinutesAgo?: number; markedMinutesAgo?: number; podMinutesAgo?: number; noPod?: boolean; terminating?: boolean; pending?: boolean; rebooting?: boolean }
  const ago = (minutes: number) => new Date(Date.now() - minutes * 60_000).toISOString()
  /** The members the storage controller lists, each with its pod, its machine and, `lost`, its lost-disk mark. The one timeline is on `sets`. */
  const platformOf = (members: Member[]) => {
    for (const m of members) {
      api.put({ apiVersion: 'v1', kind: 'Node', metadata: { name: node(m.id) }, status: { conditions: [{ type: 'Ready', status: m.rebooting ? 'False' : 'True' }] } })
      if (!m.noPod) api.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: `safekeeper-w${m.id}-0`, namespace: ns, creationTimestamp: ago(m.podMinutesAgo ?? 60), ...(m.terminating ? { deletionTimestamp: ago(0) } : {}) }, spec: { nodeName: node(m.id) }, status: { phase: m.pending ? 'Pending' : 'Running', conditions: [{ type: 'Ready', status: m.ready ? 'True' : 'False' }] } })
      api.put({ apiVersion: 'apps/v1', kind: 'StatefulSet', metadata: { name: `safekeeper-w${m.id}`, namespace: ns }, spec: {} })
      if (m.lost) api.put({ apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: `sk-lost-${m.id}`, namespace: ns, creationTimestamp: ago(m.markedMinutesAgo ?? 60), labels: { 'peat-sk-lost': 'true', 'peat-sk-open': 'true' } }, data: { id: String(m.id), at: ago(m.askedMinutesAgo ?? 1) } })
      if (m.up) up.add(m.id)
    }
    const listed = members.map((m) => ({ id: m.id, host: `safekeeper-w${m.id}-0${suffix}`, http_port: 7676, scheduling_policy: 'Active' }))
    globalThis.fetch = (async (url: string | URL | Request, init?: RequestInit) => {
      const u = new URL(String(url))
      const answer = (json: unknown, status = 200) => new Response(JSON.stringify(json), { status })
      const sk = /^safekeeper-w(\d+)-0\./.exec(u.hostname)
      if (sk) {
        const id = Number(sk[1])
        if (!up.has(id)) throw new Error('no answer')
        if (u.pathname === '/v1/status') return answer({ id })
        const members = knows.get(id)
        return members ? answer({ mconf: { members: members.map((x) => ({ id: x, host: `safekeeper-w${x}-0${suffix}` })) } }) : answer({}, 404)
      }
      if (u.pathname === '/control/v1/safekeeper') return answer(listed.map((x) => ({ ...x, scheduling_policy: retired.includes(x.id) ? 'Decomissioned' : 'Active' })))
      if (u.pathname.endsWith('/locate')) return answer({ sk_set: sets })
      const policy = /^\/control\/v1\/safekeeper\/(\d+)\/scheduling_policy$/.exec(u.pathname)
      if (policy && init?.method === 'POST') { retired.push(Number(policy[1])); return answer({}) }
      return answer({}, 404)
    }) as typeof fetch
  }
  beforeEach(async () => {
    ns = (await import('../src/control/config')).NS
    suffix = (await import('../src/control/config')).SK_SUFFIX
    const retire = await import('../src/control/retire')
    decommission = async (id, force = false) => {
      const log = console.log
      console.log = () => {}
      try { return await retire.decommissionMember(id, force, async () => { settled++ }) } finally { console.log = log }
    }
    outside = globalThis.fetch
    api = new FakeKube()
    api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'orders', namespace: 'peat-db' }, spec: {}, status: { tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), pgVersion: 19, phase: 'Ready', record: { mode: 'primary', root: true, parent: '', port: 15010 } } })
    ;(await import('../src/control/db-records')).forgetDbs()
    up = new Set(); knows = new Map(); retired = []; settled = 0; sets = [1, 2, 3]
  })
  afterEach(() => { globalThis.fetch = outside })
  const there = (id: number) => api.get('apps/v1', 'statefulsets', ns, `safekeeper-w${id}`) !== undefined
  const untouched = (...ids: number[]) => { expect(retired).toEqual([]); for (const id of ids) expect(there(id)).toBe(true) }

  test('two members lost their disks and the third, intact, misses one probe: refused, and the answer says Kubernetes shows it Ready', async () => {
    platformOf([{ id: 1, lost: true }, { id: 2, lost: true }, { id: 3, ready: true }])
    const r = await decommission(3)
    expect(r.status).toBe(409)
    expect(r.body.error).toContain('Kubernetes shows safekeeper 3 Ready')
    expect(r.body.error).not.toContain('force=1')
    untouched(1, 2, 3)
  })

  test('two members lost their disks and the machine of the third is rebooting: refused, it has no mark of its own', async () => {
    platformOf([{ id: 1, lost: true }, { id: 2, lost: true }, { id: 3, rebooting: true }])
    const r = await decommission(3)
    expect(r.status).toBe(409)
    expect(r.body.error).toContain('no current lost-disk mark of its own')
    untouched(1, 2, 3)
  })

  test('three healthy members and a control pod cut off from them: not one is retired, however many are asked', async () => {
    platformOf([{ id: 1, ready: true }, { id: 2, ready: true }, { id: 3, ready: true }])
    for (const id of [1, 2, 3]) {
      const r = await decommission(id)
      expect(r.status).toBe(409)
      expect(r.body.error).toContain('this control pod does not reach them')
    }
    expect(settled).toBe(0)
    untouched(1, 2, 3)
  })

  test('a mark left from a disk that was only unmounted counts for nothing while its member is Ready', async () => {
    platformOf([{ id: 1, lost: true }, { id: 2, lost: true }, { id: 3, lost: true, ready: true }])
    for (const id of [1, 3]) expect((await decommission(id)).status).toBe(409)
    untouched(1, 2, 3)
  })

  test('a mark its member has not renewed counts for nothing: the disk was mounted again, and then its machine went away', async () => {
    platformOf([{ id: 1, lost: true }, { id: 2, lost: true }, { id: 3, lost: true, askedMinutesAgo: 11, rebooting: true }])
    const r = await decommission(3)
    expect(r.status).toBe(409)
    expect(r.body.error).toContain('no current lost-disk mark of its own')
    expect(r.body.error).toContain('only for a member whose disk is known to be lost')
    for (const id of [1, 2]) expect((await decommission(id)).status).toBe(409) // the third is not shown lost either
    untouched(1, 2, 3)
  })

  test('with new members answering, a mark not renewed keeps the timeline unknown too', async () => {
    platformOf([{ id: 1, lost: true }, { id: 2, lost: true }, { id: 3, lost: true, askedMinutesAgo: 11 }, { id: 4, up: true, ready: true }])
    const r = await decommission(3)
    expect(r.body).toMatchObject({ unknown: 1, close: false })
    untouched(3)
  })

  test('a disk mounted again and its pod deleted: the mark left from the old pod counts for nothing, whether the new one waits, ends or is not there', async () => {
    for (const third of [{ podMinutesAgo: 0, pending: true }, { terminating: true }, { noPod: true }]) {
      api.objects.clear()
      platformOf([{ id: 1, lost: true }, { id: 2, lost: true }, { id: 3, lost: true, ...third }])
      const r = await decommission(3)
      expect(r.status).toBe(409)
      expect(r.body.error).toContain('no current lost-disk mark of its own')
      untouched(3)
      if ('pending' in third) expect((await decommission(1)).status).toBe(409) // the third is not shown lost by it either
    }
  })

  test('the same with new members answering: the timeline is unknown', async () => {
    platformOf([{ id: 1, lost: true }, { id: 2, lost: true }, { id: 3, lost: true, podMinutesAgo: 0 }, { id: 4, up: true, ready: true }])
    expect((await decommission(3)).body).toMatchObject({ unknown: 1, close: false })
    untouched(3)
  })

  test('a true total loss after the pods were made again: each has asked since, and is retired', async () => {
    platformOf([{ id: 1, lost: true, podMinutesAgo: 5 }, { id: 2, lost: true, podMinutesAgo: 5 }, { id: 3, lost: true, podMinutesAgo: 5 }])
    for (const id of [1, 2, 3]) expect((await decommission(id)).status).toBe(200)
  })

  test('a mark dated in the future, by a clock that was wrong, counts for nothing', async () => {
    platformOf([{ id: 1, lost: true }, { id: 2, lost: true }, { id: 3, lost: true, askedMinutesAgo: -120 }])
    expect((await decommission(3)).status).toBe(409)
    untouched(3)
  })

  test('marked lost moments ago, before its replacement is recorded: a wait, with no word of force', async () => {
    knows.set(2, [1, 2, 3])
    platformOf([{ id: 11, lost: true, markedMinutesAgo: 0 }, { id: 2, up: true, ready: true }])
    knows.set(2, [11, 2])
    sets = [11, 2]
    const r = await decommission(11)
    expect(r.status).toBe(409)
    expect(r.body.retryAfterS).toBe(30)
    expect(r.body.error).toContain('its replacement has not started')
    expect(r.body.error).not.toContain('force=1')
    untouched(11)
  })

  test('each time a member asks to start on an empty disk its mark says when', async () => {
    const { markLost } = await import('../src/control/safekeepers')
    const log = console.log
    console.log = () => {}
    try {
      await markLost(2)
      api.get('v1', 'configmaps', ns, 'sk-lost-2').data.at = '2026-01-01T00:00:00.000Z'
      await markLost(2)
    } finally { console.log = log }
    expect(Date.now() - Date.parse(api.get('v1', 'configmaps', ns, 'sk-lost-2').data.at)).toBeLessThan(60_000)
  })

  test('a true total loss with no room for new members: each is retired in turn without force, on its own mark', async () => {
    platformOf([{ id: 1, lost: true }, { id: 2, lost: true }, { id: 3, lost: true }])
    for (const id of [1, 2, 3]) expect((await decommission(id)).status).toBe(200)
    expect(retired).toEqual([1, 2, 3])
    expect([1, 2, 3].map(there)).toEqual([false, false, false])
  })

  test('a true total loss with the new members already made, as the drill runs it: the closing count lets each of the lost ones go', async () => {
    platformOf([{ id: 1, lost: true }, { id: 2, lost: true }, { id: 3, lost: true }, { id: 4, up: true, ready: true }, { id: 5, up: true, ready: true }, { id: 6, up: true, ready: true }])
    for (const id of [1, 2, 3]) expect((await decommission(id)).status).toBe(200)
    expect(retired).toEqual([1, 2, 3])
  })

  test('with new members answering, a silent member that is not marked keeps its timeline unknown, and so does a stale mark on a Ready one', async () => {
    for (const third of [{ id: 3, rebooting: true }, { id: 3, ready: true, lost: true }] as Member[]) {
      api = new FakeKube()
      api.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'orders', namespace: 'peat-db' }, spec: {}, status: { tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), pgVersion: 19, phase: 'Ready', record: { mode: 'primary', root: true, parent: '', port: 15010 } } })
      ;(await import('../src/control/db-records')).forgetDbs()
      platformOf([{ id: 1, lost: true }, { id: 2, lost: true }, third, { id: 4, up: true, ready: true }])
      const r = await decommission(3)
      expect(r.status).toBe(409)
      expect(r.body).toMatchObject({ unknown: 1, close: false })
      untouched(3)
    }
  })

  test('one lost member with the others answering: refused while the timeline still lists it, retired once it does not', async () => {
    platformOf([{ id: 1, up: true, ready: true }, { id: 2, up: true, ready: true }, { id: 3, rebooting: true }, { id: 4, up: true, ready: true }])
    knows = new Map([[1, [1, 2, 3]], [2, [1, 2, 3]]])
    const listed = await decommission(3)
    expect(listed.status).toBe(409)
    expect(listed.body).toMatchObject({ todo: 1, unknown: 0 })
    untouched(3)
    knows = new Map([[1, [1, 2, 4]], [2, [1, 2, 4]]])
    expect((await decommission(3)).status).toBe(200)
    expect(retired).toEqual([3])
  })

  test('force is a person\'s word that the disk is gone: it retires a silent member, and never one that answers', async () => {
    platformOf([{ id: 1, ready: true }, { id: 2 }, { id: 3, up: true, ready: true }])
    expect((await decommission(3, true)).status).toBe(409)
    expect((await decommission(2, true)).status).toBe(200)
    expect(retired).toEqual([2])
  })

  test('the replacement pass takes the lost mark from a member that answers again', async () => {
    const log = console.log
    console.log = () => {}
    try {
      await leader.leaderTick()
      platformOf([{ id: 1, up: true, ready: true, lost: true }, { id: 2, up: true, ready: true }, { id: 3, up: true, ready: true }])
      const { skWatch } = await import('../src/control/safekeepers')
      await skWatch()
    } finally { console.log = log }
    expect(api.get('v1', 'configmaps', ns, 'sk-lost-1')).toBeUndefined()
  })
})

// ---- a throwaway database, through the control layer
// Its history is minutes and its data goes at once when it is deleted, so what is held here first is that no other database is ever treated so: not for what its object says, not for what it was changed to,
// and not for what it is a branch of. The storage is stood in for: what it is asked to make and to remove is what is read.
describe('a throwaway database, through the control layer', () => {
  const DB = 'peat.zabaca.com/v1alpha1'
  const SHORT = { pitr_interval: '10m', gc_period: '5m', compaction_threshold: 1, image_creation_threshold: 1, image_layer_creation_check_threshold: 0 }
  const tenant = '4'.repeat(32), rootTl = '5'.repeat(32), devTl = '6'.repeat(32)
  let run: typeof import('../src/control/databases-run')
  let repoint: typeof import('../src/control/repoint-run')
  let records: typeof import('../src/control/db-records')
  let database: typeof import('../src/control/database')
  let calls: typeof import('../src/control/calls')
  let realIo: typeof import('../src/control/repoint-run')['repointIo']
  let ns = ''
  const storage = { tenants: [] as any[], timelines: [] as any[], removed: [] as string[] }
  const obj = (name: string) => api.get(DB, 'databases', 'shop', name)
  const cm = (name: string) => api.get('v1', 'configmaps', ns, name)
  const held = () => api.all('configmaps').filter((c) => c.metadata.labels?.['peat-held'] === 'true').map((c) => ({ name: c.data.name as string, days: c.data.deleteAfter === 'never' ? Infinity : (Date.parse(c.data.deleteAfter) - Date.now()) / 86_400_000 }))
  const quietly = async <T>(f: () => Promise<T>): Promise<T> => { const log = console.log; console.log = () => {}; try { return await f() } finally { console.log = log } }
  const pass = async () => {
    records.forgetDbs()
    await quietly(async () => { await run.reconcileDatabases(); for (let i = 0; i < 20_000 && repoint.repointsRunning.size; i++) await new Promise((res) => setTimeout(res, 1)) })
    records.forgetDbs()
  }
  /** A Database a person wrote, not made yet. */
  const asked = (name: string, spec: Record<string, unknown>) => api.put({ apiVersion: DB, kind: 'Database', metadata: { name, namespace: 'shop', finalizers: ['peat.zabaca.com/storage'] }, spec })
  /** A Database that is made: its object, and the platform's own record of it. `spec` and the two marks are set apart, so that they can disagree. */
  const made = (name: string, o: { spec?: Record<string, unknown>; status?: boolean; record?: boolean | 'none'; parent?: string; timeline?: string }) => {
    const timeline = o.timeline ?? rootTl, root = !o.parent
    api.put({ apiVersion: DB, kind: 'Database', metadata: { name, namespace: 'shop', finalizers: ['peat.zabaca.com/storage'] }, spec: { ...(o.parent ? { parent: o.parent } : {}), ...o.spec }, status: { tenant, timeline, pgVersion: 19, createdAt: '2026-12-01T00:00:00.000Z', phase: 'Ready', awake: false, record: { mode: 'primary', root, parent: o.parent ?? '', from: o.parent ?? '', port: root ? 15030 : 15031, ...(o.status ? { throwaway: true } : {}) } } })
    if (o.record !== 'none') api.put({ apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: `db-${name}`, namespace: ns, labels: { 'peat-record': 'true' } }, data: { tenant, timeline, parent: o.parent ?? '', from: o.parent ?? '', root: String(root), mode: 'primary', port: root ? '15030' : '15031', created: '2026-12-01T00:00:00.000Z', pg: '19', namespace: 'shop', ...(o.record ? { throwaway: 'true' } : {}) } })
  }
  const THROWAWAY = { spec: { throwaway: true }, status: true, record: true } as const
  const del = async (name: string) => { api.put({ ...obj(name), metadata: { ...obj(name).metadata, deletionTimestamp: '2026-12-26T00:00:00Z' } }); await pass() }
  beforeAll(async () => {
    run = await import('../src/control/databases-run')
    repoint = await import('../src/control/repoint-run')
    records = await import('../src/control/db-records')
    database = await import('../src/control/database')
    calls = await import('../src/control/calls')
    realIo = { ...repoint.repointIo }
    ns = (await import('../src/control/config')).NS
  })
  afterAll(() => { Object.assign(repoint.repointIo, realIo) })
  beforeEach(async () => {
    api = new FakeKube()
    Object.assign(storage, { tenants: [], timelines: [], removed: [] })
    calls.storageBusy.asked.clear()
    Object.assign(database.goneWait, { looks: 40, everyMs: 0 })
    await quietly(() => leader.leaderTick())
    globalThis.fetch = (async (url: string | URL | Request, init?: RequestInit) => {
      const u = new URL(String(url)), method = init?.method ?? 'GET', p = u.pathname
      const answer = (status: number, body: unknown) => new Response(JSON.stringify(body), { status })
      if (p.startsWith('/control/v1/tenant/')) return answer(200, { shards: [{ node_attached: 1 }] })
      if (method === 'POST' && p === '/v1/tenant') { storage.tenants.push(JSON.parse(String(init?.body))); return answer(201, {}) }
      if (method === 'POST' && /^\/v1\/tenant\/[0-9a-f]{32}\/timeline$/.test(p)) { storage.timelines.push(JSON.parse(String(init?.body))); return answer(201, {}) }
      if (method === 'GET' && /^\/v1\/tenant\/[0-9a-f]{32}\/timeline$/.test(p)) return answer(200, [])
      if (method === 'DELETE' && p.startsWith('/v1/tenant/')) { storage.removed.push(p); return answer(202, {}) }
      throw new Error(`no answer in this test for ${method} ${p}`)
    }) as unknown as typeof fetch
    const io = repoint.repointIo
    io.sleep = async () => {}
    io.stop = async () => {}
    io.start = async (d: any) => `compute-${d.name}`
  })

  describe('a normal database is never given short history', () => {
    test('one that does not say it: the storage is asked exactly what it always was, and nothing marks it', async () => {
      for (const [name, spec] of [['orders', {}], ['lake', { throwaway: false }]] as const) { asked(name, spec); await pass() }
      expect(storage.tenants.map((t) => Object.keys(t).sort())).toEqual([['checkpoint_timeout', 'new_tenant_id', 'placement_policy'], ['checkpoint_timeout', 'new_tenant_id', 'placement_policy']])
      for (const name of ['orders', 'lake']) {
        expect(obj(name).status.record.throwaway).toBeUndefined()
        expect(cm(`db-${name}`).data.throwaway).toBeUndefined()
      }
    })
    test('one that says it: its tenant is made with minutes of history, and both its status and the platform\'s record say so', async () => {
      asked('scratch', { throwaway: true })
      await pass()
      expect(storage.tenants).toEqual([expect.objectContaining({ ...SHORT, checkpoint_timeout: '60s' })])
      expect(obj('scratch').status.record.throwaway).toBe(true)
      expect(cm('db-scratch').data.throwaway).toBe('true')
    })
    test('an object changed to say it, past the API\'s rules, changes nothing: no tenant is asked anything, and no later write of its record takes the mark', async () => {
      made('orders', {})
      api.put({ ...obj('orders'), spec: { throwaway: true } })
      await pass()
      expect(storage.tenants).toEqual([])
      // a status that says it too (somebody who may write statuses) does not make the platform's record say it, whatever writes the record next
      api.put({ ...obj('orders'), status: { ...obj('orders').status, record: { ...obj('orders').status.record, throwaway: true } } })
      records.forgetDbs()
      await records.saveDb((await records.getDb('orders'))!)
      expect(cm('db-orders').data.throwaway).toBeUndefined()
      expect(obj('orders').status.record.throwaway).toBeUndefined()
      await del('orders')
      expect(storage.removed).toEqual([])
      expect(held()).toEqual([{ name: 'orders', days: expect.closeTo(7, 2) }])
    })
    test('a record written again keeps the mark it was made with', async () => {
      made('scratch', THROWAWAY)
      api.put({ ...obj('scratch'), status: { ...obj('scratch').status, record: { mode: 'primary', root: true, parent: '', from: '', port: 15030 } } })
      records.forgetDbs()
      await records.saveDb((await records.getDb('scratch'))!)
      expect(cm('db-scratch').data.throwaway).toBe('true')
      expect(obj('scratch').status.record.throwaway).toBe(true)
    })
    test('a status written again for an object that says another kind than the record is refused: nothing is taken over', async () => {
      for (const [name, spec, record] of [['orders', { throwaway: true }, false], ['scratch', {}, true]] as const) {
        asked(name, spec)
        api.put({ apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: `db-${name}`, namespace: ns, labels: { 'peat-record': 'true' } }, data: { tenant, timeline: rootTl, parent: '', from: '', root: 'true', mode: 'primary', port: '15030', created: '', pg: '19', namespace: 'shop', ...(record ? { throwaway: 'true' } : {}) } })
        await pass()
        expect(obj(name).status.tenant, name).toBeUndefined()
        expect(obj(name).status.message, name).toContain('throwaway')
      }
      expect(storage.tenants).toEqual([])
    })
    test('a claim left by a make of the other kind is not finished as this one', async () => {
      api.put({ apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: 'making-orders', namespace: ns, labels: { 'peat-making': 'true' } }, data: { namespace: 'shop', tenant, timeline: rootTl, root: 'true', mode: 'primary', parent: '', from: '' } })
      asked('orders', { throwaway: true })
      await pass()
      expect(storage.tenants).toEqual([])
      expect(obj('orders').status.phase).toBe('Failed')
    })
  })

  describe('a normal database never skips its hold', () => {
    test('only an object AND the platform\'s own record that both say throwaway have their data removed at once; with either saying otherwise, or no record, it is held', async () => {
      const cases: [string, { spec?: Record<string, unknown>; status?: boolean; record?: boolean | 'none' }][] = [
        ['neither', {}], ['spec-only', { spec: { throwaway: true } }], ['record-only', { status: true, record: true }], ['status-only', { status: true }],
        ['spec-status', { spec: { throwaway: true }, status: true }], ['no-record', { spec: { throwaway: true }, status: true, record: 'none' }],
      ]
      for (const [name, o] of cases) {
        api = new FakeKube()
        storage.removed = []
        made(name, o)
        await del(name)
        expect(storage.removed, name).toEqual([])
        expect(held(), name).toEqual([{ name, days: expect.closeTo(7, 2) }])
      }
    })
    test('a held record says throwaway only when the object\'s spec and the platform\'s record both did: the status\'s word is never taken into it', async () => {
      // (the store does not take the tenant's removal, so that a held record that is due at once is still there to read)
      const others = globalThis.fetch
      globalThis.fetch = (async (url: string | URL | Request, init?: RequestInit) => init?.method === 'DELETE' ? new Response('{}', { status: 500 }) : others(url, init)) as unknown as typeof fetch
      for (const [o, marked] of [[{ status: true }, false], [{ status: true, record: true }, false], [{ spec: { throwaway: true }, status: true }, false], [{ spec: { throwaway: true }, status: true, record: 'none' as const }, false], [THROWAWAY, true]] as const) {
        api = new FakeKube()
        made('orders', o)
        await del('orders')
        expect(cm(`held-orders-${rootTl}`).data.throwaway, JSON.stringify(o)).toBe(marked ? 'true' : undefined)
      }
    })
    test('a status wrongly marked, held, brought back and deleted again is held again', async () => {
      made('orders', { status: true })
      await del('orders')
      // (a cluster removes an object whose finalizer went; the store still has the timeline)
      await api.request('DELETE', '/apis/peat.zabaca.com/v1alpha1/namespaces/shop/databases/orders')
      const others = globalThis.fetch
      globalThis.fetch = (async (url: string | URL | Request, init?: RequestInit) => (init?.method ?? 'GET') === 'GET' && new URL(String(url)).pathname === `/v1/tenant/${tenant}/timeline` ? new Response(JSON.stringify([{ timeline_id: rootTl }])) : others(url, init)) as unknown as typeof fetch
      const { copyRecords } = await import('../src/records')
      records.forgetDbs()
      const back = await quietly(() => copyRecords(records.RECORDS, { dry: false, held: ['orders'] }))
      expect(back.restored).toEqual([`orders@${rootTl}`])
      expect(obj('orders').spec.throwaway).toBeUndefined()
      expect(cm('db-orders').data.throwaway).toBeUndefined()
      await del('orders')
      expect(storage.removed).toEqual([])
      expect(held()).toEqual([{ name: 'orders', days: expect.closeTo(7, 2) }])
    })
    test('nor into the held record of the timeline a reset leaves', async () => {
      made('orders', {})
      made('orders-dev', { status: true, parent: 'orders', timeline: devTl })
      api.put({ ...obj('orders-dev'), spec: { ...obj('orders-dev').spec, requests: { reset: 'r1' } } })
      await pass()
      expect(obj('orders-dev').status.repoint.state).toBe('done')
      expect(cm(`held-orders-dev-${devTl}`).data.throwaway).toBeUndefined()
    })
    test('a record of the same name on another tenant is no witness', async () => {
      made('scratch', THROWAWAY)
      api.put({ ...cm('db-scratch'), data: { ...cm('db-scratch').data, tenant: '7'.repeat(32) } })
      await del('scratch')
      expect(storage.removed).toEqual([])
      expect(held()[0]!.days).toBeCloseTo(7, 2)
    })
    test('a throwaway database that both say so of goes at once: the tenant is removed, nothing is held', async () => {
      made('scratch', THROWAWAY)
      await del('scratch')
      expect(storage.removed).toEqual([`/v1/tenant/${tenant}`])
      expect(held()).toEqual([])
      expect(cm('db-scratch')).toBeUndefined()
    })
    test('a throwaway root goes at once also past a timeline of its own that a reset had left and not yet removed', async () => {
      made('scratch', THROWAWAY)
      api.put({ apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: `held-scratch-dev-${devTl}`, namespace: ns, labels: { 'peat-held': 'true' } }, data: { name: 'scratch-dev', tenant, timeline: devTl, root: 'false', mode: 'primary', port: '15031', deletedAt: '2026-12-26T00:00:00Z', deleteAfter: new Date(0).toISOString(), throwaway: 'true' } })
      await del('scratch')
      expect(storage.removed).toEqual([`/v1/tenant/${tenant}/timeline/${devTl}`, `/v1/tenant/${tenant}`])
      expect(held()).toEqual([])
    })
    test('the timeline a reset leaves: a throwaway database\'s is removed at once, any other\'s is held', async () => {
      for (const throwaway of [true, false]) {
        api = new FakeKube()
        Object.assign(storage, { removed: [], timelines: [] })
        const marks = throwaway ? THROWAWAY : {}
        made('orders', marks)
        made('orders-dev', { ...marks, parent: 'orders', timeline: devTl })
        api.put({ ...obj('orders-dev'), spec: { ...obj('orders-dev').spec, requests: { reset: 'r1' } } })
        await pass()
        expect(obj('orders-dev').status.repoint.state).toBe('done')
        expect(storage.removed).toEqual(throwaway ? [`/v1/tenant/${tenant}/timeline/${devTl}`] : [])
        expect(held().map((h) => h.name)).toEqual(throwaway ? [] : ['orders-dev'])
        expect(cm('db-orders-dev').data.throwaway).toBe(throwaway ? 'true' : undefined)
      }
    })
  })

  describe('the two are never mixed', () => {
    const refused = async (name: string, spec: Record<string, unknown>, says: string) => {
      asked(name, spec)
      await pass()
      expect(obj(name).status.phase, name).toBe('Failed')
      expect(obj(name).status.message, name).toContain(says)
      expect(storage.timelines, name).toEqual([])
      expect(cm(`db-${name}`), name).toBeUndefined()
    }
    test('no throwaway branch, restore or replica of a normal database', async () => {
      made('orders', {})
      await refused('b', { parent: 'orders', throwaway: true }, 'orders is not a throwaway database')
      await refused('at', { parent: 'orders', at: '2026-12-02T00:00:00Z', throwaway: true }, 'no history')
      await refused('ro', { replicaOf: 'orders', throwaway: true }, 'no replicas')
    })
    test('nothing of a throwaway database but a branch that says it is one', async () => {
      made('scratch', THROWAWAY)
      await refused('b', { parent: 'scratch' }, 'must say so')
      await refused('at', { parent: 'scratch', at: '2026-12-02T00:00:00Z' }, 'no history')
      await refused('ro', { replicaOf: 'scratch' }, 'no replicas')
      asked('ok', { parent: 'scratch', throwaway: true })
      await pass()
      expect(cm('db-ok').data.throwaway).toBe('true')
      expect(obj('ok').status.record.throwaway).toBe(true)
      expect(storage.tenants).toEqual([])
    })
    test('a parent whose object and record disagree has no branch that says throwaway', async () => {
      for (const o of [{ spec: { throwaway: true } }, { status: true }, { status: true, record: true }, { spec: { throwaway: true }, status: true, record: 'none' as const }]) {
        api = new FakeKube()
        made('orders', o)
        await refused('b', { parent: 'orders', throwaway: true }, 'orders is not a throwaway database')
      }
    })
    // the spec, the status and the platform's record: any one of them saying throwaway may mean a tenant with minutes of history (an older release's save drops the record's mark, and later the status's)
    test('any one of the three saying throwaway refuses a normal branch, replica or restore', async () => {
      for (const o of [{ spec: { throwaway: true } }, { status: true }, { record: true }]) {
        const which = JSON.stringify(o)
        api = new FakeKube()
        storage.timelines = []
        made('scratch', o)
        await refused('b', { parent: 'scratch' }, 'must say so')
        await refused('ro', { replicaOf: 'scratch' }, 'no replicas')
        // and past the pass's own reading, where the branch and the replica are made
        records.forgetDbs()
        await expect(calls.makeBranch('scratch', 'c', undefined, 'shop'), which).rejects.toThrow('throwaway')
        records.forgetDbs()
        await expect(calls.makeReplica('scratch', 'd', 'shop'), which).rejects.toThrow('throwaway')
        api.put({ ...obj('scratch'), spec: { ...obj('scratch').spec, requests: { restore: { id: 'r1', source: 'scratch', at: '2026-12-02T00:00:00Z' } } } })
        await pass()
        expect(obj('scratch').status.repoint, which).toMatchObject({ state: 'refused' })
        expect(storage.timelines, which).toEqual([])
      }
    })
    test('no restore in place and no move to a newer Postgres', async () => {
      made('scratch', THROWAWAY)
      api.put({ ...obj('scratch'), spec: { throwaway: true, requests: { restore: { id: 'r1', source: 'scratch', at: '2026-12-02T00:00:00Z' } } } })
      await pass()
      expect(obj('scratch').status.repoint).toMatchObject({ state: 'refused' })
      api = new FakeKube()
      made('scratch', THROWAWAY)
      api.put({ ...obj('scratch'), spec: { throwaway: true, requests: { rehearseMove: '19@x' } }, status: { ...obj('scratch').status, pgVersion: 18 } })
      await pass()
      expect(obj('scratch').status.message).toContain('throwaway')
      expect(storage.timelines).toEqual([])
    })
  })

  test('the platform does not roll its compute warm (a standby is a replica, which stops the cleanup): a stale one is replaced by a restart, as before rollovers', async () => {
    const { rolloverHandles } = await import('../src/rollover')
    expect(rolloverHandles({ status: { record: { throwaway: true } } } as any)).toBe(false)
    expect(rolloverHandles({ status: { record: {} } } as any)).toBe(true)
    expect(rolloverHandles({})).toBe(true)
  })

  test('its log is looked at to trim on a shorter cycle of its own, and every other database\'s stays on the hourly one', async () => {
    const trim = await import('../src/control/wal-trim')
    made('orders', { timeline: devTl })
    const other = '8'.repeat(32), marked = '9'.repeat(32)
    made('scratch', { ...THROWAWAY })
    api.put({ ...obj('scratch'), status: { ...obj('scratch').status, tenant: other } })
    api.put({ ...cm('db-scratch'), data: { ...cm('db-scratch').data, tenant: other } })
    // a status that says it alone is not enough, as for a delete
    made('lake', { status: true })
    api.put({ ...obj('lake'), status: { ...obj('lake').status, tenant: marked } })
    const seen: string[] = []
    globalThis.fetch = (async (url: string | URL | Request) => { seen.push(String(url)); throw new Error('nothing answers') }) as unknown as typeof fetch
    const looked = async (throwaway: boolean) => { seen.length = 0; records.forgetDbs(); await quietly(() => trim.walTrimCycle(throwaway)); return [tenant, other, marked].filter((t) => seen.some((u) => u.includes(t))) }
    expect(await looked(true)).toEqual([other])
    expect(await looked(false)).toEqual([tenant, marked])
  })
})
