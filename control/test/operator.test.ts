import { beforeEach, describe, expect, test } from 'bun:test'
import { X509Certificate } from 'node:crypto'
import { ENTRIES, verifiedScope } from '../src/operator/keys'
import { CONTROL_DOWN_MS, forgetLeaseSeen, liftBudgetsOfAbsentControl, PLACEMENTS_CONFIG_MAP, reconcile } from '../src/operator/reconcile'
import { KEYS_SECRET, MANAGED_BY } from '../src/operator/render'
import { EXEC_ROLE, OPERATOR_EXEC_POLICY, OPERATOR_POLICIES, POD_PATCH_ROLE, SECRETS_ROLE, installManifests } from '../src/install/install'
import { RELEASE_IMAGES_ENV, imagesOf, parseReleaseImages, specOf, type ReleaseImages } from '../src/operator/platform'
import { FakeKube, storeSecret } from './fake-kube'
import type { StoreProbe } from '../src/operator/prereqs'

// The operator as an installer meets it: a Platform declared on a cluster of labelled machines, one pass (or a few), and what the cluster
// then holds and what the Platform's status says. The API server is the in-memory one of fake-kube.ts.

const LABEL = { 'peat.zabaca.com/machine': 'true' }
const node = (name: string, labelled = true) => ({ apiVersion: 'v1', kind: 'Node', metadata: { name, labels: labelled ? { ...LABEL, 'kubernetes.io/hostname': name } : { 'kubernetes.io/hostname': name } }, status: { conditions: [{ type: 'Ready', status: 'True' }] } })
const platform = (spec: Record<string, unknown> = {}, name = 'peat', labels: Record<string, string> = { 'example.com/instance': 'platform' }) => ({
  apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Platform', metadata: { name, labels },
  spec: { release: 'release-2026-12-01', objectStore: { endpoint: 'https://s3.example.com', bucket: 'peat-data', credentialsSecret: 'peat-store' }, ...spec },
})
const decode = (o: any, key: string) => Buffer.from(String(o.data[key]), 'base64').toString()
const env = (dep: any) => Object.fromEntries((dep.spec.template.spec.containers[0].env as any[]).filter((e) => 'value' in e).map((e) => [e.name, e.value]))

let k: FakeKube
beforeEach(() => {
  k = new FakeKube()
  for (const n of ['machine-1', 'machine-2', 'machine-3']) k.put(node(n))
  k.put(node('other-work', false))
  k.put(storeSecret())
  // the API server's own endpoint, as every cluster has it
  k.put({ apiVersion: 'discovery.k8s.io/v1', kind: 'EndpointSlice', metadata: { name: 'kubernetes', namespace: 'default' }, addressType: 'IPv4', endpoints: [{ addresses: ['192.0.2.1'] }], ports: [{ name: 'https', port: 6443, protocol: 'TCP' }] })
})
const statusOf = (name = 'peat') => k.get('peat.zabaca.com/v1alpha1', 'platforms', null, name).status

describe('a first install from one Platform', () => {
  test('every piece is made: the namespaces, the storage pinned by the rules, the control layer, the gateways, the guards', async () => {
    k.put(platform())
    const r = await reconcile(k)
    expect(r.phase).toBe('Installing')
    for (const ns of ['peat', 'peat-compute', 'peat-gateway', 'peat-db']) expect(k.get('v1', 'namespaces', null, ns)).toBeDefined()
    const ps = k.all('statefulsets').filter((s) => s.metadata.name.startsWith('pageserver-w'))
    expect(ps.map((s) => s.metadata.name).sort()).toEqual(['pageserver-w1', 'pageserver-w2'])
    const psNodes = ps.map((s) => s.spec.template.spec.nodeSelector['kubernetes.io/hostname'])
    expect(new Set(psNodes).size).toBe(2)
    const ctl = k.get('apps/v1', 'deployments', 'peat', 'storage-controller')
    const ctlNode = ctl.spec.template.spec.nodeSelector['kubernetes.io/hostname']
    expect(psNodes).not.toContain(ctlNode) // never beside a pageserver
    expect(k.get('apps/v1', 'deployments', 'peat', 'storage-broker').spec.template.spec.nodeSelector['kubernetes.io/hostname']).toBe(ctlNode)
    expect(k.get('apps/v1', 'deployments', 'peat', 'peat-control').spec.replicas).toBe(2)
    expect(k.get('apps/v1', 'deployments', 'peat-gateway', 'peat-gateway').spec.replicas).toBe(2)
    // a gateway is ready once it listens on its routes; liveness does not wait for that
    const gw = k.get('apps/v1', 'deployments', 'peat-gateway', 'peat-gateway').spec.template.spec.containers[0]
    expect([gw.readinessProbe.httpGet.path, gw.livenessProbe.httpGet.path]).toEqual(['/health?ready=1', '/health'])
    expect(k.get('v1', 'services', 'peat-gateway', 'pg-front')).toBeDefined()
    expect(k.all('validatingadmissionpolicies').map((p) => p.metadata.name).sort()).toEqual(['peat-control-computes-of-the-compute-images', 'peat-control-exec-only-psql-in-a-compute', 'peat-control-keeps-to-peat-nodes', 'peat-control-services-stay-inside', 'peat-control-statefulsets-keep-to-the-safekeeper'])
    // the machine not labelled is never used
    expect(JSON.stringify([...k.objects.values()].filter((o) => o.kind !== 'Node'))).not.toContain('other-work')
  })

  test('the safekeepers are the control layer\'s to make: it is told three members on three distinct machines', async () => {
    k.put(platform())
    await reconcile(k)
    const seed = String(env(k.get('apps/v1', 'deployments', 'peat', 'peat-control'))['SAFEKEEPER_SEED'])
    const members = seed.split(',').map((x) => x.split('='))
    expect(members.map((m) => m[0])).toEqual(['1', '2', '3'])
    expect(new Set(members.map((m) => m[1])).size).toBe(3)
    expect(k.all('statefulsets').filter((s) => s.metadata.name.startsWith('safekeeper'))).toEqual([])
  })

  test('keys none were given: made once, whole, kept in the operator\'s record and given to each piece; a second pass makes none', async () => {
    k.put(platform())
    await reconcile(k)
    const rec = k.get('v1', 'secrets', 'peat', KEYS_SECRET)
    expect(Object.keys(rec.data).sort()).toEqual([...ENTRIES].sort())
    const pub = decode(rec, 'auth_public_key.pem')
    expect(decode(k.get('v1', 'secrets', 'peat', 'peat-auth-public'), 'auth_public_key.pem')).toBe(pub)
    expect(verifiedScope(decode(k.get('v1', 'secrets', 'peat', 'peat-storcon-tokens'), 'storcon_to_pageservers.jwt'), pub)).toBe('pageserverapi')
    // clients get the authority's certificate and nothing else: no Secret of it outside the platform namespace, and its key only in peat-ca-key
    expect(new X509Certificate(k.get('v1', 'configmaps', 'peat-db', 'peat-ca').data['ca.crt']).ca).toBe(true)
    expect([...k.objects.values()].filter((o) => o.kind === 'Secret' && o.metadata.namespace !== 'peat')).toEqual([])
    expect([...k.objects.values()].filter((o) => o.kind === 'Secret' && Object.keys(o.data ?? {}).some((x) => x === 'tls.key' || x === 'ca.key')).map((o) => o.metadata.name).sort()).toEqual(['peat-ca-key', KEYS_SECRET])
    // the control layer signs databases' certificates: the authority's key reaches it in its own namespace
    expect(decode(k.get('v1', 'secrets', 'peat', 'peat-ca-key'), 'tls.key')).toContain('PRIVATE KEY')
    const before = JSON.stringify(rec.data)
    await reconcile(k)
    expect(JSON.stringify(k.get('v1', 'secrets', 'peat', KEYS_SECRET).data)).toBe(before)
  })

  test('the machines chosen are kept: a pass after a new machine is labelled moves nothing', async () => {
    k.put(platform())
    await reconcile(k)
    const placed = k.get('v1', 'configmaps', 'peat', PLACEMENTS_CONFIG_MAP).data['placements.json']
    k.put(node('machine-0'))
    await reconcile(k)
    expect(k.get('v1', 'configmaps', 'peat', PLACEMENTS_CONFIG_MAP).data['placements.json']).toBe(placed)
  })

  test('nothing the operator makes carries a label of the Platform object', async () => {
    k.put(platform({}, 'peat', { 'example.com/instance': 'platform' }))
    await reconcile(k)
    const made = [...k.objects.values()].filter((o) => o.metadata?.labels?.[MANAGED_BY] === 'peat-operator')
    expect(made.length).toBeGreaterThan(30)
    for (const o of made) expect(o.metadata.labels['example.com/instance']).toBeUndefined()
  })

  test('the status names every piece and its release, and says Ready once each is', async () => {
    k.put(platform())
    await reconcile(k)
    expect(statusOf().phase).toBe('Installing')
    expect(statusOf().survives).toBe("one machine's loss")
    for (const o of [...k.all('deployments'), ...k.all('statefulsets')]) o.status = { readyReplicas: o.spec.replicas, updatedReplicas: o.spec.replicas }
    for (const [i, m] of ['machine-1', 'machine-2', 'machine-3'].entries()) k.put({ apiVersion: 'apps/v1', kind: 'StatefulSet', metadata: { name: `safekeeper-w${i + 1}`, namespace: 'peat', labels: { 'peat-sk': 'true' } }, spec: { replicas: 1, template: { spec: { nodeSelector: { 'kubernetes.io/hostname': m }, containers: [{ image: 'ghcr.io/zabaca/peat/storage:release-2026-12-01' }] } } }, status: { readyReplicas: 1, updatedReplicas: 1 } })
    const r = await reconcile(k)
    expect(r.message).toBe('every piece is ready on release-2026-12-01')
    expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-2026-12-01' })
    expect((statusOf().pieces as any[]).length).toBe(2 + 2 + 2 + 3) // the controller and broker, two pageservers, the control layer and gateways, three safekeepers
  })

  test('the status says how many gateway ports are taken out of the range: the claims and the records, each port once', async () => {
    k.put(platform())
    await reconcile(k)
    expect(statusOf().routePorts).toEqual({ used: 0, total: 17758 })
    const claim = (port: number) => k.put({ apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: `port-${port}`, namespace: 'peat', labels: { 'peat-port': 'true' } }, data: { owner: 'x', timeline: 'b'.repeat(32) } })
    claim(15010); claim(15011)
    // one claimed and recorded, and one recorded before claims: counted once each
    for (const [name, port] of [['orders', 15011], ['old', 15012]] as const) k.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name, namespace: 'shop' }, spec: {}, status: { tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), pgVersion: 19, record: { mode: 'primary', root: true, parent: '', port } } })
    await reconcile(k)
    expect(statusOf().routePorts).toEqual({ used: 3, total: 17758 })
  })
})

describe('the status says Ready only while every piece is serving', () => {
  /** A first install made Ready: every workload ready, three safekeepers, and a pod of each pageserver on its machine. */
  const ready = async (phase = 'Ready') => {
    k.put(platform())
    await reconcile(k)
    for (const o of [...k.all('deployments'), ...k.all('statefulsets')]) o.status = { readyReplicas: o.spec.replicas, updatedReplicas: o.spec.replicas }
    for (const [i, m] of ['machine-1', 'machine-2', 'machine-3'].entries()) k.put({ apiVersion: 'apps/v1', kind: 'StatefulSet', metadata: { name: `safekeeper-w${i + 1}`, namespace: 'peat', labels: { 'peat-sk': 'true' } }, spec: { replicas: 1, selector: { matchLabels: { app: 'safekeeper', 'peat-sk-id': String(i + 1) } }, template: { spec: { nodeSelector: { 'kubernetes.io/hostname': m }, containers: [{ image: 'ghcr.io/zabaca/peat/storage:release-2026-12-01' }] } } }, status: { readyReplicas: 1, updatedReplicas: 1 } })
    const ps = k.get('apps/v1', 'statefulsets', 'peat', 'pageserver-w1')
    k.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: 'pageserver-w1-0', namespace: 'peat', labels: ps.spec.selector.matchLabels }, spec: { nodeName: 'machine-1' }, status: { phase: 'Running', conditions: [{ type: 'Ready', status: 'True' }] } })
    k.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: 'safekeeper-w2-0', namespace: 'peat', labels: { app: 'safekeeper', 'peat-sk-id': '2' } }, spec: { nodeName: 'machine-2' }, status: { phase: 'Running', conditions: [{ type: 'Ready', status: 'True' }] } })
    const r = await pass()
    expect(r.phase).toBe(phase)
    return r
  }
  // The keepers made here are not the control layer's own, so a pass that knows the platform has been Ready would start a change of their settings; the
  // passes below are of a platform that has not recorded its first Ready (nothing starts a step there), which is all that is asked of the status.
  const pass = () => { delete statusOf().firstReadyAt; return reconcile(k) }
  const machineIs = (name: string, status: string) => k.put({ ...node(name), status: { conditions: [{ type: 'Ready', status, reason: status === 'Unknown' ? 'NodeStatusUnknown' : 'KubeletNotReady' }] } })
  /** Everything but the Platform's own status, as it is stored: what an honest status must leave alone. */
  const rest = () => JSON.stringify([...k.objects.entries()].filter(([key]) => !key.includes('|platforms|') && !key.includes('|nodes|')).map(([key, v]) => [key, { ...v, metadata: { ...v.metadata, resourceVersion: undefined, generation: undefined } }]))

  test('a first install whose every piece is ready has run, though a budget was refused it: kept, or a later change would be applied as to a platform that serves nothing', async () => {
    k.forced.set('PATCH /apis/policy/v1/namespaces/peat/poddisruptionbudgets/safekeeper', { status: 403, json: { message: 'cannot patch resource "poddisruptionbudgets"' } })
    k.put(platform())
    await reconcile(k)
    expect(statusOf().firstReadyAt).toBeUndefined() // nothing serves yet
    await ready('Installing')
    expect(statusOf().firstReadyAt).toBeDefined()
  })

  test('a machine under a piece that is not Ready, or that does not report, is said and named while the pod still reads ready; it is Ready again the pass after the machine is', async () => {
    await ready()
    const before = rest()
    machineIs('machine-1', 'False')
    const r = await pass()
    expect(r.phase).toBe('Installing')
    expect(r.message).toBe('waiting for pageserver-w1 (machine machine-1 is not Ready (KubeletNotReady))')
    expect(statusOf().pieces.find((x: any) => x.name === 'pageserver-w1')).toMatchObject({ ready: false, message: 'machine machine-1 is not Ready (KubeletNotReady)' })
    machineIs('machine-1', 'Unknown')
    expect((await pass()).message).toContain('machine machine-1 is not Ready (it does not report)')
    machineIs('machine-2', 'Unknown')
    expect((await pass()).message).toContain('safekeeper-w2 (machine machine-2 is not Ready (it does not report))')
    // nothing but the status changed: a status that tells the truth starts and deletes nothing
    machineIs('machine-1', 'True'); machineIs('machine-2', 'True')
    const back = await pass()
    expect(back.phase).toBe('Ready')
    expect(rest()).toBe(before)
  })
  test('a pod on a machine whose Node object was deleted is said not to be served (its pod reads ready until Kubernetes removes it)', async () => {
    await ready()
    k.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: 'safekeeper-w2-0', namespace: 'peat', labels: { app: 'safekeeper', 'peat-sk-id': '2' } }, spec: { nodeName: 'vanished-machine' }, status: { phase: 'Running', conditions: [{ type: 'Ready', status: 'True' }] } })
    const r = await pass()
    expect(r.phase).toBe('Installing')
    expect(r.message).toContain('safekeeper-w2 (machine vanished-machine is not in the cluster any more)')
  })
  test('a keeper the control layer marked lost (it refused to start on an empty disk) is named with the reason, whether or not its pod reads ready; the mark going ends it', async () => {
    await ready()
    k.put({ apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: 'sk-lost-2', namespace: 'peat', labels: { 'peat-sk-lost': 'true', 'peat-sk-open': 'true' } }, data: { id: '2', at: '2026-12-16T10:00:00Z' } })
    const r = await pass()
    expect(r.phase).toBe('Installing')
    expect(r.message).toBe("waiting for safekeeper-w2 (it refused to start on an empty disk: its disk is lost (the control layer's mark sk-lost-2))")
    k.objects.delete([...k.objects.keys()].find((x) => x.endsWith('sk-lost-2'))!)
    expect((await pass()).phase).toBe('Ready')
    // a keeper whose machine is gone
    k.put({ apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: 'sk-nodegone-3', namespace: 'peat', labels: { 'peat-sk-nodegone': 'true' } }, data: { id: '3', machine: 'machine-3' } })
    expect((await pass()).message).toContain("safekeeper-w3 (its machine is gone from the cluster (the control layer's mark sk-nodegone-3))")
  })
  test('what is not trouble is not said: a pod that is going away on a machine that is not Ready, a pod not placed yet, a machine that still reads Ready', async () => {
    await ready()
    machineIs('machine-1', 'False')
    const old = k.get('v1', 'pods', 'peat', 'pageserver-w1-0')
    k.put({ ...old, metadata: { ...old.metadata, deletionTimestamp: '2026-12-16T10:00:00Z' } })
    expect((await pass()).phase).toBe('Ready')
    machineIs('machine-1', 'True')
    k.put({ ...old, spec: {} }) // no machine yet: its readiness is the workload's to say
    expect((await pass()).phase).toBe('Ready')
  })
  test('saying so deletes and moves nothing, and a pass over a settled platform writes the status once a minute at most', async () => {
    await ready()
    machineIs('machine-1', 'Unknown')
    const r = await pass()
    expect(r.phase).toBe('Installing')
    expect(k.calls.some((c) => c.startsWith('DELETE') && c.includes('/pods/'))).toBe(false)
  })
  test('checkedAt moves once a minute, not with each pass', async () => {
    await ready()
    const T = Date.parse('2027-02-01T12:00:00Z')
    const at = (ms: number) => { delete statusOf().firstReadyAt; return { now: () => new Date(T + ms) } }
    await reconcile(k, at(0))
    expect(statusOf().checkedAt).toBe('2027-02-01T12:00:00.000Z')
    await reconcile(k, at(10_000)); await reconcile(k, at(59_000))
    expect(statusOf().checkedAt).toBe('2027-02-01T12:00:00.000Z')
    await reconcile(k, at(61_000))
    expect(statusOf().checkedAt).toBe('2027-02-01T12:01:01.000Z')
    // a clock that went back is not waited out
    await reconcile(k, at(-3_600_000))
    expect(statusOf().checkedAt).toBe('2027-02-01T11:00:00.000Z')
  })
})

describe('a Platform made before the cache\'s ceiling was each database\'s own', () => {
  /** A first install made Ready, as the test above does. */
  const ready = async (spec: Record<string, unknown>) => {
    k.put(platform(spec))
    await reconcile(k)
    for (const o of [...k.all('deployments'), ...k.all('statefulsets')]) o.status = { readyReplicas: o.spec.replicas, updatedReplicas: o.spec.replicas }
    for (const [i, m] of ['machine-1', 'machine-2', 'machine-3'].entries()) k.put({ apiVersion: 'apps/v1', kind: 'StatefulSet', metadata: { name: `safekeeper-w${i + 1}`, namespace: 'peat', labels: { 'peat-sk': 'true' } }, spec: { replicas: 1, template: { spec: { nodeSelector: { 'kubernetes.io/hostname': m }, containers: [{ image: 'ghcr.io/zabaca/peat/storage:release-2026-12-01' }] } } }, status: { readyReplicas: 1, updatedReplicas: 1 } })
    return reconcile(k)
  }
  test('a stored computes.cache is not handed to the control layer and the status says it is not read, naming the bound', async () => {
    const r = await ready({ computes: { cache: '1Gi' } })
    expect(r.message).toContain('every piece is ready on release-2026-12-01')
    expect(r.message).toContain('computes.cache (1Gi) is not read any more, only 0 (the cache off) is')
    expect(r.message).toContain('computes.cacheMax')
    expect(env(k.get('apps/v1', 'deployments', 'peat', 'peat-control'))['COMPUTE_CACHE']).toBeUndefined()
  })
  test('computes.cache at 0 turns the cache off and is no stale value; none at all says nothing', async () => {
    const off = await ready({ computes: { cache: '0' } })
    expect(off.message).toBe('every piece is ready on release-2026-12-01')
    expect(env(k.get('apps/v1', 'deployments', 'peat', 'peat-control'))['COMPUTE_CACHE']).toBe('0')
  })
  test('a Platform that sets no cache says nothing of it', async () => {
    const r = await ready({})
    expect(r.message).toBe('every piece is ready on release-2026-12-01')
  })
})

describe('a Platform made before a stale compute was rolled as soon as it is seen', () => {
  const ready = async (spec: Record<string, unknown>) => {
    k.put(platform(spec))
    await reconcile(k)
    for (const o of [...k.all('deployments'), ...k.all('statefulsets')]) o.status = { readyReplicas: o.spec.replicas, updatedReplicas: o.spec.replicas }
    for (const [i, m] of ['machine-1', 'machine-2', 'machine-3'].entries()) k.put({ apiVersion: 'apps/v1', kind: 'StatefulSet', metadata: { name: `safekeeper-w${i + 1}`, namespace: 'peat', labels: { 'peat-sk': 'true' } }, spec: { replicas: 1, template: { spec: { nodeSelector: { 'kubernetes.io/hostname': m } } } }, status: { readyReplicas: 1 } })
    return reconcile(k)
  }
  test('a stored staleAfter of 24h (the old default, which cannot be told from a wait chosen) is kept and the status says what it is and what the default is now', async () => {
    const r = await ready({ computes: { rollover: { staleAfter: '24h' } } })
    expect(r.message).toContain('every piece is ready on release-2026-12-01')
    expect(r.message).toContain('computes.rollover.staleAfter is 24h')
    expect(r.message).toContain('0s (the default now) rolls it at once')
    expect(env(k.get('apps/v1', 'deployments', 'peat', 'peat-control'))['ROLLOVER_STALE_AFTER']).toBe('24h')
  })
  test('24h written as 1440m is the same wait and is said the same', async () => {
    expect((await ready({ computes: { rollover: { staleAfter: '1440m' } } })).message).toContain('computes.rollover.staleAfter is 1440m')
  })
  test('a Platform that names nothing says nothing of it', async () => {
    expect((await ready({})).message).toBe('every piece is ready on release-2026-12-01')
  })
  test('with restart hours the wait is not read, so nothing is said', async () => {
    const r = await ready({ computes: { rollover: { staleAfter: '24h' } }, upgrades: { restartHours: [{ start: '02:00', end: '04:00', timeZone: 'UTC' }] } })
    expect(r.message).toBe('every piece is ready on release-2026-12-01')
  })
})

describe('what the operator refuses or leaves alone', () => {
  test('an object of a piece\'s name that it did not make is left as it is and named in the status', async () => {
    k.put({ apiVersion: 'apps/v1', kind: 'Deployment', metadata: { name: 'storage-broker', namespace: 'peat' }, spec: { replicas: 1, template: { spec: { containers: [{ image: 'someone-else' }] } } } })
    k.put(platform())
    const r = await reconcile(k)
    expect(k.get('apps/v1', 'deployments', 'peat', 'storage-broker').spec.template.spec.containers[0].image).toBe('someone-else')
    expect(r.refused[0]).toContain('Deployment/peat/storage-broker exists and was not made by the operator')
    expect(statusOf().phase).toBe('Installing')
  })
  test('a Platform that is not valid is refused with every fault, and nothing is made', async () => {
    k.put(platform({ spread: 'zones', safekeepers: { count: 4 } }))
    const r = await reconcile(k)
    expect(r.phase).toBe('Failed')
    expect(r.message).toContain('spread: is one of machines, none')
    expect(r.message).toContain('safekeepers.count: is one of 3, 5')
    expect(k.all('deployments')).toEqual([])
  })
  test('spread machines with two machines: refused with the rule, nothing made', async () => {
    k.objects.delete([...k.objects.keys()].find((x) => x.endsWith('|machine-3'))!)
    k.put(platform())
    const r = await reconcile(k)
    expect(r.phase).toBe('Failed')
    expect(r.message).toContain('the controller needs a machine with no pageserver')
    expect(k.all('deployments')).toEqual([])
  })
  test('a second Platform is refused: a cluster holds one', async () => {
    k.put(platform())
    k.put(platform({}, 'another'))
    await reconcile(k)
    expect(statusOf('another')).toMatchObject({ phase: 'Failed', message: 'a cluster holds one platform: peat is the one acted on' })
  })
  test('suspend: nothing is changed', async () => {
    k.put(platform({ suspend: true }))
    const r = await reconcile(k)
    expect(r.phase).toBe('Suspended')
    expect(k.all('deployments')).toEqual([])
  })
  test('a pageserver count lowered is refused: a pageserver holds data', async () => {
    k.put(platform({ pageservers: { count: 2 } }))
    await reconcile(k)
    k.put(platform({ pageservers: { count: 1 } }))
    const r = await reconcile(k)
    expect(r.phase).toBe('Failed')
    expect(r.message).toContain('pageservers.count: 1 is fewer than the 2')
    expect(k.get('apps/v1', 'statefulsets', 'peat', 'pageserver-w2')).toBeDefined()
  })
})

describe('the review\'s rules', () => {
  test('spread none: one pageserver by default, two refused', async () => {
    for (const n of ['machine-2', 'machine-3']) k.objects.delete([...k.objects.keys()].find((x) => x.endsWith(`|${n}`))!)
    k.put(platform({ spread: 'none' }))
    await reconcile(k)
    expect(k.all('statefulsets').filter((x) => x.metadata.name.startsWith('pageserver')).map((x) => x.metadata.name)).toEqual(['pageserver-w1'])
    k.put(platform({ spread: 'none', pageservers: { count: 2 } }, 'peat'))
    expect((await reconcile(k)).message).toContain('spread none runs one pageserver, not 2')
  })
  test('the first safekeepers go to machines of distinct zones; too few zones are refused with the rule', async () => {
    const zone = (n: string, z: string) => { const o = k.get('v1', 'nodes', null, n); o.metadata.labels['topology.kubernetes.io/zone'] = z }
    zone('machine-1', 'a'); zone('machine-2', 'a'); zone('machine-3', 'b')
    k.put(platform({ safekeepers: { zoneLabel: 'topology.kubernetes.io/zone' } }))
    const r = await reconcile(k)
    expect(r.phase).toBe('Failed')
    expect(r.message).toContain('3 safekeepers need 3 zones of topology.kubernetes.io/zone, and their machines are in 2')
  })
  test('a release is reported as stamped on each piece, also when its images are pinned by digest', async () => {
    k.put(platform({ images: { storage: 'ghcr.io/zabaca/peat/storage@sha256:' + 'a'.repeat(64), control: 'ghcr.io/zabaca/peat/control@sha256:' + 'b'.repeat(64) } }))
    await reconcile(k)
    expect((statusOf().pieces as any[]).find((x) => x.name === 'storage-controller').release).toBe('release-2026-12-01')
    expect(k.get('apps/v1', 'deployments', 'peat', 'peat-control').metadata.annotations['peat.zabaca.com/release']).toBe('release-2026-12-01')
  })
  test('records kubernetes, the question whether the record kinds are served refused: said as a refusal, not as a cluster without them', async () => {
    k.forced.set('GET /apis/storagecontroller.peat.zabaca.com/v1alpha1', { status: 403, json: { message: 'forbidden: User "operator" cannot get path' } })
    k.put(platform({ controller: { records: 'kubernetes' } }))
    const r = await reconcile(k)
    expect(r.phase).toBe('Failed')
    expect(r.message).toContain('the API server refused the operator')
    expect(r.message).not.toContain('does not serve')
  })

  test('records kubernetes on a cluster that does not serve the record kinds: refused with why', async () => {
    k.forced.set('GET /apis/storagecontroller.peat.zabaca.com/v1alpha1', { status: 404, json: {} })
    k.put(platform())
    const r = await reconcile(k)
    expect(r.phase).toBe('Failed')
    expect(r.message).toContain("needs the storage controller's record kinds")
    expect(k.all('deployments')).toEqual([])
  })
  test('the namespaces: one of the cluster\'s own refused; once recorded, a change refused', async () => {
    k.put(platform({ namespaces: { platform: 'kube-system' } }))
    expect((await reconcile(k)).message).toContain("namespaces.platform: kube-system is the cluster's own")
    k.put(platform())
    await reconcile(k)
    const o = k.get('peat.zabaca.com/v1alpha1', 'platforms', null, 'peat')
    o.spec = { ...o.spec, namespaces: { platform: 'elsewhere' } }
    expect((await reconcile(k)).message).toContain('the namespaces cannot change')
  })
})

describe('a given authority, and an issuer', () => {
  // the issuer the tests name, as cert-manager has it
  beforeEach(() => { k.put({ apiVersion: 'cert-manager.io/v1', kind: 'ClusterIssuer', metadata: { name: 'corp-ca' }, spec: {} }) })
  test('keys.caSecret is read from the platform namespace, and peat-ca carries its certificate', async () => {
    const { newCa } = await import('../src/operator/keys')
    const ca = newCa()
    k.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'my-ca', namespace: 'peat' }, data: { 'tls.crt': Buffer.from(ca.certPem).toString('base64'), 'tls.key': Buffer.from(ca.keyPem).toString('base64') } })
    k.put(platform({ keys: { caSecret: 'my-ca' } }))
    await reconcile(k)
    expect(k.get('v1', 'configmaps', 'peat-db', 'peat-ca').data['ca.crt']).toBe(ca.certPem)
  })
  const caSecret = (cert: string, key: string, name = 'my-ca') => k.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name, namespace: 'peat' }, data: { 'tls.crt': Buffer.from(cert).toString('base64'), 'tls.key': Buffer.from(key).toString('base64') } })
  test('an authority of any name or key kind is taken: it signs, and peat-ca carries its certificate', async () => {
    const { newCa } = await import('../src/operator/keys')
    for (const shape of [{ commonName: 'Example Corp Root', organization: 'Example Corp' }, { key: 'rsa' as const }, { commonName: 'Example P-384 CA', key: 'p384' as const }]) {
      const ca = newCa(new Date(), 3650, shape)
      caSecret(ca.certPem, ca.keyPem)
      k.put(platform({ keys: { caSecret: 'my-ca' } }))
      const r = await reconcile(k)
      expect(r.message).not.toContain('keys.caSecret')
      expect(k.get('v1', 'configmaps', 'peat-db', 'peat-ca').data['ca.crt']).toBe(ca.certPem)
    }
  })
  test('an authority that cannot sign is refused with keys.caSecret in the message, never a Ready platform; nothing is kept from it', async () => {
    const { newCa } = await import('../src/operator/keys')
    const { generateKeyPairSync } = await import('node:crypto')
    const good = newCa(new Date('2026-01-01T00:00:00Z'))
    const leaf = (await import('../src/operator/keys')).newLeaf(good, ['orders.peat-db.svc'])
    const edKey = generateKeyPairSync('ed25519').privateKey.export({ format: 'pem', type: 'pkcs8' }) as string
    const refusals: [string, string, string, string][] = [
      ['a key that is not its certificate\'s', good.certPem, newCa().keyPem, 'tls.key is not the key of tls.crt'],
      ['a certificate that is not an authority', leaf.certPem, leaf.keyPem, 'is not a certificate authority'],
      ['an expired authority', newCa(new Date('2020-01-01T00:00:00Z'), 30).certPem, newCa().keyPem, 'tls.crt has expired'],
      ['a key kind that cannot sign here', good.certPem, edKey, 'ed25519'],
      ['text that is no certificate', 'junk', good.keyPem, 'tls.crt is not a certificate'],
    ]
    k.put(platform({ keys: { caSecret: 'my-ca' } }))
    for (const [what, cert, key, said] of refusals) {
      caSecret(cert, key)
      const r = await reconcile(k)
      expect([what, r.phase]).toEqual([what, 'Failed'])
      expect(r.message).toContain('keys.caSecret')
      expect(r.message).toContain(said)
      expect(statusOf().phase).toBe('Failed')
    }
    expect(k.get('v1', 'secrets', 'peat', KEYS_SECRET)).toBeUndefined()
    // no Secret at all, or one without the pair: said in the status, as a failed pass says it
    k.objects.delete([...k.objects.keys()].find((x) => x.includes('secrets') && x.endsWith('my-ca'))!)
    expect((await reconcile(k)).message).toContain('keys.caSecret: peat/my-ca does not exist')
    k.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'my-ca', namespace: 'peat' }, data: { 'tls.crt': Buffer.from(good.certPem).toString('base64') } })
    expect((await reconcile(k)).message).toContain('keys.caSecret: peat/my-ca holds no tls.crt and tls.key')
  })
  test('with an issuer and no authority named, no peat-ca is published (the platform\'s own would sign nothing)', async () => {
    k.put(platform({ certificates: { issuer: { name: 'corp-ca', kind: 'ClusterIssuer' } } }))
    await reconcile(k)
    expect(k.get('v1', 'configmaps', 'peat-db', 'peat-ca')).toBeUndefined()
  })
  test('with an issuer, keys.caSecret needs the issuer\'s certificate alone: peat-ca carries it, and its key is never kept', async () => {
    const { newCa } = await import('../src/operator/keys')
    const issuer = newCa()
    k.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'corp-ca', namespace: 'peat' }, data: { 'ca.crt': Buffer.from(issuer.certPem).toString('base64') } })
    k.put(platform({ certificates: { issuer: { name: 'corp-ca', kind: 'ClusterIssuer' } }, keys: { caSecret: 'corp-ca' } }))
    const r = await reconcile(k)
    expect(r.phase).not.toBe('Failed')
    expect(k.get('v1', 'configmaps', 'peat-db', 'peat-ca').data['ca.crt']).toBe(issuer.certPem)
    const kept = k.get('v1', 'secrets', 'peat', KEYS_SECRET).data
    expect(Buffer.from(kept['ca.crt'], 'base64').toString()).not.toBe(issuer.certPem) // the operator's own, which signs nothing here
    // given the key too: refused, and the key is copied nowhere
    k.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'corp-ca', namespace: 'peat' }, data: { 'tls.crt': Buffer.from(issuer.certPem).toString('base64'), 'tls.key': Buffer.from(issuer.keyPem).toString('base64') } })
    const refused = await reconcile(k)
    expect(refused.phase).toBe('Failed')
    expect(refused.message).toContain("holds tls.key; with certificates.issuer give the issuer's certificate alone")
    // an issuer's certificate in its last 30 days: the status says so
    const soon = newCa(new Date(), 10)
    k.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'corp-ca', namespace: 'peat' }, data: { 'ca.crt': Buffer.from(soon.certPem).toString('base64') } })
    expect((await reconcile(k)).message).toContain("keys.caSecret: the issuer's certificate expires on")
    expect([...k.objects.values()].filter((o) => o.kind === 'Secret' && o.metadata.name !== 'corp-ca' && Object.values(o.data ?? {}).some((v: any) => Buffer.from(v, 'base64').toString() === issuer.keyPem))).toEqual([])
  })
})

describe('what is the operator\'s: its record of the objects it made, never a label', () => {
  test('an object with the operator\'s labels that it did not make is neither applied over nor deleted, here or in another namespace', async () => {
    const labels = { [MANAGED_BY]: 'peat-operator', 'peat.zabaca.com/platform': 'peat' }
    k.put({ apiVersion: 'apps/v1', kind: 'Deployment', metadata: { name: 'storage-broker', namespace: 'peat', labels }, spec: { replicas: 1, template: { spec: { containers: [{ image: 'someone-else' }] } } } })
    k.put({ apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: 'peat-ca', namespace: 'shop', labels }, data: { 'ca.crt': 'a copy' } })
    k.put({ apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: 'stale', namespace: 'peat', labels }, data: {} })
    k.put(platform())
    const r = await reconcile(k)
    expect(k.get('apps/v1', 'deployments', 'peat', 'storage-broker').spec.template.spec.containers[0].image).toBe('someone-else')
    expect(r.refused[0]).toContain('Deployment/peat/storage-broker exists and was not made by the operator')
    expect(k.get('v1', 'configmaps', 'shop', 'peat-ca').data['ca.crt']).toBe('a copy')
    expect(k.get('v1', 'configmaps', 'peat', 'stale')).toBeDefined()
    expect(r.pruned).toBe(0)
  })
  const record = () => k.get('v1', 'configmaps', 'peat-system', 'peat-owned').data as Record<string, string>
  test('the record, in the operator\'s own namespace, names each object made by its UID', async () => {
    k.put(platform())
    await reconcile(k)
    const ctl = k.get('apps/v1', 'deployments', 'peat', 'storage-controller')
    expect(record()['Deployment.peat.storage-controller']).toBe(`uid:${ctl.metadata.uid}`)
    expect(Object.keys(record()).length).toBeGreaterThan(30)
    expect(k.get('v1', 'configmaps', 'peat', 'peat-owned')).toBeUndefined()
  })
  test('a pass that fails half way loses nothing it made: the next owns all of it', async () => {
    k.put(platform())
    k.forcedOnce.set('PATCH /apis/apps/v1/namespaces/peat-gateway/deployments/peat-gateway', { status: 500, json: { message: 'injected' } })
    await expect(reconcile(k)).rejects.toThrow('injected')
    const r = await reconcile(k)
    expect(r.refused).toEqual([])
    expect(k.get('apps/v1', 'deployments', 'peat-gateway', 'peat-gateway')).toBeDefined()
  })
  test('a pass that dies between the create and the record: the object is found by its nonce and recorded', async () => {
    k.put(platform())
    await reconcile(k)
    const cm = k.get('v1', 'configmaps', 'peat-system', 'peat-owned')
    const live = k.get('apps/v1', 'deployments', 'peat', 'storage-broker')
    cm.data['Deployment.peat.storage-broker'] = 'nonce:abc123'
    live.metadata.annotations = { ...live.metadata.annotations, 'peat.zabaca.com/owner-nonce': 'abc123' }
    const r = await reconcile(k)
    expect(r.refused).toEqual([])
    expect(record()['Deployment.peat.storage-broker']).toBe(`uid:${live.metadata.uid}`)
  })
  test('a record that cannot be read stops the pass and is never overwritten', async () => {
    k.put(platform())
    await reconcile(k)
    const before = { ...record() }
    k.forced.set('GET /api/v1/namespaces/peat-system/configmaps/peat-owned', { status: 500, json: { message: 'down' } })
    await expect(reconcile(k)).rejects.toThrow('read the record')
    k.forced.clear()
    k.get('v1', 'configmaps', 'peat-system', 'peat-owned').data['Job.peat.x'] = 'not a value'
    await expect(reconcile(k)).rejects.toThrow('cannot read')
    delete k.get('v1', 'configmaps', 'peat-system', 'peat-owned').data['Job.peat.x']
    expect(record()).toEqual(before)
  })
  test('cleanup deletes only the very object recorded (a UID precondition), and a cluster-scoped one only with the operator\'s labels', async () => {
    k.put(platform({ safekeepers: { outside: { machines: ['outside-1'] } } }))
    await reconcile(k)
    // the Job made again by someone else under the same name: the record's UID is not its UID
    const job = k.get('batch/v1', 'jobs', 'peat', 'keeper-prep')
    job.metadata.uid = 'someone-elses'
    // and a cluster-scoped object the record names, no longer rendered, without the operator's labels
    const cr = k.put({ apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'ClusterRole', metadata: { name: 'leftover' }, rules: [] })
    k.get('v1', 'configmaps', 'peat-system', 'peat-owned').data['ClusterRole..leftover'] = `uid:${cr.metadata.uid}`
    k.put(platform())
    const r = await reconcile(k)
    expect(k.get('batch/v1', 'jobs', 'peat', 'keeper-prep')).toBeDefined()
    expect(k.get('rbac.authorization.k8s.io/v1', 'clusterroles', null, 'leftover')).toBeDefined()
    expect(r.pruned).toBe(0)
    // with the operator's labels it is the operator's to remove
    k.get('rbac.authorization.k8s.io/v1', 'clusterroles', null, 'leftover').metadata.labels = { [MANAGED_BY]: 'peat-operator', 'peat.zabaca.com/platform': 'peat' }
    expect((await reconcile(k)).pruned).toBe(1)
    expect(k.get('rbac.authorization.k8s.io/v1', 'clusterroles', null, 'leftover')).toBeUndefined()
  })
  test('the API server refuses a delete whose UID does not match (the fake honours the precondition)', async () => {
    k.put({ apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: 'x', namespace: 'peat' }, data: {} })
    expect((await k.request('DELETE', '/api/v1/namespaces/peat/configmaps/x', { preconditions: { uid: 'other' } })).status).toBe(409)
    expect(k.get('v1', 'configmaps', 'peat', 'x')).toBeDefined()
  })
  test('an object someone else makes between the read and the apply is not recorded; an answer without a UID records nothing', async () => {
    k.put(platform())
    const path = '/apis/apps/v1/namespaces/peat/deployments/storage-broker'
    // the read finds nothing; by the apply someone has made it (the apply answers 200, not 201)
    k.forcedOnce.set(`GET ${path}`, { status: 404, json: { message: 'not found' } })
    k.put({ apiVersion: 'apps/v1', kind: 'Deployment', metadata: { name: 'storage-broker', namespace: 'peat' }, spec: { template: { spec: { containers: [{ image: 'someone-else' }] } } } })
    const r = await reconcile(k)
    expect(r.refused).toContain('Deployment/peat/storage-broker was made by someone else as the operator made it: applied over once, left out of the record')
    expect(record()['Deployment.peat.storage-broker']).toBeUndefined()
    const control = 'PATCH /apis/apps/v1/namespaces/peat/deployments/peat-control'
    k.objects.delete([...k.objects.keys()].find((x) => x.endsWith('|deployments|peat-control'))!)
    delete k.get('v1', 'configmaps', 'peat-system', 'peat-owned').data['Deployment.peat.peat-control']
    k.forcedOnce.set(control, { status: 201, json: {} })
    await reconcile(k)
    expect(record()['Deployment.peat.peat-control']).toMatch(/^nonce:/)
  })
  test('a record made new while the platform\'s objects exist says so: lost, with no way back in this release but by hand; a record another pass made first is read, not taken as empty', async () => {
    k.put(platform())
    await reconcile(k)
    const before = { ...record() }
    k.objects.delete([...k.objects.keys()].find((x) => x.endsWith('|configmaps|peat-owned'))!)
    const r = await reconcile(k)
    expect(r.refused[0]).toContain('the record is lost, and this release has no way to take its objects back but by hand')
    k.put({ apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: 'peat-owned', namespace: 'peat-system' }, data: before })
    k.forcedOnce.set('GET /api/v1/namespaces/peat-system/configmaps/peat-owned', { status: 404, json: { message: 'not found' } })
    const again = await reconcile(k)
    expect(again.refused).toEqual([])
  })
  test('none of the platform\'s namespaces may be the operator\'s own', async () => {
    k.put(platform({ namespaces: { platform: 'peat-system' } }))
    expect((await reconcile(k)).message).toContain("peat-system is the operator's own namespace")
  })
})

describe('keeping it as declared', () => {
  test('what the operator made and no longer renders is removed; what it did not make never is', async () => {
    k.put(platform({ safekeepers: { outside: { machines: ['outside-1'] } } }))
    await reconcile(k)
    expect(k.get('batch/v1', 'jobs', 'peat', 'keeper-prep')).toBeDefined()
    k.put({ apiVersion: 'batch/v1', kind: 'Job', metadata: { name: 'someone-elses', namespace: 'peat' }, spec: {} })
    k.put(platform())
    const r = await reconcile(k)
    expect(r.pruned).toBe(1)
    expect(k.get('batch/v1', 'jobs', 'peat', 'keeper-prep')).toBeUndefined()
    expect(k.get('batch/v1', 'jobs', 'peat', 'someone-elses')).toBeDefined()
  })
  test('the gateways\' disruption budget is made with them and removed when one gateway is left (it is made by apply, which the operator\'s install ClusterRole allows)', async () => {
    const role = (installManifests('img') as any[]).find((x) => x.kind === 'ClusterRole' && x.metadata.name === 'peat-operator')
    const rule = (role.rules as any[]).find((x) => x.apiGroups.includes('policy') && x.resources.includes('poddisruptionbudgets'))
    for (const verb of ['get', 'list', 'create', 'patch', 'update', 'delete']) expect(rule.verbs).toContain(verb)
    k.put(platform())
    await reconcile(k)
    expect(k.get('policy/v1', 'poddisruptionbudgets', 'peat-gateway', 'peat-gateway')?.spec).toMatchObject({ maxUnavailable: 1 })
    k.put(platform({ gateways: { count: 1 } }))
    const r = await reconcile(k)
    expect(r.pruned).toBe(1)
    expect(k.get('policy/v1', 'poddisruptionbudgets', 'peat-gateway', 'peat-gateway')).toBeUndefined()
  })
  test('the safekeepers\', the pageservers\' and the control layer\'s budgets are made in the platform namespace; a count lowered to one takes its budget back', async () => {
    k.put(platform())
    await reconcile(k)
    const names = () => k.all('poddisruptionbudgets').map((b: any) => `${b.metadata.namespace}/${b.metadata.name}`).sort()
    expect(names()).toEqual(['peat-gateway/peat-gateway', 'peat/pageserver', 'peat/peat-control', 'peat/safekeeper'])
    k.put(platform({ control: { replicas: 1 } }))
    expect((await reconcile(k)).pruned).toBe(1)
    expect(names()).toEqual(['peat-gateway/peat-gateway', 'peat/pageserver', 'peat/safekeeper'])
  })
  test('a release changed before the platform was ever Ready still goes through the ordered upgrade: the pieces that run are where it starts', async () => {
    k.put(platform())
    await reconcile(k)
    // not Ready (nothing rolled out in this API server), so no release was recorded; the live pieces say what runs
    expect(k.get('peat.zabaca.com/v1alpha1', 'platforms', null, 'peat').status.release).toBeUndefined()
    k.put(platform({ release: 'release-2026-12-15' }))
    const r = await reconcile(k)
    expect(r.phase).toBe('Upgrading')
    expect(k.get('apps/v1', 'deployments', 'peat', 'peat-control').spec.template.spec.containers[0].image).toBe('ghcr.io/zabaca/peat/control:release-2026-12-01')
  })
})

describe('a right the operator\'s ClusterRole lacks', () => {
  const refusal = (verb: string, resource: string) => ({ status: 403, json: { message: `${resource} is forbidden: User "system:serviceaccount:peat-system:peat-operator" cannot ${verb} resource "${resource}"` } })
  const budgetPath = (name: string, ns = 'peat') => `/apis/policy/v1/namespaces/${ns}/poddisruptionbudgets/${name}`
  const record = () => k.get('v1', 'configmaps', 'peat-system', 'peat-owned').data as Record<string, string>
  const budgetOf = (name: string, ns = 'peat') => k.get('policy/v1', 'poddisruptionbudgets', ns, name)

  test('a budget it may not make is said in the refused list and the status, with the right; the rest of the pass goes on', async () => {
    k.put(platform())
    k.forced.set(`PATCH ${budgetPath('safekeeper')}`, refusal('patch', 'poddisruptionbudgets'))
    const r = await reconcile(k)
    expect(r.phase).toBe('Installing')
    expect(r.refused).toHaveLength(1)
    expect(r.refused[0]).toStartWith('PodDisruptionBudget/peat/safekeeper:')
    expect(r.refused[0]).toContain('cannot patch resource "poddisruptionbudgets"')
    expect(r.refused[0]).toContain('install file')
    expect(statusOf().message).toContain(r.refused[0]!)
    expect(statusOf().pieces.length).toBeGreaterThan(0)
    // what is rendered after it is still made
    expect(budgetOf('safekeeper')).toBeUndefined()
    expect(budgetOf('pageserver')).toBeDefined()
    expect(k.get('apps/v1', 'deployments', 'peat', 'peat-control')).toBeDefined()
    expect(k.get('apps/v1', 'deployments', 'peat-gateway', 'peat-gateway')).toBeDefined()
    expect(record()['PodDisruptionBudget.peat.safekeeper']).toBeUndefined()
    // the install file applied: the next pass makes it
    k.forced.clear()
    expect((await reconcile(k)).refused).toEqual([])
    expect(budgetOf('safekeeper')).toBeDefined()
  })

  test('one it made and may no longer change stays as it is and stays its own; the prune still removes what is no longer rendered, and not this', async () => {
    k.put(platform())
    await reconcile(k)
    const before = record()['PodDisruptionBudget.peat.safekeeper']
    k.forced.set(`PATCH ${budgetPath('safekeeper')}`, refusal('patch', 'poddisruptionbudgets'))
    k.put(platform({ gateways: { count: 1 } }))
    const r = await reconcile(k)
    expect(r.pruned).toBe(1)
    expect(budgetOf('peat-gateway', 'peat-gateway')).toBeUndefined()
    expect(budgetOf('safekeeper')).toBeDefined()
    expect(record()['PodDisruptionBudget.peat.safekeeper']).toBe(before!)
    // one it may not even read is left too
    k.forced.set(`GET ${budgetPath('safekeeper')}`, refusal('get', 'poddisruptionbudgets'))
    const again = await reconcile(k)
    expect(again.pruned).toBe(0)
    expect(again.refused[0]).toContain('cannot get resource')
    expect(budgetOf('safekeeper')).toBeDefined()
    expect(record()['PodDisruptionBudget.peat.safekeeper']).toBe(before!)
  })

  test('a removal it may not make is said and kept on the record; the other removals go on', async () => {
    k.put(platform({ safekeepers: { outside: { machines: ['outside-1'] } } }))
    await reconcile(k)
    k.forced.set(`DELETE ${budgetPath('peat-gateway', 'peat-gateway')}`, refusal('delete', 'poddisruptionbudgets'))
    k.put(platform({ gateways: { count: 1 }, control: { replicas: 1 } }))
    const r = await reconcile(k)
    expect(r.refused).toHaveLength(1)
    expect(r.refused[0]).toContain('cannot delete resource')
    expect(statusOf().message).toContain(r.refused[0]!)
    expect(budgetOf('peat-gateway', 'peat-gateway')).toBeDefined()
    expect(record()['PodDisruptionBudget.peat-gateway.peat-gateway']).toMatch(/^uid:/)
    // the keeper's Job and the control layer's budget
    expect(r.pruned).toBe(2)
  })

  test('a refusal that what comes after rests on (a guard, the control layer\'s Role) ends the pass there, and the status says which right', async () => {
    for (const path of [`/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicies/peat-control-keeps-to-peat-nodes`, `/apis/rbac.authorization.k8s.io/v1/namespaces/peat/roles/peat-control`]) {
      k.forced.clear()
      k.forced.set(`PATCH ${path}`, refusal('patch', 'the-resource'))
      k.put(platform())
      const r = await reconcile(k)
      expect(r.phase).toBe('Failed')
      expect(statusOf().message).toContain('cannot patch resource "the-resource"')
      expect(statusOf().message).toContain('install file')
      // the control layer is not started without it
      expect(k.get('apps/v1', 'deployments', 'peat', 'peat-control')).toBeUndefined()
    }
  })
})

describe('a refusal in a database\'s namespace, and one in the pass\'s own writes', () => {
  const refused = (message: string) => ({ status: 403, json: { message } })
  const terminating = refused('configmaps "peat-ca" is forbidden: unable to create new content in namespace shop because it is being terminated')
  const database = (ns: string, name: string) => ({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name, namespace: ns }, spec: {},
    status: { tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), pgVersion: 19, phase: 'Creating', record: { mode: 'primary', root: true, parent: '', port: 15010 } } })
  const statusIn = (ns: string, name: string) => k.get('peat.zabaca.com/v1alpha1', 'databases', ns, name).status
  /** A platform installed, then two databases made, each in a namespace of its own. */
  const two = async () => {
    k.put(platform())
    await reconcile(k)
    for (const [ns, name] of [['shop', 'orders'], ['work', 'tasks']] as const) {
      k.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: `db-${name}-login`, namespace: 'peat' }, data: { password: Buffer.from('s3cret').toString('base64') } })
      k.put(database(ns, name))
    }
  }

  test('a peat-ca somebody else made is the database\'s certificate while it holds the platform\'s own: named, and taken back once it holds another', async () => {
    await two()
    const own = k.get('v1', 'configmaps', 'peat-db', 'peat-ca').data['ca.crt'] as string
    k.put({ apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: 'peat-ca', namespace: 'shop' }, data: { 'ca.crt': own } })
    const r = await reconcile(k)
    // still theirs, and said: only what the database's status says of it differs
    expect(r.refused[0]).toContain('ConfigMap/shop/peat-ca exists and was not made by the operator')
    expect(statusIn('shop', 'orders')).toMatchObject({ phase: 'Ready', loginSecret: 'orders-login', caConfigMap: 'peat-ca' })
    k.get('v1', 'configmaps', 'shop', 'peat-ca').data = { 'ca.crt': 'another authority' }
    await reconcile(k)
    expect(statusIn('shop', 'orders').caConfigMap).toBeUndefined()
  })

  test('peat-ca refused in one namespace is said, and the pass goes on: the other namespace gets its copies, the prune runs, and that database is not told it has a certificate', async () => {
    await two()
    k.forced.set('PATCH /api/v1/namespaces/shop/configmaps/peat-ca', terminating)
    k.put(platform({ gateways: { count: 1 } }))
    const r = await reconcile(k)
    expect(r.phase).toBe('Installing')
    expect(r.refused).toHaveLength(1)
    expect(r.refused[0]).toStartWith('ConfigMap/shop/peat-ca:')
    expect(r.refused[0]).toContain('being terminated')
    expect(r.refused[0]).not.toContain('install file')
    expect(statusOf().message).toContain(r.refused[0]!)
    expect(r.pruned).toBe(1)
    expect(k.get('policy/v1', 'poddisruptionbudgets', 'peat-gateway', 'peat-gateway')).toBeUndefined()
    expect(k.get('v1', 'configmaps', 'work', 'peat-ca')).toBeDefined()
    expect(statusIn('work', 'tasks')).toMatchObject({ phase: 'Ready', loginSecret: 'tasks-login', caConfigMap: 'peat-ca' })
    expect(statusIn('shop', 'orders').phase).toBe('Creating')
    expect(statusIn('shop', 'orders').caConfigMap).toBeUndefined()
    expect((k.get('v1', 'configmaps', 'peat-system', 'peat-owned').data as Record<string, string>)['ConfigMap.shop.peat-ca']).toBeUndefined()
    k.forced.clear()
    expect((await reconcile(k)).refused).toEqual([])
    expect(statusIn('shop', 'orders')).toMatchObject({ phase: 'Ready', loginSecret: 'orders-login', caConfigMap: 'peat-ca' })
  })

  test('a login a namespace\'s quota refuses is said, and that database is not told it has one', async () => {
    await two()
    k.forced.set('PATCH /api/v1/namespaces/shop/secrets/orders-login', refused('secrets "orders-login" is forbidden: exceeded quota: few'))
    const r = await reconcile(k)
    expect(r.phase).toBe('Installing')
    expect(r.refused[0]).toStartWith('Secret/shop/orders-login:')
    expect(statusIn('shop', 'orders').loginSecret).toBeUndefined()
    expect(statusIn('work', 'tasks').loginSecret).toBe('tasks-login')
  })

  test('the pooled address it may not take out of a login is said too, and the pass goes on', async () => {
    await two()
    await reconcile(k)
    k.forced.set('PATCH /api/v1/namespaces/shop/secrets/orders-login', refused('cannot patch resource "secrets"'))
    k.put(platform({ gateways: { pooler: { enabled: false } } }))
    const r = await reconcile(k)
    expect(r.phase).not.toBe('Failed')
    expect(r.refused[0]).toStartWith('Secret/shop/orders-login:')
  })

  const record = () => k.get('v1', 'configmaps', 'peat-system', 'peat-owned').data as Record<string, string>
  /** The record as the API server has one grown too large: it takes no new entry, and takes a smaller one. */
  const full = () => {
    const room = Object.keys(record()).length
    const request = k.request.bind(k)
    k.request = async (method, path, body, type) => {
      const added = method === 'PATCH' && path.endsWith('/configmaps/peat-owned') && Object.entries((body as any).data as Record<string, unknown>).some(([key, v]) => v !== null && !(key in record()))
      return added && Object.keys(record()).length >= room ? { status: 500, json: { message: 'etcdserver: request is too large' } } : request(method, path, body, type)
    }
  }
  /** A database deleted, and what Kubernetes removes with it (its owner references). */
  const gone = async (ns: string, name: string, certificateToo = true) => {
    await k.request('DELETE', `/apis/peat.zabaca.com/v1alpha1/namespaces/${ns}/databases/${name}`)
    await k.request('DELETE', `/api/v1/namespaces/${ns}/secrets/${name}-login`)
    if (certificateToo) await k.request('DELETE', `/api/v1/namespaces/${ns}/configmaps/peat-ca`)
  }
  const make = (ns: string, name: string) => {
    k.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: `db-${name}-login`, namespace: 'peat' }, data: { password: Buffer.from('s3cret').toString('base64') } })
    k.put(database(ns, name))
  }

  test('a record too large for a new entry: the deleted databases\' entries are dropped before anything is made, so the same pass publishes the new one', async () => {
    await two()
    make('peat-db', 'inside')
    await reconcile(k)
    full()
    make('shop', 'newer')
    // no room: each copy the record cannot take is said, and the pass goes on to its end
    const stuck = await reconcile(k)
    expect(stuck.phase).toBe('Installing')
    expect(stuck.refused.join(' ')).toContain('record Secret/shop/newer-login: 500 etcdserver: request is too large')
    expect(statusIn('shop', 'newer').loginSecret).toBeUndefined()
    // one deleted in a namespace of its own and one in the database namespace: their room is the new one's in this very pass
    await gone('work', 'tasks')
    await gone('peat-db', 'inside', false)
    const r = await reconcile(k)
    expect(r.refused).toEqual([])
    expect(statusIn('shop', 'newer')).toMatchObject({ phase: 'Ready', loginSecret: 'newer-login' })
    expect(Object.keys(record()).filter((x) => ['Secret.work.tasks-login', 'ConfigMap.work.peat-ca', 'Secret.peat-db.inside-login'].includes(x))).toEqual([])
    expect(record()['Secret.shop.orders-login']).toStartWith('uid:')
  })

  test('the entries are dropped on a pass that then stops at its making, and one of a copy still there in the database namespace stays', async () => {
    await two()
    make('peat-db', 'inside')
    make('peat-db', 'kept')
    await reconcile(k)
    await gone('work', 'tasks')
    await gone('peat-db', 'inside', false)
    // deleted, its login not yet collected
    await k.request('DELETE', '/apis/peat.zabaca.com/v1alpha1/namespaces/peat-db/databases/kept')
    k.forced.set('PATCH /apis/apps/v1/namespaces/peat-gateway/deployments/peat-gateway', { status: 500, json: { message: 'injected' } })
    k.forced.set('DELETE /api/v1/namespaces/peat-db/secrets/kept-login', { status: 500, json: { message: 'injected' } })
    await expect(reconcile(k)).rejects.toThrow('injected')
    expect(record()['Secret.work.tasks-login']).toBeUndefined()
    expect(record()['ConfigMap.work.peat-ca']).toBeUndefined()
    expect(record()['Secret.peat-db.inside-login']).toBeUndefined()
    expect(record()['Secret.peat-db.kept-login']).toStartWith('uid:')
  })

  test('copies the API server will not take are said, three by name and the rest counted, and the pass goes on; an API server that fails still ends it', async () => {
    await two()
    await reconcile(k)
    for (const n of ['a', 'b', 'c', 'd', 'e']) {
      make('shop', n)
      k.forced.set(`PATCH /api/v1/namespaces/shop/secrets/${n}-login`, { status: 422, json: { message: `Secret "${n}-login" is invalid` } })
    }
    make('work', 'last')
    const r = await reconcile(k)
    expect(r.phase).toBe('Installing')
    expect(r.refused).toHaveLength(4)
    expect(r.refused[0]).toStartWith('make Secret/shop/a-login: 422')
    expect(r.refused[3]).toBe('2 more copies were not taken')
    expect(statusIn('shop', 'a').loginSecret).toBeUndefined()
    expect(statusIn('work', 'last').loginSecret).toBe('last-login')
    k.forced.set('PATCH /api/v1/namespaces/shop/secrets/a-login', { status: 503, json: { message: 'the server is currently unable to handle the request' } })
    await expect(reconcile(k)).rejects.toThrow('503')
  })

  /** The API server's other wording for an object too large, its client of etcd giving up on the send. */
  const past = { status: 500, json: { message: 'rpc error: code = ResourceExhausted desc = trying to send message larger than max (2097366 vs. 2097152)' } }

  test('an object too large in the API server\'s other words is passed over too: said, and the database is not told of a certificate that is not there', async () => {
    await two()
    k.forced.set('PATCH /api/v1/namespaces/shop/configmaps/peat-ca', past)
    const r = await reconcile(k)
    expect(r.phase).toBe('Installing')
    expect(r.refused).toHaveLength(1)
    expect(r.refused[0]).toStartWith('make ConfigMap/shop/peat-ca: 500')
    expect(statusIn('shop', 'orders').caConfigMap).toBeUndefined()
    expect(statusIn('work', 'tasks').phase).toBe('Ready')
  })

  test('a refused update of a certificate copy that is there takes nothing from a new database of the namespace; one holding another certificate is no certificate', async () => {
    await two()
    await reconcile(k)
    k.forced.set('PATCH /api/v1/namespaces/shop/configmaps/peat-ca', past)
    make('shop', 'second')
    const r = await reconcile(k)
    expect(r.refused[0]).toStartWith('apply ConfigMap/shop/peat-ca: 500')
    expect(statusIn('shop', 'second')).toMatchObject({ phase: 'Ready', loginSecret: 'second-login', caConfigMap: 'peat-ca' })
    k.get('v1', 'configmaps', 'shop', 'peat-ca').data = { 'ca.crt': 'another authority' }
    make('shop', 'third')
    await reconcile(k)
    expect(statusIn('shop', 'third').phase).toBe('Creating')
    expect(statusIn('shop', 'third').caConfigMap).toBeUndefined()
  })

  test('a 403 on anything else the pass asks ends it Failed, naming what was asked: a list it reads, a write that is not of a rendered object', async () => {
    // in the order the pass comes to them, so that each case still finds its write to be made
    for (const [on, asked] of [['POST /api/v1/namespaces/peat/secrets', 'make the keys'], ['PATCH /api/v1/namespaces/peat/configmaps/peat-placements', 'keep the placements'], [`GET /apis/peat.zabaca.com/v1alpha1/databases`, 'list the Databases']] as const) {
      k.forced.clear()
      k.forced.set(on, refused('User "operator" cannot create resource "things"'))
      k.put(platform())
      const r = await reconcile(k)
      expect(r.phase, asked).toBe('Failed')
      expect(statusOf().message, asked).toContain(`${asked}: the API server refused the operator`)
      expect(statusOf().message, asked).toContain('install file')
      expect(r.refused.at(-1), asked).toStartWith(`${asked}:`)
    }
  })

  test('a Database\'s status it may not write is said, and the pass goes on: the other database is told', async () => {
    await two()
    k.forced.set('PATCH /apis/peat.zabaca.com/v1alpha1/namespaces/shop/databases/orders/status', refused('User "operator" cannot patch resource "databases/status"'))
    const r = await reconcile(k)
    expect(r.phase).toBe('Installing')
    expect(r.refused).toHaveLength(1)
    expect(r.refused[0]).toStartWith('write the status of Database/shop/orders:')
    expect(statusOf().message).toContain(r.refused[0]!)
    expect(statusIn('shop', 'orders').phase).toBe('Creating')
    expect(statusIn('work', 'tasks').phase).toBe('Ready')
  })

  test('a peat-ca it may not read counts as not made: that database is not told', async () => {
    await two()
    k.forced.set('GET /api/v1/namespaces/shop/configmaps/peat-ca', refused('User "operator" cannot get resource "configmaps"'))
    const r = await reconcile(k)
    expect(r.refused[0]).toStartWith('ConfigMap/shop/peat-ca:')
    expect(statusIn('shop', 'orders').loginSecret).toBeUndefined()
    expect(statusIn('shop', 'orders').phase).toBe('Creating')
    expect(statusIn('work', 'tasks').caConfigMap).toBe('peat-ca')
  })

  test('a peat-ca the operator did not make is not named as a database\'s certificate, and a name given before is taken back', async () => {
    await two()
    const theirs = (ns: string) => k.put({ apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: 'peat-ca', namespace: ns }, data: { 'ca.crt': 'another authority' } })
    theirs('shop')
    await reconcile(k)
    expect(statusIn('shop', 'orders')).toMatchObject({ phase: 'Ready', loginSecret: 'orders-login' })
    expect(statusIn('shop', 'orders').caConfigMap).toBeUndefined()
    expect(k.get('v1', 'configmaps', 'shop', 'peat-ca').data['ca.crt']).toBe('another authority')
    // one that was the operator's, replaced by a person's own
    expect(statusIn('work', 'tasks').caConfigMap).toBe('peat-ca')
    k.objects.delete([...k.objects.keys()].find((x) => x.endsWith('|work|configmaps|peat-ca'))!)
    theirs('work')
    await reconcile(k)
    expect(statusIn('work', 'tasks').caConfigMap).toBeUndefined()
    // and it is settled: the next pass writes neither status again
    k.calls.length = 0
    await reconcile(k)
    expect(k.calls.filter((c) => c.startsWith('PATCH') && c.includes('/databases/'))).toEqual([])
  })

  /** The API server, refusing (or failing) what `on` matches, from the nth such request on. */
  const answering = (on: (method: string, path: string) => boolean, answer = refused('User "operator" cannot list resource "statefulsets"'), from = 1) => {
    const request = k.request.bind(k)
    let seen = 0
    k.request = async (m: string, path: string, body?: unknown, ct?: string) => (on(m, path) && ++seen >= from ? answer : request(m, path, body, ct))
    return () => { k.request = request }
  }
  const safekeeper = () => k.put({ apiVersion: 'apps/v1', kind: 'StatefulSet', metadata: { name: 'safekeeper-w1', namespace: 'peat', labels: { 'peat-sk': 'true' } }, spec: { replicas: 1, template: { spec: { containers: [{ image: 'ghcr.io/zabaca/peat/storage:release-2026-12-01' }] } } } })
  const keepers = (m: string, path: string) => m === 'GET' && path.includes('/statefulsets?labelSelector=peat-sk')

  test('a safekeeper list it is refused is never read as none, at either place it is read: the pass ends Failed', async () => {
    for (const from of [1, 2]) {
      k.put(platform())
      await reconcile(k)
      const back = answering(keepers, undefined, from)
      const r = await reconcile(k)
      back()
      expect(r.phase, `from the ${from}. read`).toBe('Failed')
      expect(statusOf().message).toContain('list the safekeepers: the API server refused the operator')
    }
    // a list that fails any other way stops the pass too, with the status as it was
    const back = answering(keepers, { status: 500, json: { message: 'etcd is away' } })
    await expect(reconcile(k)).rejects.toThrow('list the safekeepers: 500')
    back()
  })

  test('a safekeeper\'s or a pageserver\'s pod, and the control layer\'s marks, that it may not read end the pass Failed rather than count for nothing', async () => {
    for (const [on, asked] of [['/api/v1/namespaces/peat/pods/safekeeper-w1-0', 'read the pod of safekeeper-w1'], ['/api/v1/namespaces/peat/pods/pageserver-w1-0', 'read pageserver-w1 and its pod'], ['/api/v1/namespaces/peat/configmaps?labelSelector=peat-sk-lost', "read the control layer's marks"]] as const) {
      k.put(platform())
      await reconcile(k)
      safekeeper()
      const back = answering((m, path) => m === 'GET' && path === on)
      const r = await reconcile(k)
      back()
      expect(r.phase, asked).toBe('Failed')
      expect(statusOf().message, asked).toContain(`${asked}: the API server refused the operator`)
    }
  })

  test('the count of the gateway ports it is refused is said, and the pass goes on', async () => {
    k.put(platform())
    await reconcile(k)
    answering((m, path) => m === 'GET' && path.includes('configmaps?labelSelector=peat-port'))
    const r = await reconcile(k)
    expect(r.phase).toBe('Installing')
    expect(r.refused[0]).toStartWith('count the gateway ports taken:')
    expect(statusOf().pieces.length).toBeGreaterThan(0)
  })

  test('the Platform\'s own status refused has nowhere to be said but the log: the pass throws', async () => {
    k.put(platform())
    k.forced.set('PATCH /apis/peat.zabaca.com/v1alpha1/platforms/peat/status', refused('User "operator" cannot patch resource "platforms/status"'))
    await expect(reconcile(k)).rejects.toThrow('write the status of the Platform: 403')
  })

  test('a failure of the API server that stops a pass still throws, and the Platform says it', async () => {
    k.put(platform())
    k.forced.set('POST /api/v1/namespaces/peat/secrets', { status: 500, json: { message: 'etcd is away' } })
    await expect(reconcile(k)).rejects.toThrow('make the keys: 500')
    expect(statusOf()?.phase).not.toBe('Failed') // the first may be a moment
    await expect(reconcile(k)).rejects.toThrow('make the keys: 500')
    expect(statusOf()).toMatchObject({ phase: 'Failed', message: 'the pass failed and is tried again: make the keys: 500 etcd is away' })
  })
})

describe('a move\'s exec, granted per move', () => {
  const compute = (name: string, db: string, more: Record<string, string> = {}) => ({ apiVersion: 'v1', kind: 'Pod', metadata: { name, namespace: 'peat-compute', labels: { app: 'peat-compute', compute: db, ...more } } })
  const moving = (state: string, pods: string[] | null) => ({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'orders', namespace: 'shop' }, spec: {},
    status: { tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), pgVersion: 18, phase: 'Moving', record: { mode: 'primary', root: true, parent: '', port: 15010 }, move: { from: 18, to: 19, state, target: 'mv-0123456789ab', oldDatabase: 'orders-pg18', pods } } })
  test('a Role of the move\'s own pods while it execs, another database\'s pod left out; taken back after, by a pass that stops early too', async () => {
    k.put(platform())
    await reconcile(k)
    for (const p of [compute('src-1', 'orders'), compute('tgt-1', 'mv-0123456789ab', { 'peat-move': 'target' }), compute('other-1', 'shop')]) k.put(p)
    k.put(moving('copying', ['src-1', 'tgt-1', 'other-1']))
    await reconcile(k)
    const role = k.get('rbac.authorization.k8s.io/v1', 'roles', 'peat-compute', 'peat-move-orders')
    expect(role.rules).toEqual([{ apiGroups: [''], resources: ['pods/exec'], resourceNames: ['src-1', 'tgt-1'], verbs: ['create', 'get'] }])
    expect(k.get('rbac.authorization.k8s.io/v1', 'rolebindings', 'peat-compute', 'peat-move-orders').subjects).toEqual([{ kind: 'ServiceAccount', name: 'peat-control', namespace: 'peat' }])
    // the move failed (its source still runs under the same name) and the next pass stops early: the grant goes all the same
    k.put({ ...moving('failed', ['src-1']), status: { ...moving('failed', ['src-1']).status, phase: 'Ready' } })
    k.objects.delete([...k.objects.keys()].find((x) => x.endsWith('|machine-3'))!)
    expect((await reconcile(k)).phase).toBe('Failed')
    expect(k.get('rbac.authorization.k8s.io/v1', 'roles', 'peat-compute', 'peat-move-orders')).toBeUndefined()
    expect(k.get('rbac.authorization.k8s.io/v1', 'rolebindings', 'peat-compute', 'peat-move-orders')).toBeUndefined()
  })
})

describe('a rollover\'s exec, granted while it runs', () => {
  const compute = (name: string, db: string) => ({ apiVersion: 'v1', kind: 'Pod', metadata: { name, namespace: 'peat-compute', labels: { app: 'peat-compute', compute: db } } })
  const rolling = (phase: string, pods: string[] | null) => ({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'orders', namespace: 'shop' }, spec: {},
    status: { tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), pgVersion: 18, phase: 'Ready', record: { mode: 'primary', root: true, parent: '', port: 15010 }, rollover: { id: 'r-0123456789ab', phase, oldPod: 'old-1', standbyPod: 'new-1', pods } } })
  test('a Role of the old compute and its standby while the rollover runs, no other database\'s pod; taken back when it has ended', async () => {
    k.put(platform())
    await reconcile(k)
    for (const p of [compute('old-1', 'orders'), compute('new-1', 'orders'), compute('other-1', 'shop')]) k.put(p)
    k.put(rolling('preparing', ['old-1', 'new-1', 'other-1']))
    await reconcile(k)
    const role = k.get('rbac.authorization.k8s.io/v1', 'roles', 'peat-compute', 'peat-move-orders')
    expect(role.rules).toEqual([{ apiGroups: [''], resources: ['pods/exec'], resourceNames: ['new-1', 'old-1'], verbs: ['create', 'get'] }])
    k.put(rolling('done', null))
    await reconcile(k)
    expect(k.get('rbac.authorization.k8s.io/v1', 'roles', 'peat-compute', 'peat-move-orders')).toBeUndefined()
    // a rollover that ended with its pods still named (a status not yet cleaned) grants nothing
    k.put(rolling('failed', ['old-1', 'new-1']))
    await reconcile(k)
    expect(k.get('rbac.authorization.k8s.io/v1', 'roles', 'peat-compute', 'peat-move-orders')).toBeUndefined()
  })
})

describe('the Platform\'s status says when every automatic rollover is stopped', () => {
  const failed = (name: string, min: number) => ({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name, namespace: 'shop' }, spec: {},
    status: { tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), pgVersion: 18, phase: 'Ready', record: { mode: 'primary', root: true, parent: '', port: 15010 }, rollover: { phase: 'failed', kind: 'release', endedAt: new Date(Date.now() - min * 60_000).toISOString(), switchFailedAt: new Date(Date.now() - min * 60_000).toISOString() } } })
  test('the switch of an automatic rollover failed on three databases: stopped, with their names; no rollover that ends well clears it, only the Platform\'s computes.rollover.resumeAfter does', async () => {
    k.put(platform())
    await reconcile(k)
    expect((k.get('peat.zabaca.com/v1alpha1', 'platforms', null, 'peat').status as any).rollover).toBeUndefined()
    for (const [n, min] of [['a', 3], ['b', 2], ['c', 1]] as const) k.put(failed(n, min))
    await reconcile(k)
    const said = (k.get('peat.zabaca.com/v1alpha1', 'platforms', null, 'peat').status as any).rollover
    expect(said).toMatchObject({ stopped: true, databases: ['a', 'b', 'c'] })
    expect(said.message).toContain('every automatic rollover is stopped')
    expect(said.message).toContain('computes.rollover.resumeAfter')
    // told as an event on the Platform, once: the status written with it is what the next pass reads
    const told = () => k.all('events').filter((e: any) => e.involvedObject?.kind === 'Platform' && e.reason === 'RolloverStopped')
    expect(told()).toHaveLength(1)
    expect(told()[0].message).toBe(said.message)
    expect(told()[0].involvedObject.name).toBe('peat')
    await reconcile(k)
    expect(told()).toHaveLength(1)
    // a rollover that ended well after them, on another database or on one of theirs, does not clear it
    const ok = failed('d', 0)
    ;(ok.status.rollover as any).phase = 'done'
    delete (ok.status.rollover as any).switchFailedAt
    k.put(ok)
    const a = failed('a', 3)
    ;(a.status.rollover as any).phase = 'done'
    k.put(a)
    await reconcile(k)
    expect((k.get('peat.zabaca.com/v1alpha1', 'platforms', null, 'peat').status as any).rollover).toMatchObject({ stopped: true })
    // the operator clears it: the failures before the time it names are not counted
    const p = k.get('peat.zabaca.com/v1alpha1', 'platforms', null, 'peat') as any
    k.put({ ...p, spec: { ...p.spec, computes: { ...(p.spec.computes ?? {}), rollover: { resumeAfter: new Date().toISOString() } } } })
    await reconcile(k)
    expect((k.get('peat.zabaca.com/v1alpha1', 'platforms', null, 'peat').status as any).rollover).toBeUndefined()
  })
})

describe('the platform\'s stop of automatic rollovers ends by itself', () => {
  const failedAgo = (name: string, hours: number) => ({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name, namespace: 'shop' }, spec: {},
    status: { tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), pgVersion: 18, phase: 'Ready', record: { mode: 'primary', root: true, parent: '', port: 15010 }, rollover: { phase: 'failed', kind: 'release', endedAt: new Date(Date.now() - hours * 3_600_000).toISOString(), switchFailedAt: new Date(Date.now() - hours * 3_600_000).toISOString() } } })
  test('three failed switches weeks apart are not a stop, and no event says so; three within a day are', async () => {
    k.put(platform())
    for (const [n, h] of [['a', 24 * 30], ['b', 24 * 10], ['c', 1]] as const) k.put(failedAgo(n, h))
    await reconcile(k)
    expect((k.get('peat.zabaca.com/v1alpha1', 'platforms', null, 'peat').status as any).rollover).toBeUndefined()
    expect(k.all('events').filter((e: any) => e.reason === 'RolloverStopped')).toHaveLength(0)
    k.put(failedAgo('a', 5)); k.put(failedAgo('b', 3))
    await reconcile(k)
    expect((k.get('peat.zabaca.com/v1alpha1', 'platforms', null, 'peat').status as any).rollover).toMatchObject({ stopped: true })
    expect(k.all('events').filter((e: any) => e.reason === 'RolloverStopped')).toHaveLength(1)
  })
})

describe('the Platform\'s RolloverStopped event is told once even when its status cannot be written', () => {
  test('a status write that fails does not make every pass tell it again', async () => {
    k.put(platform())
    await reconcile(k)
    const mk = (n: string, min: number) => ({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: n, namespace: 'shop' }, spec: {},
      status: { tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), pgVersion: 18, phase: 'Ready', record: { mode: 'primary', root: true, parent: '', port: 15010 }, rollover: { phase: 'failed', kind: 'release', switchFailedAt: new Date(Date.now() - min * 60_000).toISOString() } } })
    for (const [n, m] of [['a', 3], ['b', 2], ['c', 1]] as const) k.put(mk(n, m))
    const real = k.request.bind(k)
    k.request = (m: string, path: string, body?: unknown, ct?: string) => (m === 'PATCH' && path.includes('/platforms/') && path.endsWith('/status') ? Promise.resolve({ status: 500, json: { message: 'etcd is away' } }) : real(m, path, body, ct))
    for (let i = 0; i < 3; i++) await reconcile(k)
    expect(k.all('events').filter((e: any) => e.reason === 'RolloverStopped')).toHaveLength(1)
  })
})

describe('the disruption budgets of the computes are lifted when no control layer acts', () => {
  const budget = (n: string) => ({ apiVersion: 'policy/v1', kind: 'PodDisruptionBudget', metadata: { name: `compute-${n}`, namespace: 'peat-compute', labels: { 'peat-compute-budget': 'true' } }, spec: { minAvailable: 1, selector: { matchLabels: { compute: n } } } })
  // the renewTime is written by another machine's clock: here it is a year off, as a clock gone wrong would have it, and only the resourceVersion says whether the Lease is renewed
  const lease = (version: string, renewTime = '2025-01-01T00:00:00.000000Z') => ({ apiVersion: 'coordination.k8s.io/v1', kind: 'Lease', metadata: { name: 'peat-control-leader', namespace: 'peat', resourceVersion: version }, spec: { holderIdentity: 'x', leaseDurationSeconds: 10, renewTime } })
  const left = () => k.all('poddisruptionbudgets').map((b: any) => b.metadata.name).sort()
  const T0 = Date.parse('2026-12-13T12:00:00Z')
  const look = (afterMs: number) => liftBudgetsOfAbsentControl(k, 'peat', 'peat-compute', new Date(T0 + afterMs))
  beforeEach(() => forgetLeaseSeen())
  test('a Lease that keeps changing keeps them, whatever its renewTime says; one that has not changed for the time on the operator\'s own clock takes them back; a budget that is not the control layer\'s is left alone', async () => {
    k.put(budget('a')); k.put(budget('b'))
    k.put({ ...budget('mine'), metadata: { name: 'someone-elses', namespace: 'peat-compute' } })
    k.put(lease('100'))
    // the first look says nothing of how long: it starts the count
    expect(await look(0)).toBe(0)
    k.put(lease('101', '2030-01-01T00:00:00.000000Z'))
    expect(await look(CONTROL_DOWN_MS - 1000)).toBe(0)
    k.put(lease('102'))
    expect(await look(2 * CONTROL_DOWN_MS)).toBe(0)
    expect(left()).toEqual(['compute-a', 'compute-b', 'someone-elses'])
    // it stays as it was for the whole time: nobody renews it
    expect(await look(3 * CONTROL_DOWN_MS - 1000)).toBe(0)
    expect(await look(3 * CONTROL_DOWN_MS + 1000)).toBe(2)
    expect(left()).toEqual(['someone-elses'])
  })
  test('a Lease renewed a moment ago by a clock that is far ahead is no more acting than one that is far behind: only a change counts', async () => {
    k.put(budget('a'))
    k.put(lease('7', new Date(T0 + 1000).toISOString()))
    expect(await look(0)).toBe(0)
    expect(await look(CONTROL_DOWN_MS + 1000)).toBe(1)
  })
  test('no Lease at all: none acts, once the operator has looked for as long', async () => {
    k.put(budget('c'))
    expect(await look(0)).toBe(0)
    expect(await look(CONTROL_DOWN_MS + 1000)).toBe(1)
    expect(left()).toEqual([])
    // a Lease that appears starts the count again
    k.put(budget('d')); k.put(lease('1'))
    expect(await look(CONTROL_DOWN_MS + 2000)).toBe(0)
    expect(left()).toEqual(['compute-d'])
  })
  test('a Lease that cannot be read says nothing: the budgets stay', async () => {
    k.put(budget('a'))
    const real = k.request.bind(k)
    k.request = (m: string, path: string, body?: unknown, ct?: string) => (path.includes('/leases/') ? Promise.resolve({ status: 500, json: {} }) : real(m, path, body, ct))
    expect(await look(0)).toBe(0)
    expect(await look(5 * CONTROL_DOWN_MS)).toBe(0)
    expect(left()).toEqual(['compute-a'])
  })
})

describe('what a client of a database needs, in its own namespace', () => {
  test('the authority\'s certificate in every namespace that holds a Database, each made database\'s login (a branch uses its root\'s), named in its status; removed with the database', async () => {
    k.put(platform({ gateways: { domain: 'db.example.com' } }))
    await reconcile(k)
    k.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'db-orders-login', namespace: 'peat' }, data: { password: Buffer.from('s3cret word').toString('base64') } })
    const rec = (parent = '', root = true) => ({ tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), pgVersion: 19, phase: 'Ready', record: { mode: 'primary', root, parent, port: 15010 } })
    k.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'orders', namespace: 'shop' }, spec: {}, status: rec() })
    k.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'orders-dev', namespace: 'shop' }, spec: { parent: 'orders' }, status: rec('orders', false) })
    k.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'pending', namespace: 'other' }, spec: {} })
    await reconcile(k)
    expect(k.get('v1', 'configmaps', 'shop', 'peat-ca').data['ca.crt']).toContain('BEGIN CERTIFICATE')
    expect(k.get('v1', 'configmaps', 'other', 'peat-ca')).toBeDefined()
    const login = k.get('v1', 'secrets', 'shop', 'orders-login')
    expect(decode(login, 'password')).toBe('s3cret word')
    expect(decode(login, 'host')).toBe('orders.db.example.com')
    expect(decode(login, 'url')).toBe('postgresql://app:s3cret%20word@orders.db.example.com:5432/app?sslmode=verify-full')
    expect(decode(k.get('v1', 'secrets', 'shop', 'orders-dev-login'), 'password')).toBe('s3cret word')
    expect(k.get('v1', 'secrets', 'other', 'pending-login')).toBeUndefined()
    expect(k.get('peat.zabaca.com/v1alpha1', 'databases', 'shop', 'orders').status).toMatchObject({ loginSecret: 'orders-login', caConfigMap: 'peat-ca' })
    // outside the platform's namespaces the operator deletes nothing: each copy is owned by its Database, which Kubernetes removes it with
    const dev = k.get('peat.zabaca.com/v1alpha1', 'databases', 'shop', 'orders-dev')
    expect(k.get('v1', 'secrets', 'shop', 'orders-dev-login').metadata.ownerReferences).toEqual([{ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', name: 'orders-dev', uid: dev.metadata.uid }])
    expect(k.get('v1', 'configmaps', 'shop', 'peat-ca').metadata.ownerReferences.map((o: any) => o.name).sort()).toEqual(['orders', 'orders-dev'])
    k.objects.delete([...k.objects.keys()].find((x) => x.endsWith('|databases|orders-dev'))!)
    const r = await reconcile(k)
    expect(r.pruned).toBe(0)
    expect(k.get('v1', 'secrets', 'shop', 'orders-dev-login')).toBeDefined() // the API server's garbage collector removes it, not the operator
  })
  test('the login also names the pooled address (the same name with -pooled after the database\'s, at the same front door), unless the pooler is off or the platform\'s certificates come from an issuer whose own certificate is not given', async () => {
    const orders = () => k.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'orders', namespace: 'shop' }, spec: {}, status: { tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), pgVersion: 19, phase: 'Ready', record: { mode: 'primary', root: true, parent: '', port: 15010 } } })
    k.put(platform({ gateways: { domain: 'db.example.com' } }))
    await reconcile(k)
    k.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'db-orders-login', namespace: 'peat' }, data: { password: Buffer.from('s3cret word').toString('base64') } })
    orders()
    await reconcile(k)
    const login = k.get('v1', 'secrets', 'shop', 'orders-login')
    expect(decode(login, 'pooledHost')).toBe('orders-pooled.db.example.com')
    expect(decode(login, 'pooledServiceHost')).toBe('orders-pooled.peat-db.svc')
    expect(decode(login, 'pooledUrl')).toBe('postgresql://app:s3cret%20word@orders-pooled.db.example.com:5432/app?sslmode=verify-full')
    // a replica has none (its lookup is its primary's)
    k.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'orders-r', namespace: 'shop' }, spec: { replicaOf: 'orders' }, status: { tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), pgVersion: 19, phase: 'Ready', record: { mode: 'replica', root: false, parent: 'orders', port: 15011 } } })
    await reconcile(k)
    expect(k.get('v1', 'secrets', 'shop', 'orders-r-login').data.pooledUrl).toBeUndefined()
    expect(decode(k.get('v1', 'secrets', 'shop', 'orders-r-login'), 'host')).toBe('orders-r.db.example.com')
    // the pooler off: the login names no pooled address
    k.put(platform({ gateways: { domain: 'db.example.com', pooler: { enabled: false } } }))
    await reconcile(k)
    expect(k.get('v1', 'secrets', 'shop', 'orders-login').data.pooledUrl).toBeUndefined()
    // an issuer with no certificate of its authority given (keys.caSecret): none either
    const issuer = { name: 'corp-ca', kind: 'ClusterIssuer' }
    k.put({ apiVersion: 'cert-manager.io/v1', kind: 'ClusterIssuer', metadata: { name: 'corp-ca' }, spec: {} })
    k.put(platform({ gateways: { domain: 'db.example.com' }, certificates: { issuer } }))
    await reconcile(k)
    expect(k.get('v1', 'secrets', 'shop', 'orders-login').data.pooledUrl).toBeUndefined()
    // and with it given, the issuer's platform has the pooled address too, verified against the same authority as the direct one (peat-ca)
    const { newCa } = await import('../src/operator/keys')
    const authority = newCa()
    k.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'corp-ca', namespace: 'peat' }, data: { 'ca.crt': Buffer.from(authority.certPem).toString('base64') } })
    k.put(platform({ gateways: { domain: 'db.example.com' }, certificates: { issuer }, keys: { caSecret: 'corp-ca' } }))
    await reconcile(k)
    expect(decode(k.get('v1', 'secrets', 'shop', 'orders-login'), 'pooledUrl')).toBe('postgresql://app:s3cret%20word@orders-pooled.db.example.com:5432/app?sslmode=verify-full')
    expect(k.get('v1', 'configmaps', 'peat-db', 'peat-ca').data['ca.crt']).toBe(authority.certPem)
    expect(Buffer.from(k.get('v1', 'secrets', 'peat', 'peat-issuer-ca').data['tls.crt'], 'base64').toString()).toBe(authority.certPem)
    expect(k.get('v1', 'secrets', 'peat', 'peat-issuer-ca').data['tls.key']).toBeUndefined()
  })
  test('a database made before names ending in -pooled were refused has its direct address in its login and no pooled one, and neither has the database whose pooled name it has as its own', async () => {
    const mk = (name: string) => k.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name, namespace: 'shop' }, spec: {}, status: { tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), pgVersion: 19, phase: 'Ready', record: { mode: 'primary', root: true, parent: '', port: 15010 } } })
    k.put(platform({ gateways: { domain: 'db.example.com' } }))
    await reconcile(k)
    for (const n of ['legacy', 'legacy-pooled', 'pgbouncer', 'orders']) k.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: `db-${n}-login`, namespace: 'peat' }, data: { password: Buffer.from('pw').toString('base64') } })
    for (const n of ['legacy', 'legacy-pooled', 'pgbouncer', 'orders']) mk(n)
    await reconcile(k)
    expect(decode(k.get('v1', 'secrets', 'shop', 'legacy-pooled-login'), 'host')).toBe('legacy-pooled.db.example.com')
    for (const n of ['legacy-pooled', 'legacy', 'pgbouncer']) expect(k.get('v1', 'secrets', 'shop', `${n}-login`).data.pooledUrl).toBeUndefined()
    expect(decode(k.get('v1', 'secrets', 'shop', 'orders-login'), 'pooledHost')).toBe('orders-pooled.db.example.com')
  })
  test('a database that opted out of the pooled address (spec.pooled false) has its direct address in its login and no pooled one; the others keep theirs', async () => {
    const mk = (name: string, spec: Record<string, unknown>) => k.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name, namespace: 'shop' }, spec, status: { tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), pgVersion: 19, phase: 'Ready', record: { mode: 'primary', root: true, port: 15001 } } })
    k.put(platform({ gateways: { domain: 'db.example.com' } }))
    await reconcile(k)
    for (const n of ['keeper', 'other']) k.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: `db-${n}-login`, namespace: 'peat' }, data: { password: Buffer.from('pw').toString('base64') } })
    mk('keeper', { pooled: false }); mk('other', {})
    await reconcile(k)
    expect(decode(k.get('v1', 'secrets', 'shop', 'keeper-login'), 'host')).toBe('keeper.db.example.com')
    expect(k.get('v1', 'secrets', 'shop', 'keeper-login').data.pooledUrl).toBeUndefined()
    expect(decode(k.get('v1', 'secrets', 'shop', 'other-login'), 'pooledHost')).toBe('other-pooled.db.example.com')
  })
  test('a database that opts out after its login carried the pooled address loses pooledUrl, pooledHost and pooledServiceHost from that login (an applied stringData leaves its old keys in data)', async () => {
    const DB = 'peat.zabaca.com/v1alpha1'
    k.put(platform({ gateways: { domain: 'db.example.com' } }))
    await reconcile(k)
    k.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'db-keeper-login', namespace: 'peat' }, data: { password: Buffer.from('pw').toString('base64') } })
    k.put({ apiVersion: DB, kind: 'Database', metadata: { name: 'keeper', namespace: 'shop' }, spec: {}, status: { tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), pgVersion: 19, phase: 'Ready', record: { mode: 'primary', root: true, port: 15001 } } })
    await reconcile(k)
    for (const key of ['pooledUrl', 'pooledHost', 'pooledServiceHost']) expect(k.get('v1', 'secrets', 'shop', 'keeper-login').data[key]).toBeDefined()
    const live = k.get(DB, 'databases', 'shop', 'keeper')
    k.put({ ...live, spec: { pooled: false } })
    await reconcile(k)
    const data = k.get('v1', 'secrets', 'shop', 'keeper-login').data
    for (const key of ['pooledUrl', 'pooledHost', 'pooledServiceHost']) expect(data[key]).toBeUndefined()
    expect(Object.keys(data).sort()).toEqual(['dbname', 'host', 'password', 'port', 'serviceHost', 'url', 'username'])
    // and back in: opting in again writes them again
    k.put({ ...k.get(DB, 'databases', 'shop', 'keeper'), spec: {} })
    await reconcile(k)
    expect(k.get('v1', 'secrets', 'shop', 'keeper-login').data.pooledUrl).toBeDefined()
  })
  test('a database the control layer made and left Creating until its login is published is Ready once the login is there, and not before; a close that came meanwhile is not written over', async () => {
    k.put(platform({ gateways: { domain: 'db.example.com' } }))
    await reconcile(k)
    const DB = 'peat.zabaca.com/v1alpha1'
    const made = (name: string, more: Record<string, unknown> = {}) => k.put({ apiVersion: DB, kind: 'Database', metadata: { name, namespace: 'shop' }, spec: {}, status: { tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), pgVersion: 19, phase: 'Creating', message: 'made: its login is being published to its namespace', record: { mode: 'primary', root: true, parent: '', port: 15010 }, ...more } })
    const status = (name: string) => k.get(DB, 'databases', 'shop', name).status
    made('orders')
    // the platform's login is not there yet: nothing is published, and the database is not Ready
    await reconcile(k)
    expect(status('orders')).toMatchObject({ phase: 'Creating', message: 'made: its login is being published to its namespace' })
    expect(status('orders').loginSecret).toBeUndefined()
    k.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'db-orders-login', namespace: 'peat' }, data: { password: Buffer.from('pw').toString('base64') } })
    await reconcile(k)
    expect(status('orders')).toMatchObject({ phase: 'Ready', message: 'ready: it sleeps until a client connects', loginSecret: 'orders-login', caConfigMap: 'peat-ca' })
    // a database that is Creating for another reason (its make failed, tried again) is not made Ready by a login
    k.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'db-late-login', namespace: 'peat' }, data: { password: Buffer.from('pw').toString('base64') } })
    // (a make that failed has no record yet: the record is written when the make is done)
    made('late', { message: 'making it failed, tried again: boom', record: undefined })
    await reconcile(k)
    expect(status('late')).toMatchObject({ phase: 'Creating', message: 'making it failed, tried again: boom' })
    // a message another writer put in the place of the wait (a person's stop answered, a replica's catch-up note, a refused request) does not leave the database Creating: it is Ready, with that message kept
    const said: [string, string][] = [
      ['stopped', 'asleep: the next connection wakes it'],
      ['woken', 'stopped, then woken again by a connection'],
      ['catchup', "awake, but it answered before it had replayed its primary's writes up to the moment it was woken (0/16B6A38) within 30 s: a read may miss the newest writes until it catches up (the safekeepers or the pageserver are slow)"],
      ['refused', 'reset refused: the source no longer exists'],
    ]
    for (const [name, message] of said) { k.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: `db-${name}-login`, namespace: 'peat' }, data: { password: Buffer.from('pw').toString('base64') } }); made(name, { message }) }
    await reconcile(k)
    for (const [name, message] of said) expect(status(name)).toMatchObject({ phase: 'Ready', message, loginSecret: `${name}-login` })
    // a close that lands between the operator's read and its write: the write is refused, and the next pass sees the database Closed
    k.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'db-shut-login', namespace: 'peat' }, data: { password: Buffer.from('pw').toString('base64') } })
    made('shut')
    const real = k.request.bind(k)
    let closed = false
    k.request = async (m: string, path: string, body?: unknown, ct?: string) => {
      if (!closed && m === 'PATCH' && path.endsWith('/databases/shut/status')) { closed = true; await real('PATCH', path, { status: { phase: 'Closed', message: 'closed: every connection is refused until it is opened' } }, 'application/merge-patch+json') }
      return real(m, path, body, ct)
    }
    await reconcile(k)
    k.request = real
    expect(closed).toBe(true)
    expect(status('shut')).toMatchObject({ phase: 'Closed' })
  })
  test('a failed list of the Databases stops the pass, and a login not there yet leaves its copy as it is: neither prunes a published copy', async () => {
    k.put(platform())
    await reconcile(k)
    k.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'db-orders-login', namespace: 'peat' }, data: { password: Buffer.from('pw').toString('base64') } })
    const rec = { tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), pgVersion: 19, phase: 'Ready', record: { mode: 'primary', root: true, parent: '', port: 15010 } }
    k.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'orders', namespace: 'peat-db' }, spec: {}, status: rec })
    await reconcile(k)
    expect(k.get('v1', 'secrets', 'peat-db', 'orders-login')).toBeDefined()
    k.forcedOnce.set('GET /apis/peat.zabaca.com/v1alpha1/databases', { status: 503, json: { message: 'unavailable' } })
    await expect(reconcile(k)).rejects.toThrow('list the Databases: 503')
    expect(k.get('v1', 'secrets', 'peat-db', 'orders-login')).toBeDefined()
    k.objects.delete([...k.objects.keys()].find((x) => x.endsWith('|secrets|db-orders-login'))!)
    const r = await reconcile(k)
    expect(r.pruned).toBe(0)
    expect(k.get('v1', 'secrets', 'peat-db', 'orders-login')).toBeDefined()
  })
  test('a database whose status is wiped for a pass keeps its published login the operator\'s', async () => {
    k.put(platform())
    await reconcile(k)
    k.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'db-orders-login', namespace: 'peat' }, data: { password: Buffer.from('pw').toString('base64') } })
    const rec = { tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), pgVersion: 19, phase: 'Ready', record: { mode: 'primary', root: true, parent: '', port: 15010 } }
    k.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'orders', namespace: 'shop' }, spec: {}, status: rec })
    await reconcile(k)
    k.get('peat.zabaca.com/v1alpha1', 'databases', 'shop', 'orders').status = {}
    await reconcile(k)
    k.get('peat.zabaca.com/v1alpha1', 'databases', 'shop', 'orders').status = rec
    const r = await reconcile(k)
    expect(r.refused).toEqual([])
  })
  test('a person\'s own Secret of the login\'s name is left alone, and the status does not name it as the login', async () => {
    k.put(platform())
    await reconcile(k)
    k.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'db-orders-login', namespace: 'peat' }, data: { password: Buffer.from('pw').toString('base64') } })
    k.put({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'orders-login', namespace: 'shop' }, data: { mine: Buffer.from('x').toString('base64') } })
    k.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'orders', namespace: 'shop' }, spec: {}, status: { tenant: 'a'.repeat(32), timeline: 'b'.repeat(32), pgVersion: 19, phase: 'Ready', record: { mode: 'primary', root: true, parent: '', port: 15010 } } })
    const r = await reconcile(k)
    expect(r.refused.some((x) => x.startsWith('Secret/shop/orders-login '))).toBe(true)
    expect(decode(k.get('v1', 'secrets', 'shop', 'orders-login'), 'mine')).toBe('x')
    expect(k.get('peat.zabaca.com/v1alpha1', 'databases', 'shop', 'orders').status.loginSecret).toBeUndefined()
  })
})

describe('a one-machine trial', () => {
  test('spread none: every piece on the one machine, one replica each, the safekeepers zones of their own, and the status says what it survives', async () => {
    for (const n of ['machine-2', 'machine-3']) k.objects.delete([...k.objects.keys()].find((x) => x.endsWith(`|${n}`))!)
    k.put(platform({ spread: 'none', pageservers: { count: 1 }, gateways: { count: 1 }, control: { replicas: 1 } }))
    const r = await reconcile(k)
    expect(r.phase).toBe('Installing')
    const nodes = new Set([...k.all('deployments'), ...k.all('statefulsets')].map((o) => o.spec.template.spec.nodeSelector?.['kubernetes.io/hostname']).filter(Boolean))
    expect([...nodes]).toEqual(['machine-1'])
    const control = k.get('apps/v1', 'deployments', 'peat', 'peat-control')
    expect(control.spec.template.spec.affinity).toBeUndefined()
    expect(env(control)['SPREAD']).toBe('none')
    expect(env(control)['SAFEKEEPER_SEED']).toBe('1=machine-1,2=machine-1,3=machine-1')
    expect(statusOf().survives).toContain("no machine's loss")
  })
})

describe('the install file', () => {
  test('a Platform of namespaces the install did not bind the operator\'s rights in is refused with the flag to install with, and nothing is made', async () => {
    k.noSecretsIn.add('shop-db')
    k.put(platform({ namespaces: { databases: 'shop-db' } }))
    const r = await reconcile(k)
    expect(r.phase).toBe('Failed')
    expect(statusOf()).toMatchObject({ phase: 'Failed', message: "the install's --namespaces do not cover shop-db: install with --namespaces peat,peat-compute,peat-gateway,shop-db" })
    expect(k.all('statefulsets')).toEqual([])
    expect(k.all('roles')).toEqual([])
    // the same Platform once the install covers it
    k.noSecretsIn.delete('shop-db')
    expect((await reconcile(k)).phase).toBe('Installing')
  })
  // Every Role and ClusterRole the operator renders for a Platform, whatever the Platform asks for, is held by the operator in the namespace of the Role
  // (a ClusterRole, everywhere): the API server refuses a Role write that grants what the writer does not hold (it has no `escalate`). A setting that adds
  // a right to the control layer's Role (control.outside: patch on pods) is a variant here, so that the install file cannot lack it again.
  const SHAPES: [string, Record<string, unknown>][] = [
    ['the default', {}],
    ['the control layer on machines outside the platform\'s (control.outside)', { control: { outside: { machines: ['cp-1', 'vm-1'] } } }],
  ]
  for (const [shape, spec] of SHAPES) test(`the operator holds every right it grants the pieces' accounts (the API server refuses to grant one it does not hold): ${shape}`, async () => {
    const m = installManifests('img') as any[]
    const clusterRole = (name: string) => m.find((x) => x.kind === 'ClusterRole' && x.metadata.name === name)
    // what it holds everywhere (its ClusterRole, bound cluster-wide), and what it holds in a namespace besides (ClusterRoles bound there, and Roles of its own there)
    const everywhere = m.find((x) => x.kind === 'ClusterRole' && x.metadata.name === 'peat-operator').rules as any[]
    const inNamespace = (ns: string) => m.filter((x) => x.kind === 'RoleBinding' && x.metadata.namespace === ns).flatMap((b) => (b.roleRef.kind === 'Role' ? m.find((x) => x.kind === 'Role' && x.metadata.namespace === ns && x.metadata.name === b.roleRef.name) : clusterRole(b.roleRef.name)).rules as any[])
    const unnamed = (r: any) => !r.resourceNames
    // a right on named objects only is held by one on every object, or by one that names at least the same objects
    const holds = (rules: any[], group: string, resource: string, verb: string, names?: string[]) => rules.filter((r: any) => unnamed(r) || (names !== undefined && names.every((n) => r.resourceNames.includes(n)))).some((r: any) => r.apiGroups.includes(group) && (r.resources.includes(resource) || r.resources.includes('*')) && (r.verbs.includes(verb) || r.verbs.includes('*')))
    for (const [n, ip] of [['cp-1', '198.51.100.40'], ['vm-1', '198.51.100.50']]) k.put({ apiVersion: 'v1', kind: 'Node', metadata: { name: n, labels: { 'kubernetes.io/hostname': n } }, status: { addresses: [{ type: 'InternalIP', address: ip }], conditions: [{ type: 'Ready', status: 'True' }] } })
    k.put(platform(spec))
    const pass = await reconcile(k)
    expect(pass.phase).not.toBe('Failed')
    const missing: string[] = []
    const checked: string[] = []
    // a Role's rules are held in its namespace; a ClusterRole's, everywhere
    for (const x of [...k.all('roles'), ...k.all('clusterroles')].filter((y) => !String(y.metadata.name).startsWith('peat-operator'))) {
      const rules = x.kind === 'Role' ? [...everywhere, ...inNamespace(x.metadata.namespace)] : everywhere
      checked.push(`${x.kind} ${x.metadata.namespace ?? ''}/${x.metadata.name}`)
      for (const r of (x.rules ?? []) as any[]) for (const g of r.apiGroups) for (const res of r.resources) for (const v of r.verbs) if (!holds(rules, g, res, v, r.resourceNames)) missing.push(`${x.kind} ${x.metadata.namespace ?? ''}/${x.metadata.name}: ${g}/${res} ${v}`)
    }
    // the test looked at the control layer's Role (a check that read none would pass whatever the install holds)
    expect(checked).toContain('Role peat/peat-control')
    expect(missing).toEqual([])
  })
  test('the kinds, the operator\'s namespace, its account and its Deployment of the image given', () => {
    const m = installManifests('ghcr.io/zabaca/peat/control:release-2026-12-01') as any[]
    expect(m.filter((x) => x.kind === 'CustomResourceDefinition').map((x) => x.metadata.name)).toContain('platforms.peat.zabaca.com')
    const dep = m.find((x) => x.kind === 'Deployment')
    expect(dep.metadata.namespace).toBe('peat-system')
    expect(dep.spec.template.spec.containers[0]).toMatchObject({ image: 'ghcr.io/zabaca/peat/control:release-2026-12-01', args: ['operator'] })
    const role = m.find((x) => x.kind === 'ClusterRole')
    // it grants nothing it does not hold: no bind, no escalate; and it makes no pod
    for (const r of role.rules as any[]) { expect(r.verbs).not.toContain('bind'); expect(r.verbs).not.toContain('escalate') }
    expect(role.rules.find((r: any) => r.resources.includes('pods')).verbs).not.toContain('create')
    // narrowed: no namespace is deleted; Secrets anywhere only read, made and patched; exec held nowhere cluster-wide; policies only its own, by name
    expect(role.rules.find((r: any) => r.resources.includes('namespaces')).verbs).not.toContain('delete')
    expect(role.rules.find((r: any) => r.resources.includes('secrets')).verbs).toEqual(['get', 'create', 'patch'])
    expect(JSON.stringify(role.rules)).not.toContain('pods/exec')
    const policies = (role.rules as any[]).filter((r) => r.resources.includes('validatingadmissionpolicies'))
    expect(policies).toEqual([
      { apiGroups: ['admissionregistration.k8s.io'], resources: ['validatingadmissionpolicies', 'validatingadmissionpolicybindings'], verbs: ['create'] },
      { apiGroups: ['admissionregistration.k8s.io'], resources: ['validatingadmissionpolicies', 'validatingadmissionpolicybindings'], resourceNames: OPERATOR_POLICIES, verbs: ['get', 'update', 'patch', 'delete'] },
    ])
    // every right on Secrets in the platform's four namespaces, exec in the compute namespace only, by RoleBindings; the namespaces made first
    expect(m.filter((x) => x.kind === 'RoleBinding' && x.roleRef.name === SECRETS_ROLE).map((x) => x.metadata.namespace).sort()).toEqual(['peat', 'peat-compute', 'peat-db', 'peat-gateway'])
    expect(m.filter((x) => x.kind === 'RoleBinding' && x.roleRef.name === EXEC_ROLE).map((x) => x.metadata.namespace)).toEqual(['peat-compute'])
    // patch on pods only in the platform namespace (the control layer's grant with control.outside), and not in the operator's ClusterRole
    expect(m.filter((x) => x.kind === 'RoleBinding' && x.roleRef.name === POD_PATCH_ROLE).map((x) => x.metadata.namespace)).toEqual(['peat'])
    expect(m.find((x) => x.kind === 'ClusterRole' && x.metadata.name === POD_PATCH_ROLE).rules).toEqual([{ apiGroups: [''], resources: ['pods'], verbs: ['patch'] }])
    for (const n of ['peat', 'peat-compute', 'peat-db', 'peat-gateway']) expect(m.some((x) => x.kind === 'Namespace' && x.metadata.name === n)).toBe(true)
    // a Platform that names its own namespaces: the install names them too
    const own = installManifests('img', { platform: 'db', computes: 'db-run', gateways: 'db-in', databases: 'db-names' }) as any[]
    expect(own.filter((x) => x.kind === 'RoleBinding' && x.roleRef.name === EXEC_ROLE).map((x) => x.metadata.namespace)).toEqual(['db-run'])
    expect(own.filter((x) => x.kind === 'RoleBinding' && x.roleRef.name === POD_PATCH_ROLE).map((x) => x.metadata.namespace)).toEqual(['db'])
    // the exec it holds to grant is refused it by an admission rule of its own, whatever its RBAC
    const noExec = m.find((x) => x.kind === 'ValidatingAdmissionPolicy' && x.metadata.name === OPERATOR_EXEC_POLICY)
    expect(noExec.spec.matchConstraints.resourceRules[0]).toMatchObject({ operations: ['CONNECT'], resources: ['pods/exec', 'pods/attach'] })
    expect(noExec.spec.matchConditions).toEqual([{ name: 'by-the-operator', expression: "request.userInfo.username == 'system:serviceaccount:peat-system:peat-operator'" }])
    expect(noExec.spec.validations[0].expression).toBe('false')
    expect(m.find((x) => x.kind === 'ValidatingAdmissionPolicyBinding' && x.metadata.name === OPERATOR_EXEC_POLICY).spec).toEqual({ policyName: OPERATOR_EXEC_POLICY, validationActions: ['Deny'] })
  })
})

describe('the release\'s image map: every piece by digest', () => {
  const D = (c: string) => `sha256:${c.repeat(64)}`
  const R = 'ghcr.io/zabaca/peat'
  const MAP: ReleaseImages = {
    release: 'release-2026-12-01', registry: R,
    storage: `${R}/storage:release-2026-12-01@${D('a')}`, control: `${R}/control:release-2026-12-01@${D('b')}`,
    compute: { '18': `${R}/compute-pg18:release-2026-12-01@${D('c')}`, '19': `${R}/compute-pg19:release-2026-12-01@${D('d')}` },
  }
  const ready = () => {
    for (const o of [...k.all('deployments'), ...k.all('statefulsets')]) o.status = { readyReplicas: o.spec.replicas, updatedReplicas: o.spec.replicas }
    for (const [i] of ['machine-1', 'machine-2', 'machine-3'].entries()) {
      const sk = k.get('apps/v1', 'statefulsets', 'peat', `safekeeper-w${i + 1}`)
      if (!sk) k.put({ apiVersion: 'apps/v1', kind: 'StatefulSet', metadata: { name: `safekeeper-w${i + 1}`, namespace: 'peat', labels: { 'peat-sk': 'true' } }, spec: { replicas: 1, template: { spec: { containers: [{ name: 'safekeeper', image: env(k.get('apps/v1', 'deployments', 'peat', 'peat-control'))['STORAGE_IMAGE'] }] } } }, status: { readyReplicas: 1, updatedReplicas: 1 } })
    }
  }

  test('a map is read only when every image it names is a reference by digest', () => {
    expect(parseReleaseImages(JSON.stringify(MAP))).toEqual(MAP)
    expect(parseReleaseImages(JSON.stringify({ release: 'ci', registry: `${R}/`, storage: MAP.storage }))).toEqual({ release: 'ci', registry: R, storage: MAP.storage })
    expect(() => parseReleaseImages(JSON.stringify({ ...MAP, storage: `${R}/storage:release-2026-12-01` }))).toThrow('not a reference by digest')
    expect(() => parseReleaseImages(JSON.stringify({ ...MAP, compute: { '18': `${R}/compute-pg18@sha256:abc` } }))).toThrow('compute 18 image is not a reference by digest')
    expect(() => parseReleaseImages(JSON.stringify({ ...MAP, compute: { '17': MAP.compute!['18'] } }))).toThrow('versions other than 18 and 19')
    expect(() => parseReleaseImages(JSON.stringify({ ...MAP, release: '' }))).toThrow('names no release')
    expect(() => parseReleaseImages(JSON.stringify({ ...MAP, images: {} }))).toThrow('fields it should not: images')
    expect(() => parseReleaseImages('{')).toThrow('not JSON')
    expect(() => parseReleaseImages('[]')).toThrow('not an object')
  })

  test('the map names the images of its release on its registry; what the Platform pins comes first; another release or registry keeps its tags', () => {
    const spec = (extra: Record<string, unknown> = {}) => { const s = specOf(platform(extra) as any); if ('errors' in s) throw new Error(s.errors.join('; ')); return s.spec }
    expect(imagesOf(spec(), 'release-2026-12-01', MAP)).toEqual({ release: 'release-2026-12-01', storage: MAP.storage!, control: MAP.control!, compute: { 18: MAP.compute!['18']!, 19: MAP.compute!['19']! } })
    const pinned = imagesOf(spec({ images: { control: 'example.com/own/control:mine' } }), 'release-2026-12-01', MAP)
    expect(pinned.control).toBe('example.com/own/control:mine')
    expect(pinned.storage).toBe(MAP.storage!)
    expect(imagesOf(spec({ release: 'release-2026-12-15' }), 'release-2026-12-15', MAP).storage).toBe(`${R}/storage:release-2026-12-15`)
    expect(imagesOf(spec({ images: { registry: 'mirror.example.com/peat' } }), 'release-2026-12-01', MAP).storage).toBe('mirror.example.com/peat/storage:release-2026-12-01')
    // a map that names fewer images: the rest are the registry's tags
    expect(imagesOf(spec(), 'release-2026-12-01', { release: 'release-2026-12-01', registry: R, storage: MAP.storage }).control).toBe(`${R}/control:release-2026-12-01`)
  })

  test('an install of the map\'s release runs every piece by digest, and records the digests as what it runs', async () => {
    k.put(platform())
    await reconcile(k, { releaseImages: MAP })
    expect(k.get('apps/v1', 'deployments', 'peat', 'storage-controller').spec.template.spec.containers[0].image).toBe(MAP.storage)
    expect(k.get('apps/v1', 'statefulsets', 'peat', 'pageserver-w1').spec.template.spec.containers.map((c: any) => c.image)).toEqual([MAP.storage])
    const control = k.get('apps/v1', 'deployments', 'peat', 'peat-control')
    expect(control.spec.template.spec.containers[0].image).toBe(MAP.control)
    expect(env(control)).toMatchObject({ STORAGE_IMAGE: MAP.storage, COMPUTE_IMAGE: MAP.compute!['18'], COMPUTE_IMAGE_PG19: MAP.compute!['19'] })
    expect(k.get('apps/v1', 'deployments', 'peat-gateway', 'peat-gateway').spec.template.spec.containers[0].image).toBe(MAP.control)
    // the guards admit the digests: the control layer makes the computes and the safekeepers of exactly these images
    const guards = JSON.stringify(k.all('validatingadmissionpolicies'))
    for (const i of [MAP.storage, MAP.compute!['18'], MAP.compute!['19']]) expect(guards).toContain(`'${i}'`)
    ready()
    await reconcile(k, { releaseImages: MAP })
    expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-2026-12-01', images: { storage: MAP.storage, control: MAP.control } })
  })

  // the three orders a release's install file and its release can land in: no piece is restarted twice for one release's tags and digests
  test('a platform on the release by tags, handed the same release\'s digests, stays on its tags: no upgrade, no piece restarted', async () => {
    k.put(platform())
    await reconcile(k)
    ready()
    await reconcile(k)
    const tag = `${R}/storage:release-2026-12-01`
    expect(statusOf()).toMatchObject({ phase: 'Ready', images: { storage: tag } })
    const before = JSON.stringify([...k.all('deployments'), ...k.all('statefulsets')].map((o) => o.spec.template))
    const r = await reconcile(k, { releaseImages: MAP })
    expect(r.phase).toBe('Ready')
    expect(statusOf().upgrade).toBeUndefined()
    expect(JSON.stringify([...k.all('deployments'), ...k.all('statefulsets')].map((o) => o.spec.template))).toBe(before)
    // the control layer may still make a safekeeper of the image the platform runs (and of the digest, for the next upgrade)
    const sts = k.all('validatingadmissionpolicies').find((p) => p.metadata.name === 'peat-control-statefulsets-keep-to-the-safekeeper')
    expect(JSON.stringify(sts)).toContain(`'${tag}'`)
  })
  test('the install file first, then the release: one upgrade, to the digests', async () => {
    k.put(platform({ release: 'release-2026-11-15' }))
    await reconcile(k)
    ready()
    await reconcile(k)
    expect(statusOf()).toMatchObject({ phase: 'Ready', release: 'release-2026-11-15' })
    expect((await reconcile(k, { releaseImages: MAP })).phase).toBe('Ready')
    expect(statusOf().message).toContain("the operator's image map is of release release-2026-12-01")
    k.put(platform())
    const r = await reconcile(k, { releaseImages: MAP })
    expect(r.phase).toBe('Upgrading')
    expect(statusOf().upgrade).toMatchObject({ from: 'release-2026-11-15', to: 'release-2026-12-01', direction: 'forward', toImages: { storage: MAP.storage } })
  })
  test('the install file landing mid-upgrade to the same release by tags: the upgrade goes on forward on its tags, never back and again', async () => {
    k.put(platform({ release: 'release-2026-11-15' }))
    await reconcile(k)
    ready()
    await reconcile(k)
    k.put(platform())
    expect((await reconcile(k)).phase).toBe('Upgrading')
    const tags = statusOf().upgrade.toImages
    expect(tags.storage).toBe(`${R}/storage:release-2026-12-01`)
    await reconcile(k, { releaseImages: MAP })
    expect(statusOf().upgrade).toMatchObject({ to: 'release-2026-12-01', direction: 'forward', toImages: { storage: tags.storage } })
    expect(statusOf().upgrade.halted).toBeUndefined()
  })

  test('the install file made from a map runs its control image and hands the operator the map; --image names another', () => {
    const dep = (m: any[]) => m.find((x) => x.kind === 'Deployment')
    const withMap = dep(installManifests(MAP.control!, undefined, MAP) as any[])
    expect(withMap.spec.template.spec.containers[0].image).toBe(MAP.control)
    expect(parseReleaseImages(env(withMap)[RELEASE_IMAGES_ENV] as string)).toEqual(MAP)
    expect(env(dep(installManifests('img') as any[]))[RELEASE_IMAGES_ENV]).toBeUndefined()
  })
})

describe('what a first install needs from outside, said with what to do', () => {
  const nothingMade = () => expect([...k.all('statefulsets'), ...k.all('deployments')]).toEqual([])
  test('a Platform just applied says at once that it is taken up, and then what stopped its first pass', async () => {
    k.put(platform())
    k.forced.set('GET /api/v1/nodes', { status: 500, json: { message: 'the API server is busy' } })
    await expect(reconcile(k)).rejects.toThrow()
    expect(statusOf().phase).toBe('Installing')
    await expect(reconcile(k)).rejects.toThrow()
    expect(statusOf()).toMatchObject({ phase: 'Failed', message: expect.stringContaining('the API server is busy') })
  })
  test('no labelled machine: the command that labels one', async () => {
    for (const n of ['machine-1', 'machine-2', 'machine-3']) k.put({ ...node(n, false) })
    k.put(platform())
    await reconcile(k)
    expect(statusOf().message).toContain('kubectl label node <node> peat.zabaca.com/machine=true (three for the default spread, or one with spread none)')
  })
  test('the store\'s Secret missing, or lacking a key: Failed with the command that makes it, and nothing made', async () => {
    k.objects.clear()
    for (const n of ['machine-1', 'machine-2', 'machine-3']) k.put(node(n))
    k.put(platform())
    await reconcile(k)
    expect(statusOf()).toMatchObject({ phase: 'Failed', message: "the store's Secret peat/peat-store is missing: make it with kubectl -n peat create secret generic peat-store --from-literal=AWS_ACCESS_KEY_ID=<key id> --from-literal=AWS_SECRET_ACCESS_KEY=<secret key>" })
    nothingMade()
    // the namespaces are made first, so the Secret can be put in
    expect(k.get('v1', 'namespaces', null, 'peat')).toBeDefined()
    k.put(storeSecret('peat-store', 'peat', { AWS_ACCESS_KEY_ID: 'id-only' }))
    await reconcile(k)
    expect(statusOf().message).toBe("the store's Secret peat/peat-store has no AWS_SECRET_ACCESS_KEY: add it (the store's access key id and secret key)")
    nothingMade()
    k.put(storeSecret())
    expect((await reconcile(k)).phase).toBe('Installing')
  })
  test('records in Postgres: its URL\'s Secret missing is said with the command', async () => {
    k.put(platform({ controller: { records: 'postgres', postgres: { urlSecret: 'records-db' } } }))
    await reconcile(k)
    expect(statusOf().message).toContain('controller.postgres: the Secret peat/records-db is missing: make it with kubectl -n peat create secret generic records-db --from-literal=uri=postgresql://')
  })
  test('certificates.issuer without cert-manager, or naming an issuer that is not there: Failed with what to do', async () => {
    k.put(platform({ certificates: { issuer: { name: 'corp-ca', kind: 'ClusterIssuer' } } }))
    k.forced.set('GET /apis/cert-manager.io/v1', { status: 404, json: {} })
    await reconcile(k)
    expect(statusOf()).toMatchObject({ phase: 'Failed', message: "certificates.issuer names ClusterIssuer/corp-ca, but cert-manager is not installed (the cluster serves no cert-manager.io/v1): install cert-manager, or leave certificates.issuer out, and the platform's own authority signs the databases' certificates" })
    nothingMade()
    k.forced.delete('GET /apis/cert-manager.io/v1')
    await reconcile(k)
    expect(statusOf().message).toContain('certificates.issuer names ClusterIssuer/corp-ca, which the cluster does not have: make it')
    k.put(platform({ certificates: { issuer: { name: 'team-ca' } } }))
    await reconcile(k)
    expect(statusOf().message).toContain('certificates.issuer names Issuer/team-ca, which is not in peat-compute')
    k.put({ apiVersion: 'cert-manager.io/v1', kind: 'Issuer', metadata: { name: 'team-ca', namespace: 'peat-compute' }, spec: {} })
    expect((await reconcile(k)).phase).toBe('Installing')
  })
  test('the bucket: one request to the store on a first install; not found or refused fails it with the store\'s own words and never the key; a store not answering does not', async () => {
    const asked: string[] = []
    let answer: Awaited<ReturnType<StoreProbe>> = { ok: false, refused: true, error: 'NoSuchBucket: The specified bucket does not exist' }
    const storeProbe: StoreProbe = async (p) => { asked.push(`${p.endpoint} ${p.bucket} ${p.prefix} ${p.id}`); return answer }
    k.put(platform())
    await reconcile(k, { storeProbe })
    expect(asked).toEqual(['https://s3.example.com peat-data pageserver test-key-id'])
    expect(statusOf()).toMatchObject({ phase: 'Failed', message: 'the store at https://s3.example.com answered for the bucket peat-data (with the Secret peat/peat-store): NoSuchBucket: The specified bucket does not exist: make the bucket, or set objectStore\'s bucket, endpoint or Secret to the store\'s' })
    expect(statusOf().message).not.toContain('test-secret-key')
    nothingMade()
    answer = { ok: false, refused: false, error: 'the store did not answer in 10 s' }
    expect((await reconcile(k, { storeProbe })).phase).toBe('Installing')
    answer = { ok: true }
    for (const o of [...k.all('deployments'), ...k.all('statefulsets')]) o.status = { readyReplicas: o.spec.replicas, updatedReplicas: o.spec.replicas }
    for (const [i] of ['machine-1', 'machine-2', 'machine-3'].entries()) k.put({ apiVersion: 'apps/v1', kind: 'StatefulSet', metadata: { name: `safekeeper-w${i + 1}`, namespace: 'peat', labels: { 'peat-sk': 'true' } }, spec: { replicas: 1, template: { spec: { containers: [{ name: 'safekeeper', image: 'ghcr.io/zabaca/peat/storage:release-2026-12-01' }] } } }, status: { readyReplicas: 1, updatedReplicas: 1 } })
    await reconcile(k, { storeProbe })
    expect(statusOf().message).toBe('every piece is ready on release-2026-12-01')
    const firstReady = statusOf().firstReadyAt
    expect(Date.parse(firstReady)).toBeGreaterThan(0)
    const n = asked.length
    await reconcile(k, { storeProbe })
    expect(asked.length).toBe(n) // a Ready platform asks the store nothing
    // one that has been Ready, with a piece down (a restart, a drain): Installing again, and still asks the store nothing
    k.get('apps/v1', 'deployments', 'peat', 'storage-controller').status = { readyReplicas: 0, updatedReplicas: 1 }
    expect((await reconcile(k, { storeProbe })).phase).toBe('Installing')
    expect(asked.length).toBe(n)
    expect(statusOf().firstReadyAt).toBe(firstReady)
  })
  test('a platform an earlier operator ran (a release recorded, no first Ready time) asks the store nothing', async () => {
    const asked: string[] = []
    const storeProbe: StoreProbe = async (p) => { asked.push(p.bucket); return { ok: false, refused: true, error: 'NoSuchBucket' } }
    k.put({ ...platform(), status: { phase: 'Installing', release: 'release-2026-12-01' } })
    await reconcile(k, { storeProbe })
    expect(asked).toEqual([])
  })
  test('the buckets are asked at once: a store that does not answer holds a pass for one wait, not one per bucket', async () => {
    const started: string[] = []
    let release: () => void = () => {}
    const gate = new Promise<void>((res) => { release = res })
    const storeProbe: StoreProbe = async (p) => { started.push(p.bucket); await gate; return { ok: true } }
    k.put(platform({ objectStore: { endpoint: 'https://s3.example.com', credentialsSecret: 'peat-store', pageservers: { bucket: 'ps', credentialsSecret: 'peat-store' }, safekeepers: { bucket: 'sk', credentialsSecret: 'peat-store' }, records: { bucket: 'rec', credentialsSecret: 'peat-store' } } }))
    const pass = reconcile(k, { storeProbe })
    for (let i = 0; i < 50 && started.length < 3; i++) await Bun.sleep(5)
    expect(started.sort()).toEqual(['ps', 'rec', 'sk'])
    release()
    expect((await pass).phase).toBe('Installing')
  })
  test('the real probe reads a store\'s refusal as one, and the credentials never appear in what it says', async () => {
    const { bunStoreProbe } = await import('../src/operator/prereqs')
    // nothing listens on this port: the store did not answer, which is not a refusal
    const a = await bunStoreProbe({ endpoint: 'http://127.0.0.1:9', region: 'us-east-1', bucket: 'peat', prefix: 'pageserver', id: 'AKIDEXAMPLE', secret: 'wJalrXUtnFEMIEXAMPLEKEY' })
    expect(a.ok).toBe(false)
    if (!a.ok) { expect(a.refused).toBe(false); expect(a.error).not.toContain('wJalrXUtnFEMIEXAMPLEKEY') }
  })
  test('a piece whose image cannot be pulled says which image and the pull\'s error', async () => {
    k.put(platform())
    await reconcile(k)
    const ctl = k.get('apps/v1', 'deployments', 'peat', 'storage-controller')
    const image = ctl.spec.template.spec.containers[0].image
    k.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: 'storage-controller-abc', namespace: 'peat', labels: ctl.spec.selector.matchLabels }, status: { containerStatuses: [{ name: 'storage-controller', image, ready: false, state: { waiting: { reason: 'ImagePullBackOff', message: `Back-off pulling image "${image}": not found` } } }] } })
    await reconcile(k)
    expect(statusOf().message).toContain(`storage-controller (0 of 1 ready: the image ${image} cannot be pulled (ImagePullBackOff: Back-off pulling image "${image}": not found))`)
  })
})

describe('the network rules read from the cluster', () => {
  const pol = (ns: string, name: string) => k.get('networking.k8s.io/v1', 'networkpolicies', ns, name)
  const egressOn = (ns: string, name: string, port: number) => pol(ns, name).spec.egress.filter((e: any) => e.ports?.some((x: any) => x.port === port))
  test('the API server at the addresses and port its EndpointSlice names, kept as it changes; the kubelet port at the labelled machines\' addresses', async () => {
    k.put({ apiVersion: 'discovery.k8s.io/v1', kind: 'EndpointSlice', metadata: { name: 'kubernetes', namespace: 'default' }, addressType: 'IPv4', endpoints: [{ addresses: ['192.0.2.10'], conditions: { ready: true } }, { addresses: ['192.0.2.11'], conditions: { ready: false } }], ports: [{ name: 'https', port: 6443, protocol: 'TCP' }] })
    for (const [i, n] of ['machine-1', 'machine-2', 'machine-3'].entries()) { const o = k.get('v1', 'nodes', null, n); o.status = { ...o.status, addresses: [{ type: 'InternalIP', address: `198.51.100.${i + 1}` }, { type: 'Hostname', address: n }] } }
    k.put(platform())
    await reconcile(k)
    // every address it lists, the one not ready for a moment too (no rule that drops it and adds it back)
    const both = [{ ipBlock: { cidr: '192.0.2.10/32' } }, { ipBlock: { cidr: '192.0.2.11/32' } }]
    expect(egressOn('peat', 'peat-control', 6443)).toEqual([{ to: both, ports: [{ protocol: 'TCP', port: 6443 }] }])
    expect(egressOn('peat', 'storage-controller', 6443)).toEqual([{ to: both, ports: [{ protocol: 'TCP', port: 6443 }] }])
    expect(egressOn('peat', 'peat-control', 10250)[0].to).toEqual(['198.51.100.1/32', '198.51.100.2/32', '198.51.100.3/32'].map((cidr) => ({ ipBlock: { cidr } })))
    // the machine not labelled is not one the control layer probes
    expect(JSON.stringify(pol('peat', 'peat-control'))).not.toContain('other-work')
    // the endpoint moves (a control plane machine replaced): the rule follows at the next pass
    k.get('discovery.k8s.io/v1', 'endpointslices', 'default', 'kubernetes').endpoints = [{ addresses: ['192.0.2.20'], conditions: { ready: true } }]
    await reconcile(k)
    expect(egressOn('peat', 'peat-control', 6443)[0].to).toEqual([{ ipBlock: { cidr: '192.0.2.20/32' } }])
    // the operator's own way out to the store, in its namespace
    expect(pol('peat-system', 'peat-operator-store').spec.podSelector).toEqual({ matchLabels: { app: 'peat-operator' } })
  })
  test('no EndpointSlice to read: any address on 443 and 6443, as before, and the status says so', async () => {
    k.objects.delete([...k.objects.keys()].find((x) => x.includes('|endpointslices|kubernetes'))!)
    k.put(platform())
    await reconcile(k)
    expect(egressOn('peat', 'peat-control', 6443)).toEqual([{ to: [{ ipBlock: { cidr: '0.0.0.0/0' } }], ports: [{ protocol: 'TCP', port: 443 }, { protocol: 'TCP', port: 6443 }] }])
    expect(statusOf().message).toContain('the pieces reach the API server at any address on 443 and 6443 (no EndpointSlice kubernetes in default to read, and no network.apiServer)')
  })
  test('a read of the endpoint that fails (the API server busy) stops the pass: the rules stay as they were, never the broad one', async () => {
    k.put(platform())
    await reconcile(k)
    const before = JSON.stringify(egressOn('peat', 'peat-control', 6443))
    expect(before).toContain('192.0.2.1/32')
    k.forced.set('GET /apis/discovery.k8s.io/v1/namespaces/default/endpointslices/kubernetes', { status: 429, json: { message: 'storage is (re)initializing' } })
    await expect(reconcile(k)).rejects.toThrow("read the API server's endpoint: 429")
    expect(JSON.stringify(egressOn('peat', 'peat-control', 6443))).toBe(before)
    k.forced.clear()
    await reconcile(k)
    expect(JSON.stringify(egressOn('peat', 'peat-control', 6443))).toBe(before)
  })
  test('the install file: a default-deny in the operator\'s namespace and the operator\'s own rules; --api-server narrows its way to the API server; the endpoint read by name only', () => {
    const m = installManifests('img') as any[]
    const ofNs = m.filter((x) => x.kind === 'NetworkPolicy' && x.metadata.namespace === 'peat-system')
    expect(ofNs.map((x) => x.metadata.name).sort()).toEqual(['default-deny', 'peat-operator'])
    expect(ofNs.find((x) => x.metadata.name === 'default-deny').spec).toEqual({ podSelector: {}, policyTypes: ['Ingress', 'Egress'] })
    const op = ofNs.find((x) => x.metadata.name === 'peat-operator').spec
    expect(op.ingress).toEqual([{ ports: [{ protocol: 'TCP', port: 8081 }] }])
    const to = (port: number) => op.egress.filter((e: any) => e.ports.some((x: any) => x.port === port)).map((e: any) => e.to)
    expect(to(6443)).toEqual([[{ ipBlock: { cidr: '0.0.0.0/0' } }]])
    expect(to(53)[0][0].podSelector).toEqual({ matchLabels: { 'k8s-app': 'kube-dns' } })
    for (const [app, port] of [['storage-controller', 1234], ['pageserver', 9898], ['safekeeper', 7676], ['peat-control', 8080]] as const) expect(to(port)).toEqual([[{ namespaceSelector: { matchLabels: { 'kubernetes.io/metadata.name': 'peat' } }, podSelector: { matchLabels: { app } } }]])
    const narrowed = (installManifests('img', undefined, undefined, { apiServer: ['192.0.2.10/32'] }) as any[]).find((x) => x.kind === 'NetworkPolicy' && x.metadata.name === 'peat-operator').spec
    expect(narrowed.egress.find((e: any) => e.ports.some((x: any) => x.port === 6443)).to).toEqual([{ ipBlock: { cidr: '192.0.2.10/32' } }])
    const role = m.find((x) => x.kind === 'Role' && x.metadata.name === 'peat-operator-api-endpoint')
    expect(role.metadata.namespace).toBe('default')
    expect(role.rules).toEqual([{ apiGroups: ['discovery.k8s.io'], resources: ['endpointslices'], resourceNames: ['kubernetes'], verbs: ['get'] }])
  })
})

describe('the operator\'s own pod on a machine that is lost', () => {
  test('it leaves an unreachable or not-ready machine after 5 s, as the platform\'s own pieces do (Kubernetes would keep it there 300 s), and runs as one pod that is replaced, never beside the old', () => {
    const dep = (installManifests('img') as any[]).find((x) => x.kind === 'Deployment' && x.metadata.name === 'peat-operator')
    const pod = dep.spec.template.spec
    expect(pod.tolerations.filter((t: any) => t.tolerationSeconds === 5).map((t: any) => `${t.key}:${t.effect}`).sort()).toEqual(['node.kubernetes.io/not-ready:NoExecute', 'node.kubernetes.io/unreachable:NoExecute'])
    expect(pod.tolerations).toHaveLength(2)
    expect(dep.spec.replicas).toBe(1)
    expect(dep.spec.strategy).toEqual({ type: 'Recreate' })
    // the platform's own pieces carry the very same two
    k.put(platform())
    return reconcile(k).then(() => {
      const control = k.get('apps/v1', 'deployments', 'peat', 'peat-control')
      expect(control.spec.template.spec.tolerations.filter((t: any) => t.tolerationSeconds === 5)).toEqual(pod.tolerations)
    })
  })
})

describe('a Platform deleted', () => {
  test('the platform is left running as it is; only the operator\'s own way out to the store goes, and a Platform applied again takes the rest up', async () => {
    k.put(platform())
    await reconcile(k)
    const pol = () => k.get('networking.k8s.io/v1', 'networkpolicies', 'peat-system', 'peat-operator-store')
    expect(pol()).toBeDefined()
    const kept = () => [...k.all('statefulsets'), ...k.all('deployments'), ...k.all('namespaces'), ...k.all('validatingadmissionpolicies')].map((o) => `${o.kind}/${o.metadata.namespace ?? ''}/${o.metadata.name}`).sort()
    const before = kept()
    expect(before.length).toBeGreaterThan(10)
    k.objects.delete([...k.objects.keys()].find((x) => x.includes('|platforms|peat'))!)
    const r = await reconcile(k)
    expect(r).toMatchObject({ phase: 'none', pruned: 1 })
    expect(pol()).toBeUndefined()
    expect(kept()).toEqual(before)
    // a person's own policy of that name is never the operator's to remove
    k.put({ apiVersion: 'networking.k8s.io/v1', kind: 'NetworkPolicy', metadata: { name: 'peat-operator-store', namespace: 'peat-system' }, spec: {} })
    expect((await reconcile(k)).pruned).toBe(0)
    expect(pol()).toBeDefined()
    k.objects.delete([...k.objects.keys()].find((x) => x.includes('|networkpolicies|peat-operator-store'))!)
    // applied again: the same objects, taken up as the operator's (its record still holds them), and its rule to the store made again
    k.put(platform())
    expect((await reconcile(k)).refused).toEqual([])
    expect(kept()).toEqual(before)
    expect(pol()).toBeDefined()
  })
})

describe('a platform of two machines, with a controller and a keeper outside them', () => {
  const cpToleration = { key: 'node-role.example.com/control-plane', operator: 'Exists', effect: 'NoSchedule' }
  const keeperNode = { apiVersion: 'v1', kind: 'Node', metadata: { name: 'keeper-1', labels: { 'peat.zabaca.com/keeper': 'true', 'kubernetes.io/hostname': 'keeper-1' } }, status: { addresses: [{ type: 'InternalIP', address: '198.51.100.30' }], conditions: [{ type: 'Ready', status: 'True' }] } }
  const cpNode = (labelled = false) => ({ apiVersion: 'v1', kind: 'Node', metadata: { name: 'cp-1', labels: { 'kubernetes.io/hostname': 'cp-1', ...(labelled ? LABEL : {}) } }, status: { addresses: [{ type: 'InternalIP', address: '198.51.100.40' }], conditions: [{ type: 'Ready', status: 'True' }] } })
  const dropNode = (name: string) => k.objects.delete([...k.objects.keys()].find((x) => x.endsWith(`|${name}`))!)
  const shape = (extra: Record<string, unknown> = {}) => platform({ safekeepers: { outside: { machines: ['keeper-1'] } }, controller: { outside: { machine: 'cp-1', tolerations: [cpToleration] } }, ...extra })
  const placements = () => JSON.parse(k.get('v1', 'configmaps', 'peat', PLACEMENTS_CONFIG_MAP).data['placements.json'])
  const hostOf = (o: any) => o.spec.template.spec.nodeSelector['kubernetes.io/hostname']
  beforeEach(() => {
    dropNode('machine-3')
    k.put(keeperNode)
    k.put(cpNode())
  })

  test('the controller and the broker are made on that machine and nothing else of the platform is; the control layer may probe its kubelet', async () => {
    k.put(shape())
    const r = await reconcile(k)
    expect(r.phase).not.toBe('Failed')
    expect(hostOf(k.get('apps/v1', 'deployments', 'peat', 'storage-controller'))).toBe('cp-1')
    expect(hostOf(k.get('apps/v1', 'deployments', 'peat', 'storage-broker'))).toBe('cp-1')
    expect(k.get('apps/v1', 'deployments', 'peat', 'storage-controller').spec.template.spec.tolerations).toEqual([cpToleration])
    const onIt = [...k.all('deployments'), ...k.all('statefulsets'), ...k.all('jobs')].filter((o) => o.spec.template.spec.nodeSelector?.['kubernetes.io/hostname'] === 'cp-1').map((o) => o.metadata.name).sort()
    expect(onIt).toEqual(['storage-broker', 'storage-controller'])
    expect(placements()).toMatchObject({ controller: 'cp-1', pageservers: [{ id: 1, node: 'machine-1' }, { id: 2, node: 'machine-2' }], safekeepers: [{ id: 1, node: 'machine-1' }, { id: 2, node: 'machine-2' }, { id: 3, node: 'keeper-1' }] })
    expect(env(k.get('apps/v1', 'deployments', 'peat', 'peat-control'))['CONTROLLER_OUTSIDE_MACHINE']).toBe('cp-1')
    // its kubelet port is one the control layer's rule allows, beside the keeper machine's
    const kubelet = k.get('networking.k8s.io/v1', 'networkpolicies', 'peat', 'peat-control').spec.egress.filter((e: any) => e.ports?.some((x: any) => x.port === 10250))[0].to.map((x: any) => x.ipBlock.cidr)
    expect(kubelet).toContain('198.51.100.40/32')
    expect(kubelet).toContain('198.51.100.30/32')
  })
  test('a machine that does not exist is refused by name, and nothing is made', async () => {
    dropNode('cp-1')
    k.put(shape())
    const r = await reconcile(k)
    expect(r.phase).toBe('Failed')
    expect(r.message).toContain('controller.outside.machine: no machine named cp-1')
    expect(k.all('deployments')).toEqual([])
  })
  test('a machine that carries the platform label is refused: it would be a platform machine', async () => {
    k.put(cpNode(true))
    k.put(shape())
    const r = await reconcile(k)
    expect(r.phase).toBe('Failed')
    expect(r.message).toContain('controller.outside.machine: cp-1 carries the label')
    expect(k.all('deployments')).toEqual([])
  })
  test('a platform made on three machines whose third is deleted: its kept placements are chosen again, the keeper slot on the keeper machine, no pageserver moved, and the Platform is not Failed', async () => {
    // made as it was: three machines, a keeper machine, the controller on the third
    k.put(node('machine-3'))
    k.put(platform({ safekeepers: { outside: { machines: ['keeper-1'] } } }))
    await reconcile(k)
    const before = placements()
    expect(before.controller).toBe('machine-3')
    expect(before.safekeepers.map((x: any) => x.node)).toEqual(['machine-1', 'machine-2', 'machine-3'])
    // the third machine leaves; the platform now names the controller's machine outside
    dropNode('machine-3')
    k.put(shape())
    const r = await reconcile(k)
    expect(r.phase).not.toBe('Failed')
    const after = placements()
    expect(after.pageservers).toEqual(before.pageservers)
    expect(after.controller).toBe('cp-1')
    expect(after.safekeepers).toEqual([before.safekeepers[0], before.safekeepers[1], { id: 3, node: 'keeper-1' }])
    expect(hostOf(k.get('apps/v1', 'deployments', 'peat', 'storage-controller'))).toBe('cp-1')
    // nothing of the safekeepers was made, patched or deleted by the operator: they are the control layer's
    expect(k.all('statefulsets').filter((o) => o.metadata.name.startsWith('safekeeper'))).toEqual([])
  })
  test('the same deletion with no controller outside: the controller has no machine, and the Platform says so', async () => {
    k.put(node('machine-3'))
    k.put(platform({ safekeepers: { outside: { machines: ['keeper-1'] } } }))
    await reconcile(k)
    dropNode('machine-3')
    const r = await reconcile(k)
    expect(r.phase).toBe('Failed')
    expect(r.message).toContain('the controller needs a machine with no pageserver')
  })
  test('a pageserver the Platform names on a machine that is deleted is refused, the status saying to name another: the name is the Platform\'s own', async () => {
    k.put(node('machine-3'))
    k.put(shape())
    k.get('peat.zabaca.com/v1alpha1', 'platforms', null, 'peat').spec.pageservers = { count: 2, machines: ['machine-1', 'machine-3'] }
    await reconcile(k)
    dropNode('machine-3')
    const r = await reconcile(k)
    expect(r.phase).toBe('Failed')
    expect(r.message).toContain('machine-3 does not carry the label')
    expect(r.message).toContain('name another machine for this pageserver')
  })
})

describe('the control layer on machines outside the platform\'s', () => {
  const cpToleration = { key: 'node-role.example.com/control-plane', operator: 'Exists', effect: 'NoSchedule' }
  const outsideNode = (name: string, ip: string, labelled = false) => ({ apiVersion: 'v1', kind: 'Node', metadata: { name, labels: { 'kubernetes.io/hostname': name, ...(labelled ? LABEL : {}) } }, status: { addresses: [{ type: 'InternalIP', address: ip }], conditions: [{ type: 'Ready', status: 'True' }] } })
  const shape = (control: Record<string, unknown> = {}) => platform({ control: { outside: { machines: ['cp-1', 'vm-1'], tolerations: [cpToleration] }, ...control } })
  const controlDeployment = () => k.get('apps/v1', 'deployments', 'peat', 'peat-control')
  beforeEach(() => {
    k.put(outsideNode('cp-1', '198.51.100.40'))
    k.put(outsideNode('vm-1', '198.51.100.50'))
  })

  test('the control layer is made on those machines alone, the storage on the platform\'s; its kubelet rule and its environment carry them', async () => {
    k.put(shape())
    const r = await reconcile(k)
    expect(r.phase).not.toBe('Failed')
    const pod = controlDeployment().spec.template.spec
    expect(pod.nodeSelector).toBeUndefined()
    expect(pod.affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution.nodeSelectorTerms).toEqual([{ matchFields: [{ key: 'metadata.name', operator: 'In', values: ['cp-1'] }] }, { matchFields: [{ key: 'metadata.name', operator: 'In', values: ['vm-1'] }] }])
    expect(pod.tolerations).toContainEqual(cpToleration)
    expect(controlDeployment().spec.replicas).toBe(2)
    expect(env(controlDeployment())).toMatchObject({ CONTROL_MACHINES: 'cp-1,vm-1', CONTROL_PREFERRED_MACHINE: 'cp-1' })
    expect(pod.containers[0].env.find((e: any) => e.name === 'NODE_NAME').valueFrom).toEqual({ fieldRef: { fieldPath: 'spec.nodeName' } })
    // nothing else is on them, and the storage is on the labelled machines as before
    const onThem = [...k.all('deployments'), ...k.all('statefulsets'), ...k.all('jobs')].filter((o) => /cp-1|vm-1/.test(JSON.stringify(o.spec.template.spec))).map((o) => o.metadata.name)
    expect(onThem).toEqual(['peat-control'])
    // they are not probed (a witness on a pod's own side of a cut would answer when the pod is cut from the platform), so the kubelet rule does not name them
    const kubelet = k.get('networking.k8s.io/v1', 'networkpolicies', 'peat', 'peat-control').spec.egress.filter((e: any) => e.ports?.some((x: any) => x.port === 10250))[0].to.map((x: any) => x.ipBlock.cidr)
    expect(kubelet).not.toContain('198.51.100.40/32')
    expect(kubelet).not.toContain('198.51.100.50/32')
    // only the acting pod is the Service's endpoint: the Service selects the label that pod puts on itself, which the Deployment's pods do not carry, and the account may patch pods for it
    expect(k.get('v1', 'services', 'peat', 'peat-control').spec.selector).toEqual({ app: 'peat-control', 'peat.zabaca.com/acting': 'true' })
    expect(controlDeployment().spec.template.metadata.labels['peat.zabaca.com/acting']).toBeUndefined()
    expect(k.get('rbac.authorization.k8s.io/v1', 'roles', 'peat', 'peat-control').rules.find((x: any) => x.resources.includes('pods')).verbs).toContain('patch')
  })
  test('a platform that names none keeps the control layer on the platform\'s machines, as before', async () => {
    k.put(platform())
    await reconcile(k)
    expect(controlDeployment().spec.template.spec.nodeSelector).toEqual({ 'peat.zabaca.com/machine': 'true' })
    expect(controlDeployment().spec.template.spec.affinity.nodeAffinity).toBeUndefined()
    expect(env(controlDeployment())['CONTROL_MACHINES']).toBeUndefined()
    // and the Service selects every pod, and the account has no right to patch a pod
    expect(k.get('v1', 'services', 'peat', 'peat-control').spec.selector).toEqual({ app: 'peat-control' })
    expect(k.get('rbac.authorization.k8s.io/v1', 'roles', 'peat', 'peat-control').rules.find((x: any) => x.resources.includes('pods')).verbs).not.toContain('patch')
  })
  test('a control machine that does not exist is said in the status and the pass goes on: its pod waits and the other acts, and the rest of the platform is kept as declared (a controller machine that does not exist still fails the pass)', async () => {
    k.objects.delete([...k.objects.keys()].find((x) => x.endsWith('|vm-1'))!)
    k.put(shape())
    const r = await reconcile(k)
    expect(r.phase).toBe('Installing')
    expect(r.message).toContain('control.outside.machines: no machine named vm-1')
    expect(r.message).not.toContain('no machine named cp-1')
    // the platform is made as for any other, the control layer's Deployment with the pods placed on the machines named (one of which is not there)
    expect(controlDeployment().spec.template.spec.affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution.nodeSelectorTerms).toEqual([{ matchFields: [{ key: 'metadata.name', operator: 'In', values: ['cp-1'] }] }, { matchFields: [{ key: 'metadata.name', operator: 'In', values: ['vm-1'] }] }])
    expect(k.all('deployments').map((o: any) => o.metadata.name)).toContain('storage-controller')
  })
  test('a machine that carries the platform label is refused', async () => {
    k.put(outsideNode('vm-1', '198.51.100.50', true))
    k.put(shape())
    const r = await reconcile(k)
    expect(r.phase).toBe('Failed')
    expect(r.message).toContain('control.outside.machines: vm-1 carries the label')
    expect(k.all('deployments')).toEqual([])
  })
  test('more pods than machines is refused, with the count and what to do', async () => {
    k.put(shape({ replicas: 3 }))
    const r = await reconcile(k)
    expect(r.phase).toBe('Failed')
    expect(r.message).toContain('control.replicas: 3 pods do not fit the 2 machines')
  })
})

describe('the machine of the only pageserver is lost', () => {
  const dropNode = (name: string) => k.objects.delete([...k.objects.keys()].find((x) => x.endsWith(`|${name}`))!)
  const placements = () => JSON.parse(k.get('v1', 'configmaps', 'peat', PLACEMENTS_CONFIG_MAP).data['placements.json'])
  const pinOf = (o: any) => o.spec.template.spec.nodeSelector['kubernetes.io/hostname']
  const pod = (name: string, nodeName: string) => k.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name, namespace: 'peat', uid: `u-${name}` }, spec: { nodeName }, status: { conditions: [{ type: 'Ready', status: 'True' }] } })
  const podOf = () => k.get('v1', 'pods', 'peat', 'pageserver-w1-0')
  const scriptOf = () => String(k.get('apps/v1', 'statefulsets', 'peat', 'pageserver-w1').spec.template.spec.initContainers[1].args[0])
  const envOf = () => k.get('apps/v1', 'statefulsets', 'peat', 'pageserver-w1').spec.template.spec.containers[0].env as any[]
  /** A one-machine platform run to Ready on machine-1, its pageserver's pod there. */
  const running = async (zone?: 'legacy') => {
    k.put(platform({ spread: 'none', pageservers: { count: 1 }, gateways: { count: 1 }, control: { replicas: 1 } }))
    await reconcile(k)
    if (zone === 'legacy') {
      // a platform made before zones were kept: its placement has none, and its pod registers under its machine's name
      const cm = k.get('v1', 'configmaps', 'peat', PLACEMENTS_CONFIG_MAP)
      const kept = JSON.parse(cm.data['placements.json'])
      cm.data['placements.json'] = JSON.stringify({ ...kept, pageservers: kept.pageservers.map(({ id, node }: any) => ({ id, node })) })
      await reconcile(k)
    }
    for (const o of [...k.all('deployments'), ...k.all('statefulsets')]) o.status = { readyReplicas: o.spec.replicas, updatedReplicas: o.spec.replicas }
    for (const i of [1, 2, 3]) k.put({ apiVersion: 'apps/v1', kind: 'StatefulSet', metadata: { name: `safekeeper-w${i}`, namespace: 'peat', labels: { 'peat-sk': 'true' } }, spec: { replicas: 1, template: { spec: { nodeSelector: { 'kubernetes.io/hostname': 'machine-1' }, containers: [{ name: 'safekeeper', image: 'ghcr.io/zabaca/peat/storage:release-2026-12-01' }] } } }, status: { readyReplicas: 1, updatedReplicas: 1 } })
    pod('pageserver-w1-0', 'machine-1')
    const r = await reconcile(k)
    expect(r.phase, r.message).toBe('Ready')
  }

  test('its Node deleted: the pageserver, the controller and the broker go to the other machine at once, with no walk of settings, and the pod made again', async () => {
    await running('legacy')
    expect(pinOf(k.get('apps/v1', 'statefulsets', 'peat', 'pageserver-w1'))).toBe('machine-1')
    const before = placements()
    dropNode('machine-1')
    const r = await reconcile(k)
    expect(r.phase).not.toBe('Failed')
    // no walk of settings is held up for the pieces that were moved: the control layer's own step (its seed of keepers names the machine
    // they were on, and the replacement of the keepers is the control layer's) is the only one, and it waits on its own checks
    expect(statusOf().upgrade?.steps ?? []).not.toContain('controller')
    expect(statusOf().upgrade?.steps ?? []).not.toContain('pageserver-w1')
    expect(placements().pageservers).toEqual([{ id: 1, node: 'machine-2', zone: 'machine-1' }])
    expect(before.pageservers).toEqual([{ id: 1, node: 'machine-1' }])
    expect(pinOf(k.get('apps/v1', 'statefulsets', 'peat', 'pageserver-w1'))).toBe('machine-2')
    expect(pinOf(k.get('apps/v1', 'deployments', 'peat', 'storage-controller'))).toBe('machine-2')
    expect(pinOf(k.get('apps/v1', 'deployments', 'peat', 'storage-broker'))).toBe('machine-2')
    // its zone is the name of the machine it left, kept as it was registered
    expect(envOf().find((e) => e.name === 'PEAT_ZONE')).toEqual({ name: 'PEAT_ZONE', value: 'machine-1' })
    expect(scriptOf()).toContain("availability_zone='${PEAT_ZONE}'")
    expect(scriptOf()).toContain('"$PEAT_ZONE" > /vol/neon/metadata.json')
    // the pod bound to the lost machine is deleted, to be made again by its StatefulSet on the new template
    expect(podOf()).toBeUndefined()
    // and it is done once: the next pass changes nothing and starts nothing
    const after = JSON.stringify([...k.all('deployments'), ...k.all('statefulsets')].map((o) => o.spec.template))
    await reconcile(k)
    expect(JSON.stringify([...k.all('deployments'), ...k.all('statefulsets')].map((o) => o.spec.template))).toBe(after)
    expect(statusOf().upgrade?.steps ?? []).not.toContain('controller')
  })

  test('a machine that is only unreachable (its Node still there, not Ready) moves nothing: two pageservers of one identity are the danger', async () => {
    await running()
    const before = JSON.stringify([placements(), ...[...k.all('deployments'), ...k.all('statefulsets')].map((o) => o.spec.template)])
    const n = k.get('v1', 'nodes', null, 'machine-1')
    n.status = { conditions: [{ type: 'Ready', status: 'Unknown' }] }
    n.spec = { taints: [{ key: 'node.kubernetes.io/unreachable', effect: 'NoExecute' }] }
    for (let i = 0; i < 3; i++) expect((await reconcile(k)).phase).not.toBe('Failed')
    expect(JSON.stringify([placements(), ...[...k.all('deployments'), ...k.all('statefulsets')].map((o) => o.spec.template)])).toBe(before)
    expect(podOf()).toBeDefined()
    // it returns: still where it was
    n.status = { conditions: [{ type: 'Ready', status: 'True' }] }
    await reconcile(k)
    expect(pinOf(k.get('apps/v1', 'statefulsets', 'peat', 'pageserver-w1'))).toBe('machine-1')
    expect(podOf()).toBeDefined()
  })

  test('a machine whose label is taken off, its Node still there, is still refused, and the status says to delete the Node when the machine is lost', async () => {
    await running()
    delete k.get('v1', 'nodes', null, 'machine-1').metadata.labels['peat.zabaca.com/machine']
    const r = await reconcile(k)
    expect(r.phase).toBe('Failed')
    expect(r.message).toContain('machine-1 does not carry the label')
    expect(r.message).toContain('kubectl delete node machine-1')
    expect(pinOf(k.get('apps/v1', 'statefulsets', 'peat', 'pageserver-w1'))).toBe('machine-1')
  })

  test('a pageserver pod made again from the old template while its machine was going (Pending for the machine that is gone) is deleted; one of the current template, or one that runs, is not', async () => {
    await running()
    const sts = () => k.get('apps/v1', 'statefulsets', 'peat', 'pageserver-w1')
    const seen = (yes = true) => { sts().status = { ...sts().status, updateRevision: 'rev-new', observedGeneration: yes ? 1000 : 0 } }
    const pending = (rev: string) => k.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: 'pageserver-w1-0', namespace: 'peat', uid: `u-${rev}`, labels: { 'controller-revision-hash': rev } }, spec: {}, status: { phase: 'Pending' } })
    seen()
    pending('rev-new')
    await reconcile(k)
    expect(podOf()).toBeDefined()
    seen()
    pending('rev-old')
    await reconcile(k)
    expect(podOf()).toBeUndefined()
    // not while its StatefulSet's controller has not seen the template: its revision is the old one's still
    seen(false)
    pending('rev-old')
    await reconcile(k)
    expect(podOf()).toBeDefined()
  })

  describe('the record of placements is read, never guessed', () => {
    const path = '/api/v1/namespaces/peat/configmaps/' + PLACEMENTS_CONFIG_MAP
    const state = () => JSON.stringify([placements(), ...[...k.all('deployments'), ...k.all('statefulsets')].map((o) => o.spec.template)])
    const passFails = async () => { let thrown: unknown; try { await reconcile(k) } catch (e) { thrown = e } return thrown }
    for (const status of [429, 500, 503]) {
      test(`an answer of ${status} to its read stops the pass and writes nothing: the pageserver is not chosen again`, async () => {
        await running('legacy')
        const before = state()
        const rv = k.get('v1', 'configmaps', 'peat', PLACEMENTS_CONFIG_MAP).metadata.resourceVersion
        k.forced.set(`GET ${path}`, { status, json: { message: 'busy' } })
        expect(await passFails()).toBeDefined()
        k.forced.delete(`GET ${path}`)
        expect(k.get('v1', 'configmaps', 'peat', PLACEMENTS_CONFIG_MAP).metadata.resourceVersion).toBe(rv)
        expect(state()).toBe(before)
        expect((await reconcile(k)).phase).toBe('Ready')
      })
    }
    test('a record that does not parse stops the pass and writes nothing', async () => {
      await running('legacy')
      const cm = k.get('v1', 'configmaps', 'peat', PLACEMENTS_CONFIG_MAP)
      cm.data['placements.json'] = '{"pageservers": [{"id":1,'
      const before = JSON.stringify(cm)
      expect(await passFails()).toBeDefined()
      expect(JSON.stringify(k.get('v1', 'configmaps', 'peat', PLACEMENTS_CONFIG_MAP))).toBe(before)
      expect(pinOf(k.get('apps/v1', 'statefulsets', 'peat', 'pageserver-w1'))).toBe('machine-1')
      for (const bad of ['[]', 'null', '"x"']) { cm.data['placements.json'] = bad; expect(await passFails()).toBeDefined() }
      delete cm.data['placements.json']
      expect(await passFails()).toBeDefined()
    })
    test('no record on a new platform is a first install: placements are chosen and written', async () => {
      k.put(platform({ spread: 'none', pageservers: { count: 1 } }))
      expect((await reconcile(k)).phase).toBe('Installing')
      expect(placements().pageservers).toEqual([{ id: 1, node: 'machine-1', zone: 'pageserver-1' }])
    })
    test('no record on a platform that has run is refused, with the way on, and nothing is written; its pieces are left as they are', async () => {
      await running('legacy')
      const before = state()
      k.objects.delete([...k.objects.keys()].find((x) => x.endsWith(`|${PLACEMENTS_CONFIG_MAP}`))!)
      const r = await reconcile(k)
      expect(r.phase).toBe('Failed')
      expect(r.message).toContain('is missing on a platform that has run')
      expect(r.message).toContain('kubectl -n peat create configmap peat-placements')
      expect(k.get('v1', 'configmaps', 'peat', PLACEMENTS_CONFIG_MAP)).toBeUndefined()
      expect([...k.all('deployments'), ...k.all('statefulsets')].map((o) => o.spec.template)).toEqual(JSON.parse(before).slice(1))
    })
    test('the same when the status is lost: the pageserver\'s StatefulSet says the platform has run', async () => {
      await running('legacy')
      const p = k.get('peat.zabaca.com/v1alpha1', 'platforms', null, 'peat')
      delete p.status
      k.objects.delete([...k.objects.keys()].find((x) => x.endsWith(`|${PLACEMENTS_CONFIG_MAP}`))!)
      expect((await reconcile(k)).message).toContain('is missing on a platform that has run')
    })
    test('and when it is not Ready yet but its pageserver was made (a first install that stopped half way): refused too, since the pageserver may have data', async () => {
      k.put(platform({ spread: 'none', pageservers: { count: 1 } }))
      await reconcile(k)
      k.objects.delete([...k.objects.keys()].find((x) => x.endsWith(`|${PLACEMENTS_CONFIG_MAP}`))!)
      expect((await reconcile(k)).message).toContain('is missing on a platform that has run')
    })
  })

  test('a platform made with this release registers its pageserver under a zone of its own, so a machine change keeps it; none is the machine\'s name', async () => {
    await running()
    expect(placements().pageservers).toEqual([{ id: 1, node: 'machine-1', zone: 'pageserver-1' }])
    expect(envOf().find((e) => e.name === 'PEAT_ZONE')?.value).toBe('pageserver-1')
    dropNode('machine-1')
    await reconcile(k)
    expect(placements().pageservers).toEqual([{ id: 1, node: 'machine-2', zone: 'pageserver-1' }])
    expect(envOf().find((e) => e.name === 'PEAT_ZONE')?.value).toBe('pageserver-1')
  })

  test('a platform running with no zone recorded is changed by nothing: its placement and its pod template are as they were', async () => {
    await running('legacy')
    const before = JSON.stringify([placements(), ...[...k.all('deployments'), ...k.all('statefulsets')].map((o) => o.spec.template)])
    expect(scriptOf()).toContain("availability_zone='${NODE_NAME}'")
    expect(envOf().find((e) => e.name === 'PEAT_ZONE')).toBeUndefined()
    await reconcile(k)
    expect(JSON.stringify([placements(), ...[...k.all('deployments'), ...k.all('statefulsets')].map((o) => o.spec.template)])).toBe(before)
    expect(statusOf().upgrade).toBeUndefined()
  })

  test('the Platform names the zones of a platform made again over a store whose records are restored', async () => {
    k.put(platform({ spread: 'none', pageservers: { count: 1, zones: ['machine-old'] }, gateways: { count: 1 }, control: { replicas: 1 } }))
    await reconcile(k)
    expect(placements().pageservers).toEqual([{ id: 1, node: 'machine-1', zone: 'machine-old' }])
    expect(envOf().find((e) => e.name === 'PEAT_ZONE')?.value).toBe('machine-old')
  })
})
