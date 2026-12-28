import { describe, expect, test } from 'bun:test'
import { crds } from '../src/api/crds'
import { platformSpec, type Platform } from '../src/api/v1alpha1'
import { controlUser, frontDoor } from '../src/names'
import { AUTH_PRIVATE, makeMissing } from '../src/operator/keys'
import { storageOf } from '../src/operator/storage'
import { pageserverTuning, safekeeperStatefulSet, uploadLimitsProblem } from '../src/storage-spec'
import { choosePlacements, resolve, specOf, type Resolved } from '../src/operator/platform'
import { COMPUTE_POLICY, CONTROL_ACCOUNT, EXEC_SHAPE_POLICY, NODE_POLICY, SECRETS, SERVICE_POLICY, STATEFULSET_POLICY, controlEnv, moveExecGrant, pageserver, render, safekeeperPlacement, type Manifest } from '../src/operator/render'

// What the operator renders for a platform: where each pod runs, what it mounts and reads, what each account may do, what may reach each
// pod, and the admission rules that hold the control layer's account. Read from the objects, as the API server would receive them.
// The guards' expressions are judged here as declared only; the install test applies them to a real API server.

const MACHINES = ['machine-1', 'machine-2', 'machine-3']
const KEPT = makeMissing({})

function resolved(spec: Record<string, unknown> = {}, machines = MACHINES): Resolved {
  const p = {
    apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Platform', metadata: { name: 'peat' },
    spec: { release: 'release-2026-12-01', objectStore: { endpoint: 'https://s3.example.com', bucket: 'peat-data', credentialsSecret: 'peat-store' }, ...spec },
  } as unknown as Platform
  const checked = specOf(p)
  if ('errors' in checked) throw new Error(checked.errors.join('; '))
  const chosen = choosePlacements(checked.spec, machines)
  if ('errors' in chosen) throw new Error(chosen.errors.join('; '))
  return resolve(p, checked.spec, chosen.placements)
}

const r = resolved()
const all = render(r, KEPT)
const trial = resolved({ spread: 'none', pageservers: { count: 1 }, gateways: { count: 1 }, control: { replicas: 1 } }, ['machine-1'])
const trialAll = render(trial, KEPT)
const tainted = resolved({ machines: { label: { key: 'peat.zabaca.com/machine', value: 'true' }, taint: { key: 'example.com/dedicated', value: 'peat', effect: 'NoSchedule' } } })
const taintedAll = render(tainted, KEPT)

const workloads = (ms: Manifest[]) => ms.filter((m) => ['Deployment', 'StatefulSet', 'Job'].includes(m.kind))
const podOf = (m: Manifest) => m.spec.template.spec
const named = (ms: Manifest[], kind: string, name: string, namespace?: string) => ms.find((m) => m.kind === kind && m.metadata.name === name && (!namespace || m.metadata.namespace === namespace))!
const containersOf = (m: Manifest): any[] => [...(podOf(m).initContainers ?? []), ...podOf(m).containers]
const nodeOf = (m: Manifest) => podOf(m).nodeSelector?.['kubernetes.io/hostname']

describe('where the pods run', () => {
  test('every pod but the keeper machines\' prep selects the platform\'s machine label', () => {
    const ws = workloads(all)
    expect(ws.length).toBeGreaterThan(5)
    for (const m of ws) expect([m.metadata.name, podOf(m).nodeSelector?.['peat.zabaca.com/machine']]).toEqual([m.metadata.name, 'true'])
  })
  test('the machines\' taint, when one is set, is tolerated by every pod; none is tolerated when none is set', () => {
    for (const m of workloads(taintedAll)) expect([m.metadata.name, (podOf(m).tolerations as any[]).some((t) => t.key === 'example.com/dedicated' && t.value === 'peat' && t.effect === 'NoSchedule')]).toEqual([m.metadata.name, true])
    for (const m of workloads(all)) expect((podOf(m).tolerations ?? []).some((t: any) => t.key === 'example.com/dedicated')).toBe(false)
  })
  test('spread machines: two pageservers on two machines, the controller and the broker on the third, never beside a pageserver', () => {
    const ps = all.filter((m) => m.kind === 'StatefulSet' && m.metadata.name.startsWith('pageserver-w'))
    expect(ps.map((m) => m.metadata.name).sort()).toEqual(['pageserver-w1', 'pageserver-w2'])
    const psNodes = ps.map(nodeOf)
    expect(new Set(psNodes).size).toBe(2)
    const ctl = nodeOf(named(all, 'Deployment', 'storage-controller'))
    expect(psNodes).not.toContain(ctl)
    expect(nodeOf(named(all, 'Deployment', 'storage-broker'))).toBe(ctl)
    expect(MACHINES).toContain(ctl)
  })
  test('the control layer and the gateways: replicas as declared, on different machines (required anti-affinity), and they leave a dead machine after 5 s', () => {
    for (const [name, ns] of [['peat-control', 'peat'], ['peat-gateway', 'peat-gateway']] as const) {
      const d = named(all, 'Deployment', name, ns)
      expect(d.spec.replicas).toBe(2)
      expect(podOf(d).affinity.podAntiAffinity.requiredDuringSchedulingIgnoredDuringExecution[0].topologyKey).toBe('kubernetes.io/hostname')
      expect((podOf(d).tolerations as any[]).filter((t) => t.tolerationSeconds === 5).map((t) => t.key).sort()).toEqual(['node.kubernetes.io/not-ready', 'node.kubernetes.io/unreachable'])
    }
  })
  test('spread none: every pinned piece on the one machine, one replica each, no anti-affinity', () => {
    for (const m of workloads(trialAll)) if (nodeOf(m)) expect(nodeOf(m)).toBe('machine-1')
    for (const name of ['peat-control', 'peat-gateway']) {
      const d = trialAll.find((m) => m.kind === 'Deployment' && m.metadata.name === name)!
      expect(d.spec.replicas).toBe(1)
      expect(podOf(d).affinity).toBeUndefined()
    }
  })
  test('every object is in one of the platform\'s four namespaces, or cluster-scoped', () => {
    const nss = new Set(['peat', 'peat-compute', 'peat-gateway', 'peat-db'])
    // the one exception: the operator's own way out to the store, in the operator's namespace (the install file cannot name the store)
    const outside = all.filter((m) => m.metadata.namespace && !nss.has(m.metadata.namespace))
    expect(outside.map((m) => `${m.kind}/${m.metadata.namespace}/${m.metadata.name}`)).toEqual(['NetworkPolicy/peat-system/peat-operator-store'])
    for (const m of all) if (m.metadata.namespace && m !== outside[0]) expect([m.kind, m.metadata.name, nss.has(m.metadata.namespace)]).toEqual([m.kind, m.metadata.name, true])
    expect(all.filter((m) => !m.metadata.namespace).map((m) => m.kind).sort()).toEqual([
      'ClusterRole', 'ClusterRole', 'ClusterRole', 'ClusterRoleBinding', 'ClusterRoleBinding', 'ClusterRoleBinding', 'Namespace', 'Namespace', 'Namespace', 'Namespace',
      ...Array(5).fill('ValidatingAdmissionPolicy'), ...Array(5).fill('ValidatingAdmissionPolicyBinding'),
    ])
  })
  test('the namespaces\' pod security: the platform\'s privileged (host directories), the computes\' baseline, the gateways\' and the databases\' restricted', () => {
    const level = (n: string) => named(all, 'Namespace', n).metadata.labels!['pod-security.kubernetes.io/enforce']
    expect([level('peat'), level('peat-compute'), level('peat-gateway'), level('peat-db')]).toEqual(['privileged', 'baseline', 'restricted', 'restricted'])
  })
})

describe('volumes', () => {
  test('every hostPath is of type Directory unless the Platform asks for create (then unchecked, made by the runtime on the machine): a volume that did not provision fails the pod', () => {
    const paths = (ms: Manifest[]) => workloads(ms).flatMap((m) => (podOf(m).volumes ?? []).filter((v: any) => v.hostPath).map((v: any) => v.hostPath))
    expect(paths(all).length).toBeGreaterThan(0)
    for (const h of paths(all)) expect(h.type).toBe('Directory')
    const made = paths(render(resolved({ pageservers: { storage: { hostPath: { path: '/var/lib/peat/pageserver', create: true } } } }), KEPT)).filter((h) => h.path === '/var/lib/peat/pageserver')
    expect(made.map((h) => h.type)).toEqual(['', ''])
  })
  test('the pageserver\'s data is a directory of its own in the machine\'s volume, made by a root init container, refused when it holds another node\'s identity', () => {
    const ps = named(all, 'StatefulSet', 'pageserver-w1')
    expect(podOf(ps).initContainers[0]).toMatchObject({ name: 'prep', securityContext: { runAsUser: 0 } })
    expect(podOf(ps).initContainers[1].args[0]).toContain('refusing to start: this directory belongs to')
    // the machine's volume mounted as itself and its folder `neon` addressed inside: never a subPath, which Talos's kubelet resolves in its own view
    for (const c of [...podOf(ps).initContainers, ...podOf(ps).containers]) for (const m of c.volumeMounts) expect(m.subPath).toBeUndefined()
    expect(podOf(ps).containers[0].volumeMounts).toContainEqual({ name: 'volume', mountPath: '/vol' })
    // a wiped folder under a running pageserver: the liveness probe fails, and the restart runs the same config script (the identity guard
    // with it) before the pageserver, which makes the folder again (the volume's root is the pageserver's)
    const main = podOf(ps).containers[0]
    expect(main.command[0]).toBe('/bin/sh')
    expect(main.command[2]).toBe(`${podOf(ps).initContainers[1].args[0]}exec /usr/local/bin/pageserver -D /vol/neon\n`)
    expect(main.command[2]).toStartWith('set -eu\nid=1\nmkdir -p /vol/neon\n')
    expect(main.livenessProbe).toEqual({ exec: { command: ['/bin/sh', '-c', 'test -f /vol/neon/identity.toml'] }, periodSeconds: 10, timeoutSeconds: 5, failureThreshold: 3 })
    expect(main.volumeMounts).toContainEqual({ name: 'tok', mountPath: '/tok' })
    expect(main.env).toContainEqual({ name: 'NODE_NAME', valueFrom: { fieldRef: { fieldPath: 'spec.nodeName' } } })
    expect(podOf(ps).initContainers[0].command[2]).toBe('set -eu; chown 1000:1000 /vol; mkdir -p /vol/neon; chown 1000:1000 /vol/neon')
    expect(podOf(ps).initContainers[1].args[0]).toContain('echo "id=$id" > /vol/neon/identity.toml')
    expect(podOf(ps).initContainers[1].args[0]).not.toContain('/data')
  })
  test('the zone a pageserver registers under is its own when its placement has one, and its machine\'s name when it has none, as before zones were kept', () => {
    const scripts = (ps: Manifest) => podOf(ps).initContainers[1].args[0] as string
    const own = pageserver(r, { id: 1, node: 'machine-1', zone: 'pageserver-1' })
    const legacy = pageserver(r, { id: 1, node: 'machine-1' })
    expect(scripts(own)).toContain("availability_zone='${PEAT_ZONE}'")
    expect(scripts(own)).toContain('"$PEAT_ZONE" > /vol/neon/metadata.json')
    expect(scripts(own)).not.toContain('NODE_NAME')
    for (const c of [podOf(own).initContainers[1], podOf(own).containers[0]]) expect(c.env).toContainEqual({ name: 'PEAT_ZONE', value: 'pageserver-1' })
    // the placement with no zone is the pod it always was: the machine's name, no further variable
    expect(scripts(legacy)).toContain("availability_zone='${NODE_NAME}'")
    expect(scripts(legacy)).toContain('"$NODE_NAME" > /vol/neon/metadata.json')
    expect(JSON.stringify(legacy)).not.toContain('PEAT_ZONE')
    // the machine the pod runs on is no part of what it registers under
    expect(scripts(pageserver(r, { id: 1, node: 'machine-2', zone: 'pageserver-1' }))).toBe(scripts(own))
  })
  test('no workload of the render mounts a host directory through subPath', () => {
    for (const m of workloads(all)) {
      const pod = podOf(m)
      const host = new Set((pod.volumes ?? []).filter((v: any) => v.hostPath).map((v: any) => v.name))
      for (const c of [...(pod.initContainers ?? []), ...(pod.containers ?? [])]) for (const v of c.volumeMounts ?? []) if (host.has(v.name)) expect(v.subPath, `${m.metadata.name}/${c.name}`).toBeUndefined()
    }
  })
  test('a compute\'s scratch is capped: the setting reaches the control layer', () => {
    const env = Object.fromEntries((podOf(named(all, 'Deployment', 'peat-control')).containers[0].env as any[]).filter((e) => 'value' in e).map((e) => [e.name, e.value]))
    expect(env['PGDATA_LIMIT']).toBe('2Gi')
    // the cache's ceiling is each database's own most; `computes.cache` reaches the control layer only at 0 (off), and `computes.cacheMax` is the optional bound
    expect(env['COMPUTE_CACHE']).toBeUndefined()
    expect(env['COMPUTE_CACHE_MAX']).toBeUndefined()
    expect(['COMPUTE_STEP_WIDTH', 'COMPUTE_STEP_BUFFER_SHARE', 'COMPUTE_STEP_CONNECTIONS_PER_GIB', 'COMPUTE_STEP_MAX_CONNECTIONS', 'COMPUTE_STEP_REQUEST_BUFFERS'].map((k) => env[k])).toEqual(['2', '0.25', '100', '4000', '2'])
  })
  test('the cache is off at computes.cache 0, a stored value is never handed over, the bound and the step rules are', () => {
    const envOf = (computes: Record<string, unknown>) => {
      const m = render(resolved({ computes }), KEPT)
      return Object.fromEntries((podOf(named(m, 'Deployment', 'peat-control')).containers[0].env as any[]).filter((e) => 'value' in e).map((e) => [e.name, e.value]))
    }
    expect(envOf({ cache: '0' })['COMPUTE_CACHE']).toBe('0')
    expect(envOf({ cache: '0Gi' })['COMPUTE_CACHE']).toBe('0')
    // a Platform made before the ceiling was each database's own stored 1Gi (or 8Gi): not a choice, and not passed on
    expect(envOf({ cache: '1Gi' })['COMPUTE_CACHE']).toBeUndefined()
    expect(envOf({ cache: '8Gi' })['COMPUTE_CACHE']).toBeUndefined()
    expect(envOf({ cacheMax: '16Gi' })['COMPUTE_CACHE_MAX']).toBe('16Gi')
    // /dev/shm: nothing is handed over unless the Platform sets it (the compute then takes half of its limit)
    expect(envOf({})['COMPUTE_SHM']).toBeUndefined()
    expect(envOf({ shm: '25%' })['COMPUTE_SHM']).toBe('25%')
    expect(envOf({ shm: '512Mi' })['COMPUTE_SHM']).toBe('512Mi')
    // a bound of 0 reaches the control layer as it is, where it turns the cache off (cacheRuleOf), as `computes.cache` 0 does
    expect(envOf({ cacheMax: '0' })['COMPUTE_CACHE_MAX']).toBe('0')
    const e = envOf({ steps: { width: 2, bufferShare: 0.125, connectionsPerGiB: 50, maxConnections: 1000, requestBuffers: 3 } })
    expect(['COMPUTE_STEP_WIDTH', 'COMPUTE_STEP_BUFFER_SHARE', 'COMPUTE_STEP_CONNECTIONS_PER_GIB', 'COMPUTE_STEP_MAX_CONNECTIONS', 'COMPUTE_STEP_REQUEST_BUFFERS'].map((k) => e[k])).toEqual(['2', '0.125', '50', '1000', '3'])
  })
})

describe('secrets', () => {
  const made = new Set(all.filter((m) => m.kind === 'Secret').map((m) => `${m.metadata.namespace}/${m.metadata.name}`))
  test('no rendered Secret is made twice', () => {
    const list = all.filter((m) => m.kind === 'Secret').map((m) => `${m.metadata.namespace}/${m.metadata.name}`)
    expect(list.length).toBe(new Set(list).size)
  })
  test('every Secret a pod reads (env, volume) is one the renderer makes, or the store\'s or the records\' the Platform names', () => {
    const withPostgres = resolved({ controller: { records: 'postgres', postgres: { urlSecret: 'records-db' } } })
    for (const [res, ms] of [[r, all], [withPostgres, render(withPostgres, KEPT)]] as const) {
      const ok = new Set([...ms.filter((m) => m.kind === 'Secret').map((m) => `${m.metadata.namespace}/${m.metadata.name}`), `peat/${res.store.pageservers.credentialsSecret}`, ...(res.spec.controller.postgres ? [`peat/${res.spec.controller.postgres.urlSecret}`] : [])])
      for (const m of workloads(ms)) {
        const ns = m.metadata.namespace
        const reads = [
          ...containersOf(m).flatMap((c) => (c.env ?? []).map((e: any) => e.valueFrom?.secretKeyRef?.name).filter(Boolean)),
          ...(podOf(m).volumes ?? []).map((v: any) => v.secret?.secretName).filter(Boolean),
        ]
        for (const s of reads) expect([m.metadata.name, `${ns}/${s}`, ok.has(`${ns}/${s}`)]).toEqual([m.metadata.name, `${ns}/${s}`, true])
      }
    }
  })
  test('the signing key (the private half) reaches the control layer alone; the authority\'s key reaches it in its own namespace', () => {
    const holders = workloads(all).filter((m) => (podOf(m).volumes ?? []).some((v: any) => v.secret?.secretName === SECRETS.controlKey) || containersOf(m).some((c) => (c.env ?? []).some((e: any) => e.valueFrom?.secretKeyRef?.name === SECRETS.controlKey)))
    expect(holders.map((m) => m.metadata.name)).toEqual(['peat-control'])
    expect(made.has(`peat/${SECRETS.caKey}`)).toBe(true)
    const caReaders = workloads(all).filter((m) => (podOf(m).volumes ?? []).some((v: any) => v.secret?.secretName === SECRETS.caKey))
    expect(caReaders.map((m) => m.metadata.name)).toEqual(['peat-control'])
  })
  test('with an issuer named, the authority\'s key is not copied to the platform namespace', () => {
    const withIssuer = render(resolved({ certificates: { issuer: { name: 'my-issuer' } } }), KEPT)
    expect(withIssuer.some((m) => m.kind === 'Secret' && m.metadata.name === SECRETS.caKey)).toBe(false)
  })
})

describe('the control layer\'s account', () => {
  // what control.ts calls, per namespace (test/control.test.ts reads the program for it): its Roles grant exactly this
  const NEEDS: Record<string, { group: string; resource: string; verbs: string[] }[]> = {
    peat: [
      { group: '', resource: 'pods', verbs: ['get', 'list', 'delete'] },
      { group: '', resource: 'secrets', verbs: ['get', 'list', 'create', 'update', 'patch', 'delete'] },
      { group: '', resource: 'configmaps', verbs: ['get', 'list', 'create', 'update', 'patch', 'delete'] },
      { group: 'apps', resource: 'statefulsets', verbs: ['get', 'list', 'create', 'update', 'delete'] },
      { group: 'batch', resource: 'jobs', verbs: ['get'] },
      { group: 'coordination.k8s.io', resource: 'leases', verbs: ['get', 'list', 'create', 'update', 'patch'] },
      { group: '', resource: 'serviceaccounts/token', verbs: ['create'] },
    ],
    'peat-compute': [
      { group: '', resource: 'pods', verbs: ['get', 'list', 'delete'] },
      { group: '', resource: 'pods/resize', verbs: ['patch'] },
      { group: '', resource: 'secrets', verbs: ['get', 'list', 'create', 'update', 'patch', 'delete'] },
      { group: 'apps', resource: 'deployments', verbs: ['get', 'list', 'create', 'update', 'patch', 'delete'] },
      { group: 'cert-manager.io', resource: 'certificates', verbs: ['get', 'list', 'create', 'update', 'patch', 'delete'] },
      // a disruption budget on each awake compute, so that a drain waits for its rollover (and made and lifted by nothing else)
      { group: 'policy', resource: 'poddisruptionbudgets', verbs: ['get', 'list', 'create', 'delete'] },
    ],
    'peat-db': [{ group: '', resource: 'services', verbs: ['get', 'list', 'create', 'update', 'delete'] }],
    'peat-gateway': [{ group: '', resource: 'pods', verbs: ['get', 'list', 'delete'] }],
  }
  const flat = (rules: any[]) => rules.flatMap((x) => x.apiGroups.flatMap((g: string) => x.resources.map((res: string) => ({ group: g, resource: res, verbs: [...x.verbs].sort() })))).sort((a, b) => `${a.group}/${a.resource}`.localeCompare(`${b.group}/${b.resource}`))
  test('a Role in each of the four namespaces granting what the program calls and nothing more, bound to its account alone', () => {
    const roles = all.filter((m) => m.kind === 'Role' && m.metadata.name === CONTROL_ACCOUNT)
    expect(roles.map((x) => x.metadata.namespace).sort()).toEqual(Object.keys(NEEDS).sort())
    for (const role of roles) {
      const want = NEEDS[role.metadata.namespace!]!.map((x) => ({ ...x, verbs: [...x.verbs].sort() })).sort((a, b) => `${a.group}/${a.resource}`.localeCompare(`${b.group}/${b.resource}`))
      expect([role.metadata.namespace, flat(role.rules)]).toEqual([role.metadata.namespace, want])
      const binding = named(all, 'RoleBinding', CONTROL_ACCOUNT, role.metadata.namespace)
      expect(binding.subjects).toEqual([{ kind: 'ServiceAccount', name: CONTROL_ACCOUNT, namespace: 'peat' }])
    }
  })
  test('no wildcard in any Role or ClusterRole the operator renders', () => {
    for (const role of all.filter((m) => m.kind === 'Role' || m.kind === 'ClusterRole')) for (const x of role.rules) for (const v of [...x.apiGroups, ...x.resources, ...x.verbs]) expect([role.metadata.name, v]).not.toEqual([role.metadata.name, '*'])
  })
  test('the two cluster-wide grants: Nodes, get, list and patch, never create or delete (the node guard holds the patch to the platform\'s machines); and the Database objects, the databases\' records, with their status', () => {
    const crs = all.filter((m) => m.kind === 'ClusterRole' && m.metadata.name !== 'peat-stats')
    expect(crs.map((m) => m.metadata.name)).toEqual([`${CONTROL_ACCOUNT}-nodes`, `${CONTROL_ACCOUNT}-databases`])
    expect(crs[0]!.rules).toEqual([{ apiGroups: [''], resources: ['nodes'], verbs: ['get', 'list', 'patch'] }])
    // what is shown to a kubelet is a token of an account of its own, which reads a node's stats and nothing else; the control layer may only ask for that one account's token
    const stats = all.filter((m) => m.metadata.name === 'peat-stats')
    expect(stats.map((m) => m.kind).sort()).toEqual(['ClusterRole', 'ClusterRoleBinding', 'ServiceAccount'])
    expect(stats.find((m) => m.kind === 'ClusterRole')!.rules).toEqual([{ apiGroups: [''], resources: ['nodes/stats'], verbs: ['get'] }])
    expect(stats.find((m) => m.kind === 'ClusterRoleBinding')!.subjects).toEqual([{ kind: 'ServiceAccount', name: 'peat-stats', namespace: 'peat' }])
    expect(stats.find((m) => m.kind === 'ServiceAccount')!.automountServiceAccountToken).toBe(false)
    const own = all.find((m) => m.kind === 'Role' && m.metadata.namespace === 'peat' && m.metadata.name === CONTROL_ACCOUNT)!
    expect(own.rules.find((x: any) => x.resources.includes('serviceaccounts/token'))).toEqual({ apiGroups: [''], resources: ['serviceaccounts/token'], resourceNames: ['peat-stats'], verbs: ['create'] })
    expect(crs[1]!.rules).toEqual([
      { apiGroups: ['peat.zabaca.com'], resources: ['databases'], verbs: ['get', 'list', 'watch', 'create', 'patch', 'update', 'delete'] },
      { apiGroups: ['peat.zabaca.com'], resources: ['databases/status'], verbs: ['get', 'patch', 'update'] },
      // an event on a Database when a rollover fails or stops (create only: the control layer never reads or changes an event)
      { apiGroups: [''], resources: ['events'], verbs: ['create'] },
    ])
    for (const cr of crs) expect(all.find((m) => m.kind === 'ClusterRoleBinding' && m.metadata.name === cr.metadata.name)!.subjects).toEqual([{ kind: 'ServiceAccount', name: CONTROL_ACCOUNT, namespace: 'peat' }])
  })
  test('only the control layer and the storage controller (for its records) mount an API token; the gateways hold no credential at all', () => {
    const withToken = workloads(all).filter((m) => podOf(m).automountServiceAccountToken !== false).map((m) => m.metadata.name).sort()
    expect(withToken).toEqual(['peat-control', 'storage-controller'])
    const gw = named(all, 'Deployment', 'peat-gateway')
    expect(podOf(gw).automountServiceAccountToken).toBe(false)
    expect(podOf(gw).serviceAccountName).toBeUndefined()
    expect(containersOf(gw).some((c) => (c.env ?? []).some((e: any) => e.valueFrom?.secretKeyRef))).toBe(false)
    expect((podOf(gw).volumes ?? []).some((v: any) => v.secret)).toBe(false)
  })
  test('with records postgres, the storage controller mounts no API token and has no Role', () => {
    const pg = render(resolved({ controller: { records: 'postgres', postgres: { urlSecret: 'records-db' } } }), KEPT)
    expect(podOf(named(pg, 'Deployment', 'storage-controller')).automountServiceAccountToken).toBe(false)
    expect(pg.some((m) => m.kind === 'Role' && m.metadata.name === 'storage-controller')).toBe(false)
  })
})

describe('the ways out to the cluster itself, and the front door\'s way in', () => {
  // a store on a port of its own (9000), so that no rule on 443 or 6443 is the store's
  const p = { apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Platform', metadata: { name: 'peat' }, spec: { release: 'release-2026-12-01', objectStore: { endpoint: 'https://s3.example.com:9000', bucket: 'peat-data', credentialsSecret: 'peat-store' } } } as unknown as Platform
  const at = (spec: Record<string, unknown>, cluster: Parameters<typeof resolve>[4]) => {
    const checked = specOf({ ...p, spec: { ...p.spec, ...spec } } as Platform)
    if ('errors' in checked) throw new Error(checked.errors.join('; '))
    const chosen = choosePlacements(checked.spec, MACHINES)
    if ('errors' in chosen) throw new Error(chosen.errors.join('; '))
    return render(resolve(p, checked.spec, chosen.placements, undefined, cluster), KEPT)
  }
  const egressOf = (ms: Manifest[], name: string, port: number) => named(ms, 'NetworkPolicy', name).spec.egress.filter((e: any) => e.ports?.some((x: any) => x.port === port))
  test('the API server at its endpoint\'s addresses and ports; the Platform\'s own when it names them; any address on 443 and 6443 when neither is known', () => {
    const read = at({}, { apiServer: { addresses: ['192.0.2.10/32', '192.0.2.11/32'], ports: [6443] }, machines: ['198.51.100.1/32', '198.51.100.2/32'] })
    for (const name of ['peat-control', 'storage-controller']) {
      expect(egressOf(read, name, 6443)).toEqual([{ to: [{ ipBlock: { cidr: '192.0.2.10/32' } }, { ipBlock: { cidr: '192.0.2.11/32' } }], ports: [{ protocol: 'TCP', port: 6443 }] }])
      expect(egressOf(read, name, 443)).toEqual([])
    }
    // the kubelet port of the labelled machines only
    expect(egressOf(read, 'peat-control', 10250)).toEqual([{ to: [{ ipBlock: { cidr: '198.51.100.1/32' } }, { ipBlock: { cidr: '198.51.100.2/32' } }], ports: [{ protocol: 'TCP', port: 10250 }] }])
    const own = at({ network: { apiServer: { addresses: ['203.0.113.5/32'], ports: [443] } } }, { apiServer: { addresses: ['192.0.2.10/32'], ports: [6443] } })
    expect(egressOf(own, 'peat-control', 443)).toEqual([{ to: [{ ipBlock: { cidr: '203.0.113.5/32' } }], ports: [{ protocol: 'TCP', port: 443 }] }])
    const unknown = at({}, {})
    expect(egressOf(unknown, 'peat-control', 6443)).toEqual([{ to: [{ ipBlock: { cidr: '0.0.0.0/0' } }], ports: [{ protocol: 'TCP', port: 443 }, { protocol: 'TCP', port: 6443 }] }])
    expect(egressOf(unknown, 'peat-control', 10250)).toEqual([{ to: [{ ipBlock: { cidr: '0.0.0.0/0' } }], ports: [{ protocol: 'TCP', port: 10250 }] }])
    // records postgres: the controller reaches no API server
    expect(egressOf(at({ controller: { records: 'postgres', postgres: { urlSecret: 'records-db' } } }, { apiServer: { addresses: ['192.0.2.10/32'], ports: [6443] } }), 'storage-controller', 6443)).toEqual([])
  })
  test('the front door from any pod, and from outside from gateways.allowFrom: all by default', () => {
    const doorOf = (ms: Manifest[]) => named(ms, 'NetworkPolicy', 'peat-gateway').spec.ingress.find((i: any) => i.ports.some((x: any) => x.port === 5432)).from
    expect(doorOf(at({}, {}))).toEqual([{ namespaceSelector: {} }, { ipBlock: { cidr: '0.0.0.0/0' } }])
    expect(doorOf(at({ gateways: { allowFrom: ['203.0.113.0/24', '2001:db8::/32'] } }, {}))).toEqual([{ namespaceSelector: {} }, { ipBlock: { cidr: '203.0.113.0/24' } }, { ipBlock: { cidr: '2001:db8::/32' } }])
  })
  test('the control layer is told whether the pooled address is on, as the gateways are: off, it makes nothing for it', () => {
    const ctl = (ms: Manifest[]) => Object.fromEntries(named(ms, 'Deployment', 'peat-control').spec.template.spec.containers[0].env.map((e: any) => [e.name, e.value]))
    expect(ctl(at({}, {}))).toMatchObject({ POOLER_ENABLED: 'true' })
    expect(ctl(at({ gateways: { pooler: { enabled: false, poolSize: 20, maxClients: 10000, handshakeSeconds: 15 } } }, {}))).toMatchObject({ POOLER_ENABLED: 'false' })
    // an issuer: offered only when keys.caSecret gives its certificate
    const issuer = { certificates: { issuer: { name: 'ca-issuer', kind: 'ClusterIssuer' } } }
    expect(ctl(at(issuer, {}))).toMatchObject({ POOLER_ENABLED: 'false', CERT_ISSUER: 'ClusterIssuer/ca-issuer' })
    expect(ctl(at({ ...issuer, keys: { caSecret: 'issuer-ca' } }, {}))).toMatchObject({ POOLER_ENABLED: 'true', CERT_ISSUER: 'ClusterIssuer/ca-issuer' })
  })
  test('the control layer reads the authority at /ca: the platform\'s own with its key, or with an issuer that offers the pooled address the issuer\'s certificate alone, and with an issuer that does not, nothing', () => {
    const issuer = { certificates: { issuer: { name: 'ca-issuer', kind: 'ClusterIssuer' } } }
    const mount = (ms: Manifest[]) => { const spec = named(ms, 'Deployment', 'peat-control').spec.template.spec; return { mounted: spec.containers[0].volumeMounts.some((v: any) => v.mountPath === '/ca'), secret: spec.volumes.find((v: any) => v.name === 'ca')?.secret?.secretName as string | undefined } }
    expect(mount(at({}, {}))).toEqual({ mounted: true, secret: 'peat-ca-key' })
    expect(mount(at(issuer, {}))).toEqual({ mounted: false, secret: undefined })
    expect(mount(at({ ...issuer, keys: { caSecret: 'issuer-ca' } }, {}))).toEqual({ mounted: true, secret: 'peat-issuer-ca' })
    expect(mount(at({ ...issuer, keys: { caSecret: 'issuer-ca' }, gateways: { pooler: { enabled: false, poolSize: 20, maxClients: 10000, handshakeSeconds: 15 } } }, {}))).toEqual({ mounted: false, secret: undefined })
    // the Secret holds the certificate and never a key
    const held = named(at({ ...issuer, keys: { caSecret: 'issuer-ca' } }, {}), 'Secret', 'peat-issuer-ca')
    expect(Object.keys(held.stringData)).toEqual(['tls.crt'])
    expect(at(issuer, {}).some((m) => m.metadata.name === 'peat-issuer-ca')).toBe(false)
  })
  test('the gateways share about 20 places for a compute\'s closing connections, 10 at most each and 1 at least, in a file that changes without their restarting', () => {
    const counted = (count: number) => at({ gateways: { count } }, {})
    const share = (count: number) => Number(named(counted(count), 'ConfigMap', 'peat-gateway-share').data['compute-close-limit'])
    expect([1, 2, 3, 4, 6, 10, 11, 16].map(share)).toEqual([10, 10, 6, 5, 3, 2, 1, 1])
    for (let n = 1; n <= 16; n++) expect(n * share(n)).toBeLessThanOrEqual(20)
    const pod = (count: number) => named(counted(count), 'Deployment', 'peat-gateway').spec.template.spec
    // the pod is the same at every count, so that a change of it restarts nothing
    for (const n of [1, 3, 16]) expect(pod(n)).toEqual(pod(2))
    expect(pod(2).volumes).toContainEqual({ name: 'share', configMap: { name: 'peat-gateway-share', optional: true } })
    expect(pod(2).containers[0].volumeMounts).toContainEqual({ name: 'share', mountPath: '/etc/peat-gateway', readOnly: true })
    expect(named(counted(2), 'ConfigMap', 'peat-gateway-share').metadata.namespace).toBe('peat-gateway')
  })

  test('the pooled address: the gateway is told its pooler\'s settings, and the control layer may reach a gateway\'s pooler (the one port) to hold a database around a rollover', () => {
    const env = (ms: Manifest[]) => Object.fromEntries(named(ms, 'Deployment', 'peat-gateway').spec.template.spec.containers[0].env.map((e: any) => [e.name, e.value]))
    expect(env(at({}, {}))).toMatchObject({ POOLER_ENABLED: 'true', POOLER_POOL_SIZE: '20', POOLER_MAX_CLIENTS: '10000', POOLER_HANDSHAKE_S: '15' })
    expect(env(at({ gateways: { pooler: { enabled: false, poolSize: 50, maxClients: 500, handshakeSeconds: 40 } } }, {}))).toMatchObject({ POOLER_ENABLED: 'false', POOLER_POOL_SIZE: '50', POOLER_MAX_CLIENTS: '500', POOLER_HANDSHAKE_S: '40' })
    // certificates from an issuer with no certificate of its authority given (keys.caSecret): the pooler has nothing to check the computes against, so the gateways do not start one (and ask for its login again and again)
    expect(env(at({ certificates: { issuer: { name: 'ca-issuer', kind: 'ClusterIssuer' } } }, {}))).toMatchObject({ POOLER_ENABLED: 'false' })
    // with the issuer's certificate given, the pooled address is offered on an issuer's platform too, as the control layer is told
    const issuerWithCa = { certificates: { issuer: { name: 'ca-issuer', kind: 'ClusterIssuer' } }, keys: { caSecret: 'issuer-ca' } }
    expect(env(at(issuerWithCa, {}))).toMatchObject({ POOLER_ENABLED: 'true' })
    expect(env(at({ ...issuerWithCa, gateways: { pooler: { enabled: false, poolSize: 20, maxClients: 10000, handshakeSeconds: 15 } } }, {}))).toMatchObject({ POOLER_ENABLED: 'false' })
    const metricsFrom = named(at({}, {}), 'NetworkPolicy', 'peat-gateway').spec.ingress.find((i: any) => i.ports.some((x: any) => x.port === 9090)).from
    expect(JSON.stringify(metricsFrom)).toContain('peat-control')
    const toGateways = named(at({}, {}), 'NetworkPolicy', 'peat-control').spec.egress.filter((e: any) => e.ports?.some((x: any) => x.port === 9090))
    expect(toGateways).toHaveLength(1)
  })
  test('the operator\'s own way out to the store, in its namespace, at the store\'s port less what the store leaves out', () => {
    const pol = named(at({}, {}), 'NetworkPolicy', 'peat-operator-store', 'peat-system')
    expect(pol.spec).toEqual({ podSelector: { matchLabels: { app: 'peat-operator' } }, policyTypes: ['Egress'], egress: [{ to: [{ ipBlock: { cidr: '0.0.0.0/0', except: ['10.0.0.0/8', '172.16.0.0/12', '192.168.0.0/16', '169.254.0.0/16', '100.64.0.0/10'] } }], ports: [{ protocol: 'TCP', port: 9000 }] }] })
  })
})

describe('policies', () => {
  const selects = (p: Manifest, labels: Record<string, string>) => Object.entries(p.spec.podSelector.matchLabels ?? {}).every(([k, v]) => labels[k] === v)
  test('every pod has a policy of its own that selects it, in its namespace', () => {
    const pols = all.filter((m) => m.kind === 'NetworkPolicy' && m.metadata.name !== 'default-deny')
    for (const m of workloads(all)) {
      const labels = m.spec.template.metadata.labels
      expect([m.metadata.name, pols.some((p) => p.metadata.namespace === m.metadata.namespace && selects(p, labels))]).toEqual([m.metadata.name, true])
    }
  })
  test('the computes, which the control layer makes, have their policy too', () => {
    expect(named(all, 'NetworkPolicy', 'peat-compute', 'peat-compute').spec.podSelector).toEqual({ matchLabels: { app: 'peat-compute' } })
  })
  test('a default-deny in every namespace that holds pods, both ways', () => {
    const deny = all.filter((m) => m.kind === 'NetworkPolicy' && m.metadata.name === 'default-deny')
    expect(deny.map((m) => m.metadata.namespace).sort()).toEqual(['peat', 'peat-compute', 'peat-gateway'])
    for (const d of deny) expect(d.spec).toEqual({ podSelector: {}, policyTypes: ['Ingress', 'Egress'] })
  })
  test('the computes reach the control layer on 8080, and the control layer admits them there', () => {
    const compute = named(all, 'NetworkPolicy', 'peat-compute', 'peat-compute')
    expect(JSON.stringify(compute.spec.egress)).toContain('"app":"peat-control"')
    const ctl = named(all, 'NetworkPolicy', 'peat-control', 'peat')
    expect(JSON.stringify(ctl.spec.ingress)).toContain('"app":"peat-compute"')
    expect(ctl.spec.ingress[0].ports).toEqual([{ protocol: 'TCP', port: 8080 }])
  })
  test('the pieces that use the store reach it at its port only, less the private ranges when the store is a public host', () => {
    const PRIVATE = ['10.0.0.0/8', '172.16.0.0/12', '192.168.0.0/16', '169.254.0.0/16', '100.64.0.0/10']
    const storeRule = (ms: Manifest[], name: string) => (named(ms, 'NetworkPolicy', name, 'peat').spec.egress as any[]).find((e) => e.to?.[0]?.ipBlock && e.ports?.some((p: any) => p.port === 443 || p.port === 9000) && !e.ports.some((p: any) => p.port === 6443))
    // a public host (the default here, s3.example.com): every piece that reaches the store leaves the private ranges out
    for (const name of ['pageserver', 'safekeeper', 'peat-control', 'storage-controller']) expect(storeRule(all, name), name).toEqual({ to: [{ ipBlock: { cidr: '0.0.0.0/0', except: PRIVATE } }], ports: [{ protocol: 'TCP', port: 443 }] })
    // a store in the cluster (MinIO behind a Service, its name fully qualified with a trailing dot too), a single-label or private name, or a
    // private address: nothing left out, so it keeps working
    for (const endpoint of ['http://minio.store.svc:9000', 'http://minio.store.svc.cluster.local:9000', 'http://minio:9000', 'http://10.0.0.0:9000', 'http://minio.store.svc.:9000']) {
      const ms = render(resolved({ objectStore: { endpoint, bucket: 'b', credentialsSecret: 's' } }), KEPT)
      expect(storeRule(ms, 'pageserver'), endpoint).toEqual({ to: [{ ipBlock: { cidr: '0.0.0.0/0' } }], ports: [{ protocol: 'TCP', port: 9000 }] })
    }
    // the setting overrides either way: [] leaves nothing out, a list of its own is used as given
    const none = render(resolved({ objectStore: { endpoint: 'https://s3.example.com', bucket: 'b', credentialsSecret: 's', egressExcept: [] } }), KEPT)
    expect(storeRule(none, 'safekeeper')).toEqual({ to: [{ ipBlock: { cidr: '0.0.0.0/0' } }], ports: [{ protocol: 'TCP', port: 443 }] })
    const own = render(resolved({ objectStore: { endpoint: 'http://minio.store.svc:9000', bucket: 'b', credentialsSecret: 's', egressExcept: ['192.168.0.0/16'] } }), KEPT)
    expect(storeRule(own, 'safekeeper')).toEqual({ to: [{ ipBlock: { cidr: '0.0.0.0/0', except: ['192.168.0.0/16'] } }], ports: [{ protocol: 'TCP', port: 9000 }] })
  })
  test('the ranges left out are CIDRs of IPv4, judged by the kind', () => {
    const spec = (egressExcept: unknown) => specOf({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Platform', metadata: { name: 'peat' }, spec: { release: 'r', objectStore: { endpoint: 'https://s3.example.com', bucket: 'b', credentialsSecret: 's', egressExcept } } } as any)
    expect('errors' in spec(['10.0.0.0/8', '172.16.0.0/12'])).toBe(false)
    for (const bad of ['10.0.0.0', '10.0.0.0/33', '300.0.0.0/8', '2001:db8::/32', 'example.com']) expect('errors' in spec([bad]), bad).toBe(true)
  })
})

describe('sizes and settings', () => {
  const mem = (m: Manifest, c = 0) => podOf(m).containers[c].resources
  test('the defaults: a pageserver 768 MiB / 1.5 GiB, the controller 64 / 256, the broker 32 / 128, the control layer 64 / 256, a gateway 64 / 512', () => {
    expect(mem(named(all, 'StatefulSet', 'pageserver-w1'))).toMatchObject({ requests: { memory: '768Mi' }, limits: { memory: '1536Mi' } })
    expect(mem(named(all, 'Deployment', 'storage-controller'))).toMatchObject({ requests: { memory: '64Mi' }, limits: { memory: '256Mi' } })
    expect(mem(named(all, 'Deployment', 'storage-broker'))).toMatchObject({ requests: { memory: '32Mi' }, limits: { memory: '128Mi' } })
    expect(mem(named(all, 'Deployment', 'peat-control'))).toMatchObject({ requests: { memory: '64Mi' }, limits: { memory: '256Mi' } })
    expect(mem(named(all, 'Deployment', 'peat-gateway'))).toMatchObject({ requests: { memory: '64Mi' }, limits: { memory: '512Mi' } })
  })
  // The pageserver's memory settings follow its limit (pageserverTuning): Neon's defaults let one compaction pass take 10 layers of 256 MiB
  // (2.5 GiB, the first pass after about 3 GB of load), over the 1.5 GiB default limit.
  const MiB = 2 ** 20
  const tomlOf = (m: Manifest) => podOf(m).initContainers[1].args[0] as string
  test('the default install writes pageserver settings under which one compaction pass and the layers waiting for it fit in a quarter of the limit', () => {
    const toml = tomlOf(named(all, 'StatefulSet', 'pageserver-w1'))
    expect(toml).toContain('\npage_cache_size=8192\n[tenant_config]\ncheckpoint_distance=50331648\ncompaction_threshold=4\nl0_flush_delay_threshold=8\nTOML\n')
    // the layers a pass may hold, at most: the delay threshold (where flushes slow down) times the layer size
    const t = pageserverTuning(1536 * MiB)
    expect(t).toMatchObject({ checkpointDistance: 48 * MiB, compactionThreshold: 4, l0FlushDelayThreshold: 8, passBytes: 384 * MiB })
    expect(t.passBytes).toBeLessThanOrEqual(1536 * MiB / 4)
    // and no longer Neon's 10 layers of 256 MiB
    expect(toml).not.toContain('checkpoint_distance=268435456')
  })
  test('the settings follow the limit a platform sets: a larger pageserver gets larger layers and more of them, up to Neon\'s own defaults', () => {
    const big = resolved({ pageservers: { memory: { request: '8Gi', limit: '32Gi' } } })
    expect(tomlOf(named(render(big, KEPT), 'StatefulSet', 'pageserver-w1'))).toContain('page_cache_size=8192\n[tenant_config]\ncheckpoint_distance=268435456\ncompaction_threshold=10\nl0_flush_delay_threshold=20\n')
    const small = resolved({ pageservers: { memory: { request: '256Mi', limit: '512Mi' } } })
    expect(tomlOf(named(render(small, KEPT), 'StatefulSet', 'pageserver-w1'))).toContain('page_cache_size=4096\n[tenant_config]\ncheckpoint_distance=16777216\ncompaction_threshold=4\nl0_flush_delay_threshold=8\n')
  })
  test('for every limit a pass stays within a quarter of it (from 512 MiB), the threshold never passes the delay threshold, and sizes only grow with the limit', () => {
    let prev = pageserverTuning(256 * MiB)
    for (let mib = 256; mib <= 65536; mib += 128) {
      const t = pageserverTuning(mib * MiB)
      if (mib >= 512) expect(t.passBytes).toBeLessThanOrEqual(mib * MiB / 4)
      expect(t.l0FlushDelayThreshold).toBeGreaterThanOrEqual(t.compactionThreshold)
      expect(t.checkpointDistance).toBeLessThanOrEqual(256 * MiB)
      expect(t.checkpointDistance).toBeGreaterThanOrEqual(prev.checkpointDistance)
      expect(t.pageCachePages).toBeGreaterThanOrEqual(prev.pageCachePages)
      prev = t
    }
  })
  test('every container of the platform\'s pieces has a memory limit', () => {
    for (const m of workloads(all)) for (const c of podOf(m).containers) expect([m.metadata.name, c.resources?.limits?.memory !== undefined]).toEqual([m.metadata.name, true])
  })
  test('the stall settings reach the control layer: a compute waits 10 s on a pageserver that stopped answering and gives up a dial after 5 s', () => {
    const env = Object.fromEntries((podOf(named(all, 'Deployment', 'peat-control')).containers[0].env as any[]).filter((e) => 'value' in e).map((e) => [e.name, e.value]))
    expect(env['PS_RESPONSE_DISCONNECT_MS']).toBe('10000')
    expect(env['PS_CONN_OPTS']).toBe('?tcp_user_timeout=5000')
    expect(env['WAL_TRIM_EVERY_S']).toBe('3600')
    expect(env['SK_GONE_S']).toBe('1800')
    expect(env['PAGESERVER_SECONDARIES']).toBe('1')
  })
  test('the rollover settings and the quiet hours reach the control layer, so that it judges a rollover by what the platform says', () => {
    const quiet = [{ start: '08:00', end: '18:00', timeZone: 'America/New_York', days: ['Mon', 'Tue'] }]
    const env = (m: Manifest[]) => Object.fromEntries((podOf(named(m, 'Deployment', 'peat-control')).containers[0].env as any[]).filter((e) => 'value' in e).map((e) => [e.name, e.value]))
    const defaults = env(all)
    expect(defaults['ROLLOVER_ENABLED']).toBe('true')
    expect(defaults['ROLLOVER_WAIT']).toBe('2m')
    expect(defaults['ROLLOVER_FAILURES_PER_DAY']).toBe('3')
    expect(defaults['ROLLOVER_STEP_UP']).toBe('true')
    expect(defaults['ROLLOVER_STEP_UPS_PER_DAY']).toBe('3')
    expect(defaults['ROLLOVER_CONCURRENCY']).toBe('1')
    // a stale compute is handed over at once unless the platform sets a wait (the control layer's own default, DEFAULT_ROLLOVER_SETTINGS, says the same)
    expect(defaults['ROLLOVER_STALE_AFTER']).toBe('0s')
    expect(defaults['QUIET_HOURS']).toBe('[]')
    const set = env(render(resolved({ computes: { rollover: { enabled: false, longTransaction: '9s', wait: '1m', putOff: '30m', failuresPerDay: 5, staleAfter: '48h', drainWait: '3m', stepUp: false, stepUpsPerDay: 5, concurrency: 2, resumeAfter: '2026-12-01T00:00:00Z' } }, upgrades: { quietHours: quiet } }), KEPT))
    expect(set['ROLLOVER_RESUME_AFTER']).toBe('2026-12-01T00:00:00Z')
    expect(defaults['ROLLOVER_RESUME_AFTER']).toBeUndefined()
    expect(set).toMatchObject({ ROLLOVER_ENABLED: 'false', ROLLOVER_LONG_TRANSACTION: '9s', ROLLOVER_WAIT: '1m', ROLLOVER_PUT_OFF: '30m', ROLLOVER_FAILURES_PER_DAY: '5', ROLLOVER_STALE_AFTER: '48h', ROLLOVER_DRAIN_WAIT: '3m', ROLLOVER_STEP_UP: 'false', ROLLOVER_STEP_UPS_PER_DAY: '5', ROLLOVER_CONCURRENCY: '2' })
    expect(JSON.parse(set['QUIET_HOURS']!)).toEqual(quiet)
  })
  test('a one-pageserver platform keeps no secondary copy (the controller could not place one)', () => {
    const env = Object.fromEntries((podOf(named(trialAll, 'Deployment', 'peat-control')).containers[0].env as any[]).filter((e) => 'value' in e).map((e) => [e.name, e.value]))
    expect(env['PAGESERVER_SECONDARIES']).toBe('0')
  })
})

describe('what the storage pieces send to the store (objectStore.uploads)', () => {
  const psStore = (rr: Resolved) => {
    const script = podOf(named(render(rr, KEPT), 'StatefulSet', 'pageserver-w1')).initContainers[1].args[0] as string
    return (Bun.TOML.parse(script.split('<<TOML\n')[1]!.split('\nTOML\n')[0]!) as { remote_storage: Record<string, unknown> }).remote_storage
  }
  const skEnv = (rr: Resolved) => Object.fromEntries((podOf(named(render(rr, KEPT), 'Deployment', 'peat-control')).containers[0].env as any[]).filter((e) => 'value' in e).map((e) => [e.name, e.value]))
  test('by default a pageserver has four uploads in flight at most and no cap on its rate; reads keep Neon\'s limit', () => {
    expect(psStore(r)).toMatchObject({ timeout: '20m', write_concurrency_limit: 4 })
    expect(psStore(r)).not.toHaveProperty('upload_bytes_per_second')
    expect(psStore(r)).not.toHaveProperty('concurrency_limit')
    expect(skEnv(r)['SK_UPLOAD_CONCURRENCY']).toBe('4')
    expect(skEnv(r)['SK_UPLOAD_MAX_MBIT']).toBe('')
  })
  test('a platform that names both gives the pageserver and the control layer (for the safekeepers it makes) the same, in bytes a second', () => {
    const slow = resolved({ objectStore: { endpoint: 'https://s3.example.com', bucket: 'peat-data', credentialsSecret: 'peat-store', uploads: { concurrency: 2, maxMbit: 8 } } })
    expect(psStore(slow)).toMatchObject({ write_concurrency_limit: 2, upload_bytes_per_second: 1_000_000 })
    expect(skEnv(slow)['SK_UPLOAD_CONCURRENCY']).toBe('2')
    expect(skEnv(slow)['SK_UPLOAD_MAX_MBIT']).toBe('8')
  })
  test('the copy of the records, small files, is not held to them', () => {
    const cmd = podOf(named(all, 'Deployment', 'storage-controller')).containers[0].command as string[]
    expect(cmd[cmd.indexOf('--records-copy-storage') + 1]).not.toContain('write_concurrency_limit')
  })
  test('none below one is taken', () => {
    expect(() => resolved({ objectStore: { endpoint: 'https://s3.example.com', bucket: 'b', credentialsSecret: 's', uploads: { concurrency: 0 } } })).toThrow()
    expect(() => resolved({ objectStore: { endpoint: 'https://s3.example.com', bucket: 'b', credentialsSecret: 's', uploads: { concurrency: 4, maxMbit: 0 } } })).toThrow()
  })
})

describe('a cap that cannot get a layer through before the request timeout (objectStore.uploads)', () => {
  const withUploads = (uploads: Record<string, number>) => ({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Platform', metadata: { name: 'peat' }, spec: { release: 'release-a', objectStore: { endpoint: 'https://s3.example.com', bucket: 'b', credentialsSecret: 's', uploads } } }) as unknown as Platform
  test('four uploads sharing 3 Mbit would take about 1432 s a layer, past the 1200 s a request is given: refused, with what would do', () => {
    const refused = specOf(withUploads({ concurrency: 4, maxMbit: 3 }))
    if (!('errors' in refused)) throw new Error('accepted')
    expect(refused.errors).toHaveLength(1)
    expect(refused.errors[0]).toContain('objectStore.uploads: 4 uploads at once sharing 3 Mbit a second')
    expect(refused.errors[0]).toContain('about 1432 s')
    expect(refused.errors[0]).toContain('Raise maxMbit to 4 or more, or lower concurrency to 3 or less')
  })
  test('what the message offers is itself accepted, and the edge is where the time reaches 1200 s', () => {
    for (const uploads of [{ concurrency: 4, maxMbit: 4 }, { concurrency: 3, maxMbit: 3 }, { concurrency: 1, maxMbit: 1 }, { concurrency: 100, maxMbit: 90 }]) expect('spec' in specOf(withUploads(uploads)), JSON.stringify(uploads)).toBe(true)
    expect(uploadLimitsProblem({ concurrency: 100, maxMbit: 89 })).toContain('Raise maxMbit to 90')
    expect(uploadLimitsProblem({ concurrency: 4, maxMbit: 3 })).toContain('lower concurrency to 3')
  })
  test('no cap, no refusal, whatever the concurrency', () => {
    expect(uploadLimitsProblem({ concurrency: 100 })).toBeNull()
    expect('spec' in specOf(withUploads({ concurrency: 100 }))).toBe(true)
  })
})

describe('the storage pieces', () => {
  test('a pageserver restarts only when its pod is deleted (OnDelete): an image change never restarts two at once', () => {
    for (const m of all.filter((x) => x.kind === 'StatefulSet' && x.metadata.name.startsWith('pageserver-w'))) expect(m.spec.updateStrategy).toEqual({ type: 'OnDelete' })
  })
  test('the controller and the broker are replaced, never two at once (Recreate)', () => {
    for (const name of ['storage-controller', 'storage-broker']) expect(named(all, 'Deployment', name).spec.strategy).toEqual({ type: 'Recreate' })
  })
  test('no safekeeper StatefulSet is rendered: the control layer owns every one', () => {
    expect(all.some((m) => m.kind === 'StatefulSet' && m.metadata.name.startsWith('safekeeper'))).toBe(false)
  })
  test('the controller: its records in Kubernetes by default, with a copy in the store; or a Postgres named', () => {
    const cmd = podOf(named(all, 'Deployment', 'storage-controller')).containers[0].command as string[]
    expect(cmd.slice(cmd.indexOf('--records'), cmd.indexOf('--records') + 4)).toEqual(['--records', 'kubernetes', '--records-namespace', 'peat'])
    // a TOML document, as the controller reads it (a bare inline table it refuses: "invalid key")
    const copy = cmd[cmd.indexOf('--records-copy-storage') + 1]!
    expect(copy).toStartWith('remote_storage={ ')
    expect(copy).toContain("bucket_name='peat-data'")
    expect(Bun.TOML.parse(copy)).toMatchObject({ remote_storage: { bucket_name: 'peat-data', prefix_in_bucket: 'storage-controller' } })
    // the pod's own address in the Leader record, never the Service's (which every controller pod would share)
    expect(cmd[cmd.indexOf('--address-for-peers') + 1]).toBe('http://$(POD_IP):1234')
    expect(podOf(named(all, 'Deployment', 'storage-controller')).containers[0].env).toContainEqual({ name: 'POD_IP', valueFrom: { fieldRef: { fieldPath: 'status.podIP' } } })
    expect(cmd).toContain('--timelines-onto-safekeepers')
    expect(cmd).toContain('--timeline-safekeeper-count=3')
    const pg = podOf(named(render(resolved({ controller: { records: 'postgres', postgres: { urlSecret: 'records-db' } } }), KEPT), 'Deployment', 'storage-controller')).containers[0]
    expect(pg.command).toContain('--database-url')
    expect(pg.command).not.toContain('--records')
    expect(pg.env).toContainEqual({ name: 'DATABASE_URL', valueFrom: { secretKeyRef: { name: 'records-db', key: 'uri' } } })
  })
  test('the front door is the one Service in the gateways\' namespace, of the type the Platform asks for', () => {
    expect(named(all, 'Service', 'pg-front', 'peat-gateway').spec).toMatchObject({ type: 'ClusterIP', selector: { app: 'peat-gateway' }, ports: [{ port: 5432 }] })
    expect(named(render(resolved({ gateways: { service: { type: 'LoadBalancer' } } }), KEPT), 'Service', 'pg-front').spec.type).toBe('LoadBalancer')
  })
})

describe('the gateways\' disruption budget', () => {
  const budget = (ms: Manifest[]) => ms.find((m) => m.kind === 'PodDisruptionBudget' && m.metadata.namespace === 'peat-gateway')
  test('with two gateways (the default) a drain may take one at a time, and a gateway that is not Ready may always be evicted: maxUnavailable 1, over the gateways\' own pods', () => {
    const b = budget(all)!
    expect(b.apiVersion).toBe('policy/v1')
    expect(b.metadata.name).toBe('peat-gateway')
    expect(b.spec).toEqual({ maxUnavailable: 1, unhealthyPodEvictionPolicy: 'AlwaysAllow', selector: { matchLabels: { app: 'peat-gateway' } } })
    // it selects the Deployment's pods, and only those (the control layer's pods do not carry the label)
    const d = named(all, 'Deployment', 'peat-gateway', 'peat-gateway')
    for (const [k, v] of Object.entries(b.spec.selector.matchLabels)) expect(d.spec.template.metadata.labels[k]).toBe(v)
    expect(named(all, 'Deployment', 'peat-control', 'peat').spec.template.metadata.labels.app).not.toBe('peat-gateway')
    // made by the operator like every object of the platform: labelled, so that a prune finds it
    expect(b.metadata.labels).toMatchObject({ 'app.kubernetes.io/managed-by': 'peat-operator' })
  })
  test('more gateways keep the same rule: one at a time', () => {
    expect(budget(render(resolved({ gateways: { count: 5 } }), KEPT))!.spec.maxUnavailable).toBe(1)
  })
  test('a single gateway has none: a budget that kept it up would stop every drain of its machine for good', () => {
    expect(budget(trialAll)).toBeUndefined()
    expect(budget(render(resolved({ gateways: { count: 1 } }), KEPT))).toBeUndefined()
  })
  test('a one-machine platform (spread none) has none even with two gateways: the one evicted could not be placed again while its machine is drained, so the next eviction would be refused for ever', () => {
    expect(render(resolved({ spread: 'none' }, ['machine-1']), KEPT).filter((m) => m.kind === 'PodDisruptionBudget')).toEqual([])
  })
})

describe('the disruption budgets of the safekeepers, the pageservers and the control layer', () => {
  const budgets = (ms: Manifest[]) => ms.filter((m) => m.kind === 'PodDisruptionBudget')
  const of = (ms: Manifest[], name: string) => budgets(ms).find((m) => m.metadata.name === name && m.metadata.namespace === 'peat')
  const rule = (app: string) => ({ maxUnavailable: 1, unhealthyPodEvictionPolicy: 'AlwaysAllow', selector: { matchLabels: { app } } })
  /** The budgets of the platform namespace (or the gateways') whose selector takes a pod of these labels: Kubernetes refuses every eviction of a pod two budgets take. */
  const taking = (ms: Manifest[], namespace: string, labels: Record<string, string>) => budgets(ms).filter((b) => b.metadata.namespace === namespace && Object.entries(b.spec.selector.matchLabels).every(([k, v]) => labels[k] === v)).map((b) => b.metadata.name)

  test('one budget over every safekeeper, three or five of them: at most one away at a time, and one that is not Ready may always be evicted', () => {
    for (const count of [3, 5] as const) {
      const rr = resolved({ safekeepers: { count } }, ['m1', 'm2', 'm3', 'm4', 'm5'])
      const ms = render(rr, KEPT)
      expect(of(ms, 'safekeeper')!.spec).toEqual(rule('safekeeper'))
      // the control layer makes the members, so the selector is judged against its own definition of one
      for (const at of rr.placements.safekeepers) {
        const sts = safekeeperStatefulSet({ id: at.id, node: at.node, namespace: 'peat', image: 'img', controlUrl: 'http://c', remote: { endpoint: 'https://s3.example.com', bucket: 'b', region: 'auto', prefix: 'sk', uploads: { concurrency: 1 } }, secrets: { store: 's', auth: 'a', tokens: 't' }, placement: { nodeSelector: {}, tolerations: [] }, volumeRoot: '/var/peat', volumeCreate: true, walBackupParallelJobs: 1, resources: {} })
        expect(taking(ms, 'peat', sts['spec'].template.metadata.labels)).toEqual(['safekeeper'])
      }
    }
  })
  test('one budget over both pageservers, taking their pods by the label they have always had (no pod restarts for it)', () => {
    expect(of(all, 'pageserver')!.spec).toEqual(rule('pageserver'))
    for (const id of [1, 2]) expect(taking(all, 'peat', named(all, 'StatefulSet', `pageserver-w${id}`).spec.template.metadata.labels)).toEqual(['pageserver'])
  })
  test('a single pageserver has none', () => {
    expect(of(render(resolved({ pageservers: { count: 1 } }), KEPT), 'pageserver')).toBeUndefined()
  })
  test('one budget over the control layer\'s pods, on the platform\'s machines or on machines of its own, and none for a single pod', () => {
    for (const rr of [r, resolved({ control: { outside: { machines: ['outside-1', 'outside-2'] } } })]) {
      const ms = render(rr, KEPT)
      expect(of(ms, 'peat-control')!.spec).toEqual(rule('peat-control'))
      expect(taking(ms, 'peat', named(ms, 'Deployment', 'peat-control', 'peat').spec.template.metadata.labels)).toEqual(['peat-control'])
    }
    expect(of(render(resolved({ control: { replicas: 1 } }), KEPT), 'peat-control')).toBeUndefined()
  })
  test('no pod of the platform is taken by two budgets, and there are no others (the computes\' are the control layer\'s)', () => {
    expect(budgets(all).map((m) => `${m.metadata.namespace}/${m.metadata.name}`).sort()).toEqual(['peat-gateway/peat-gateway', 'peat/pageserver', 'peat/peat-control', 'peat/safekeeper'])
    for (const m of workloads(all)) expect(taking(all, m.metadata.namespace!, m.spec.template.metadata.labels).length).toBeLessThanOrEqual(1)
    for (const b of budgets(all)) expect(b.metadata.labels).toMatchObject({ 'app.kubernetes.io/managed-by': 'peat-operator' })
  })
  test('a one-machine platform has none at all, three safekeepers on the one machine among them, whatever its counts', () => {
    expect(budgets(trialAll)).toEqual([])
    expect(budgets(render(resolved({ spread: 'none' }, ['machine-1']), KEPT))).toEqual([])
  })
})

describe('the guards', () => {
  const policies = all.filter((m) => m.kind === 'ValidatingAdmissionPolicy')
  const bindings = all.filter((m) => m.kind === 'ValidatingAdmissionPolicyBinding')
  test('five policies, each bound and denying, none with a parameter; which pods the control layer may exec into is RBAC\'s, per move', () => {
    expect(policies.map((p) => p.metadata.name).sort()).toEqual([NODE_POLICY, SERVICE_POLICY, STATEFULSET_POLICY, COMPUTE_POLICY, EXEC_SHAPE_POLICY].sort())
    for (const p of policies) expect(bindings.find((b) => b.metadata.name === p.metadata.name)!.spec).toEqual({ policyName: p.metadata.name, validationActions: ['Deny'] })
    // a parameter object's copy in the API server can go stale for good (kubernetes#141015): no policy reads one
    for (const p of policies) expect(p.spec.paramKind).toBeUndefined()
    const shape = JSON.stringify(policies.find((p) => p.metadata.name === EXEC_SHAPE_POLICY))
    expect(shape).not.toContain('params')
    for (const k of ["object.command[0] == 'psql'", "object.command[0] == 'bash' && object.command[1] == '/move/copy.sh'", "object.container == 'compute'", "request.namespace == 'peat-compute'"]) expect(shape).toContain(k)
    expect(all.some((m) => m.kind === 'ConfigMap' && /^peat-move-(pods|execs)$/.test(m.metadata.name))).toBe(false)
    // the control layer's own Roles hold no exec anywhere
    for (const role of all.filter((m) => m.kind === 'Role' && m.metadata.name === CONTROL_ACCOUNT)) expect(JSON.stringify(role.rules)).not.toContain('pods/exec')
  })
  test('a move\'s grant: a Role of exactly the pods named, get and create on pods/exec, bound to the control layer\'s account, in the compute namespace', () => {
    expect(moveExecGrant(r, 'orders', [])).toEqual([])
    const [role, binding] = moveExecGrant(r, 'orders', ['compute-orders-a', 'compute-mv-0123456789ab-b']) as any[]
    expect(role).toMatchObject({ kind: 'Role', metadata: { name: 'peat-move-orders', namespace: 'peat-compute' }, rules: [{ apiGroups: [''], resources: ['pods/exec'], resourceNames: ['compute-orders-a', 'compute-mv-0123456789ab-b'], verbs: ['create', 'get'] }] })
    expect(binding).toMatchObject({ kind: 'RoleBinding', metadata: { name: 'peat-move-orders', namespace: 'peat-compute' }, roleRef: { kind: 'Role', name: 'peat-move-orders' }, subjects: [{ kind: 'ServiceAccount', name: CONTROL_ACCOUNT, namespace: 'peat' }] })
  })
  test('the compute guard names the platform\'s compute images, and judges a change that keeps a compute\'s images apart', () => {
    const compute = JSON.stringify(policies.find((p) => p.metadata.name === COMPUTE_POLICY))
    expect(compute).toContain('compute-pg18:release-2026-12-01')
    expect(compute).toContain('compute-pg19:release-2026-12-01')
    // a compute made on the release before an upgrade is stopped on its own image: a change that keeps every image is not judged on them
    expect(compute).toContain("request.operation == 'UPDATE' && (has(object.spec.template.spec.containers) ? dyn(object.spec.template.spec.containers.map(c, c.image)) : dyn([])) == (has(oldObject.spec.template.spec.containers) ? dyn(oldObject.spec.template.spec.containers.map(c, c.image)) : dyn([]))")
    expect(compute).toContain('variables.keepsImages || (')
  })
  test('the compute guard admits the compute images of the release before when it is given them, and nothing else beside the release\'s own', () => {
    const before = ['ghcr.io/zabaca/peat/compute-pg18:release-2026-11-20', 'ghcr.io/zabaca/peat/compute-pg19:release-2026-11-20']
    const text = JSON.stringify(named(render(r, KEPT, undefined, undefined, before), 'ValidatingAdmissionPolicy', COMPUTE_POLICY))
    expect(text).toContain("c.image in ['ghcr.io/zabaca/peat/compute-pg18:release-2026-12-01', 'ghcr.io/zabaca/peat/compute-pg19:release-2026-12-01', 'ghcr.io/zabaca/peat/compute-pg18:release-2026-11-20', 'ghcr.io/zabaca/peat/compute-pg19:release-2026-11-20']")
    // given none (a platform never upgraded), only the release's own
    expect(JSON.stringify(named(all, 'ValidatingAdmissionPolicy', COMPUTE_POLICY))).toContain("c.image in ['ghcr.io/zabaca/peat/compute-pg18:release-2026-12-01', 'ghcr.io/zabaca/peat/compute-pg19:release-2026-12-01']")
    // the rule is otherwise as strict as it was: the same account, the same namespace, the same shape
    expect(text).toContain("object.metadata.namespace == 'peat-compute'")
    expect(text).toContain('variables.keepsImages || (')
  })
  test('each judges the control layer\'s account and no one else\'s, and fails closed', () => {
    for (const p of policies) {
      expect(p.spec.failurePolicy).toBe('Fail')
      expect(p.spec.matchConditions).toEqual([{ name: 'by-the-control-layer', expression: `request.userInfo.username == '${controlUser(r.names)}'` }])
    }
    expect(controlUser(r.names)).toBe('system:serviceaccount:peat:peat-control')
  })
  test('the node guard: creates, updates and deletes of Nodes; names the platform\'s machine label and the dead taint', () => {
    const p = named(all, 'ValidatingAdmissionPolicy', NODE_POLICY)
    expect(p.spec.matchConstraints.resourceRules).toEqual([{ apiGroups: [''], apiVersions: ['v1'], operations: ['CREATE', 'UPDATE', 'DELETE'], resources: ['nodes'] }])
    const text = JSON.stringify(p)
    expect(text).toContain("'peat.zabaca.com/machine'")
    expect(p.spec.variables).toContainEqual({ name: 'deadKey', expression: "'peat.zabaca.com/dead'" })
    for (const f of ['configSource', 'externalID', 'podCIDR', 'podCIDRs', 'providerID', 'unschedulable']) expect(text).toContain(`object.spec.${f}`)
  })
  test('the node guard follows an install\'s own label and dead taint', () => {
    const own = render(resolved({ machines: { label: { key: 'example.com/db-machine', value: 'yes' }, deadTaint: { key: 'example.com/gone', value: 'true', effect: 'NoSchedule' } } }), KEPT)
    const text = JSON.stringify(named(own, 'ValidatingAdmissionPolicy', NODE_POLICY))
    expect(text).toContain("'example.com/db-machine'")
    expect(text).toContain("'example.com/gone'")
    expect(text).not.toContain('peat.zabaca.com/machine')
  })
  test('the statefulset guard admits the storage images given, and only those; a host path only on the safekeepers\' volume', () => {
    const one = JSON.stringify(named(all, 'ValidatingAdmissionPolicy', STATEFULSET_POLICY))
    expect(one).toContain("c.image in ['ghcr.io/zabaca/peat/storage:release-2026-12-01']")
    const two = JSON.stringify(named(render(r, KEPT, undefined, ['ghcr.io/zabaca/peat/storage:a', 'ghcr.io/zabaca/peat/storage:b']), 'ValidatingAdmissionPolicy', STATEFULSET_POLICY))
    expect(two).toContain("c.image in ['ghcr.io/zabaca/peat/storage:a', 'ghcr.io/zabaca/peat/storage:b']")
    expect(two).not.toContain('release-2026-12-01')
    expect(one).toContain("v.hostPath.path == '/var/lib/peat/safekeeper'")
    expect(one).toContain("object.metadata.namespace == 'peat'")
  })
  test('the service guard: an ExternalName only in the database namespace and only to the front door', () => {
    const text = JSON.stringify(named(all, 'ValidatingAdmissionPolicy', SERVICE_POLICY))
    expect(text).toContain("object.metadata.namespace == 'peat-db'")
    expect(text).toContain(`object.spec.externalName == '${frontDoor(r.names)}'`)
    expect(frontDoor(r.names)).toBe('pg-front.peat-gateway.svc.cluster.local')
  })
})

describe("the controller outside the platform's machines", () => {
  const cpToleration = { key: 'node-role.example.com/control-plane', operator: 'Exists', effect: 'NoSchedule' }
  const two = resolved({ controller: { outside: { machine: 'cp-1', tolerations: [cpToleration] } }, safekeepers: { outside: { machines: ['keeper-1'] } } }, ['machine-1', 'machine-2'])
  const twoAll = render(two, KEPT)
  const storcon = podOf(named(twoAll, 'Deployment', 'storage-controller'))
  const broker = podOf(named(twoAll, 'Deployment', 'storage-broker'))

  test("the controller and the broker are placed on that machine by its name alone, with the tolerations given and none of the platform's", () => {
    for (const pod of [storcon, broker]) {
      expect(pod.nodeSelector).toEqual({ 'kubernetes.io/hostname': 'cp-1' })
      expect(pod.tolerations).toEqual([cpToleration])
    }
    expect(storcon.serviceAccountName).toBe('storage-controller')
    expect(storcon.automountServiceAccountToken).toBe(true)
    expect(broker.automountServiceAccountToken).toBe(false)
  })
  test('no other piece is placed on it: nothing of the platform selects that machine, and the pieces that select a machine by its name go only to platform machines', () => {
    const onIt = workloads(twoAll).filter((m) => JSON.stringify(podOf(m).nodeSelector).includes('cp-1')).map((m) => m.metadata.name).sort()
    expect(onIt).toEqual(['storage-broker', 'storage-controller'])
    for (const m of workloads(twoAll).filter((m) => !onIt.includes(m.metadata.name) && m.metadata.name !== 'keeper-prep')) expect([m.metadata.name, podOf(m).nodeSelector?.['peat.zabaca.com/machine']]).toEqual([m.metadata.name, 'true'])
  })
  test('the pageservers are on the two machines and the keepers are seeded on them and the keeper machine', () => {
    expect(twoAll.filter((m) => m.kind === 'StatefulSet' && m.metadata.name.startsWith('pageserver-w')).map(nodeOf).sort()).toEqual(['machine-1', 'machine-2'])
    const seed = (controlEnv(two).find((e) => e.name === 'SAFEKEEPER_SEED')!.value as string).split(',').map((x) => x.split('=')[1])
    expect(seed).toEqual(['machine-1', 'machine-2', 'keeper-1'])
  })
  test('the control layer is told the machine, to probe it as a witness', () => {
    expect(controlEnv(two).find((e) => e.name === 'CONTROLLER_OUTSIDE_MACHINE')!.value).toBe('cp-1')
    expect(controlEnv(r).find((e) => e.name === 'CONTROLLER_OUTSIDE_MACHINE')!.value).toBe('')
  })
  test("a platform without it renders the controller and the broker as before: the platform's label and taint, pinned by name", () => {
    expect(podOf(named(all, 'Deployment', 'storage-controller')).nodeSelector).toEqual({ 'peat.zabaca.com/machine': 'true', 'kubernetes.io/hostname': nodeOf(named(all, 'Deployment', 'storage-controller')) })
    expect(Object.keys(podOf(named(all, 'Deployment', 'storage-controller')))).toEqual(['automountServiceAccountToken', 'enableServiceLinks', 'serviceAccountName', 'nodeSelector', 'containers', 'tolerations'])
    expect(Object.keys(podOf(named(all, 'Deployment', 'storage-broker')))).toEqual(['automountServiceAccountToken', 'enableServiceLinks', 'nodeSelector', 'containers', 'tolerations'])
  })
})

describe("the control layer on named machines outside the platform's", () => {
  const cpToleration = { key: 'node-role.example.com/control-plane', operator: 'Exists', effect: 'NoSchedule' }
  const outside = { machines: ['cp-1', 'vm-1'], tolerations: [cpToleration] }
  const on = resolved({ control: { outside } }, ['machine-1', 'machine-2', 'machine-3'])
  const onAll = render(on, KEPT)
  const control = (ms: Manifest[]) => named(ms, 'Deployment', 'peat-control')
  const envOf = (rr: Resolved) => Object.fromEntries(controlEnv(rr).map((e) => [e.name, e]))
  const required = (pod: any) => pod.affinity?.nodeAffinity?.requiredDuringSchedulingIgnoredDuringExecution?.nodeSelectorTerms

  test('by default the pods run as they did: the platform\'s label and taint, two on distinct machines, no machine named and nothing added to the environment', () => {
    const pod = podOf(control(all))
    expect(pod.nodeSelector).toEqual({ 'peat.zabaca.com/machine': 'true' })
    expect(pod.affinity).toEqual({ podAntiAffinity: { requiredDuringSchedulingIgnoredDuringExecution: [{ labelSelector: { matchLabels: { app: 'peat-control' } }, topologyKey: 'kubernetes.io/hostname' }] } })
    expect(control(all).spec.replicas).toBe(2)
    for (const name of ['CONTROL_MACHINES', 'CONTROL_PREFERRED_MACHINE', 'NODE_NAME']) expect(envOf(r)[name]).toBeUndefined()
  })
  test('the pods are placed on the named machines by node name and by no label, at most one on each, with the tolerations given beside the one that makes a pod leave a lost machine', () => {
    const pod = podOf(control(onAll))
    expect(pod.nodeSelector).toBeUndefined()
    expect(required(pod)).toEqual([{ matchFields: [{ key: 'metadata.name', operator: 'In', values: ['cp-1'] }] }, { matchFields: [{ key: 'metadata.name', operator: 'In', values: ['vm-1'] }] }])
    // the API server's own rule for a field selector: `In` takes exactly one value (a real cluster refused a term with two: the unit model did not know)
    const exprs = [...required(pod).flatMap((t: any) => t.matchFields), ...pod.affinity.nodeAffinity.preferredDuringSchedulingIgnoredDuringExecution.flatMap((p: any) => p.preference.matchFields)]
    expect(exprs.length).toBe(3)
    for (const e of exprs) expect(e.values).toHaveLength(1)
    expect(pod.affinity.podAntiAffinity.requiredDuringSchedulingIgnoredDuringExecution).toEqual([{ labelSelector: { matchLabels: { app: 'peat-control' } }, topologyKey: 'kubernetes.io/hostname' }])
    expect(pod.tolerations).toContainEqual(cpToleration)
    expect(pod.tolerations.filter((t: any) => t.tolerationSeconds === 5).map((t: any) => t.key).sort()).toEqual(['node.kubernetes.io/not-ready', 'node.kubernetes.io/unreachable'])
    expect(pod.serviceAccountName).toBe('peat-control')
    expect(pod.automountServiceAccountToken).toBe(true)
    expect(control(onAll).spec.replicas).toBe(2)
    // the machine that is first is also the scheduler's choice, where more machines are named than pods run
    expect(pod.affinity.nodeAffinity.preferredDuringSchedulingIgnoredDuringExecution).toEqual([{ weight: 100, preference: { matchFields: [{ key: 'metadata.name', operator: 'In', values: ['cp-1'] }] } }])
  })
  test("with the platform's taint set, the pods do not tolerate it: a drain or a taint of the platform's machines is no business of theirs", () => {
    const both = render(resolved({ control: { outside }, machines: { label: { key: 'peat.zabaca.com/machine', value: 'true' }, taint: { key: 'example.com/dedicated', value: 'peat', effect: 'NoSchedule' } } }), KEPT)
    expect((podOf(control(both)).tolerations as any[]).some((t) => t.key === 'example.com/dedicated')).toBe(false)
    expect((podOf(control(taintedAll)).tolerations as any[]).some((t) => t.key === 'example.com/dedicated')).toBe(true)
  })
  test('nothing else is placed on those machines: no other piece names them, and every other piece still selects the platform\'s label', () => {
    const others = workloads(onAll).filter((m) => m.metadata.name !== 'peat-control' && m.metadata.name !== 'keeper-prep')
    expect(others.length).toBeGreaterThanOrEqual(4)
    for (const m of others) {
      expect(JSON.stringify(podOf(m)), m.metadata.name).not.toMatch(/cp-1|vm-1/)
      expect([m.metadata.name, podOf(m).nodeSelector?.['peat.zabaca.com/machine']]).toEqual([m.metadata.name, 'true'])
    }
  })
  test('the control layer is told the machines, the first as the one preferred to act, and the machine each pod is on', () => {
    const e = envOf(on)
    expect(e['CONTROL_MACHINES']!.value).toBe('cp-1,vm-1')
    expect(e['CONTROL_PREFERRED_MACHINE']!.value).toBe('cp-1')
    expect(e['NODE_NAME']).toEqual({ name: 'NODE_NAME', valueFrom: { fieldRef: { fieldPath: 'spec.nodeName' } } })
    expect(control(onAll).spec.template.spec.containers[0].env.map((x: any) => x.name)).toContain('NODE_NAME')
  })
  test('only the acting pod is the Service\'s endpoint: with machines named the Service selects the acting label, which the Deployment\'s pods do not carry and the account may put on a pod; without them the Service selects every pod as before', () => {
    expect(named(onAll, 'Service', 'peat-control').spec.selector).toEqual({ app: 'peat-control', 'peat.zabaca.com/acting': 'true' })
    expect(control(onAll).spec.template.metadata.labels).toEqual({ app: 'peat-control', 'peat-ha': 'true' })
    expect(control(onAll).spec.selector).toEqual({ matchLabels: { app: 'peat-control' } })
    const pods = (ms: Manifest[]) => ms.find((m) => m.kind === 'Role' && m.metadata.name === CONTROL_ACCOUNT && m.metadata.namespace === 'peat')!.rules.find((x: any) => x.resources.includes('pods'))
    expect(pods(onAll).verbs).toEqual(['get', 'list', 'patch', 'delete'])
    expect(named(all, 'Service', 'peat-control').spec.selector).toEqual({ app: 'peat-control' })
    expect(pods(all).verbs).toEqual(['get', 'list', 'delete'])
    // the network rules, which name the pods by `app`, are the same for both
    expect(JSON.stringify(named(onAll, 'NetworkPolicy', 'peat-control'))).toBe(JSON.stringify(named(all, 'NetworkPolicy', 'peat-control')))
  })
  // What the scheduler would do with the pod above: the nodes it may go on (the selector, the required node affinity, the taints that stop a pod
  // that does not tolerate them), then the pods one after another on machines that hold none of the same label, the preferred machine first.
  type TestNode = { name: string; labels: Record<string, string>; taints: { key: string; value?: string; effect: string }[] }
  const tolerated = (tolerations: any[], taint: { key: string; value?: string; effect: string }) => tolerations.some((t) => (t.operator === 'Exists' ? (!t.key || t.key === taint.key) : t.key === taint.key && t.value === taint.value) && (!t.effect || t.effect === taint.effect))
  const feasible = (pod: any, node: TestNode) => {
    for (const [k, v] of Object.entries((pod.nodeSelector ?? {}) as Record<string, string>)) if (node.labels[k] !== v) return false
    const terms = required(pod)
    // the API server refuses a field selector of `In` with other than one value, so the pod would never be made: the model refuses it too
    for (const f of [...(terms ?? []).flatMap((t: any) => t.matchFields ?? []), ...(pod.affinity?.nodeAffinity?.preferredDuringSchedulingIgnoredDuringExecution ?? []).flatMap((p: any) => p.preference.matchFields ?? [])]) if (f.operator === 'In' && f.values.length !== 1) throw new Error(`the API server refuses a matchFields In with ${f.values.length} values`)
    if (terms && !terms.some((t: any) => (t.matchFields ?? []).every((f: any) => f.key === 'metadata.name' && f.operator === 'In' && f.values.includes(node.name)))) return false
    return node.taints.every((t) => t.effect === 'PreferNoSchedule' || tolerated(pod.tolerations ?? [], t))
  }
  const schedule = (pod: any, nodes: TestNode[], replicas: number): string[] => {
    const preferred: string[] = (pod.affinity?.nodeAffinity?.preferredDuringSchedulingIgnoredDuringExecution ?? []).flatMap((p: any) => p.preference.matchFields.flatMap((f: any) => f.values))
    const apart = !!pod.affinity?.podAntiAffinity?.requiredDuringSchedulingIgnoredDuringExecution?.some((a: any) => a.topologyKey === 'kubernetes.io/hostname')
    const placed: string[] = []
    for (let i = 0; i < replicas; i++) {
      const open = nodes.filter((n) => feasible(pod, n) && !(apart && placed.includes(n.name)))
      if (!open.length) throw new Error(`pod ${i + 1} of ${replicas} has no machine: Pending`)
      placed.push((open.find((n) => preferred.includes(n.name)) ?? open[0]!).name)
    }
    return placed
  }
  const cluster: TestNode[] = [
    ...['machine-1', 'machine-2', 'machine-3'].map((name) => ({ name, labels: { 'peat.zabaca.com/machine': 'true' }, taints: [] })),
    { name: 'cp-1', labels: {}, taints: [{ key: cpToleration.key, effect: 'NoSchedule' }] },
    { name: 'vm-1', labels: {}, taints: [] },
    { name: 'other-1', labels: {}, taints: [] },
  ]
  test('the replicas land on the named machines and on no other, one on each; the platform\'s own machines and an unrelated one are never used', () => {
    expect(schedule(podOf(control(onAll)), cluster, 2).sort()).toEqual(['cp-1', 'vm-1'])
    // the default lands on two of the platform's machines, as it did
    const byDefault = schedule(podOf(control(all)), cluster, 2)
    expect(new Set(byDefault).size).toBe(2)
    for (const m of byDefault) expect(['machine-1', 'machine-2', 'machine-3']).toContain(m)
  })
  test('one pod on a machine: a third pod has no place (Pending), though the machines are free of everything else', () => {
    expect(() => schedule(podOf(control(onAll)), cluster, 3)).toThrow('has no machine')
    // and one pod alone goes on the preferred machine, the first named
    expect(schedule(podOf(control(render(resolved({ control: { replicas: 1, outside: { machines: ['vm-1', 'cp-1'], tolerations: [cpToleration] } } }), KEPT))), cluster, 1)).toEqual(['vm-1'])
  })
  test('the scheduler\'s reading is not vacuous: without the toleration the control plane\'s machine is refused, and a pod that names no machine could land on the unrelated one', () => {
    const bare = podOf(control(render(resolved({ control: { outside: { machines: ['cp-1', 'vm-1'] } } }), KEPT)))
    expect(feasible(bare, cluster.find((n) => n.name === 'cp-1')!)).toBe(false)
    expect(() => schedule(bare, cluster, 2)).toThrow('has no machine')
    expect(feasible(podOf(control(onAll)), cluster.find((n) => n.name === 'other-1')!)).toBe(false)
    expect(feasible({ tolerations: [] }, cluster.find((n) => n.name === 'other-1')!)).toBe(true)
  })
  test('with spread none the pods are still kept apart: one on each machine named', () => {
    const one = resolved({ spread: 'none', pageservers: { count: 1 }, control: { replicas: 2, outside } }, ['machine-1'])
    expect(schedule(podOf(control(render(one, KEPT))), cluster, 2).sort()).toEqual(['cp-1', 'vm-1'])
  })
})

describe('the control layer\'s machines: what the Platform refuses', () => {
  const platformWith = (control: Record<string, unknown>) => ({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Platform', metadata: { name: 'peat' }, spec: { release: 'release-2026-12-01', objectStore: { endpoint: 'https://s3.example.com', bucket: 'b', credentialsSecret: 's' }, control } }) as unknown as Platform
  const refusal = (control: Record<string, unknown>) => { const c = specOf(platformWith(control)); return 'errors' in c ? c.errors.join(' | ') : null }
  test('a platform that names none is as before, and one that names enough machines for its pods is accepted', () => {
    expect(refusal({})).toBeNull()
    expect(refusal({ replicas: 1 })).toBeNull()
    expect(refusal({ outside: { machines: ['cp-1', 'vm-1'] } })).toBeNull()
    expect(refusal({ replicas: 2, outside: { machines: ['cp-1', 'vm-1', 'vm-2'] } })).toBeNull()
    expect(refusal({ replicas: 1, outside: { machines: ['cp-1'] } })).toBeNull()
  })
  test('more pods than machines is refused with what to do: the default two need two machines', () => {
    expect(refusal({ outside: { machines: ['cp-1'] } })).toBe('control.replicas: 2 pods do not fit the 1 machine control.outside.machines names (a pod goes on one machine, at most one on each): name one more, or lower control.replicas to 1')
    expect(refusal({ replicas: 4, outside: { machines: ['cp-1', 'vm-1'] } })).toContain('4 pods do not fit the 2 machines')
    expect(refusal({ replicas: 4, outside: { machines: ['cp-1', 'vm-1'] } })).toContain('name 2 more')
  })
  test('a machine named twice is refused, as is an empty list and a machine that is not a name', () => {
    expect(refusal({ replicas: 1, outside: { machines: ['cp-1', 'cp-1'] } })).toContain('control.outside.machines: cp-1 is named more than once')
    expect(refusal({ outside: { machines: ['cp-1', 'cp-1', 'vm-1'] } })).toBe('control.outside.machines: cp-1 is named more than once')
    expect(refusal({ replicas: 1, outside: { machines: [] } })).toContain('control.outside.machines: has at least 1 items')
    expect(refusal({ outside: {} })).toContain('control.outside.machines: is required')
    expect(refusal({ outside: { machines: ['cp-1', 7] } })).toContain('is a string')
  })
  test("the kind says the same to a cluster that judges its rules: a rule on the control object, and the machines' list bounded as the pods are", () => {
    const control = platformSpec.properties!['control']!
    expect(control['x-kubernetes-validations']).toEqual([{ rule: '!has(self.outside) || !has(self.replicas) || self.replicas <= size(self.outside.machines)', message: expect.stringContaining('control.replicas is more than the machines control.outside.machines names') }])
    expect(control.properties!['outside']!.properties!['machines']).toMatchObject({ minItems: 1, maxItems: control.properties!['replicas']!.maximum })
    // a machine named twice is the API server's to refuse too: the list is a set, in the CustomResourceDefinition the install applies
    expect(control.properties!['outside']!.properties!['machines']!['x-kubernetes-list-type']).toBe('set')
    const crd = (crds() as any[])[0].spec.versions[0].schema.openAPIV3Schema.properties.spec.properties.control.properties.outside.properties.machines
    expect(crd).toMatchObject({ 'x-kubernetes-list-type': 'set', items: { type: 'string' } })
  })
})

describe('style', () => {
  test('no em dash or en dash in anything rendered', () => {
    for (const ms of [all, trialAll, taintedAll]) expect([0x2013, 0x2014].some((c) => JSON.stringify(ms).includes(String.fromCharCode(c)))).toBe(false)
  })
})

describe('the upgrade\'s storage check', () => {
  // the storage controller and one pageserver, as they answer: a shard that kept the error of a notification refused once (this controller never clears one)
  const answers = (held: { slug: string; generation: number }) => async (url: string | URL | Request) => {
    const u = String(url)
    const body = u.endsWith('/control/v1/node') ? [{ id: 1, availability: 'Active', scheduling: 'Active', listen_http_addr: 'ps1', listen_http_port: 9898 }]
      : u.endsWith('/control/v1/tenant') ? [{ tenant_id: 't1', policy: { Attached: 0 }, shards: [{ tenant_shard_id: 't1', node_attached: 1, node_secondary: [], last_error: 'Non-retryable error 403 Forbidden', is_reconciling: false, is_pending_compute_notification: false, scheduling_policy: 'Active' }] }]
      : u.endsWith('/debug/v1/tenant') ? [{ tenant_shard_id: 't1', generation: 3, intent: { attached: 1, secondary: [] }, observed: { locations: { 1: { conf: { mode: 'AttachedSingle', generation: 3 } } } } }]
      : u === 'http://ps1:9898/v1/tenant' ? [{ id: 't1', attachment_status: { slug: held.slug }, generation: held.generation }]
      : u.endsWith('/control/v1/safekeeper') ? [] : null
    return new Response(JSON.stringify(body), { status: body === null ? 404 : 200 })
  }
  test('an old error on a shard the controller and its pageserver agree is attached is a leftover, not a halt; where they disagree it is a problem', async () => {
    expect(await storageOf(r, KEPT[AUTH_PRIVATE]!, answers({ slug: 'attached', generation: 3 }) as typeof fetch).problems([1])).toEqual([])
    const stale = await storageOf(r, KEPT[AUTH_PRIVATE]!, answers({ slug: 'attached', generation: 2 }) as typeof fetch).problems([1])
    expect(stale).toHaveLength(1)
    expect(stale[0]).toContain('has an error that is not a leftover (node 1 itself lists it as attached at generation 2, not attached at generation 3)')
  })
  test('a drain of a node an earlier drain left paused makes it Active first (the controller drains no other); one that is Active is only drained', async () => {
    let scheduling = 'PauseForRestart'
    const writes: string[] = []
    const controller = async (url: string | URL | Request, init?: RequestInit) => {
      const path = new URL(String(url)).pathname
      if (init?.method !== 'PUT') return Response.json([{ id: 1, availability: 'Active', scheduling }])
      writes.push(path)
      if (path.endsWith('/config')) scheduling = JSON.parse(String(init.body)).scheduling
      else if (scheduling !== 'Active') return Response.json({ msg: `Node 1 cannot be drained due to ${scheduling} policy` }, { status: 412 })
      return Response.json({})
    }
    const storage = storageOf(r, KEPT[AUTH_PRIVATE]!, controller as typeof fetch)
    await storage.drain(1)
    expect(writes).toEqual(['/control/v1/node/1/config', '/control/v1/node/1/drain'])
    writes.length = 0
    await storage.drain(1)
    expect(writes).toEqual(['/control/v1/node/1/drain'])
  })
})

describe('a machine that is lost from sight or not ready (machines.unreachablePatience)', () => {
  const KEYS = ['node.kubernetes.io/not-ready', 'node.kubernetes.io/unreachable']
  const lost = (pod: any) => ((pod.tolerations ?? []) as any[]).filter((t) => KEYS.includes(t.key) && t.effect === 'NoExecute' && t.operator === 'Exists')
  const patience = (pod: any) => lost(pod).map((t) => [t.key, 'tolerationSeconds' in t ? t.tolerationSeconds : 'unlimited']).sort()
  const both = (x: number | 'unlimited') => KEYS.map((k) => [k, x])
  const cpToleration = { key: 'node-role.example.com/control-plane', operator: 'Exists', effect: 'NoSchedule' }
  const pods = (ms: Manifest[]) => Object.fromEntries(workloads(ms).map((m) => [m.metadata.name, podOf(m)]))

  test('a one-machine install (spread none) is unlimited by default: every pod it renders keeps its place when its machine is lost from sight', () => {
    expect(trial.spec.machines.unreachablePatience).toBe('unlimited')
    expect(trial.names.unreachablePatience).toBe('unlimited')
    const all1 = pods(trialAll)
    expect(Object.keys(all1).sort()).toEqual(['pageserver-w1', 'peat-control', 'peat-gateway', 'storage-broker', 'storage-controller'])
    for (const [name, pod] of Object.entries(all1)) expect([name, patience(pod)]).toEqual([name, both('unlimited')])
  })
  test('an install of several machines keeps today\'s patience: the pods that are made again elsewhere leave after 5 s, the pinned ones carry the default Kubernetes adds', () => {
    expect(r.spec.machines.unreachablePatience).toBe('short')
    const all2 = pods(all)
    for (const name of ['peat-control', 'peat-gateway']) expect([name, patience(all2[name])]).toEqual([name, both(5)])
    for (const name of ['storage-controller', 'storage-broker', 'pageserver-w1', 'pageserver-w2']) expect([name, patience(all2[name])]).toEqual([name, []])
  })
  test('a platform that stays short is rendered as it was before the setting: the same tolerations in the same order and no new environment value, so the install file\'s operator restarts no piece of it', () => {
    const forEnv = (ms: Manifest[]) => workloads(ms).flatMap((m) => containersOf(m).flatMap((c) => (c.env ?? []).map((e: any) => `${m.metadata.name}/${e.name}`)))
    expect(forEnv(all).filter((x) => x.endsWith('/UNREACHABLE_PATIENCE'))).toEqual([])
    expect(controlEnv(r).map((e) => e.name)).not.toContain('UNREACHABLE_PATIENCE')
    const five = [{ key: 'node.kubernetes.io/unreachable', operator: 'Exists', effect: 'NoExecute', tolerationSeconds: 5 }, { key: 'node.kubernetes.io/not-ready', operator: 'Exists', effect: 'NoExecute', tolerationSeconds: 5 }]
    for (const name of ['peat-control', 'peat-gateway']) expect(podOf(named(all, 'Deployment', name)).tolerations).toEqual(five)
    for (const name of ['storage-controller', 'storage-broker']) expect(podOf(named(all, 'Deployment', name)).tolerations).toEqual([])
    // the same under an explicit short on a platform that would default to unlimited
    const short1 = render(resolved({ spread: 'none', pageservers: { count: 1 }, gateways: { count: 1 }, control: { replicas: 1 }, machines: { label: { key: 'peat.zabaca.com/machine', value: 'true' }, unreachablePatience: 'short' } }, ['machine-1']), KEPT)
    expect(forEnv(short1).filter((x) => x.endsWith('/UNREACHABLE_PATIENCE'))).toEqual([])
    expect(podOf(named(short1, 'Deployment', 'peat-gateway')).tolerations).toEqual(five)
  })
  test('it is a setting: short on a one-machine install gives today\'s, unlimited on several machines gives unlimited everywhere', () => {
    const short1 = pods(render(resolved({ spread: 'none', pageservers: { count: 1 }, gateways: { count: 1 }, control: { replicas: 1 }, machines: { label: { key: 'peat.zabaca.com/machine', value: 'true' }, unreachablePatience: 'short' } }, ['machine-1']), KEPT))
    for (const name of ['peat-control', 'peat-gateway']) expect([name, patience(short1[name])]).toEqual([name, both(5)])
    for (const name of ['storage-controller', 'storage-broker', 'pageserver-w1']) expect([name, patience(short1[name])]).toEqual([name, []])
    const many = resolved({ machines: { label: { key: 'peat.zabaca.com/machine', value: 'true' }, unreachablePatience: 'unlimited' } })
    for (const [name, pod] of Object.entries(pods(render(many, KEPT)))) expect([name, patience(pod)]).toEqual([name, both('unlimited')])
  })
  test('no pod carries a toleration of these taints twice, and the machines\' taint is still tolerated beside them', () => {
    const tt = resolved({ spread: 'none', pageservers: { count: 1 }, gateways: { count: 1 }, control: { replicas: 1 }, machines: { label: { key: 'peat.zabaca.com/machine', value: 'true' }, taint: { key: 'example.com/dedicated', value: 'peat', effect: 'NoSchedule' } } }, ['machine-1'])
    for (const [name, pod] of Object.entries(pods(render(tt, KEPT)))) {
      expect([name, lost(pod).length]).toEqual([name, 2])
      expect([name, pod.tolerations.some((t: any) => t.key === 'example.com/dedicated')]).toEqual([name, true])
    }
  })
  test('the value is one of the two words: anything else is refused', () => {
    const bad = specOf({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Platform', metadata: { name: 'peat' }, spec: { release: 'release-a', objectStore: { endpoint: 'https://s3.example.com', bucket: 'b', credentialsSecret: 's' }, machines: { unreachablePatience: '30s' } } } as unknown as Platform)
    expect('errors' in bad && bad.errors.join(' ')).toContain('unreachablePatience')
  })
  test('the pieces that are placed by a machine\'s name outside the platform\'s (the controller and the broker, the control layer, the keeper\'s prep) follow it too', () => {
    const out = resolved({ spread: 'none', pageservers: { count: 1 }, gateways: { count: 1 }, control: { replicas: 2, outside: { machines: ['cp-1', 'vm-1'], tolerations: [cpToleration] } }, controller: { outside: { machine: 'cp-2', tolerations: [cpToleration] } }, safekeepers: { outside: { machines: ['keeper-1'], tolerations: [cpToleration] } } }, ['machine-1'])
    const o = pods(render(out, KEPT))
    for (const name of ['storage-controller', 'storage-broker', 'peat-control', 'keeper-prep']) {
      expect([name, patience(o[name])]).toEqual([name, both('unlimited')])
      expect([name, o[name].tolerations.some((t: any) => t.key === cpToleration.key)]).toEqual([name, true])
    }
    const shorter = pods(render(resolved({ control: { outside: { machines: ['cp-1', 'vm-1'] } }, controller: { outside: { machine: 'cp-2' } }, safekeepers: { outside: { machines: ['keeper-1'] } } }, ['machine-1', 'machine-2']), KEPT))
    expect(patience(shorter['peat-control'])).toEqual(both(5))
    for (const name of ['storage-controller', 'storage-broker', 'keeper-prep']) expect([name, patience(shorter[name])]).toEqual([name, []])
  })
  test('the safekeepers the control layer makes, and the operator compares them against, carry it on a platform machine and on a keeper machine', () => {
    const out = resolved({ spread: 'none', pageservers: { count: 1 }, safekeepers: { outside: { machines: ['keeper-1'], tolerations: [cpToleration] } } }, ['machine-1'])
    for (const node of ['machine-1', 'keeper-1']) expect([node, patience({ tolerations: safekeeperPlacement(out, node).tolerations })]).toEqual([node, both('unlimited')])
    expect(safekeeperPlacement(out, 'keeper-1').tolerations).toContainEqual(cpToleration)
    for (const node of ['machine-1', 'machine-2']) expect([node, patience({ tolerations: safekeeperPlacement(r, node).tolerations })]).toEqual([node, []])
  })
  test('every piece of the control layer is told it, so the computes and the safekeepers it makes carry what the operator renders', () => {
    const env = (rr: Resolved) => controlEnv(rr).find((e) => e.name === 'UNREACHABLE_PATIENCE')?.value
    expect(env(trial)).toBe('unlimited')
    expect(env(r)).toBeUndefined()
    const gw = podOf(named(trialAll, 'Deployment', 'peat-gateway', 'peat-gateway')).containers[0].env.find((e: any) => e.name === 'UNREACHABLE_PATIENCE')
    expect(gw?.value).toBe('unlimited')
  })
})
