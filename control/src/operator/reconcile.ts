// One pass of the operator over the cluster: the Platform read and checked, the machines chosen (once, then kept), the keys made when the
// install gives none (once, then kept), every piece applied as rendered, what the operator made and no longer renders removed, and the
// Platform's status written. Run every few seconds by main.ts; a pass that stops half way is finished by the next (what it made is in the
// record of what the operator made, owned.ts, from the moment it is made).
//
// What it never does: change an object it did not make (one already there, of the same name, is reported and left alone; a namespace the
// Platform names is the one exception, as a person makes it first to hold the store's Secret), delete an object it did not make, delete a
// namespace, or copy the Platform's labels onto anything.
import { API_VERSION, GROUP, type Platform, type PlatformSpec } from '../api/v1alpha1'
import { KubeError, notRefused, ok, pathOf, serverApply, serverApplyPreview, type Answer, type Kube } from '../kube'
import { NONCE_ANNOTATION, Owned } from './owned'
import { issuerCaFindings, keyProblems, makeMissing, suppliedCaProblems, AUTH_PRIVATE, AUTH_PUBLIC, CA_CERT, CA_KEY } from './keys'
import { issuerProblems, podReasons, secretProblems, storeProblems, type StoreProbe } from './prereqs'
import { ACTING_LABEL } from '../names'
import { choosePlacements, imagesOf, resolve, sameStore, specOf, storeIdentity, withRecordedStore, type ClusterRead, type Images, type Placements, type ReleaseImages, type Resolved, type StoreIdentity } from './platform'
import { haltedAt, stopPass, type StopState } from './stop'
import { storageOf, type Storage } from './storage'
import { UNRECORDED, computeImagesOf, decide, identicalImages, imagesFor, pageserverOf, sameImages, settingsOf, stepApplies, stepsOf, type UpgradeState } from './upgrade'
import { piecesOf, podReady, runStep, safekeeperOps, safekeeperOutdated } from './upgrade-run'
import { differences } from './differences'
import { COMPUTE_IMAGE_ENV, KEYS_SECRET, MANAGED_BY, OPERATOR_NAMESPACE, OPERATOR_STORE_POLICY, OPERATOR, PLATFORM_LABEL, RECORDS_GROUP, RELEASE_ANNOTATION, moveExecGrant, pageserverPiece, render, type Manifest } from './render'
import { moveExecPods, moveExecRole } from '../move'
import { LOGIN_WAIT, READY_ASLEEP } from '../databases'
import { BUDGET_LABEL, platformStop, rolloverExecPods } from '../rollover'
import { quantityBytes } from '../usage'
import { durationMs } from '../api/schema'
import { mayBePooled, poolerOffered, pooledName } from '../pooling'
import { ROUTE_PORT_COUNT, portClaimsPath, routePortsUsed } from '../route-ports'

export const FIELD_MANAGER = OPERATOR
/** How often the status's `checkedAt` moves while nothing else changes. */
export const CHECKED_EVERY_MS = 60_000
/** The operator's record of where each pinned piece runs, in the platform namespace. */
export const PLACEMENTS_CONFIG_MAP = 'peat-placements'
/** Every kind the renderer makes, so a prune lists each. */
export const RENDERED_KINDS: { apiVersion: string; kind: string; namespaced: boolean }[] = [
  { apiVersion: 'v1', kind: 'Namespace', namespaced: false },
  { apiVersion: 'v1', kind: 'ConfigMap', namespaced: true },
  { apiVersion: 'v1', kind: 'Secret', namespaced: true },
  { apiVersion: 'v1', kind: 'Service', namespaced: true },
  { apiVersion: 'v1', kind: 'ServiceAccount', namespaced: true },
  { apiVersion: 'apps/v1', kind: 'Deployment', namespaced: true },
  { apiVersion: 'apps/v1', kind: 'StatefulSet', namespaced: true },
  { apiVersion: 'batch/v1', kind: 'Job', namespaced: true },
  { apiVersion: 'networking.k8s.io/v1', kind: 'NetworkPolicy', namespaced: true },
  { apiVersion: 'policy/v1', kind: 'PodDisruptionBudget', namespaced: true },
  { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'Role', namespaced: true },
  { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'RoleBinding', namespaced: true },
  { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'ClusterRole', namespaced: false },
  { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'ClusterRoleBinding', namespaced: false },
  { apiVersion: 'admissionregistration.k8s.io/v1', kind: 'ValidatingAdmissionPolicy', namespaced: false },
  { apiVersion: 'admissionregistration.k8s.io/v1', kind: 'ValidatingAdmissionPolicyBinding', namespaced: false },
]

const platformsPath = `/apis/${API_VERSION}/platforms`
const key = (o: { kind: string; metadata: { namespace?: string; name: string } }) => `${o.kind}/${o.metadata.namespace ?? ''}/${o.metadata.name}`
const sel = (labels: Record<string, string>) => encodeURIComponent(Object.entries(labels).map(([k, v]) => `${k}=${v}`).join(','))
const kindOf = (key: string) => RENDERED_KINDS.find((x) => x.kind === key.split('/')[0])

export interface PassResult { platform?: string; phase: string; message: string; applied: number; pruned: number; refused: string[] }

/**
 * The kinds nothing applied after them rests on: when the API server refuses the operator one of these (403: its account lacks the right, as under an
 * older install file), that is said and the pass goes on; so too for the copies published into the databases' namespaces (`published`) and for a
 * removal. A refusal of anything else (a namespace, a network rule, a guard, an account or its rights, a Secret, a workload) ends the pass there
 * (`reconcile`): what comes after it could run without it.
 */
const NOTHING_RESTS_ON = new Set(['PodDisruptionBudget', 'Job'])
/** What a refusal says: the API server's own words name the right. */
const forbade = (what: string, a: Answer) => {
  const why = String(a.json?.message ?? '')
  return `${what}: the API server refused the operator (403: ${why})${/ cannot \w+ resource |not currently held/.test(why) ? ': apply the install file of the operator\'s release, which gives its account the right' : ''}`
}

/** The upgrade's optional fields: in a merge patch a field left out is kept, so a cleared one is written as null (which removes it). */
const UPGRADE_CLEARABLE = ['step', 'phase', 'since', 'halted', 'lastCheck', 'retried', 'complete', 'refill', 'reason', 'earlierCompute'] as const
/** Writes the status, unless it would change nothing (a pass every few seconds over a settled platform writes nothing); null removes a field. */
async function writeStatus(k: Kube, p: Platform, status: Record<string, unknown>): Promise<void> {
  const u = status['upgrade'] as Record<string, unknown> | undefined
  const upgrade = u ? { ...Object.fromEntries(UPGRADE_CLEARABLE.map((f) => [f, null])), ...Object.fromEntries(Object.entries(u).filter(([, v]) => v !== undefined)) } : undefined
  const next: Record<string, unknown> = { observedGeneration: p.metadata.generation, ...status, ...(upgrade ? { upgrade } : {}) }
  const now = (p.status ?? {}) as Record<string, unknown>
  const bare = (v: unknown): unknown => (v && typeof v === 'object' && !Array.isArray(v) ? Object.fromEntries(Object.entries(v as Record<string, unknown>).filter(([, x]) => x !== null && x !== undefined).map(([a, x]) => [a, bare(x)])) : v)
  if (Object.entries(next).every(([key2, v]) => JSON.stringify(bare(v) ?? null) === JSON.stringify(bare(now[key2]) ?? null))) return
  // refused, there is nowhere on the Platform to say it: it is thrown, for the operator's log
  notRefused(await k.request('PATCH', `${platformsPath}/${p.metadata.name}/status`, { status: next }, 'application/merge-patch+json'), 'write the status of the Platform')
}

/** An event on the Platform (it has no namespace, so the event is in `default`): best effort, never a reason for a pass to fail. */
async function tellPlatform(k: Kube, p: Platform, reason: string, message: string): Promise<void> {
  const now = new Date().toISOString()
  await k.request('POST', '/api/v1/namespaces/default/events', {
    apiVersion: 'v1', kind: 'Event', metadata: { generateName: `${p.metadata.name}.`, namespace: 'default' },
    involvedObject: { apiVersion: `${GROUP}/v1alpha1`, kind: 'Platform', name: p.metadata.name, uid: p.metadata.uid },
    reason, message: message.slice(0, 1000), type: 'Warning', source: { component: 'peat-operator' }, firstTimestamp: now, lastTimestamp: now, count: 1,
  }).catch(() => undefined)
}

/** The machines that carry the platform's label. */
async function labelledMachines(k: Kube, r: { key: string; value: string }): Promise<{ names: string[]; nodes: any[] }> {
  const nodes = ok(await k.request('GET', `/api/v1/nodes?labelSelector=${sel({ [r.key]: r.value })}`), 'list the machines').json.items as any[]
  return { names: nodes.map((n) => n.metadata.name as string), nodes }
}

/** With no Platform: the operator's own rule to the store in its namespace removed, when the operator's record says it made it. */
async function forgetOwnStoreRule(k: Kube): Promise<number> {
  const path = `/apis/networking.k8s.io/v1/namespaces/${OPERATOR_NAMESPACE}/networkpolicies/${OPERATOR_STORE_POLICY}`
  const live = ok(await k.request('GET', path), `read ${OPERATOR_STORE_POLICY}`, [404])
  if (live.status === 404) return 0
  const owned = await Owned.load(k, k.namespace)
  const keyOf = `NetworkPolicy/${OPERATOR_NAMESPACE}/${OPERATOR_STORE_POLICY}`
  if (!(await owned.ours(keyOf, live.json))) return 0
  ok(await k.request('DELETE', path, { apiVersion: 'v1', kind: 'DeleteOptions', preconditions: { uid: String(live.json.metadata.uid) } }), `remove ${OPERATOR_STORE_POLICY}`, [404])
  await owned.forget(keyOf)
  return 1
}

/** The node of that name, or none when the cluster does not have it (any other answer that is not a success stops the pass). */
async function machineNamed(k: Kube, name: string): Promise<any | undefined> {
  const got = ok(await k.request('GET', `/api/v1/nodes/${encodeURIComponent(name)}`), `read the machine ${name}`, [404])
  return got.status === 404 ? undefined : got.json
}
/**
 * What the network rules need of the cluster: the API server's endpoint (the EndpointSlice kubernetes in default, its addresses and
 * its ports; unread or empty: none, and the rules allow any address on 443 and 6443), and the internal addresses of the machines the
 * control layer probes (the labelled ones, the outside keepers' and the controller's outside machine). The control layer's own outside machines
 * (`control.outside`) are not probed, so the rules do not name them.
 */
async function clusterRead(k: Kube, spec: PlatformSpec, labelled: any[], controllerOutside?: any): Promise<ClusterRead> {
  // a read that fails (the API server busy: a 429, a 5xx) stops the pass, so the rules stay as they are; only a cluster with no such slice gets the any-address rule
  const slice = ok(await k.request('GET', '/apis/discovery.k8s.io/v1/namespaces/default/endpointslices/kubernetes'), "read the API server's endpoint", [404])
  const host = (a: string) => (a.includes(':') ? `${a}/128` : `${a}/32`)
  const apiServer = slice.status === 200 ? {
    // every address it lists, ready or not: one that is not ready for a moment (an API server restarting) is not dropped and added back
    addresses: [...new Set(((slice.json.endpoints ?? []) as any[]).flatMap((e) => (e.addresses ?? []) as string[]).map(host))].sort(),
    ports: [...new Set(((slice.json.ports ?? []) as any[]).map((x) => Number(x.port)).filter((x) => x > 0))].sort((a, b) => a - b),
  } : undefined
  const outside = spec.safekeepers.outside ? (await labelledMachines(k, spec.safekeepers.outside.label)).nodes : []
  const machines = [...new Set([...labelled, ...outside, ...(controllerOutside ? [controllerOutside] : [])].flatMap((n) => ((n.status?.addresses ?? []) as any[]).filter((a) => a.type === 'InternalIP').map((a) => host(String(a.address)))))]
  return { ...(apiServer ? { apiServer } : {}), machines }
}

/**
 * The operator's record of its placements: the record, or none when there is none (a 404). Any other answer than 200 or 404 (a 429, a 5xx)
 * stops the pass, and so does a record that does not read as the placements: a pass that took either for "none" would choose every
 * placement again and write them over the record, moving a running pageserver onto another machine and zone.
 */
async function readPlacements(k: Kube, ns: string): Promise<{ record?: Partial<Placements> }> {
  const r = ok(await k.request('GET', `/api/v1/namespaces/${ns}/configmaps/${PLACEMENTS_CONFIG_MAP}`), 'read the placements', [404])
  if (r.status === 404) return {}
  let parsed: unknown
  try { parsed = JSON.parse(String(r.json.data?.['placements.json'])) } catch { throw new Error(`the placements (ConfigMap ${PLACEMENTS_CONFIG_MAP} in ${ns}) are not JSON`) }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) throw new Error(`the placements (ConfigMap ${PLACEMENTS_CONFIG_MAP} in ${ns}) are not an object`)
  return { record: parsed as Partial<Placements> }
}

/**
 * The keys as kept, with any the install gives in place of the operator's own; and, with an issuer, the issuer's certificate alone
 * (`issuer`: issuerCaFindings, keys.ts), which is published and never kept; a Secret that holds the issuer's key fails the pass. An authority
 * given to sign with (`keys.caSecret`, no issuer) that cannot sign is `refused` (suppliedCaProblems, keys.ts): the pass fails with that, never
 * a Ready platform whose certificates no client accepts.
 */
async function readKeys(k: Kube, r: Resolved): Promise<{ kept: Record<string, string>; issuer?: ReturnType<typeof issuerCaFindings>; refused?: string[] }> {
  const n = r.names
  const secretData = async (ns: string, name: string, what: string): Promise<Record<string, string> | null> => {
    const s = await k.request('GET', `/api/v1/namespaces/${ns}/secrets/${name}`)
    if (s.status === 404) return null
    ok(s, what)
    return Object.fromEntries(Object.entries((s.json.data ?? {}) as Record<string, string>).map(([key, v]) => [key, Buffer.from(v, 'base64').toString('utf8')]))
  }
  const kept = (await secretData(n.namespace, KEYS_SECRET, 'read the keys')) ?? {}
  if (r.spec.keys.authSecret) {
    const given = await secretData(n.namespace, r.spec.keys.authSecret, `read ${r.spec.keys.authSecret}`)
    if (!given?.[AUTH_PRIVATE]) throw new Error(`keys.authSecret: ${n.namespace}/${r.spec.keys.authSecret} holds no ${AUTH_PRIVATE}`)
    kept[AUTH_PRIVATE] = given[AUTH_PRIVATE]
    if (given[AUTH_PUBLIC]) kept[AUTH_PUBLIC] = given[AUTH_PUBLIC]
  }
  if (r.spec.keys.caSecret && r.spec.certificates.issuer) {
    const given = await secretData(n.namespace, r.spec.keys.caSecret, `read ${r.spec.keys.caSecret}`)
    return { kept, issuer: issuerCaFindings(given ?? {}) }
  }
  if (r.spec.keys.caSecret) {
    const given = await secretData(n.namespace, r.spec.keys.caSecret, `read ${r.spec.keys.caSecret}`)
    if (!given?.['tls.crt'] || !given?.['tls.key']) return { kept, refused: [`keys.caSecret: ${n.namespace}/${r.spec.keys.caSecret} ${given ? 'holds no tls.crt and tls.key' : 'does not exist'}`] }
    kept[CA_CERT] = given['tls.crt']
    kept[CA_KEY] = given['tls.key']
    const refused = suppliedCaProblems({ cert: given['tls.crt'], key: given['tls.key'] })
    if (refused.length) return { kept, refused }
  }
  return { kept }
}

async function writeKeys(k: Kube, r: Resolved, kept: Record<string, string>): Promise<void> {
  const body = { apiVersion: 'v1', kind: 'Secret', metadata: { name: KEYS_SECRET, namespace: r.names.namespace, labels: { [MANAGED_BY]: OPERATOR } }, stringData: kept }
  const made = await k.request('POST', `/api/v1/namespaces/${r.names.namespace}/secrets`, body)
  if (made.status === 409) ok(await k.request('PATCH', `/api/v1/namespaces/${r.names.namespace}/secrets/${KEYS_SECRET}`, { stringData: kept }, 'application/merge-patch+json'), 'keep the keys')
  else ok(made, 'make the keys')
}

/**
 * The pieces and whether each is ready, for the status: the Deployments and StatefulSets the operator made, and the safekeepers the control layer made.
 * `forStart` is the check that ends a whole-platform start (stop.ts): with `control.outside` the control layer is ready at one ready pod that carries
 * the acting label then (the only pod the Service sends calls to, so the gateways, which open next, find an endpoint), as its machine that is lost
 * leaves its pod waiting for it for as long as the machine is away, and a start that waited for both would leave the gateways closed for as long. A
 * ready pod that is not (yet) the acting one does not end it: it is a second or two from the label, or the other pod's lease has still to go.
 * Everywhere else (the status, the upgrade's holds) every pod is wanted.
 */
async function pieces(k: Kube, r: Resolved, rendered: Manifest[], forStart = false): Promise<{ kind: string; namespace: string; name: string; release: string; ready: boolean; message?: string }[]> {
  const out: { kind: string; namespace: string; name: string; release: string; ready: boolean; message?: string }[] = []
  // the release a workload was rendered at, as stamped on it; one made before stamps by its image's tag
  const releaseOf = (o: any) => String(o?.metadata?.annotations?.[RELEASE_ANNOTATION] ?? String(o?.spec?.template?.spec?.containers?.[0]?.image ?? '').replace(/^.*[:@]/, ''))
  const judge = (o: any) => {
    const want = o.spec?.replicas ?? 1
    const ready = (o.status?.readyReplicas ?? 0) >= want && (o.status?.updatedReplicas ?? o.status?.currentReplicas ?? want) >= want
    return { ready, message: ready ? undefined : `${o.status?.readyReplicas ?? 0} of ${want} ready` }
  }
  // one not ready says why its pods are not, when they say (an image that cannot be pulled, a container that cannot start, a pod not placed)
  const judged = async (o: any, ns: string) => {
    const j = judge(o)
    if (j.ready) return j
    const why = await podReasons(k, ns, o)
    return why ? { ready: false, message: `${j.message}: ${why}` } : j
  }
  // A piece whose pods read ready is not serving when a machine under one is not Ready or is no longer in the cluster (Kubernetes marks the pods
  // of a machine that is Unknown not ready itself, but not those of a machine whose Node object was deleted, which is how a person says it is lost),
  // or when the control layer marked its keeper lost (it refused to start on an empty disk, or its machine is gone). Read only, and only for the
  // status and the upgrade's holds: the start of a platform (`forStart`) judges as it did. None of it starts or deletes anything: the machine rules
  // that do (a Node deleted) are the pass's own, further down, and read the cluster, not this answer.
  const podsIn = new Map<string, any[]>()
  const podsOf = async (o: any, ns: string): Promise<any[]> => {
    const labels = (o?.spec?.selector?.matchLabels ?? {}) as Record<string, string>
    if (!Object.keys(labels).length) return [] // a selector that names nothing would take every pod of the namespace for this piece's
    if (!podsIn.has(ns)) { const l = notRefused(await k.request('GET', `/api/v1/namespaces/${ns}/pods`), `list the pods of ${ns}`); podsIn.set(ns, l.status === 200 ? ((l.json.items ?? []) as any[]) : []) }
    return podsIn.get(ns)!.filter((p) => !p.metadata?.deletionTimestamp && Object.entries(labels).every(([a, b]) => p.metadata?.labels?.[a] === b))
  }
  const machines = new Map<string, string | undefined>()
  const machineTrouble = async (name: string): Promise<string | undefined> => {
    if (!machines.has(name)) {
      machines.set(name, await machineNamed(k, name).then((n) => {
        if (!n) return 'is not in the cluster any more'
        const ready = ((n.status?.conditions ?? []) as any[]).find((c) => c.type === 'Ready')
        return ready && ready.status !== 'True' ? `is not Ready (${ready.status === 'Unknown' ? 'it does not report' : String(ready.reason ?? 'NotReady')})` : undefined
      }, () => undefined))
    }
    return machines.get(name)
  }
  const lost = new Map<string, string>()
  if (!forStart) {
    for (const [label, why] of [['peat-sk-lost', 'it refused to start on an empty disk: its disk is lost'], ['peat-sk-nodegone', 'its machine is gone from the cluster']] as const) {
      const marks = notRefused(await k.request('GET', `/api/v1/namespaces/${r.names.namespace}/configmaps?labelSelector=${label}`), "read the control layer's marks")
      for (const x of (marks.status === 200 ? ((marks.json.items ?? []) as any[]) : [])) if (x.data?.id) lost.set(`safekeeper-w${x.data.id}`, `${why} (the control layer's mark ${x.metadata?.name})`)
    }
  }
  const troubled = async (o: any, ns: string, j: { ready: boolean; message?: string }): Promise<{ ready: boolean; message?: string }> => {
    if (forStart) return j
    const why = lost.get(String(o.metadata?.name))
    if (why) return { ready: false, message: j.ready ? why : `${j.message}: ${why}` }
    if (!j.ready) return j
    const bad: string[] = []
    for (const pod of await podsOf(o, ns)) {
      const node = String(pod.spec?.nodeName ?? '')
      const trouble = node ? await machineTrouble(node) : undefined
      if (trouble) bad.push(`machine ${node} ${trouble}`)
    }
    return bad.length ? { ready: false, message: [...new Set(bad)].join('; ') } : j
  }
  for (const m of rendered.filter((x) => x.kind === 'Deployment' || x.kind === 'StatefulSet')) {
    const live = notRefused(await k.request('GET', pathOf(m)), `read ${key(m)}`)
    if (live.status !== 200) { out.push({ kind: m.kind, namespace: m.metadata.namespace!, name: m.metadata.name, release: releaseOf(m), ready: false, message: 'not made yet' }); continue }
    if (forStart && r.spec.control.outside && m.kind === 'Deployment' && m.metadata.name === 'peat-control') {
      const actors = notRefused(await k.request('GET', `/api/v1/namespaces/${m.metadata.namespace}/pods?labelSelector=${sel({ app: 'peat-control', [ACTING_LABEL]: 'true' })}`), 'list the control layer\'s pods')
      const ready = actors.status === 200 && (actors.json.items as any[]).some((p) => !p.metadata?.deletionTimestamp && podReady(p))
      const why = ready ? undefined : await podReasons(k, m.metadata.namespace!, live.json)
      out.push({ kind: m.kind, namespace: m.metadata.namespace!, name: m.metadata.name, release: releaseOf(live.json), ready, message: ready ? undefined : `no ready pod carries the label ${ACTING_LABEL} yet (${live.json.status?.readyReplicas ?? 0} of ${live.json.spec?.replicas ?? 1} ready)${why ? `: ${why}` : ''}` })
      continue
    }
    out.push({ kind: m.kind, namespace: m.metadata.namespace!, name: m.metadata.name, release: releaseOf(live.json), ...(await troubled(live.json, m.metadata.namespace!, await judged(live.json, m.metadata.namespace!))) })
  }
  // a list that fails stops the pass: it never reads as no safekeeper, which would be a platform Ready without them
  const sks = ok(await k.request('GET', `/apis/apps/v1/namespaces/${r.names.namespace}/statefulsets?labelSelector=${sel({ 'peat-sk': 'true' })}`), 'list the safekeepers')
  for (const s of sks.json.items as any[]) out.push({ kind: 'StatefulSet', namespace: r.names.namespace, name: s.metadata.name, release: releaseOf(s), ...(await troubled(s, r.names.namespace, await judged(s, r.names.namespace))) })
  if ((sks.json.items as any[]).length < r.spec.safekeepers.count) out.push({ kind: 'StatefulSet', namespace: r.names.namespace, name: 'safekeepers', release: r.images.release, ready: false, message: `${(sks.json.items as any[]).length} of ${r.spec.safekeepers.count} safekeepers made (the control layer makes them once it runs)` })
  return out
}

export const CA_CONFIG_MAP = 'peat-ca'
/**
 * What a client of each database needs, in the database's own namespace: the authority's public certificate (a ConfigMap `peat-ca`,
 * ca.crt, for sslmode=verify-full) in every namespace that holds a Database, and each made database's login (a Secret `<name>-login`:
 * username, password, the names to connect to and a URL). A branch and a replica use their root's login. The control layer keeps the
 * passwords in the platform namespace; these are copies the operator makes. Outside the platform's namespaces it deletes nothing: each copy
 * is owned by its Database (a login by its database, the certificate by every Database of its namespace), so Kubernetes removes it with the
 * last of them, and a person's own object of the same name is never the operator's to remove.
 */
async function published(k: Kube, r: Resolved, keys: Record<string, string>, caPublished: boolean): Promise<{ manifests: Manifest[]; dbs: any[]; keep: Set<string> }> {
  // a list that fails stops the pass: an empty answer would read as "no database wants its copies" and prune them
  const list = ok(await k.request('GET', `/apis/${API_VERSION}/databases`), 'list the Databases', [404])
  const dbs = list.status === 404 ? [] : list.json.items as any[]
  const keep = new Set<string>()
  const owner = (d: any) => ({ apiVersion: API_VERSION, kind: 'Database', name: String(d.metadata.name), uid: String(d.metadata.uid) })
  const meta = (name: string, namespace: string, owners: any[]) => ({ name, namespace, labels: { [MANAGED_BY]: OPERATOR, [PLATFORM_LABEL]: r.name }, ...(owners.length ? { ownerReferences: owners.map(owner) } : {}) })
  const out: Manifest[] = []
  // the database namespace has its own (render.ts), owned by the platform, not by its Databases
  if (caPublished) for (const ns of [...new Set(dbs.map((d) => d.metadata.namespace as string))].filter((x) => x !== r.names.dbNamespace).sort()) out.push({ apiVersion: 'v1', kind: 'ConfigMap', metadata: meta(CA_CONFIG_MAP, ns, dbs.filter((d) => d.metadata.namespace === ns && d.metadata.uid)), data: { 'ca.crt': keys['ca.crt'] ?? '' } })
  for (const d of dbs) {
    const rec = d.status?.record
    if (d.metadata.deletionTimestamp) continue
    // a database whose status has no record (being made, or its status lost and about to be written again from the platform's record):
    // its published login is left as it is, neither written nor forgotten, so the next pass still knows it as the operator's
    if (!d.status?.tenant || !rec) { keep.add(`Secret/${d.metadata.namespace}/${d.metadata.name}-login`); continue }
    const root = rec.root ? d.metadata.name : rec.parent
    const login = ok(await k.request('GET', `/api/v1/namespaces/${r.names.namespace}/secrets/db-${root}-login`), `read the login of ${root}`, [404])
    // a login not there (a make that has not written it yet): the copy is left as it is, neither written nor pruned
    if (login.status === 404) { keep.add(`Secret/${d.metadata.namespace}/${d.metadata.name}-login`); continue }
    const password = Buffer.from(String(login.json.data?.password ?? ''), 'base64').toString()
    const serviceHost = `${d.metadata.name}.${r.names.dbNamespace}.svc`
    const host = r.spec.gateways.domain ? `${d.metadata.name}.${r.spec.gateways.domain}` : serviceHost
    // the pooled address (gateways.pooler): the same name with `-pooled` after the database's, at the same front door; offered where the platform offers it (poolerOffered)
    const pooled = poolerOffered(r.spec) && !d.spec?.replicaOf && d.spec?.pooled !== false && mayBePooled(d.metadata.name) && !dbs.some((x) => x.metadata.name === pooledName(d.metadata.name)) ? { pooledServiceHost: `${d.metadata.name}-pooled.${r.names.dbNamespace}.svc`, pooledHost: r.spec.gateways.domain ? `${d.metadata.name}-pooled.${r.spec.gateways.domain}` : `${d.metadata.name}-pooled.${r.names.dbNamespace}.svc` } : undefined
    out.push({ apiVersion: 'v1', kind: 'Secret', metadata: meta(`${d.metadata.name}-login`, d.metadata.namespace, d.metadata.uid ? [d] : []), type: 'Opaque', stringData: {
      username: 'app', password, dbname: 'app', host, serviceHost, port: '5432',
      url: `postgresql://app:${encodeURIComponent(password)}@${host}:5432/app?sslmode=verify-full`,
      ...(pooled ? { ...pooled, pooledUrl: `postgresql://app:${encodeURIComponent(password)}@${pooled.pooledHost}:5432/app?sslmode=verify-full` } : {}),
    } })
  }
  // a move's own pods, granted for exec while the move needs them (move.ts, moveExecPods): the computes are read only when a Database asks
  const asking = dbs.filter((d) => (Array.isArray(d.status?.move?.pods) && d.status.move.pods.length > 0) || (Array.isArray(d.status?.rollover?.pods) && d.status.rollover.pods.length > 0))
  if (asking.length) {
    const pods = (ok(await k.request('GET', `/api/v1/namespaces/${r.names.computeNamespace}/pods?labelSelector=app%3Dpeat-compute`), 'list the computes').json.items as any[])
      .map((p) => ({ name: String(p.metadata.name), labels: (p.metadata.labels ?? {}) as Record<string, string>, deleting: Boolean(p.metadata.deletionTimestamp) }))
    for (const d of asking) out.push(...moveExecGrant(r, String(d.metadata.name), [...new Set([...moveExecPods(d, pods), ...rolloverExecPods(d, pods)])].sort()))
  }
  return { manifests: out, dbs, keep }
}

/** An answer that says the object itself is not taken (a webhook's denial, one too large or invalid), not that the API server is away. */
const refusedObject = (e: KubeError) => [400, 413, 422].includes(e.answer.status) || /too large|too long|larger than max/i.test(String(e.answer.json?.message ?? ''))

/** The keys of a database's login Secret that carry the pooled address (published only while the database has one). */
const POOLED_LOGIN_KEYS = ['pooledServiceHost', 'pooledHost', 'pooledUrl']

/**
 * The images the platform runs, read from its live objects: for a status an earlier operator wrote without them, where a guess from the
 * release's name would miss an install that pins its images. Every piece is read: the storage image of the controller, the broker, each
 * pageserver and each safekeeper, the control image of the control layer and the gateways. `disagree` names the pieces whose image is not
 * the others' (moved by hand): nothing is recorded or started from such a platform. Null when the control layer is not there to read.
 */
async function liveImages(k: Kube, r: Resolved, release?: string): Promise<{ images: Images; disagree: string[] } | null> {
  // the pieces as the render names them (its workloads, each with the image kind it is rendered at), and the keepers the control layer makes
  const rendered = render(r, {}).filter((m) => m.kind === 'Deployment' || m.kind === 'StatefulSet')
  const kindOfImage = (m: Manifest): 'storage' | 'control' | null => { const i = imagesOfPod(m)[0]; return i === r.images.storage ? 'storage' : i === r.images.control ? 'control' : null }
  // the workloads of each namespace the render puts them in, listed once each (a list that fails stops the pass: it never reads as none)
  const nss = [...new Set(rendered.map((m) => m.metadata.namespace!))]
  const listed = new Map<string, any>()
  for (const ns of nss) for (const plural of ['deployments', 'statefulsets']) for (const o of ok(await k.request('GET', `/apis/apps/v1/namespaces/${ns}/${plural}`), `list the ${plural} of ${ns}`).json.items as any[]) listed.set(`${ns}/${o.metadata.name}`, o)
  const sks = [...listed.values()].filter((o) => o.metadata?.labels?.['peat-sk'] === 'true')
  const pieces = [...rendered.map((m) => ({ name: m.metadata.name, kind: kindOfImage(m), live: listed.get(`${m.metadata.namespace}/${m.metadata.name}`) ?? null })), ...sks.map((o) => ({ name: String(o.metadata.name), kind: 'storage' as const, live: o }))]
  const controller = pieces.find((x) => x.name === 'storage-controller')?.live, control = pieces.find((x) => x.name === 'peat-control')?.live
  const env = (name: string) => ((control?.spec?.template?.spec?.containers?.[0]?.env ?? []) as any[]).find((e) => e.name === name)?.value as string | undefined
  const c18 = env(COMPUTE_IMAGE_ENV[18]), c19 = env(COMPUTE_IMAGE_ENV[19])
  const storage = imagesOfPod(controller)[0], controlImage = imagesOfPod(control)[0]
  if (!storage || !controlImage || !c18 || !c19) return null
  // every container and init container of every piece, against the image of its kind the controller and the control layer run
  const want = { storage, control: controlImage }
  const disagree = pieces.filter((x) => x.kind && x.live).flatMap((x) => imagesOfPod(x.live).filter((i) => i !== want[x.kind!]).map((i) => `${x.name} runs ${i}, the ${x.kind === 'storage' ? 'controller' : 'control layer'} ${want[x.kind!]}`))
  return { images: { release: release ?? String(controller?.metadata?.annotations?.[RELEASE_ANNOTATION] ?? UNRECORDED), storage, control: controlImage, compute: { 18: c18, 19: c19 } }, disagree }
}
/** Every image a workload's pods run: its containers' and its init containers'. */
const imagesOfPod = (o: any): string[] => [...(o?.spec?.template?.spec?.containers ?? []), ...(o?.spec?.template?.spec?.initContainers ?? [])].map((c: any) => String(c.image ?? '')).filter(Boolean)


/** One pass. Returns what it did, for the log and the tests. */
export interface Deps {
  storage?: (r: Resolved, keys: Record<string, string>) => Storage
  now?: () => Date
  /** The image map of the operator's own release (from its install file): the digests of the pieces the Platform does not pin. */
  releaseImages?: ReleaseImages
  /** One request to the store, for the bucket check of a first install (the operator's pod passes the real one; none: no check). */
  storeProbe?: StoreProbe
  /** Throws when the pod may not change anything now (it was told to stop, or no longer surely holds its Lease: fence.ts): asked before each call to the storage that is not a read. */
  mayWrite?: () => void
}

/**
 * Takes back each move grant (the Role and RoleBinding peat-move-<database> the operator made in the compute namespace) that no Database's
 * move needs now, by the same rule the render grants it (moveExecPods). Run by a pass that stops before its prune, so that a grant never
 * outlives its move by more than a pass while the operator runs.
 */
async function pruneMoveGrants(k: Kube, computeNs: string | undefined, platform: string): Promise<void> {
  if (!computeNs) return
  const mine = (x: any) => String(x.metadata?.name).startsWith('peat-move-') && x.metadata?.labels?.[MANAGED_BY] === OPERATOR && x.metadata?.labels?.[PLATFORM_LABEL] === platform
  const roles = (ok(await k.request('GET', `/apis/rbac.authorization.k8s.io/v1/namespaces/${computeNs}/roles`), 'list the move grants', [404]).json.items ?? []).filter(mine) as any[]
  if (roles.length === 0) return
  const dbs = (ok(await k.request('GET', `/apis/${API_VERSION}/databases`), 'list the Databases', [404]).json.items ?? []) as any[]
  const pods = ((ok(await k.request('GET', `/api/v1/namespaces/${computeNs}/pods?labelSelector=app%3Dpeat-compute`), 'list the computes').json.items ?? []) as any[])
    .map((x) => ({ name: String(x.metadata.name), labels: (x.metadata.labels ?? {}) as Record<string, string>, deleting: Boolean(x.metadata.deletionTimestamp) }))
  for (const role of roles) {
    const db = dbs.find((d) => moveExecRole(String(d.metadata.name)) === role.metadata.name)
    if (db && (moveExecPods(db, pods).length || rolloverExecPods(db, pods).length)) continue
    for (const kind of ['rolebindings', 'roles']) {
      const path = `/apis/rbac.authorization.k8s.io/v1/namespaces/${computeNs}/${kind}/${role.metadata.name}`
      const live = await k.request('GET', path)
      if (live.status === 200 && mine(live.json)) ok(await k.request('DELETE', path, { apiVersion: 'v1', kind: 'DeleteOptions', preconditions: { uid: String(live.json.metadata.uid) } }), `remove ${kind}/${role.metadata.name}`, [404, 409])
    }
  }
}

/** How long the control layer's Lease may go unrenewed before no control layer is taken to be acting: its pods renew it every few seconds, and a restart of them takes seconds. */
export const CONTROL_DOWN_MS = 180_000
/** The Lease's `resourceVersion` the operator last saw, and when it first saw that one on its own clock: a control layer that acts changes it with every renewal (a clock of this process, never the Lease's own `renewTime`, which another machine's clock wrote). */
let leaseSeen: { platformNs: string; version: string; at: number } | undefined
/** For tests: the operator starts watching the Lease afresh. */
export const forgetLeaseSeen = () => { leaseSeen = undefined }
/**
 * A disruption budget the control layer made for a compute holds a drain at the compute's door until the control layer rolls the compute away or lifts the budget itself. With no control layer acting
 * nothing would, and a drain would wait for ever: the operator takes the budgets back, and the control layer makes them again once it acts. A control layer acts while its Lease is renewed: the operator
 * judges that by whether the Lease's resourceVersion changed, timed on its own clock (CONTROL_DOWN_MS since it last saw it change, or since it first looked), never by comparing the renewTime the Lease holds with its own clock, which
 * the control layer's machine wrote. A Lease it cannot read says nothing: the budgets stay. Returns how many it removed.
 */
export async function liftBudgetsOfAbsentControl(k: Kube, platformNs: string | undefined, computeNs: string | undefined, now: Date): Promise<number> {
  if (!platformNs || !computeNs) return 0
  const lease = await k.request('GET', `/apis/coordination.k8s.io/v1/namespaces/${platformNs}/leases/peat-control-leader`)
  if (lease.status !== 200 && lease.status !== 404) return 0
  const version = lease.status === 200 ? String(lease.json.metadata?.resourceVersion ?? '') : 'absent'
  if (!leaseSeen || leaseSeen.platformNs !== platformNs || leaseSeen.version !== version) { leaseSeen = { platformNs, version, at: now.getTime() }; return 0 }
  if (now.getTime() - leaseSeen.at < CONTROL_DOWN_MS) return 0
  const listed = await k.request('GET', `/apis/policy/v1/namespaces/${computeNs}/poddisruptionbudgets?labelSelector=${BUDGET_LABEL}%3Dtrue`)
  const items = listed.status === 200 ? ((listed.json.items ?? []) as any[]) : []
  let n = 0
  for (const b of items) { const gone = await k.request('DELETE', `/apis/policy/v1/namespaces/${computeNs}/poddisruptionbudgets/${b.metadata.name}`); if (gone.status < 300) n++ }
  if (n) console.log(`no control layer has renewed its Lease for ${Math.round(CONTROL_DOWN_MS / 60_000)} min or more: ${n} disruption budget(s) of the computes are lifted, so that a drain is not held for one that is not there; the control layer makes them again when it acts`)
  return n
}

/** The Platform's `RolloverStopped` event was told for this message: told once per stop, even when the status that records it could not be written. */
let toldStop = ''

/** Passes that failed on a 5xx or a 422 in a row, by the operator's client: one that the next pass gets past is not put on the Platform. */
const failedInARow = new WeakMap<Kube, number>()

export async function reconcile(k: Kube, deps: Deps = {}): Promise<PassResult> {
  let failedWith: ((why: string) => Promise<PassResult>) | undefined
  try {
    const result = await pass(k, deps, (say) => { failedWith = say })
    failedInARow.delete(k)
    return result
  } catch (e) {
    // a failure of the pass, wherever it came: the Platform says it, rather than keep what it last said
    if (!failedWith || !(e instanceof KubeError)) throw e
    const { status } = e.answer
    if (status === 403) return failedWith(forbade(e.what, e.answer))
    // the API server failing, or an object it does not take: thrown on for the operator's log and its count of failed passes, and said from the second pass in a row
    if (status === 422 || status >= 500) {
      failedInARow.set(k, (failedInARow.get(k) ?? 0) + 1)
      if (failedInARow.get(k)! > 1) await failedWith(`the pass failed and is tried again: ${e.message}`).catch((x) => console.log(`the status of a failed pass: ${String(x).slice(0, 200)}`))
    }
    throw e
  }
}

/** The pass itself. `onFailure` is handed, once there is a Platform, how a failure that ends the pass is said on it. */
async function pass(k: Kube, deps: Deps, onFailure: (say: (why: string) => Promise<PassResult>) => void): Promise<PassResult> {
  const now = (deps.now ?? (() => new Date()))()
  const all = (ok(await k.request('GET', platformsPath), 'list the Platforms').json.items ?? []) as Platform[]
  if (all.length === 0) {
    // the Platform deleted: the platform itself is left running as it is (README, "Deleting a Platform"); what the operator made for its
    // own use outside the platform's namespaces, its way out to the store, goes (only the very object it made, by its record)
    const pruned = await forgetOwnStoreRule(k)
    return { phase: 'none', message: 'no Platform object: nothing to do', applied: 0, pruned, refused: [] }
  }
  const ordered = [...all].sort((a, b) => String(a.metadata.creationTimestamp).localeCompare(String(b.metadata.creationTimestamp)) || a.metadata.name.localeCompare(b.metadata.name))
  const p = ordered[0]!
  for (const other of ordered.slice(1)) await writeStatus(k, other, { phase: 'Failed', message: `a cluster holds one platform: ${p.metadata.name} is the one acted on` })
  // said at the end of every message: a stop that was asked for and waits (set once the stop's pass has run)
  let tail = ''
  const done = async (phase: string, said: string, more: Record<string, unknown> = {}, counts = { applied: 0, pruned: 0, refused: [] as string[] }): Promise<PassResult> => {
    // the first time it is Ready, kept: from then on it is a platform that has run, never a first install
    const first = phase === 'Ready' && !(p.status as any)?.firstReadyAt ? { firstReadyAt: now.toISOString() } : {}
    const message = said + tail
    // when the operator last looked, refreshed once a minute (a status that is written at every pass would never be left alone): a Ready that is old says so
    const was = Date.parse(String((p.status as any)?.checkedAt ?? ''))
    const checkedAt = Number.isFinite(was) && now.getTime() - was < CHECKED_EVERY_MS && now.getTime() >= was ? String((p.status as any).checkedAt) : now.toISOString()
    await writeStatus(k, p, { phase, message, ...more, ...first, checkedAt })
    return { platform: p.metadata.name, phase, message, ...counts }
  }
  // a Platform just applied says at once that it is taken up (the first pass may take a while before it writes its outcome)
  if (!(p.status as any)?.phase && !p.spec?.suspend) await writeStatus(k, p, { phase: 'Installing', message: 'taken up: checking what it needs' })
  // a pass that stops before its prune still takes back the move grants no move needs now (they hang on no key and no placement)
  const failed = async (message: string, computeNamespace: string | undefined, counts?: { applied: number; pruned: number; refused: string[] }): Promise<PassResult> => {
    await pruneMoveGrants(k, computeNamespace, p.metadata.name).catch((e) => console.log(`move grants: ${String(e).slice(0, 200)}`))
    return done('Failed', message, {}, counts)
  }
  const recordedComputes = ((p.status as any)?.namespaces?.computes as string | undefined)
  // what the pass has done so far, for a status written from wherever it ends
  let computeNamespace = recordedComputes
  const applied: string[] = []
  const refused: string[] = []
  // what the API server refused the operator and the pass went on past: said with `refused`, and in the status whatever else it says
  const forbidden: string[] = []
  let pruned = 0
  onFailure((why) => failed(why, computeNamespace, { applied: applied.length, pruned, refused: [...refused, ...forbidden, why] }))
  if (p.spec?.suspend) return done('Suspended', 'suspend is true: the operator changes nothing')
  await liftBudgetsOfAbsentControl(k, (p.status as any)?.namespaces?.platform, recordedComputes, now).catch((e) => console.log(`budgets: ${String(e).slice(0, 200)}`))
  const checked = specOf(p)
  if ('errors' in checked) return failed(`the Platform is not valid: ${checked.errors.join('; ')}`, recordedComputes)
  const asked = checked.spec
  // the store: a platform that has run keeps the store it recorded until it is stopped; a change of it (the endpoint, a bucket, a Secret, the
  // authority) is applied only while it is Stopped, and from the start that follows (stop.ts)
  const st0 = (p.status ?? {}) as any
  const stopState = st0.stop as StopState | undefined
  const recorded = st0.store as Partial<StoreIdentity> | undefined
  const storeChanged = Boolean(st0.firstReadyAt && recorded && !sameStore(storeIdentity(asked), recorded))
  const storeApplies = !storeChanged || stopState?.phase === 'stopped'
  const spec = storeChanged && !storeApplies ? withRecordedStore(asked, recorded!) : asked
  const storeNote = storeChanged && !storeApplies ? `; the store in the Platform (${asked.objectStore.endpoint}) is not applied: the platform keeps running on the store it has (${spec.objectStore.endpoint}) until it is stopped (set stopped to true, wait for Stopped, then set it false: guide, Moving the store)` : ''
  // the operator's own namespace holds its record of what it made: none of the platform's may be it
  const mine = Object.entries(spec.namespaces).find(([, ns]) => ns === k.namespace)
  if (mine) return failed(`the Platform is not valid: namespaces.${mine[0]}: ${k.namespace} is the operator's own namespace; the platform needs namespaces of its own`, recordedComputes)
  // the namespaces are where the platform's pieces and data are: once recorded they never change (the kind's rule says so too, on a cluster that judges it)
  const recordedNs = (p.status as any)?.namespaces
  const sameNamespaces = (a: Record<string, string>, b: Record<string, string>) => (['platform', 'computes', 'gateways', 'databases'] as const).every((f) => a[f] === b[f])
  if (recordedNs && !sameNamespaces(recordedNs, spec.namespaces)) return failed(`the namespaces cannot change: the platform runs in ${JSON.stringify(recordedNs)}; set them back`, recordedComputes)
  // the operator's rights on Secrets (and exec) are bound by the install file in the namespaces its --namespaces named: a Platform of
  // other namespaces would fail every pass on a refused grant with no reason given, so it is refused here, by the API server's own answer
  const order = ['platform', 'computes', 'gateways', 'databases'] as const
  const uncovered: string[] = []
  for (const f of order) {
    const review = ok(await k.request('POST', '/apis/authorization.k8s.io/v1/selfsubjectaccessreviews', { apiVersion: 'authorization.k8s.io/v1', kind: 'SelfSubjectAccessReview', spec: { resourceAttributes: { namespace: spec.namespaces[f], verb: 'list', resource: 'secrets' } } }), `ask whether the operator may list the Secrets of ${spec.namespaces[f]}`)
    if (review.json?.status?.allowed !== true && !uncovered.includes(spec.namespaces[f])) uncovered.push(spec.namespaces[f])
  }
  if (uncovered.length) return failed(`the install's --namespaces do not cover ${uncovered.join(', ')}: install with --namespaces ${order.map((f) => spec.namespaces[f]).join(',')}`, recordedComputes)
  // records kubernetes needs the storage controller's record kinds, which come with the storage image that keeps them
  if (spec.controller.records === 'kubernetes') {
    const served = await k.request('GET', `/apis/${RECORDS_GROUP}/v1alpha1`)
    ok(served, `ask whether the cluster serves ${RECORDS_GROUP}`, [404])
    if (served.status === 404) return failed(`controller.records kubernetes needs the storage controller's record kinds (${RECORDS_GROUP}), which this cluster does not serve: apply an install file and storage images of a release that has them, or set records postgres`, spec.namespaces.computes)
  }
  const machines = await labelledMachines(k, spec.machines.label)
  const placementRead = await readPlacements(k, spec.namespaces.platform)
  const kept = placementRead.record ?? {}
  // No record on a platform that has run is not a first install: choosing again would put its pageserver on a machine it has no data on,
  // under another zone, and the storage controller would refuse it. It is refused, with the way on, and nothing is written.
  if (!placementRead.record) {
    const sts = ok(await k.request('GET', `/apis/apps/v1/namespaces/${spec.namespaces.platform}/statefulsets`), 'list the StatefulSets of the platform')
    const ran = Boolean(st0.firstReadyAt) || (sts.json.items as any[]).some((x) => pageserverOf(String(x.metadata?.name)))
    if (ran) return failed(`the operator's record of where each piece runs (ConfigMap ${PLACEMENTS_CONFIG_MAP} in ${spec.namespaces.platform}) is missing on a platform that has run: choosing the placements again could put a pageserver on a machine that holds none of its data and under another zone, which the storage controller refuses. Put the record back from a copy, or make it from where the pieces run now: kubectl -n ${spec.namespaces.platform} create configmap ${PLACEMENTS_CONFIG_MAP} --from-literal=placements.json='{"pageservers":[{"id":1,"node":"<the pageserver's machine>"}],"safekeepers":[...],"controller":"<the controller's machine>"}' (a pageserver entry with no zone keeps its pod as it is)`, spec.namespaces.computes)
  }
  const zones = Object.fromEntries(machines.nodes.map((n) => [String(n.metadata.name), String(n.metadata?.labels?.[spec.safekeepers.zoneLabel] ?? n.metadata.name)]))
  // the controller's machine outside the platform's must exist (a name that matches no node would leave the controller Pending for ever)
  let controllerOutside: any
  if (spec.controller.outside) {
    controllerOutside = await machineNamed(k, spec.controller.outside.machine)
    if (!controllerOutside) return failed(`controller.outside.machine: no machine named ${spec.controller.outside.machine}`, spec.namespaces.computes)
  }
  // The control layer's own machines (`control.outside`) are read the same way, but one that is gone is said and not a failed pass: its pod waits
  // for it and the other pod acts, a spare's machine is not essential, and a pass that stopped here would stop every piece of the platform
  // (the upgrade, the stop, the repairs) for as long as a machine of the control layer is missing. The warning is in the status's message.
  const lostControlMachines: string[] = []
  for (const machine of spec.control.outside?.machines ?? []) if (!(await machineNamed(k, machine))) lostControlMachines.push(machine)
  // a pageserver's kept machine that no longer carries the label is moved only when the cluster no longer has the machine at all (its Node
  // object is deleted: a person's or a cloud's word that it is lost for good). A machine that is unreachable or rebooting is still a Node,
  // still labelled, and moves nothing: two pageservers of one identity are the danger.
  const gone: string[] = []
  for (const x of kept.pageservers ?? []) if (!machines.names.includes(x.node) && !gone.includes(x.node) && !(await machineNamed(k, x.node))) gone.push(x.node)
  const chosen = choosePlacements(spec, machines.names, kept, zones, gone)
  if ('errors' in chosen) return failed(chosen.errors.join('; '), spec.namespaces.computes)
  const r = resolve(p, spec, chosen.placements, deps.releaseImages, await clusterRead(k, spec, machines.nodes, controllerOutside))

  // the record of what the operator made, in its own namespace; a record that cannot be read stops the pass here
  const owned = await Owned.load(k, k.namespace)
  computeNamespace = r.names.computeNamespace
  /** The keys of the copies published into the databases' namespaces, once known: nothing rests on one either. */
  const copies = new Set<string>()
  /** The copies the operator was refused (their read or their making): no database is told it has them. */
  const notMade = new Set<string>()
  /** What is under a rendered name and is somebody else's, left alone: a `peat-ca` among them is no database's certificate, unless it holds the very one published. */
  const notOurs = new Set<string>()
  const holdsCertificate = (m: Manifest, held: any) => m.kind === 'ConfigMap' && m.metadata.name === CA_CONFIG_MAP && String(held?.data?.['ca.crt'] ?? '').trim() === String((m as any).data?.['ca.crt']).trim()
  const theirs = (m: Manifest, held: any) => { if (!holdsCertificate(m, held)) notOurs.add(key(m)) }
  /** True when the answer is a refusal (403), then said and gone past. */
  const passedOver = (what: string, a: Answer): boolean => {
    if (a.status !== 403) return false
    forbidden.push(forbade(what, a))
    return true
  }
  /** False when the answer is a refusal the pass goes on past; one that what comes after rests on is thrown, and ends it (NOTHING_RESTS_ON). */
  const allowed = (m: Manifest, a: Answer): boolean => {
    if (a.status === 403 && !NOTHING_RESTS_ON.has(m.kind) && !copies.has(key(m))) throw new KubeError(key(m), a)
    return !passedOver(key(m), a)
  }
  /** The copies the API server would not take on this pass: the first few are named and the rest counted, and one database's login or one namespace's certificate does not end the pass for every other. */
  const refusedCopies: string[] = []
  /** The certificate copies that were there before this pass, holding the platform's certificate: a refused update leaves them what they were. */
  const inPlace = new Set<string>()
  const applyOne = async (m: Manifest): Promise<void> => {
    try { await applyIt(m) } catch (e) {
      if (!(e instanceof KubeError) || !copies.has(key(m)) || !refusedObject(e)) throw e
      if (!inPlace.has(key(m))) notMade.add(key(m))
      refusedCopies.push(e.message.slice(0, 300))
    }
  }
  const applyIt = async (m: Manifest): Promise<void> => {
    const live = await k.request('GET', pathOf(m))
    if (!allowed(m, live)) { notMade.add(key(m)); return }
    if (live.status === 200) {
      const ours = m.kind === 'Namespace' || (await owned.ours(key(m), live.json))
      // a namespace the Platform names is the platform's, made by the operator or beforehand by a person (to hold the store's Secret); any
      // other object the record does not hold is left alone: this release takes over nothing it did not make
      if (!ours) {
        theirs(m, live.json)
        refused.push(`${key(m)} exists and was not made by the operator: left alone${owned.fresh ? " (the operator's record of what it made was made new on this pass: if it made this before, the record is lost, and this release has no way to take its objects back but by hand)" : ''}`)
        return
      }
      if (holdsCertificate(m, live.json)) inPlace.add(key(m))
      // a Job's template cannot change (the API server answers 422): a Job the operator made whose template differs is deleted and made again
      if (m.kind === 'Job' && differences((m as any).spec?.template, live.json.spec?.template).length) {
        const gone = await k.request('DELETE', pathOf(m), { apiVersion: 'v1', kind: 'DeleteOptions', propagationPolicy: 'Background', preconditions: { uid: String(live.json.metadata.uid) } })
        if (!allowed(m, gone)) return
        ok(gone, `remove ${key(m)} to make it again`, [404])
        await owned.forget(key(m))
        return applyOne(m)
      }
      // a login that no longer carries the pooled address (the database opted out, or the pooler was switched off): server-side apply of `stringData` leaves the keys it no longer sets in the Secret's `data`, so they are taken out here first
      if (m.kind === 'Secret' && m.metadata.name.endsWith('-login') && (m as any).stringData) {
        const stale = POOLED_LOGIN_KEYS.filter((x) => live.json.data?.[x] !== undefined && (m as any).stringData[x] === undefined)
        if (stale.length) {
          const taken = await k.request('PATCH', pathOf(m), { data: Object.fromEntries(stale.map((x) => [x, null])) }, 'application/merge-patch+json')
          if (!allowed(m, taken)) return
          ok(taken, `take the pooled address out of ${key(m)}`)
        }
      }
      const a = await serverApply(k, m, FIELD_MANAGER)
      if (!allowed(m, a)) return
      ok(a, `apply ${key(m)}`)
    } else {
      ok(live, `read ${key(m)}`, [404])
      // the intent first, then the object stamped with its nonce, then its UID: a pass that dies between them is recognised by the next
      const nonce = await owned.intend(key(m))
      const a = await serverApply(k, { ...m, metadata: { ...m.metadata, annotations: { ...(m.metadata.annotations ?? {}), [NONCE_ANNOTATION]: nonce } } } as Manifest, FIELD_MANAGER)
      // refused: nothing was made, so no intent is left
      if (a.status === 403) await owned.forget(key(m))
      if (!allowed(m, a)) { notMade.add(key(m)); return }
      ok(a, `make ${key(m)}`)
      // an apply that made nothing answers 200, not 201: someone made the object between the read and the apply, so it is not recorded
      if (a.status === 200) {
        theirs(m, a.json)
        await owned.forget(key(m))
        refused.push(`${key(m)} was made by someone else as the operator made it: applied over once, left out of the record`)
        return
      }
      // an answer without a UID records nothing: the intent stays, and the next pass knows the object by its nonce
      if (a.json?.metadata?.uid) await owned.made(key(m), String(a.json.metadata.uid))
    }
    applied.push(key(m))
  }
  const rendered0 = render(r, {})
  // the namespaces, and the operator's own way out to the store, before what it needs from outside is checked (the bucket check calls the store)
  for (const m of rendered0.filter((x) => x.kind === 'Namespace' || (x.kind === 'NetworkPolicy' && x.metadata.name === OPERATOR_STORE_POLICY))) await applyOne(m)

  // what it needs from outside, in the namespaces just made: the Secrets the pieces read, cert-manager and the issuer when one is named,
  // and, on a first install (never Ready: no first Ready time, no release recorded, no upgrade, which only starts from one), one request
  // to the store for each bucket (a bucket not found or credentials refused fail it; a store that does not answer is only logged, as it
  // may pass). A platform that has run asks the store nothing, whatever its phase now (a piece restarting, an upgrade)
  const secrets = await secretProblems(k, r)
  const outside = [...secrets.problems, ...(await issuerProblems(k, r))]
  const st = (p.status ?? {}) as any
  const firstInstall = !st.firstReadyAt && !st.release && !st.upgrade
  if (!outside.length && deps.storeProbe && firstInstall) {
    const store = await storeProblems(r, secrets.creds, deps.storeProbe, secrets.ca)
    outside.push(...store.problems)
    for (const u of store.unanswered) console.log(`the store check: ${u}`)
  }
  if (outside.length) return failed(outside.join('; '), r.names.computeNamespace)

  const read = await readKeys(k, r)
  // an authority that cannot sign is refused before anything is made or kept from it
  if (read.refused?.length) return failed(`the keys: ${read.refused.join('; ')}`, r.names.computeNamespace)
  let keys = read.kept
  const missing = makeMissing(keys)
  if (Object.keys(missing).length) {
    keys = { ...keys, ...missing }
    await writeKeys(k, r, keys)
  }
  const problems = keyProblems(keys)
  if (read.issuer) problems.push(...read.issuer.problems)
  if (problems.length) return failed(`the keys: ${problems.join('; ')}`, r.names.computeNamespace)
  // what is published from here on: the issuer's certificate in peat-ca, in place of the operator's own (which then signs nothing)
  if (read.issuer?.cert) keys = { ...keys, [CA_CERT]: read.issuer.cert }
  if (JSON.stringify(kept) !== JSON.stringify(r.placements)) {
    const cm = { apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: PLACEMENTS_CONFIG_MAP, namespace: r.names.namespace, labels: { [MANAGED_BY]: OPERATOR } }, data: { 'placements.json': JSON.stringify(r.placements) } }
    ok(await serverApply(k, cm, FIELD_MANAGER), 'keep the placements')
  }

  // the upgrade: decided before anything is applied, so each piece is rendered at the release its step has reached
  const status = (p.status ?? {}) as any
  // what the platform runs: the release recorded, or, with none recorded (a first install not yet Ready, a status lost), the live
  // pieces' images: once any piece runs, a changed release is only ever rendered through the ordered steps
  // (mid-upgrade the release is cleared and the pieces disagree by design: the upgrade's own state says what runs)
  const seeded = status.release || (status.upgrade && !status.upgrade.complete) ? null : await liveImages(k, r)
  const running = status.release ? { release: String(status.release), images: (status.images as Images | undefined) ?? (await liveImages(k, r, String(status.release)))?.images ?? imagesOf(spec, String(status.release), deps.releaseImages) }
    : seeded ? { release: sameImages(seeded.images, r.images) ? spec.release : seeded.images.release, images: seeded.images } : undefined
  // why no upgrade may start from what runs: pieces on images that disagree, or images no release records (pin spec.images to them, and
  // the release is recorded under the spec's name)
  const unstartable = seeded?.disagree.length ? `the pieces do not all run the same images (${seeded.disagree.slice(0, 4).join('; ')}): nothing is recorded or started until they do`
    : running?.release === UNRECORDED && !sameImages(running.images, r.images) ? `the pieces run images no release records (storage ${running.images.storage}, control ${running.images.control}): pin spec.images to what runs (the release is then recorded under the spec's name), then change it` : ''
  // a stop or a start (spec.stopped): the phase it is in decides which pieces are held at nothing, and an upgrade neither starts nor goes on meanwhile
  const stop = await stopPass(k, r, {
    wanted: asked.stopped === true,
    state: stopState,
    busy: Boolean(status.upgrade && !status.upgrade.complete),
    now,
    storeChanged,
    storeCheck: async () => {
      if (!deps.storeProbe) return []
      const found = await storeProblems(r, secrets.creds, deps.storeProbe, secrets.ca)
      return [...found.problems, ...found.unanswered]
    },
    piecesNotReady: async () => (await pieces(k, r, render(r, keys), true)).filter((x) => !x.ready).map((x) => `${x.name}${x.message ? ` (${x.message})` : ''}`),
    storage: () => (deps.storage ?? ((res, kk) => storageOf(res, kk['auth_private_key.pem']!, fetch, deps.mayWrite)))(r, keys),
    begin: async (state) => { await writeStatus(k, p, { stop: state, store: storeIdentity(spec) }) },
  })
  r.halted = haltedAt(stop.state?.phase)
  tail = stop.refusal ? `; ${stop.refusal}` : ''
  const stopActive = stop.state !== undefined || stop.finishedStart === true
  // a list that fails stops the pass: read as none, an upgrade would leave the safekeepers out of its steps
  const sks = ok(await k.request('GET', `/apis/apps/v1/namespaces/${r.names.namespace}/statefulsets?labelSelector=${sel({ 'peat-sk': 'true' })}`), 'list the safekeepers')
  const skNames = (sks.json.items as any[]).map((x) => String(x.metadata.name))
  // a safekeeper is the control layer's StatefulSet, made once from the placement of its day: one made before the machines' label or taint
  // changed keeps the old one, and its pod made again could not be placed. A safekeeper whose pod is not placed (Pending where it is no
  // longer tolerated, or not made yet) serves nothing, so it is given the new one at once, as the step that would give it would wait behind
  // the check before every step, which it fails. So is one whose pod is not Ready on a first install (nothing serves yet). A safekeeper
  // whose pod is Ready is serving, and a patch restarts it: it is given the new placement only in its own step, one at a time, never here,
  // whatever the status says (a Platform restored without its status reads as a first install over a platform that serves). On a platform
  // that has been Ready its step is a change of settings (`skToPlace`, below); on one that never was, serving all the same, there is no
  // step (a change of settings starts only once a platform has been Ready, as for every piece), so it keeps the one it has until the
  // platform reads Ready and its step comes, a release upgrade reaches it, or its pod is made again and cannot be placed
  const skToPlace: any[] = []
  for (const x of sks.json.items as any[]) {
    const podPath = `/api/v1/namespaces/${r.names.namespace}/pods/${x.metadata.name}-0`
    const pod = notRefused(await k.request('GET', podPath), `read the pod of ${x.metadata.name}`)
    // a pod that could not be read (the API server busy: the answer is an error, not a throw) decides nothing: it is neither unplaced nor
    // known to be serving, so the safekeeper is left for the next pass. Were it given a step, the step's own checks would hold it, but a
    // safekeeper that is in fact unplaced is mended at once, not queued behind them; a change of settings between steps that loses its last
    // piece for a pass ends and starts again on the next
    if (pod.status !== 200 && pod.status !== 404) continue
    const unplaced = pod.status === 404 || !pod.json.spec?.nodeName
    if (safekeeperOutdated(r, x)) {
      if (!unplaced && !(firstInstall && !podReady(pod.json))) { if (status.firstReadyAt) skToPlace.push(x); continue }
      ok(await k.request('PATCH', `/apis/apps/v1/namespaces/${r.names.namespace}/statefulsets/${x.metadata.name}`, safekeeperOps(r, x), 'application/json-patch+json'), `place ${x.metadata.name}`)
    }
    // A StatefulSet does not make again a pod of its old template that never became ready, so such a pod is deleted, decided from the pod
    // on every pass and not from the patch (a pass that failed or stopped between the two would leave it for good). Only a pod with no
    // machine, and only where the StatefulSet's controller has seen the template its pod is older than: until then its status still names
    // the revision the pod is of, and the pod goes on a later pass. A pod with a machine may be serving, or starting.
    const settled = (x.status?.observedGeneration ?? 0) >= (x.metadata?.generation ?? 0)
    const revision = x.status?.updateRevision
    const podRevision = pod.json?.metadata?.labels?.['controller-revision-hash']
    if (pod.status === 200 && unplaced && !pod.json.metadata?.deletionTimestamp && settled && revision && podRevision && podRevision !== revision) {
      // the uid keeps it to this very pod; one already gone (404) or already another (409) is what was wanted
      const gone = ok(await k.request('DELETE', podPath, { apiVersion: 'v1', kind: 'DeleteOptions', preconditions: { uid: String(pod.json.metadata.uid) } }), `delete the unplaced pod of ${x.metadata.name}`, [404, 409])
      if (gone.status < 300) console.log(`safekeeper ${x.metadata.name}: its pod ${x.metadata.name}-0 has no machine and is of an older template than its StatefulSet's: deleted, to be made again from the current one`)
    }
  }
  // a piece's pod template is changed only in that piece's own step (but for a safekeeper that serves nothing, above, and everything of a
  // first install): the step of a workload the operator renders, and whether an apply would change its template (the API server's dry run
  // against the live one, so defaults and a field no longer set both count)
  const stepOfWorkload = (m: Manifest): string | undefined => {
    const [ns, name] = [m.metadata.namespace, m.metadata.name]
    if (m.kind === 'Deployment' && ns === r.names.namespace && (name === 'storage-controller' || name === 'storage-broker')) return 'controller'
    if (m.kind === 'Deployment' && ns === r.names.namespace && name === 'peat-control') return 'control'
    if (m.kind === 'Deployment' && ns === r.names.gatewayNamespace && name === 'peat-gateway') return 'gateways'
    if (m.kind === 'StatefulSet' && ns === r.names.namespace && pageserverOf(name)) return name
    return undefined
  }
  // A pinned piece whose machine is gone from the cluster serves nothing and cannot be restarted onto anything: it is given its new machine
  // at once, never in the walk, whose check before the first step waits for every piece to be ready (the pieces that cannot run until moved).
  // Decided from the live object, so a pass that fails between the placement and the apply leaves it for the next. The pageserver's pod, of
  // OnDelete, is deleted below so that it is made again on its new machine; a Deployment's rollout makes its new pod by itself.
  const pinOf = (o: any): string => String(o?.spec?.template?.spec?.nodeSelector?.['kubernetes.io/hostname'] ?? '')
  const absent = new Map<string, boolean>()
  const machineAbsent = async (name: string): Promise<boolean> => {
    if (!absent.has(name)) absent.set(name, !(await machineNamed(k, name)))
    return absent.get(name)!
  }
  const atOnce = new Set<string>()
  if (!stopActive && status.firstReadyAt) {
    for (const m of render(r, keys, () => running?.images ?? r.images)) {
      const s = stepOfWorkload(m)
      if (!s || s === 'control' || s === 'gateways') continue
      const live = await k.request('GET', pathOf(m))
      if (live.status !== 200 || !(await owned.ours(key(m), live.json))) continue
      const was = pinOf(live.json)
      if (was && was !== pinOf(m) && (await machineAbsent(was))) atOnce.add(s)
    }
  }
  const canon = (x: unknown): string => JSON.stringify(x, (_k, v) => (v && typeof v === 'object' && !Array.isArray(v) ? Object.fromEntries(Object.entries(v).sort(([a], [b]) => (a < b ? -1 : 1))) : v))
  /** The pieces whose read or preview the API server failed: what an apply would change in them is not known. */
  const untold = new Map<string, string>()
  const templateChanges = async (m: Manifest): Promise<boolean | 'unknown'> => {
    // a platform that has never been Ready serves nothing yet: its install changes its pieces freely; a stopped one, and one that is starting,
    // runs no piece to move, so every piece starts on the template as it is now
    if (!status.firstReadyAt || stopActive) return false
    const now2 = await k.request('GET', pathOf(m))
    if (now2.status === 404) return false
    // a read or a preview that fails tells nothing of what the apply would change: that piece alone is left as it runs, out of its step, and the pass goes on
    const unknown = (what: string, a: Answer) => {
      untold.set(key(m), `${a.status === 403 ? forbade(what, a) : `${what}: the API server answered ${a.status} (${String(a.json?.message ?? '').slice(0, 200)})`}: it is left as it runs until that answers`)
      return 'unknown' as const
    }
    if (now2.status >= 300) return unknown(`read ${key(m)}`, now2)
    // an object the operator did not make is refused by the apply, whatever its template: never a piece to move
    if (!(await owned.ours(key(m), now2.json))) return false
    const would = await serverApplyPreview(k, m, FIELD_MANAGER)
    if (would.status >= 300) return unknown(`preview ${key(m)}`, would)
    return canon(would.json?.spec?.template) !== canon(now2.json?.spec?.template)
  }
  const under = status.upgrade && !status.upgrade.complete ? (status.upgrade as UpgradeState) : undefined
  // read while no upgrade of release is under way (it holds each piece to its own step by itself): the pieces rendered at what runs
  const changed: string[] = []
  if (!stopActive && (!under || settingsOf(under))) {
    const base = under?.toImages ?? running?.images ?? r.images
    for (const m of render(r, keys, () => base)) {
      const s = stepOfWorkload(m)
      if (!s || changed.includes(s) || atOnce.has(s)) continue
      const would = await templateChanges(m)
      // one that cannot be told starts no walk, and a walk it is part of does not end without it
      if (would === true || (would === 'unknown' && under?.steps.includes(s) && !under.moved.includes(s))) changed.push(s)
    }
    for (const x of skToPlace) changed.push(String(x.metadata.name))
  }
  const decision: ReturnType<typeof decide> = stopActive ? { kind: 'none' } : decide({ release: spec.release, images: r.images, running, state: status.upgrade as UpgradeState | undefined, steps: stepsOf(r.placements.pageservers.map((x) => x.id), skNames), changed, retry: spec.requests?.retry, quietHours: spec.upgrades.quietHours, now })
  // an upgrade (none under way: one finished keeps complete) does not start from pieces it cannot start from
  const startHeld = (!status.upgrade || status.upgrade.complete) && decision.kind !== 'none' && decision.kind !== 'finish' && Boolean(unstartable)
  let upgrade: UpgradeState | undefined = decision.kind === 'none' || startHeld ? undefined : decision.state
  let stepMessage = ''
  if (decision.kind === 'continue' && !startHeld) {
    const before = await pieces(k, r, render(r, keys, imagesFor(upgrade, r.images)))
    const storage = (deps.storage ?? ((res, kk) => storageOf(res, kk['auth_private_key.pem']!, fetch, deps.mayWrite)))(r, keys)
    const work = await runStep(k, r, storage, upgrade!, now, before.filter((x) => !x.ready).map((x) => x.name))
    upgrade = work.state
    stepMessage = work.message
  }
  const live = upgrade && !upgrade.complete ? upgrade : undefined
  // the images each piece is rendered at: the step's, the finished upgrade's, or, while no upgrade runs, what the pieces run now: a
  // changed release is never rendered outside the ordered steps, and a platform on its release's tags stays on them when the operator is
  // handed the same release's digests (one image under two names: no piece restarts for it; the next upgrade goes to digests)
  const steady = !live && decision.kind !== 'finish' && running && !identicalImages(running.images, r.images) ? running.images : undefined
  const at = decision.kind === 'finish' && !live ? () => decision.images : steady ? () => steady : imagesFor(live, r.images)
  // the authority that signs the databases' certificates: with an issuer, only the one keys.caSecret names (none is published otherwise)
  const caPublished = !r.spec.certificates.issuer || Boolean(r.spec.keys.caSecret)
  const pub = await published(k, r, keys, caPublished)
  for (const m of pub.manifests) if (m.kind === 'ConfigMap' || m.kind === 'Secret') copies.add(key(m))
  // the compute images of both ends of the last upgrade, under way or finished (the Deployments of the computes may hold either: a rollover's clean-up puts the older back)
  const rendered = [...render(r, keys, at, live ? [live.fromImages.storage, live.toImages.storage] : steady ? [steady.storage, r.images.storage] : [r.images.storage], computeImagesOf(upgrade ?? (status.upgrade as UpgradeState | undefined))), ...pub.manifests]
  // The record's entries for copies that went with their databases are dropped before anything is made, in one write: a record the API server finds too large takes no new entry, and only
  // this makes room (the clean-up at the end of the pass comes after the making).
  const platformNamespaces = new Set([r.names.namespace, r.names.computeNamespace, r.names.gatewayNamespace, r.names.dbNamespace])
  const wanted = new Set([...rendered.map(key), ...pub.keep])
  const goneCopies: string[] = []
  for (const k2 of owned.keys()) {
    const [kind, ns, name] = k2.split('/') as [string, string, string]
    if (wanted.has(k2) || (kind !== 'Secret' && kind !== 'ConfigMap')) continue
    // outside the platform's namespaces a copy goes with its Database; in the database namespace it does too, and the read says whether it has
    if (!platformNamespaces.has(ns) || (ns === r.names.dbNamespace && kind === 'Secret' && name.endsWith('-login') && (await k.request('GET', `/api/v1/namespaces/${ns}/secrets/${name}`)).status === 404)) goneCopies.push(k2)
  }
  await owned.forgetAll(goneCopies)
  // a piece whose pod template would change is left as it runs until its own step applies it (in an upgrade, or in a change of settings)
  const heldBack: string[] = []
  let leftUntold = 0
  for (const m of rendered.filter((x) => x.kind !== 'Namespace')) {
    const s = stepOfWorkload(m)
    if (s && !stepApplies(live, s) && !atOnce.has(s)) {
      const would = await templateChanges(m)
      if (would === 'unknown') { forbidden.push(untold.get(key(m))!); leftUntold++; continue }
      if (would) { heldBack.push(m.metadata.name); continue }
    }
    await applyOne(m)
  }
  // A pageserver's pod that cannot run is deleted, to be made again from the StatefulSet's current template (an OnDelete StatefulSet makes
  // none again by itself): one bound to a machine the cluster no longer has (the cluster's own clean-up of it comes after a while), and one
  // no machine was found for that is of an older template than its StatefulSet's (made again when its machine went, from the template of
  // that day, and Pending for ever: it asks for the machine that is gone). A pod that runs is never touched here.
  for (const x of r.placements.pageservers) {
    const name = pageserverPiece(x.id)
    const [sts, pod] = (await Promise.all([k.request('GET', `/apis/apps/v1/namespaces/${r.names.namespace}/statefulsets/${name}`), k.request('GET', `/api/v1/namespaces/${r.names.namespace}/pods/${name}-0`)])).map((a) => notRefused(a, `read ${name} and its pod`)) as [Answer, Answer]
    if (sts.status !== 200 || pod.status !== 200 || pod.json.metadata?.deletionTimestamp) continue
    const bound = String(pod.json.spec?.nodeName ?? '')
    const revision = sts.json.status?.updateRevision
    const podRevision = pod.json.metadata?.labels?.['controller-revision-hash']
    const settled = (sts.json.status?.observedGeneration ?? 0) >= (sts.json.metadata?.generation ?? 0)
    const orphan = bound !== '' && !machines.names.includes(bound) && (await machineAbsent(bound))
    const stuck = bound === '' && settled && Boolean(revision && podRevision && podRevision !== revision)
    if (!orphan && !stuck) continue
    const gonePod = ok(await k.request('DELETE', `/api/v1/namespaces/${r.names.namespace}/pods/${name}-0`, { apiVersion: 'v1', kind: 'DeleteOptions', ...(orphan ? { gracePeriodSeconds: 0 } : {}), preconditions: { uid: String(pod.json.metadata.uid) } }), `delete the pod of ${name} that cannot run`, [404, 409])
    if (gonePod.status < 300) console.log(`${name}: its pod ${orphan ? `is bound to ${bound}, which the cluster no longer has` : 'has no machine and is of an older template than its StatefulSet\'s'}: deleted, to be made again from the current one`)
  }
  if (atOnce.size) {
    const moved = [...atOnce].map((x) => (x === 'controller' ? 'the storage controller and the broker' : x)).join(', ')
    console.log(`placed at once, their machine being gone from the cluster: ${moved}`)
    await tellPlatform(k, p, 'MovedOffLostMachine', `${moved} placed on a machine of the platform at once: the machine they were on is no longer in the cluster`)
  }
  // a database's status names its copies once they are there: its login written (not a person's own Secret of that name, refused above)
  const written = new Set(applied)
  for (const d of pub.dbs) {
    if (!written.has(`Secret/${d.metadata.namespace}/${d.metadata.name}-login`) || notMade.has(`ConfigMap/${d.metadata.namespace}/${CA_CONFIG_MAP}`)) continue
    if (!d.status?.tenant || d.metadata.deletionTimestamp) continue
    // a database the control layer made and left `Creating` until its login is here is Ready now: on the version read, so that a close or a delete that came meanwhile is not written over
    // by its phase and its record, not its message: a stop's answer, a replica's catch-up note or a refusal written meanwhile replaces the message, and the database would stay Creating for good
    const waiting = d.status.phase === 'Creating' && Boolean(d.status.record)
    // the certificate is named only while the `peat-ca` there is the operator's or holds the same certificate (a name it gave before is taken back)
    const certificate = caPublished && !notOurs.has(`ConfigMap/${d.metadata.namespace}/${CA_CONFIG_MAP}`)
    const listed = Boolean(d.status.loginSecret && (!caPublished || (certificate ? d.status.caConfigMap : !d.status.caConfigMap)))
    if (listed && !waiting) continue
    const told = await k.request('PATCH', `/apis/${API_VERSION}/namespaces/${d.metadata.namespace}/databases/${d.metadata.name}/status`, { ...(waiting ? { metadata: { resourceVersion: d.metadata.resourceVersion } } : {}), status: { loginSecret: `${d.metadata.name}-login`, ...(caPublished ? { caConfigMap: certificate ? CA_CONFIG_MAP : null } : {}), ...(waiting ? { phase: 'Ready', ...(d.status.message === LOGIN_WAIT ? { message: READY_ASLEEP } : {}) } : {}) } }, 'application/merge-patch+json')
    // refused: said, and the pass goes on. Any other answer (the object changed or gone meanwhile) is the next pass's
    passedOver(`write the status of Database/${d.metadata.namespace}/${d.metadata.name}`, told)
  }

  // what the operator made and no longer renders, by its record: removed only inside the platform's namespaces, or cluster-scoped and still
  // carrying the operator's labels, and only the very object it made (the delete carries the recorded UID as a precondition). A namespace
  // is never removed: what is in it may not be its own.
  for (const k2 of owned.keys()) {
    if (wanted.has(k2)) continue
    const [kind, ns, name] = k2.split('/') as [string, string, string]
    const known = kindOf(k2)
    if (!known || kind === 'Namespace') continue
    // outside the platform's namespaces the operator deletes nothing: what it published there goes with its Database (an owner reference)
    if (known.namespaced && !platformNamespaces.has(ns)) { await owned.forget(k2); continue }
    const m = { apiVersion: known.apiVersion, kind, metadata: { name, ...(known.namespaced ? { namespace: ns } : {}) } }
    const live = await k.request('GET', pathOf(m))
    if (live.status === 404) { await owned.forget(k2); continue }
    // one it may not read or remove stays, and stays on the record for the pass that may
    if (passedOver(`remove ${k2}`, live)) continue
    ok(live, `read ${k2}`)
    if (!(await owned.ours(k2, live.json))) continue
    if (!known.namespaced && !(live.json.metadata?.labels?.[MANAGED_BY] === OPERATOR && live.json.metadata?.labels?.[PLATFORM_LABEL] === r.name)) continue
    const uid = String(live.json.metadata.uid)
    const gone = await k.request('DELETE', pathOf(m), { apiVersion: 'v1', kind: 'DeleteOptions', preconditions: { uid } })
    if (passedOver(`remove ${k2}`, gone)) continue
    ok(gone, `remove ${k2}`, [404, 409])
    await owned.forget(k2)
    pruned++
  }

  // how many of the gateway ports are taken, said before a make finds none left; a list that fails leaves the last reading
  const claims = await k.request('GET', portClaimsPath(r.names.namespace))
  passedOver('count the gateway ports taken', claims)
  const routePorts = claims.status === 200 ? { used: routePortsUsed(claims.json.items as any[], pub.dbs.map((d) => Number(d.status?.record?.port ?? 0))), total: ROUTE_PORT_COUNT } : undefined
  const ps = await pieces(k, r, rendered)
  const notReady = ps.filter((x) => !x.ready)
  // the first few by name: thousands of them would not fit the status
  forbidden.push(...refusedCopies.slice(0, 3), ...(refusedCopies.length > 3 ? [`${refusedCopies.length - 3} more copies were not taken`] : []))
  const counts = { applied: applied.length, pruned, refused: [...refused, ...forbidden] }
  tail += forbidden.map((x) => `; ${x}`).join('')
  // every automatic rollover stopped for the platform (rollover.ts: platformStop) is said here, where a person looks first
  const rolloversStopped = platformStop(pub.dbs, Date.parse(String(r.spec.computes.rollover.resumeAfter ?? '')) || 0)
  // told when it trips, once (the status written below carries `stopped`, so the next pass does not tell it again): `kubectl describe platform` and `kubectl get events` show it
  if (!rolloversStopped) toldStop = ''
  else if (!status.rollover?.stopped && toldStop !== rolloversStopped.message) { toldStop = rolloversStopped.message; await tellPlatform(k, p, 'RolloverStopped', rolloversStopped.message) }
  // the store recorded is the one the pieces run on: written while none is under way, and by the stop's own pass before a start begins (stop.ts, `begin`); a refused stop is said beside the status
  const more = { pieces: ps, survives: r.survives, ...(routePorts ? { routePorts } : {}), rollover: rolloversStopped ? { stopped: true, message: rolloversStopped.message, databases: rolloversStopped.databases } : null, ...(upgrade ? { upgrade } : {}), stop: stop.state ?? null, ...(stop.state ? {} : { store: storeIdentity(spec) }) }
  // while an upgrade is under way no one release is what every piece runs: status.release is cleared until it ends (the upgrade holds both ends)
  const midway = live ? { release: null, images: null } : {}
  // a change of settings reads as one: it has one release at both ends, and no way back of its own
  const ofSettings = Boolean(live && settingsOf(live)) || (decision.kind === 'finish' && settingsOf(decision.state))
  if (stop.phase) return done(stop.phase, stop.message + (stop.phase === 'Stopped' ? '' : storeNote), { ...more, ...midway }, counts)
  if (live?.halted && ofSettings) return done('Halted', `the change of settings on ${live.to} halted at ${live.halted.step}: ${live.halted.reason}. peat retry goes on from there`, { ...more, ...midway }, counts)
  if (decision.kind === 'pause' && live && ofSettings) return done('Paused', `the change of settings on ${live.to} waits for the quiet hours (${decision.window}) to end: ${live.steps.length - live.moved.length} of ${live.steps.length} pieces still to change`, { ...more, ...midway }, counts)
  if (live && ofSettings) return done('Upgrading', `a change of settings on ${live.to}, one piece at a time: ${stepMessage}`, { ...more, ...midway }, counts)
  if (decision.kind === 'finish' && ofSettings) {
    // ended at a step boundary by a changed release: the upgrade starts from the release recorded here, and carries what is left
    const givesWay = spec.release !== decision.release || !sameImages(r.images, decision.images)
    return done(notReady.length || heldBack.length || leftUntold || givesWay ? 'Installing' : 'Ready', givesWay ? `the change of settings on ${decision.release} ends here: the upgrade to ${spec.release} starts, and its steps carry what is left` : `the change of settings on ${decision.release} is done: every piece runs it`, { ...more, release: decision.release, images: decision.images }, counts)
  }
  if (live?.halted) return done('Halted', `the upgrade to ${live.direction === 'forward' ? live.to : live.from} halted at ${live.halted.step}: ${live.halted.reason}. peat retry goes on from there; setting ${live.direction === 'forward' ? live.from : live.to} takes back what moved`, { ...more, ...midway }, counts)
  if (decision.kind === 'pause' && live) return done('Paused', `the upgrade to ${live!.direction === 'forward' ? live!.to : live!.from} waits for the quiet hours (${decision.window}) to end: ${live!.moved.length} of ${live!.steps.length} steps moved`, { ...more, ...midway }, counts)
  if (live) return done('Upgrading', `${live.direction === 'forward' ? `${live.from} to ${live.to}` : `back from ${live.to} to ${live.from}`}: ${stepMessage}`, { ...more, ...midway }, counts)
  if (decision.kind === 'finish') return done(notReady.length ? 'Installing' : 'Ready', `the upgrade ${decision.state.direction === 'forward' ? 'to' : 'back to'} ${decision.release} is done: every piece runs it`, { ...more, release: decision.release, images: decision.images }, counts)
  const phase = notReady.length || refused.length || forbidden.length || unstartable ? 'Installing' : 'Ready'
  // an image map the operator was handed that is not of this Platform's release or registry (the install file of another release): said
  const map = deps.releaseImages
  const mapNote = map && (map.release !== spec.release || map.registry !== spec.images.registry.replace(/\/$/, '')) ? `; the operator's image map is of release ${map.release} on ${map.registry}, not ${spec.release} on ${spec.images.registry.replace(/\/$/, '')}: the images it does not pin are the registry's tags` : ''
  // the pieces' way out to the API server when neither the Platform nor the cluster's endpoint names it: said, as it is the broad rule
  const apiNote = r.network.apiServerFrom === 'any' ? '; the pieces reach the API server at any address on 443 and 6443 (no EndpointSlice kubernetes in default to read, and no network.apiServer)' : ''
  // a Platform made before the cache's ceiling was each database's own holds a stored default in computes.cache: it is not read, and the status says so
  const cacheNote = spec.computes.cache !== undefined && quantityBytes(spec.computes.cache) !== 0 ? `; computes.cache (${spec.computes.cache}) is not read any more, only 0 (the cache off) is: a compute's cache is as large as its database's ceiling (the most of its range, or the top of its step for a fixed size), and computes.cacheMax is the bound an operator sets` : ''
  // a Platform made before a stale compute was rolled at once holds a stored staleAfter of 24h (the old default): it is read as the wait it says, as a deliberate 24h cannot be told from it, and the status says what it is
  const staleNote = !spec.upgrades.restartHours?.length && staleAfterIsOldDefault(spec.computes.rollover.staleAfter) ? `; computes.rollover.staleAfter is ${spec.computes.rollover.staleAfter}, which was the default before a stale compute was rolled as soon as it is seen: it waits that long as it says, and 0s (the default now) rolls it at once` : ''
  const lostNote = lostControlMachines.length ? `; control.outside.machines: no machine named ${lostControlMachines.join(', ')} (the pod for ${lostControlMachines.length > 1 ? 'each' : 'it'} waits, and the other acts; name a machine that exists, or lower control.replicas)` : ''
  const heldNote = heldBack.length ? `; ${heldBack.join(', ')} ${heldBack.length > 1 ? 'keep their' : 'keeps its'} running settings until a step applies the change` : ''
  const message = (unstartable ? unstartable : refused.length ? refused[0]! : notReady.length ? `waiting for ${notReady.map((x) => `${x.name}${x.message ? ` (${x.message})` : ''}`).join(', ')}` : `every piece is ready on ${spec.release}`) + lostNote + heldNote + cacheNote + staleNote + mapNote + apiNote + storeNote + (read.issuer?.warnings.length ? `; ${read.issuer.warnings.join('; ')}` : '')
  // the release every piece runs, recorded once all are ready on it, whatever is refused: what the next upgrade starts from; never a
  // release no record names, nor images the pieces do not agree on (the images recorded under the release recorded)
  const record = !notReady.length && !status.release && (decision.kind === 'none' || startHeld) && !unstartable && running?.release !== UNRECORDED
  const recordedRelease = running?.release ?? spec.release
  // a first install whose every piece is ready has run, whatever was gone past on the way: unsaid, every later change would be applied as to a platform that serves nothing
  const ran = forbidden.length && !notReady.length && !refused.length && !unstartable && !status.firstReadyAt ? { firstReadyAt: now.toISOString() } : {}
  return done(phase, message, { ...more, ...ran, namespaces: spec.namespaces, ...(record ? { release: recordedRelease, images: { ...(running?.images ?? r.images), release: recordedRelease } } : {}) }, counts)
}

/** True for a wait of one day, which was `computes.rollover.staleAfter`'s default until a stale compute was rolled as soon as it was seen. */
const staleAfterIsOldDefault = (d: string | undefined): boolean => { try { return d !== undefined && durationMs(d) === 86_400_000 } catch { return false } }

export { GROUP }
