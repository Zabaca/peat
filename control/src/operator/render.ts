// Every object a platform runs on, rendered from its resolved Platform: what the operator applies and keeps. Pure; a test reads it.
//
// The pieces, and where each runs (the rules of spread `machines`, which platform.ts checks):
//   - the base: the four namespaces (the platform's is privileged: its pieces keep data in host directories, and their init containers run
//     as root; the computes' baseline, as they run tenants' SQL; the gateways' and the databases' restricted), a default-deny policy in each
//     namespace that holds pods, and the login rules every compute mounts;
//   - the keys: the Secrets each piece reads, from the operator's record of the keys (keys.ts);
//   - the storage: the broker and the storage controller on the controller's machine, a pageserver on each of its machines (pinned: its
//     data is there); the safekeepers are the control layer's, which makes the first ones from SAFEKEEPER_SEED and replaces a lost one;
//   - the control layer: two pods on different machines, one acting at a time, its account and what it may do;
//   - the gateways and the one front door;
//   - the guards: admission rules that hold the control layer's account to the platform's machines, to the safekeeper's shape and to
//     Services that stay inside the cluster, whatever its program does.
// Nothing rendered copies a label of the Platform object (a tool that applies the Platform by label and prunes what carries its label
// would otherwise take the pieces with it). Each object carries the operator's own two labels and nothing of the Platform's.
import { durationMs } from '../api/schema'
import { ACTING_LABEL, CLOSE_LIMIT_KEY, CLOSE_LIMIT_MOUNT, GROUP, LEAVE_AFTER_S, controlUser, frontDoor, leaveLostMachine, lostMachine, placement, stayOnLostMachine, toEnv, type Names } from '../names'
import { SAFEKEEPER_RESOURCES, hostDir, pageserverTuning, placementFor, REMOTE_TIMEOUT, uploadLimits, type Placement } from '../storage-spec'
import { quantityBytes } from '../usage'
import { poolerOffered } from '../pooling'
import { MOVE_SCRIPT, moveExecRole, MOVE_SCRIPT_CONFIG_MAP, MOVE_SCRIPT_PATH, MOVE_TARGET_LABEL } from '../move'
import type { Resolved } from './platform'
import { TOKENS, type Holder } from './keys'

/** A database's idle time in whole minutes (IDLE_MINUTES), from the kinds' duration, at least one. The control layer reads it; the gateways sleep by their rows, and are given it for a gateway of an earlier release. */
const idleMinutesOf = (d: string) => Math.max(1, Math.round(durationMs(d) / 60_000))

export type Manifest = Record<string, any> & { apiVersion: string; kind: string; metadata: { name: string; namespace?: string; labels?: Record<string, string>; annotations?: Record<string, string> } }

export const MANAGED_BY = 'app.kubernetes.io/managed-by'
export const OPERATOR = 'peat-operator'
export const PLATFORM_LABEL = `${GROUP}/platform`
/** The operator's record of the keys, in the platform namespace: never rendered, never pruned. */
export const KEYS_SECRET = 'peat-keys'
/** The Secrets the pieces read, made from the record. */
export const SECRETS = {
  authPublic: 'peat-auth-public',
  controlKey: 'peat-control-key',
  controllerTokens: 'peat-storcon-tokens',
  pageserverTokens: 'peat-pageserver-tokens',
  safekeeperTokens: 'peat-safekeeper-tokens',
  caKey: 'peat-ca-key',
  /** With an issuer and `keys.caSecret`: the issuer's certificate alone (no key), which the control layer's pooler login hands the gateways to check the computes' certificates against. */
  issuerCa: 'peat-issuer-ca',
} as const
/** The ConfigMap of the authority's public certificate (ca.crt) a client verifies the databases with (sslmode=verify-full): never its key. */
export const CA_CONFIG_MAP = 'peat-ca'
export const HBA_CONFIG_MAP = 'peat-pg-hba'
export const PORTS = { brokerGrpc: 50051, controller: 1234, pageserverPg: 6400, pageserverHttp: 9898, safekeeperPg: 5454, safekeeperHttp: 7676, control: 8080, gatewayPg: 5432, gatewayMetrics: 9090 } as const
/** The label of a namespace whose pods may read every piece's metrics (a Prometheus's). */
export const SCRAPE_LABEL = `${GROUP}/scrape`

export const HBA = `# the compute's own connections (compute_ctl, the readiness probe) are local and trusted, as Neon's default; every other login must use TLS and a scram-sha-256 password
local   all             all                                     trust
host    all             all             127.0.0.1/32            trust
host    all             all             ::1/128                 trust
local   replication     all                                     trust
host    replication     all             127.0.0.1/32            trust
host    replication     all             ::1/128                 trust
hostssl all             all             all                     scram-sha-256
`

// ---- small builders

const tcp = (...ports: number[]) => ports.map((port) => ({ protocol: 'TCP', port }))
const inNamespace = (name: string) => ({ namespaceSelector: { matchLabels: { 'kubernetes.io/metadata.name': name } } })
const piece = (namespace: string, app: string) => ({ ...inNamespace(namespace), podSelector: { matchLabels: { app } } })
const DNS = { to: [{ ...inNamespace('kube-system'), podSelector: { matchLabels: { 'k8s-app': 'kube-dns' } } }], ports: [{ protocol: 'UDP', port: 53 }, { protocol: 'TCP', port: 53 }] }
const SCRAPER = { namespaceSelector: { matchLabels: { [SCRAPE_LABEL]: 'true' } } }
/** The operator's pods, in their own namespace: an upgrade reads the storage controller, the pageservers', the safekeepers' and the control layer's APIs, and drains and fills a pageserver. */
export const OPERATOR_NAMESPACE = 'peat-system'
const OPERATOR_PODS = { namespaceSelector: { matchLabels: { 'kubernetes.io/metadata.name': OPERATOR_NAMESPACE } }, podSelector: { matchLabels: { app: 'peat-operator' } } }
/** The API server, at its endpoint's addresses and ports (a policy sees the endpoint's address and port, not the Service's): platform.ts, network. */
const API_SERVER = (r: Resolved) => ({ to: r.network.apiServer.addresses.map((cidr) => ({ ipBlock: { cidr } })), ports: tcp(...r.network.apiServer.ports) })
/** The kubelet port of the labelled machines (the control layer's probe that tells a dead machine). */
const KUBELET = (r: Resolved) => ({ to: r.network.machines.map((cidr) => ({ ipBlock: { cidr } })), ports: tcp(10250) })
const storePort = (endpoint: string): number => { const u = new URL(endpoint); return Number(u.port || (u.protocol === 'https:' ? 443 : 80)) }
/** The object store, at its port and only its port (it may be outside the cluster or a pod inside it), less the ranges the Platform leaves out (platform.ts, storeEgressExcept). */
const STORE = (r: Resolved) => ({ to: [{ ipBlock: { cidr: '0.0.0.0/0', ...(r.store.egressExcept.length ? { except: r.store.egressExcept } : {}) } }], ports: tcp(storePort(r.store.endpoint)) })

function meta(r: Resolved, name: string, namespace?: string, more: Record<string, string> = {}) {
  return { name, ...(namespace ? { namespace } : {}), labels: { [MANAGED_BY]: OPERATOR, [PLATFORM_LABEL]: r.name, ...more } }
}
function policy(r: Resolved, namespace: string, app: string, ingress: { from: unknown[]; ports: unknown[] }[], egress: unknown[]): Manifest {
  return { apiVersion: 'networking.k8s.io/v1', kind: 'NetworkPolicy', metadata: meta(r, app, namespace), spec: { podSelector: { matchLabels: { app } }, policyTypes: ['Ingress', 'Egress'], ingress, egress } }
}
const secretEnv = (name: string, secret: string, key: string) => ({ name, valueFrom: { secretKeyRef: { name: secret, key } } })
const storeEnv = (secret: string) => [secretEnv('AWS_ACCESS_KEY_ID', secret, 'AWS_ACCESS_KEY_ID'), secretEnv('AWS_SECRET_ACCESS_KEY', secret, 'AWS_SECRET_ACCESS_KEY')]
const remoteStorage = (r: Resolved, s: { bucket: string; prefix: string }, uploads = '') => `{ endpoint='${r.store.endpoint}', bucket_name='${s.bucket}', bucket_region='${r.store.region}', prefix_in_bucket='${s.prefix}', timeout='${REMOTE_TIMEOUT}'${uploads} }`
/**
 * The store's own certificate authority (objectStore.ca): a ConfigMap of the platform namespace, mounted into every piece that reaches the store. The Rust
 * pieces read their trusted roots from the one file SSL_CERT_FILE names, and from it alone, so each makes a bundle of the image's public roots and the given
 * certificate before it starts, and is given the bundle's path; the control layer's runtime takes extra roots in addition to its own (NODE_EXTRA_CA_CERTS).
 * The ConfigMap's entry is a name the schema holds to a file name, so it is safe in a shell line.
 */
export const STORE_CA_MOUNT = '/store-ca'
export const STORE_CA_BUNDLE = '/tmp/store-ca-bundle.pem'
const SYSTEM_ROOTS = '/etc/ssl/certs/ca-certificates.crt'
export const storeCaVolume = (r: Resolved) => (r.store.ca ? [{ name: 'store-ca', configMap: { name: r.store.ca.configMap, items: [{ key: r.store.ca.key, path: r.store.ca.key }] } }] : [])
export const storeCaMount = (r: Resolved) => (r.store.ca ? [{ name: 'store-ca', mountPath: STORE_CA_MOUNT, readOnly: true }] : [])
/** The shell lines that make the bundle of a Rust piece (the storage image's public roots, then the store's authority); none without objectStore.ca. */
export const storeCaBundle = (r: Resolved) => (r.store.ca ? `{ cat ${SYSTEM_ROOTS}; echo; cat ${STORE_CA_MOUNT}/${r.store.ca.key}; } > ${STORE_CA_BUNDLE}\n` : '')
export const storeCaEnv = (r: Resolved) => (r.store.ca ? [{ name: 'SSL_CERT_FILE', value: STORE_CA_BUNDLE }] : [])
/** A pod on the platform's machines: the label selected, the taint tolerated, no service account token unless it calls the API, no service links. */
function platformPod(names: Names, extra: Record<string, any> = {}, apiAccess = false) {
  const p = placement(names)
  return { automountServiceAccountToken: apiAccess, enableServiceLinks: false, ...extra, nodeSelector: { ...p.nodeSelector, ...(extra.nodeSelector ?? {}) }, tolerations: [...p.tolerations, ...(extra.tolerations ?? [])] }
}
const pinTo = (node: string) => ({ 'kubernetes.io/hostname': node })
/**
 * The pod of the storage controller and the broker (`extra` pins it to the controller's machine by name): a platform pod, or, with
 * `controller.outside`, a pod on that machine by its name alone with the tolerations the Platform gives (the machine carries no platform label, and no other piece
 * selects it: nothing else of the platform can land there).
 */
function controllerPod(r: Resolved, extra: Record<string, any>, apiAccess = false) {
  const outside = r.spec.controller.outside
  if (!outside) return platformPod(r.names, extra, apiAccess)
  return { automountServiceAccountToken: apiAccess, enableServiceLinks: false, ...extra, tolerations: [...(outside.tolerations ?? []), ...stayOnLostMachine(r.names)] }
}
/**
 * The pod of the control layer. By default a platform pod, and with spread `machines` no two on one machine. With `control.outside`, pods on
 * the machines it names and no others, by node name (`matchFields` on `metadata.name`, one term for each machine: a node's hostname label may be another thing), at
 * most one on each (the anti-affinity is kept whatever the spread: the count was checked against the names), the first machine preferred
 * by the scheduler too (it matters when more machines are named than pods run), with the tolerations the Platform gives besides the
 * one that makes a pod leave a lost machine. The machines carry no platform label and no other piece is placed on them by name.
 */
function controlPod(r: Resolved, labels: Record<string, string>, extra: Record<string, any>) {
  const outside = r.spec.control.outside
  if (!outside) return platformPod(r.names, { ...extra, ...twoMachines(r.spec.spread, labels), tolerations: leaveLostMachine(r.names) }, true)
  // one term for each machine: a field selector of `In` takes exactly one value (the API server refuses more), and the terms are alternatives
  const named = (machine: string) => ({ matchFields: [{ key: 'metadata.name', operator: 'In', values: [machine] }] })
  return {
    automountServiceAccountToken: true, enableServiceLinks: false, ...extra,
    affinity: {
      nodeAffinity: {
        requiredDuringSchedulingIgnoredDuringExecution: { nodeSelectorTerms: outside.machines.map(named) },
        preferredDuringSchedulingIgnoredDuringExecution: [{ weight: 100, preference: named(outside.machines[0]!) }],
      },
      ...apart(labels),
    },
    tolerations: [...stayOnLostMachine(r.names), ...leaveLostMachine(r.names), ...(outside.tolerations ?? [])],
  }
}
/**
 * Where the safekeeper on `node` may run, as the control layer makes it from the environment this operator gives it (`placementFor`):
 * the keeper's label and tolerations on a keeper machine, the platform's label and taint everywhere else. The machine pin is not part of it.
 */
export function safekeeperPlacement(r: Resolved, node: string): Placement {
  const outside = r.spec.safekeepers.outside
  const keeper = { nodeSelector: outside ? { [outside.label.key]: outside.label.value } : {}, tolerations: [...(outside?.tolerations ?? []), ...stayOnLostMachine(r.names)] }
  return placementFor(node, { keeperMachines: outside?.machines ?? [], platform: placement(r.names), keeper })
}
/**
 * Kubernetes adds a 300 s toleration of an unreachable or not-ready machine to every pod: a pod of ours that is made again on another machine leaves a dead one after 5.
 * The install file's operator carries it always (it is no piece of a Platform and can run on any machine); the Platform's pieces carry it under `short` patience
 * (`leaveLostMachine`) and, under `unlimited`, the same two with no seconds (`stayOnLostMachine`, part of every platform pod's placement).
 */
export const LEAVE_A_DEAD_MACHINE = lostMachine(LEAVE_AFTER_S)
const RESTRICTED_CONTAINER = { allowPrivilegeEscalation: false, readOnlyRootFilesystem: true, capabilities: { drop: ['ALL'] } }
const RESTRICTED_POD = { runAsNonRoot: true, runAsUser: 1000, runAsGroup: 1000, seccompProfile: { type: 'RuntimeDefault' } }
const apart = (labels: Record<string, string>) => ({ podAntiAffinity: { requiredDuringSchedulingIgnoredDuringExecution: [{ labelSelector: { matchLabels: labels }, topologyKey: 'kubernetes.io/hostname' }] } })
const twoMachines = (spread: string, labels: Record<string, string>) => spread === 'none' ? {} : { affinity: apart(labels) }
/**
 * A disruption budget over the pods labelled `app`: a drain, or any other eviction, may have one of them away at a time, never two. maxUnavailable (not
 * minAvailable), so that Kubernetes counts from the replicas their controllers ask for: with a member away (not Ready, or a safekeeper's replacement
 * open) no other may be evicted. A pod that is not Ready may always be evicted (AlwaysAllow), so that pods that are down do not hold a drain. None on
 * one machine (spread none): an evicted pod cannot be placed again while its machine is cordoned, so the next eviction would be refused for as long as
 * the drain lasts. The platform's own restarts and replacements delete pods, which no budget is asked about.
 */
const budget = (r: Resolved, name: string, namespace: string, app: string): Manifest[] =>
  r.spec.spread === 'none' ? [] : [{ apiVersion: 'policy/v1', kind: 'PodDisruptionBudget', metadata: meta(r, name, namespace), spec: { maxUnavailable: 1, unhealthyPodEvictionPolicy: 'AlwaysAllow', selector: { matchLabels: { app } } } }]

// ---- the base

/**
 * The operator's own way out to the store (a first install's bucket check), in its namespace: the install file's rules there (install.ts)
 * hold the rest, and cannot name the store, which only the Platform does.
 */
export const OPERATOR_STORE_POLICY = 'peat-operator-store'
export const operatorStorePolicy = (r: Resolved): Manifest => ({ apiVersion: 'networking.k8s.io/v1', kind: 'NetworkPolicy', metadata: meta(r, OPERATOR_STORE_POLICY, OPERATOR_NAMESPACE), spec: { podSelector: { matchLabels: { app: 'peat-operator' } }, policyTypes: ['Egress'], egress: [STORE(r)] } })

export function base(r: Resolved): Manifest[] {
  const n = r.names
  const pss: [string, string][] = [[n.namespace, 'privileged'], [n.computeNamespace, 'baseline'], [n.gatewayNamespace, 'restricted'], [n.dbNamespace, 'restricted']]
  const deny = (ns: string): Manifest => ({ apiVersion: 'networking.k8s.io/v1', kind: 'NetworkPolicy', metadata: meta(r, 'default-deny', ns), spec: { podSelector: {}, policyTypes: ['Ingress', 'Egress'] } })
  return [
    ...pss.map(([name, level]) => ({ apiVersion: 'v1', kind: 'Namespace', metadata: meta(r, name, undefined, { 'pod-security.kubernetes.io/enforce': level }) })),
    { apiVersion: 'v1', kind: 'ConfigMap', metadata: meta(r, HBA_CONFIG_MAP, n.computeNamespace), data: { 'pg_hba.conf': HBA } },
    deny(n.namespace), deny(n.computeNamespace), deny(n.gatewayNamespace),
    operatorStorePolicy(r),
  ]
}

// ---- the keys: the record's entries, each to the Secret of the piece that reads it

export function keySecrets(r: Resolved, kept: Record<string, string>): Manifest[] {
  const n = r.names
  const secret = (name: string, namespace: string, data: Record<string, string>, type?: string): Manifest => ({ apiVersion: 'v1', kind: 'Secret', metadata: meta(r, name, namespace), ...(type ? { type } : {}), stringData: data })
  const tokens = (holder: Holder) => Object.fromEntries(TOKENS.filter((t) => t.holder === holder).map((t) => [t.key, kept[t.key] ?? '']))
  return [
    secret(SECRETS.authPublic, n.namespace, { 'auth_public_key.pem': kept['auth_public_key.pem'] ?? '' }),
    secret(SECRETS.controlKey, n.namespace, { 'auth_private_key.pem': kept['auth_private_key.pem'] ?? '' }),
    secret(SECRETS.controllerTokens, n.namespace, tokens('controller')),
    secret(SECRETS.pageserverTokens, n.namespace, tokens('pageserver')),
    secret(SECRETS.safekeeperTokens, n.namespace, tokens('safekeeper')),
    // the authority's key is in the platform namespace alone, where the control layer signs each database's certificate with it (when no issuer is named)
    ...(r.spec.certificates.issuer ? [] : [secret(SECRETS.caKey, n.namespace, { 'tls.crt': kept['ca.crt'] ?? '', 'tls.key': kept['ca.key'] ?? '' }, 'kubernetes.io/tls')]),
    // with an issuer that offers the pooled address, the issuer's certificate alone (its key is never kept), for the pooler (control/pooling.ts) to check the computes against
    ...(r.spec.certificates.issuer && poolerOffered(r.spec) ? [secret(SECRETS.issuerCa, n.namespace, { 'tls.crt': kept['ca.crt'] ?? '' })] : []),
    // and its public certificate, for clients, in the database namespace (where each database's name is): the authority that signs the
    // databases' certificates, so with an issuer only when keys.caSecret names the issuer's authority (the platform's own would sign nothing)
    ...(r.spec.certificates.issuer && !r.spec.keys.caSecret ? [] : [{ apiVersion: 'v1', kind: 'ConfigMap', metadata: meta(r, CA_CONFIG_MAP, n.dbNamespace), data: { 'ca.crt': kept['ca.crt'] ?? '' } } as Manifest]),
  ]
}

// ---- the storage

function service(r: Resolved, name: string, app: string, ports: { name: string; port: number }[], headless = false): Manifest {
  return { apiVersion: 'v1', kind: 'Service', metadata: meta(r, name, r.names.namespace), spec: { ...(headless ? { clusterIP: 'None', publishNotReadyAddresses: true } : {}), selector: { app }, ports } }
}

export function broker(r: Resolved, image = r.images.storage): Manifest[] {
  const labels = { app: 'storage-broker' }
  return [
    service(r, 'storage-broker', 'storage-broker', [{ name: 'grpc', port: PORTS.brokerGrpc }]),
    {
      apiVersion: 'apps/v1', kind: 'Deployment', metadata: meta(r, 'storage-broker', r.names.namespace),
      spec: { replicas: r.halted.controller ? 0 : 1, strategy: { type: 'Recreate' }, selector: { matchLabels: labels }, template: { metadata: { labels }, spec: controllerPod(r, {
        nodeSelector: pinTo(r.placements.controller),
        containers: [{ name: 'storage-broker', image, command: ['/usr/local/bin/storage_broker', '--listen-addr', `0.0.0.0:${PORTS.brokerGrpc}`], ports: [{ containerPort: PORTS.brokerGrpc }], resources: { requests: { cpu: '50m', memory: '32Mi' }, limits: { memory: '128Mi' } }, readinessProbe: { tcpSocket: { port: PORTS.brokerGrpc }, periodSeconds: 5 } }],
      }) } },
    },
  ]
}

/** The controller's account: it reads and writes its records (records kubernetes) and nothing else of the cluster. */
export const CONTROLLER_ACCOUNT = 'storage-controller'
export const RECORD_KINDS = ['tenants', 'metadatahealths', 'timelines', 'pageservers', 'safekeepers', 'leaders'] as const
export const RECORDS_GROUP = `storagecontroller.${GROUP}`

/**
 * The storage controller, with Neon's own keys: the key that checks incoming tokens and the tokens it carries to the pageservers, the
 * safekeepers, the control layer's hook and a peer controller. Its records are Kubernetes objects in the platform namespace with a copy in
 * the store (records kubernetes), or a Postgres the install names. `--control-plane-url` is mandatory in practice (with none, the first
 * notification panics), `--timelines-onto-safekeepers` makes the controller create a timeline on the safekeepers (without it a compute
 * started on a new timeline reads empty pages), and `--timeline-safekeeper-count` is the number the platform runs.
 */
export function controller(r: Resolved, image = r.images.storage): Manifest[] {
  const labels = { app: 'storage-controller' }
  const n = r.names
  const t = SECRETS.controllerTokens
  const kubernetes = r.spec.controller.records === 'kubernetes'
  const records = kubernetes
    // `--records-copy-storage` is read as a TOML document (RemoteStorageConfig::from_toml_str): `remote_storage = { ... }`, not a bare
    // inline table, which it refuses ("invalid key"). `--address-for-peers` is this pod's own address, named in the Leader record: the
    // copy's writer waits until the record names this controller and stops when it names another, a new controller asks the one the
    // record names to step down, and the records' copy tool finds it there. The Service's address would be every pod's at once.
    ? ['--records', 'kubernetes', '--records-namespace', n.namespace, '--records-copy-storage', `remote_storage=${remoteStorage(r, r.store.records, r.store.uploads.requests ? `, concurrency_limit=${r.store.uploads.requests}` : '')}`, '--address-for-peers', `http://$(POD_IP):${PORTS.controller}`]
    : ['--database-url', '$(DATABASE_URL)']
  const recordsEnv = kubernetes ? [...storeEnv(r.store.records.credentialsSecret), { name: 'POD_IP', valueFrom: { fieldRef: { fieldPath: 'status.podIP' } } }] : [secretEnv('DATABASE_URL', r.spec.controller.postgres!.urlSecret, r.spec.controller.postgres!.key)]
  return [
    service(r, 'storage-controller', 'storage-controller', [{ name: 'http', port: PORTS.controller }]),
    { apiVersion: 'v1', kind: 'ServiceAccount', metadata: meta(r, CONTROLLER_ACCOUNT, n.namespace) },
    ...(kubernetes ? [
      { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'Role', metadata: meta(r, CONTROLLER_ACCOUNT, n.namespace), rules: [{ apiGroups: [RECORDS_GROUP], resources: [...RECORD_KINDS], verbs: ['get', 'list', 'watch', 'create', 'update', 'delete'] }] },
      { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'RoleBinding', metadata: meta(r, CONTROLLER_ACCOUNT, n.namespace), roleRef: { apiGroup: 'rbac.authorization.k8s.io', kind: 'Role', name: CONTROLLER_ACCOUNT }, subjects: [{ kind: 'ServiceAccount', name: CONTROLLER_ACCOUNT, namespace: n.namespace }] },
    ] : []),
    {
      apiVersion: 'apps/v1', kind: 'Deployment', metadata: meta(r, 'storage-controller', n.namespace),
      spec: { replicas: r.halted.controller ? 0 : 1, strategy: { type: 'Recreate' }, selector: { matchLabels: labels }, template: { metadata: { labels }, spec: controllerPod(r, {
        serviceAccountName: CONTROLLER_ACCOUNT,
        nodeSelector: pinTo(r.placements.controller),
        ...(r.store.ca && kubernetes ? { volumes: storeCaVolume(r) } : {}),
        containers: [{
          name: 'storage-controller', image,
          command: [...(r.store.ca && kubernetes ? ['/bin/sh', '-c', `set -eu\n${storeCaBundle(r)}exec "$@"`, 'sh'] : []), '/usr/local/bin/storage_controller', '--listen', `0.0.0.0:${PORTS.controller}`, ...records, '--control-plane-url', `http://peat-control.${n.namespace}.svc:${PORTS.control}/hook`, '--timelines-onto-safekeepers', `--timeline-safekeeper-count=${r.spec.safekeepers.count}`, '--handle-ps-local-disk-loss', '--max-warming-up-interval=30s'],
          ...(r.store.ca && kubernetes ? { volumeMounts: storeCaMount(r) } : {}),
          env: [...(kubernetes ? storeCaEnv(r) : []), ...recordsEnv, secretEnv('PUBLIC_KEY', SECRETS.authPublic, 'auth_public_key.pem'), secretEnv('PAGESERVER_JWT_TOKEN', t, 'storcon_to_pageservers.jwt'), secretEnv('SAFEKEEPER_JWT_TOKEN', t, 'storcon_to_safekeepers.jwt'), secretEnv('CONTROL_PLANE_JWT_TOKEN', t, 'storcon_to_control_plane.jwt'), secretEnv('PEER_JWT_TOKEN', t, 'storcon_peer.jwt')],
          ports: [{ containerPort: PORTS.controller }],
          resources: { requests: { cpu: '50m', memory: r.spec.controller.memory.request }, limits: { memory: r.spec.controller.memory.limit } },
          readinessProbe: { httpGet: { path: '/status', port: PORTS.controller }, periodSeconds: 5 },
        }],
      }, kubernetes) } },
    },
  ]
}

/** How long a pageserver has to flush and upload when it is stopped. */
export const PAGESERVER_GRACE_S = 300
/**
 * A pageserver, pinned to its machine (its data is there), its node id its place in the list. Two init containers: one, as root, makes the
 * directory the pageserver's (uid 1000); the other writes `identity.toml`, `pageserver.toml` and `metadata.json` (what the pageserver
 * registers itself with the controller from) and REFUSES when the directory already holds another node's identity. It restarts only when
 * its pod is deleted (OnDelete): an image change never restarts two at once, and an upgrade restarts each in turn, drained first.
 */
export function pageserver(r: Resolved, at: { id: number; node: string; zone?: string }, image = r.images.storage): Manifest {
  const n = r.names
  const id = at.id
  const labels = { app: 'pageserver', 'node-id': String(id) }
  const host = `${pageserverPiece(id)}-0.pageserver.${n.namespace}.svc.cluster.local`
  const vol = r.spec.pageservers.storage.hostPath!
  // the memory settings follow the container's limit (pageserverTuning says how and why); a limit that is no quantity (the kind forbids one) gets the default's
  const tune = pageserverTuning(quantityBytes(r.spec.pageservers.memory.limit) ?? 1536 * 2 ** 20)
  // the zone the pageserver registers under: its own, kept when its machine changes (the controller refuses a node id that registers again
  // under another); a placement that has none (made before zones were kept) uses its machine's name as it always did, and its pod is unchanged
  const zoneVar = at.zone === undefined ? 'NODE_NAME' : 'PEAT_ZONE'
  const zoneEnv = at.zone === undefined ? [] : [{ name: 'PEAT_ZONE', value: at.zone }]
  const script = `set -eu
id=${id}
mkdir -p /vol/neon
${storeCaBundle(r)}if [ -f /vol/neon/identity.toml ] && [ "$(cat /vol/neon/identity.toml)" != "id=$id" ]; then
  echo "refusing to start: this directory belongs to $(cat /vol/neon/identity.toml), not id=$id" >&2
  exit 1
fi
host="${host}"
echo "id=$id" > /vol/neon/identity.toml
cat > /vol/neon/pageserver.toml <<TOML
broker_endpoint='http://storage-broker:${PORTS.brokerGrpc}'
pg_distrib_dir='/usr/local/'
listen_pg_addr='0.0.0.0:${PORTS.pageserverPg}'
listen_http_addr='0.0.0.0:${PORTS.pageserverHttp}'
availability_zone='\${${zoneVar}}'
control_plane_api='http://storage-controller:${PORTS.controller}/upcall/v1/'
pg_auth_type='NeonJWT'
http_auth_type='NeonJWT'
auth_validation_public_key_path='/auth/auth_public_key.pem'
control_plane_api_token='$(cat /tok/pageserver_to_controller.jwt)'
remote_storage=${remoteStorage(r, r.store.pageservers, uploadLimits(r.store.uploads))}
page_cache_size=${tune.pageCachePages}
[tenant_config]
checkpoint_distance=${tune.checkpointDistance}
compaction_threshold=${tune.compactionThreshold}
l0_flush_delay_threshold=${tune.l0FlushDelayThreshold}
TOML
printf '{"host":"%s","http_host":"%s","http_port":${PORTS.pageserverHttp},"port":${PORTS.pageserverPg},"availability_zone_id":"%s"}' "$host" "$host" "$${zoneVar}" > /vol/neon/metadata.json
`
  return {
    apiVersion: 'apps/v1', kind: 'StatefulSet', metadata: meta(r, pageserverPiece(id), n.namespace),
    spec: {
      serviceName: 'pageserver', replicas: r.halted.pageservers ? 0 : 1, updateStrategy: { type: 'OnDelete' }, selector: { matchLabels: labels },
      template: { metadata: { labels }, spec: platformPod(n, {
        nodeSelector: pinTo(at.node),
        // a stop (spec.stopped) ends it by SIGTERM: it flushes what it holds and uploads it to the store within this time, and a platform whose
        // store is moved starts on a copy made after that (Kubernetes' own 30 s is short for a pageserver with a backlog on a slow line)
        terminationGracePeriodSeconds: PAGESERVER_GRACE_S,
        initContainers: [
          // the volume's root too is the pageserver's (uid 1000): a pageserver whose folder was wiped under it makes it again as it restarts
          { name: 'prep', image, securityContext: { runAsUser: 0 }, command: ['/bin/sh', '-c', 'set -eu; chown 1000:1000 /vol; mkdir -p /vol/neon; chown 1000:1000 /vol/neon'], volumeMounts: [{ name: 'volume', mountPath: '/vol' }] },
          { name: 'config', image, env: [{ name: 'NODE_NAME', valueFrom: { fieldRef: { fieldPath: 'spec.nodeName' } } }, ...zoneEnv], command: ['/bin/sh', '-c'], args: [script], volumeMounts: [{ name: 'volume', mountPath: '/vol' }, { name: 'tok', mountPath: '/tok' }, ...storeCaMount(r)] },
        ],
        containers: [{
          name: 'pageserver', image,
          // the config script again before the pageserver (the same identity guard): a restart after the folder was wiped writes it afresh, as
          // a pod made again would, and the pageserver re-attaches its tenants from the controller
          env: [...storeEnv(r.store.pageservers.credentialsSecret), ...storeCaEnv(r), secretEnv('NEON_AUTH_TOKEN', SECRETS.pageserverTokens, 'pageserver_to_safekeepers.jwt'), { name: 'NODE_NAME', valueFrom: { fieldRef: { fieldPath: 'spec.nodeName' } } }, ...zoneEnv],
          command: ['/bin/sh', '-c', `${script}exec /usr/local/bin/pageserver -D /vol/neon\n`],
          ports: [{ containerPort: PORTS.pageserverPg }, { containerPort: PORTS.pageserverHttp }],
          resources: { requests: { cpu: '500m', memory: r.spec.pageservers.memory.request }, limits: { memory: r.spec.pageservers.memory.limit } },
          readinessProbe: { httpGet: { path: '/v1/status', port: PORTS.pageserverHttp }, periodSeconds: 5 },
          // its folder or its identity gone under it (a volume wiped, a disk replaced): the kubelet restarts it, and the command above makes them again
          // 5 s for each look, three missed in a row (30 to 35 s): a stall of the disk is not taken for a wipe
          livenessProbe: { exec: { command: ['/bin/sh', '-c', 'test -f /vol/neon/identity.toml'] }, periodSeconds: 10, timeoutSeconds: 5, failureThreshold: 3 },
          volumeMounts: [{ name: 'volume', mountPath: '/vol' }, { name: 'auth', mountPath: '/auth' }, { name: 'tok', mountPath: '/tok' }, ...storeCaMount(r)],
        }],
        volumes: [
          { name: 'volume', hostPath: hostDir(vol.path, vol.create) },
          { name: 'auth', secret: { secretName: SECRETS.authPublic } },
          { name: 'tok', secret: { secretName: SECRETS.pageserverTokens } },
          ...storeCaVolume(r),
        ],
      }) },
    },
  }
}

/** What each storage piece may be called by and may call (the namespace's default-deny holds everything else). */
export function storagePolicies(r: Resolved): Manifest[] {
  const n = r.names, ns = n.namespace
  const inPeat = (app: string) => piece(ns, app)
  const computes = piece(n.computeNamespace, 'peat-compute')
  const P = PORTS
  const records = r.spec.controller.records === 'kubernetes' ? [API_SERVER(r), STORE(r)] : [{ to: [{ ipBlock: { cidr: '0.0.0.0/0' } }], ports: tcp(5432) }]
  return [
    policy(r, ns, 'storage-broker', [{ from: [inPeat('pageserver'), inPeat('safekeeper'), SCRAPER], ports: tcp(P.brokerGrpc) }], [DNS]),
    policy(r, ns, 'storage-controller', [{ from: [inPeat('pageserver'), inPeat('peat-control'), OPERATOR_PODS, SCRAPER], ports: tcp(P.controller) }], [DNS, ...records, { to: [inPeat('pageserver')], ports: tcp(P.pageserverHttp) }, { to: [inPeat('safekeeper')], ports: tcp(P.safekeeperHttp) }, { to: [inPeat('peat-control')], ports: tcp(P.control) }]),
    policy(r, ns, 'pageserver', [{ from: [inPeat('storage-controller'), inPeat('peat-control'), OPERATOR_PODS, SCRAPER], ports: tcp(P.pageserverHttp) }, { from: [computes], ports: tcp(P.pageserverPg) }], [DNS, { to: [inPeat('storage-broker')], ports: tcp(P.brokerGrpc) }, { to: [inPeat('safekeeper')], ports: tcp(P.safekeeperPg) }, { to: [inPeat('storage-controller')], ports: tcp(P.controller) }, STORE(r)]),
    policy(r, ns, 'safekeeper', [{ from: [computes, inPeat('pageserver')], ports: tcp(P.safekeeperPg) }, { from: [inPeat('storage-controller'), inPeat('peat-control'), OPERATOR_PODS, SCRAPER], ports: tcp(P.safekeeperHttp) }, { from: [inPeat('safekeeper')], ports: tcp(P.safekeeperPg, P.safekeeperHttp) }], [DNS, { to: [inPeat('storage-broker')], ports: tcp(P.brokerGrpc) }, { to: [inPeat('peat-control')], ports: tcp(P.control) }, { to: [inPeat('safekeeper')], ports: tcp(P.safekeeperPg, P.safekeeperHttp) }, STORE(r)]),
  ]
}

/** The pieces an upgrade moves one at a time, in its order: the controller (with the broker), each pageserver, each safekeeper (the control layer's), the gateways, the control layer. */
export type Piece = string
/** The control layer's settings naming each version's compute image (read back by the operator from the live control layer). */
export const COMPUTE_IMAGE_ENV = { 18: 'COMPUTE_IMAGE', 19: 'COMPUTE_IMAGE_PG19' } as const
export const pageserverPiece = (id: number): Piece => `pageserver-w${id}`
/** The images a piece is rendered at: the Platform's release, unless an upgrade under way says otherwise for that piece. */
export type ImagesAt = (piece: Piece) => Resolved['images']

export function storage(r: Resolved, at: ImagesAt = () => r.images): Manifest[] {
  return [
    service(r, 'pageserver', 'pageserver', [{ name: 'pg', port: PORTS.pageserverPg }, { name: 'http', port: PORTS.pageserverHttp }], true),
    service(r, 'safekeeper', 'safekeeper', [{ name: 'pg', port: PORTS.safekeeperPg }, { name: 'http', port: PORTS.safekeeperHttp }], true),
    ...broker(r, at('controller').storage),
    ...controller(r, at('controller').storage),
    ...r.placements.pageservers.map((p) => pageserver(r, p, at(pageserverPiece(p.id)).storage)),
    ...storagePolicies(r),
    // the safekeepers are a StatefulSet each, the control layer's: one budget over them all, or two drains at once could take two of a timeline's three
    ...budget(r, 'safekeeper', r.names.namespace, 'safekeeper'),
    // and the pageservers, or two drains at once would end every database's page reads
    ...((r.spec.pageservers.count ?? 1) > 1 ? budget(r, 'pageserver', r.names.namespace, 'pageserver') : []),
  ]
}

// ---- the control layer

export const CONTROL_ACCOUNT = 'peat-control'

/** The control layer's settings, as its environment: the shared names, the images, the platform's sizes and its safekeepers. */
export function controlEnv(r: Resolved, images = r.images): { name: string; value?: string; valueFrom?: unknown }[] {
  const s = r.spec
  const n = r.names
  const outside = s.safekeepers.outside
  const issuer = s.certificates.issuer
  const sk = r.store.safekeepers
  return [
    ...toEnv(n),
    { name: 'FRONT_DOOR', value: frontDoor(n) },
    { name: COMPUTE_IMAGE_ENV[18], value: images.compute[18] },
    { name: COMPUTE_IMAGE_ENV[19], value: images.compute[19] },
    { name: 'STORAGE_IMAGE', value: images.storage },
    // the release the safekeepers it makes are stamped with
    { name: 'RELEASE', value: images.release },
    { name: 'DEFAULT_PG_VERSION', value: String(s.computes.defaultPgVersion) },
    { name: 'PAGESERVER_SECONDARIES', value: s.pageservers.count! > 1 ? '1' : '0' },
    { name: 'DELETE_HOLD', value: s.databases.deleteHold },
    { name: 'RESTART_HOURS', value: JSON.stringify(s.upgrades.restartHours) },
    { name: 'IDLE_MINUTES', value: String(idleMinutesOf(s.computes.idleAfter)) },
    { name: 'COMPUTE_MEMORY_REQUEST', value: s.computes.memory.request },
    { name: 'COMPUTE_MEMORY_LIMIT', value: s.computes.memory.limit },
    { name: 'PGDATA_LIMIT', value: s.computes.scratch },
    ...(s.computes.shm !== undefined ? [{ name: 'COMPUTE_SHM', value: s.computes.shm }] : []),
    { name: 'STATS_ACCOUNT', value: STATS_ACCOUNT },
    // the cache is read at 0 only (off); the ceiling is each database's own most, within the optional bound (steps.ts)
    ...(quantityBytes(s.computes.cache) === 0 ? [{ name: 'COMPUTE_CACHE', value: '0' }] : []),
    ...(s.computes.cacheMax !== undefined ? [{ name: 'COMPUTE_CACHE_MAX', value: s.computes.cacheMax }] : []),
    // the cache's hot set across a sleep (lfc.ts)
    { name: 'LFC_STATE_ENABLED', value: String(s.computes.cacheState.enabled) },
    { name: 'LFC_STATE_SAVE_EVERY', value: s.computes.cacheState.saveEvery },
    { name: 'LFC_STATE_PREWARM_MAX', value: s.computes.cacheState.prewarmMax },
    { name: 'COMPUTE_STEP_WIDTH', value: String(s.computes.steps.width) },
    { name: 'COMPUTE_STEP_BUFFER_SHARE', value: String(s.computes.steps.bufferShare) },
    { name: 'COMPUTE_STEP_CONNECTIONS_PER_GIB', value: String(s.computes.steps.connectionsPerGiB) },
    { name: 'COMPUTE_STEP_MAX_CONNECTIONS', value: String(s.computes.steps.maxConnections) },
    { name: 'COMPUTE_STEP_REQUEST_BUFFERS', value: String(s.computes.steps.requestBuffers) },
    // the warm rollover (rollover.ts) and the windows it never starts in
    { name: 'ROLLOVER_ENABLED', value: String(s.computes.rollover.enabled) },
    { name: 'ROLLOVER_LONG_TRANSACTION', value: s.computes.rollover.longTransaction },
    { name: 'ROLLOVER_WAIT', value: s.computes.rollover.wait },
    { name: 'ROLLOVER_PUT_OFF', value: s.computes.rollover.putOff },
    { name: 'ROLLOVER_FAILURES_PER_DAY', value: String(s.computes.rollover.failuresPerDay) },
    { name: 'ROLLOVER_STALE_AFTER', value: s.computes.rollover.staleAfter },
    { name: 'ROLLOVER_DRAIN_WAIT', value: s.computes.rollover.drainWait },
    { name: 'ROLLOVER_STEP_UP', value: String(s.computes.rollover.stepUp) },
    { name: 'ROLLOVER_STEP_UPS_PER_DAY', value: String(s.computes.rollover.stepUpsPerDay) },
    { name: 'ROLLOVER_CONCURRENCY', value: String(s.computes.rollover.concurrency) },
    ...(s.computes.rollover.resumeAfter !== undefined ? [{ name: 'ROLLOVER_RESUME_AFTER', value: s.computes.rollover.resumeAfter }] : []),
    { name: 'QUIET_HOURS', value: JSON.stringify(s.upgrades.quietHours) },
    // a compute waits 10 s, not Neon's 150 s, on a pageserver that stopped answering, and a dial to a machine that lost power gives up after 5 s
    { name: 'PS_RESPONSE_DISCONNECT_MS', value: '10000' },
    { name: 'PS_CONN_OPTS', value: '?tcp_user_timeout=5000' },
    { name: 'HOME', value: '/tmp' },
    { name: 'POD_NAME', valueFrom: { fieldRef: { fieldPath: 'metadata.name' } } },
    { name: 'SPREAD', value: s.spread },
    { name: 'CERT_ISSUER', value: issuer ? `${issuer.kind}/${issuer.name}` : '' },
    { name: 'POOLER_ENABLED', value: String(poolerOffered(s)) },
    { name: 'DB_DOMAIN', value: s.gateways.domain ?? '' },
    // the WAL trim's key (it may list and delete in the safekeepers' bucket), once an hour, every timeline
    ...storeEnv(r.store.walTrim),
    { name: 'S3_ENDPOINT', value: r.store.endpoint },
    { name: 'S3_BUCKET', value: sk.bucket },
    { name: 'S3_PREFIX', value: sk.prefix },
    { name: 'S3_REGION', value: r.store.region },
    // the store's own authority: this layer's runtime trusts it in addition to its own roots (the WAL trim's client), and the safekeepers it makes are given it and the cap on their requests
    ...(r.store.ca ? [{ name: 'NODE_EXTRA_CA_CERTS', value: `${STORE_CA_MOUNT}/${r.store.ca.key}` }, { name: 'S3_CA_CONFIGMAP', value: r.store.ca.configMap }, { name: 'S3_CA_KEY', value: r.store.ca.key }] : []),
    ...(r.store.uploads.requests ? [{ name: 'S3_CONCURRENCY', value: String(r.store.uploads.requests) }] : []),
    { name: 'WAL_TRIM_EVERY_S', value: '3600' },
    // the safekeepers: the control layer makes the first ones when none exists and replaces a lost one after 30 minutes away
    { name: 'SAFEKEEPER_SEED', value: r.placements.safekeepers.map((m) => `${m.id}=${m.node}`).join(',') },
    { name: 'SK_GONE_S', value: '1800' },
    { name: 'SK_MIGRATE_PARALLEL', value: '16' },
    { name: 'SK_WAL_BACKUP_JOBS', value: '2' },
    { name: 'SK_UPLOAD_CONCURRENCY', value: String(r.store.uploads.concurrency) },
    { name: 'SK_UPLOAD_MAX_MBIT', value: String(r.store.uploads.maxMbit ?? '') },
    { name: 'SAFEKEEPER_STORE_SECRET', value: sk.credentialsSecret },
    { name: 'SAFEKEEPER_VOLUME', value: s.safekeepers.storage.hostPath!.path },
    { name: 'SAFEKEEPER_VOLUME_TYPE', value: s.safekeepers.storage.hostPath!.create ? 'DirectoryOrCreate' : 'Directory' },
    { name: 'SAFEKEEPER_ZONE_LABEL', value: s.safekeepers.zoneLabel },
    { name: 'SAFEKEEPER_MEMORY_REQUEST', value: s.safekeepers.memory.request },
    { name: 'SAFEKEEPER_MEMORY_LIMIT', value: s.safekeepers.memory.limit },
    { name: 'KEEPER_MACHINES', value: (outside?.machines ?? []).join(',') },
    { name: 'KEEPER_LABEL', value: outside ? `${outside.label.key}=${outside.label.value}` : `${GROUP}/keeper=true` },
    { name: 'KEEPER_TOLERATIONS', value: JSON.stringify(outside?.tolerations ?? []) },
    // the controller's machine when it is outside the platform's: a witness (probed and counted, never declared dead or tainted)
    { name: 'CONTROLLER_OUTSIDE_MACHINE', value: s.controller.outside?.machine ?? '' },
    // the control layer on named machines (none rendered otherwise): none of them is a witness, and a pod on one reads the machines' "everything is down" rule over the platform's alone (config.ts); the first one named is preferred to act, and only the acting pod is the Service's endpoint
    ...(s.control.outside ? [
      { name: 'CONTROL_MACHINES', value: s.control.outside.machines.join(',') },
      { name: 'CONTROL_PREFERRED_MACHINE', value: s.control.outside.machines[0]! },
      { name: 'NODE_NAME', valueFrom: { fieldRef: { fieldPath: 'spec.nodeName' } } },
    ] : []),
  ]
}

const role = (r: Resolved, namespace: string, rules: unknown[]): Manifest[] => [
  { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'Role', metadata: meta(r, CONTROL_ACCOUNT, namespace), rules },
  { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'RoleBinding', metadata: meta(r, CONTROL_ACCOUNT, namespace), roleRef: { apiGroup: 'rbac.authorization.k8s.io', kind: 'Role', name: CONTROL_ACCOUNT }, subjects: [{ kind: 'ServiceAccount', name: CONTROL_ACCOUNT, namespace: r.names.namespace }] },
]
const rule = (apiGroups: string[], resources: string[], verbs: string[]) => ({ apiGroups, resources, verbs })
const CRUD = ['get', 'list', 'create', 'update', 'patch', 'delete']

/**
 * What the control layer's account may do, and no more: in the platform namespace, read and delete pods, keep its records in ConfigMaps and
 * Secrets, make and remove safekeeper StatefulSets, read the keeper machines' prep Job and hold its Leases; in the compute namespace, a
 * database's compute (its Deployment, its spec and login Secrets, its Certificate); in the database namespace, the Services that give each
 * database its name; in the gateways' namespace, read and delete the gateways' pods (one on a dead machine is replaced at once); cluster-wide,
 * read Nodes and patch them (the dead taint, the one change the node guard allows, and only on a platform machine).
 */
/** The account whose token the control layer shows a machine's kubelet, and nothing else: it may read a node's stats and has no other right. */
export const STATS_ACCOUNT = 'peat-stats'
export function controlAccount(r: Resolved): Manifest[] {
  const n = r.names
  return [
    { apiVersion: 'v1', kind: 'ServiceAccount', metadata: meta(r, CONTROL_ACCOUNT, n.namespace) },
    // What an autoscaled compute holds is read from its machine's kubelet, whose certificate no authority here signs, so whoever answers
    // at that address sees the token sent. The control layer therefore never sends its own: it asks for a short-lived token of this
    // account (the one right below: create on this account's token), which can read a node's stats and do nothing else.
    { apiVersion: 'v1', kind: 'ServiceAccount', metadata: meta(r, STATS_ACCOUNT, n.namespace), automountServiceAccountToken: false },
    { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'ClusterRole', metadata: meta(r, STATS_ACCOUNT), rules: [rule([''], ['nodes/stats'], ['get'])] },
    { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'ClusterRoleBinding', metadata: meta(r, STATS_ACCOUNT), roleRef: { apiGroup: 'rbac.authorization.k8s.io', kind: 'ClusterRole', name: STATS_ACCOUNT }, subjects: [{ kind: 'ServiceAccount', name: STATS_ACCOUNT, namespace: n.namespace }] },
    // pods: with control.outside also patch, for the one label by which the acting pod is the Service's only endpoint (leader.ts, actingLabelTick)
    ...role(r, n.namespace, [rule([''], ['pods'], r.spec.control.outside ? ['get', 'list', 'patch', 'delete'] : ['get', 'list', 'delete']), rule([''], ['secrets', 'configmaps'], CRUD), rule(['apps'], ['statefulsets'], ['get', 'list', 'create', 'update', 'delete']), rule(['batch'], ['jobs'], ['get']), rule(['coordination.k8s.io'], ['leases'], ['get', 'list', 'create', 'update', 'patch']), { apiGroups: [''], resources: ['serviceaccounts/token'], resourceNames: [STATS_ACCOUNT], verbs: ['create'] }]),
    // no pods/exec: the operator grants it for a move's own pods while the move needs them (moveExecGrant), and takes it back after
    // pods/resize: a running compute's memory changed where it runs (reconcileSizes); it changes a pod's resources and nothing else of it
    ...role(r, n.computeNamespace, [rule([''], ['pods'], ['get', 'list', 'delete']), rule([''], ['pods/resize'], ['patch']), rule([''], ['secrets'], CRUD), rule(['apps'], ['deployments'], CRUD), rule(['cert-manager.io'], ['certificates'], CRUD), rule(['policy'], ['poddisruptionbudgets'], ['get', 'list', 'create', 'delete'])]),
    ...role(r, n.dbNamespace, [rule([''], ['services'], ['get', 'list', 'create', 'update', 'delete'])]),
    ...role(r, n.gatewayNamespace, [rule([''], ['pods'], ['get', 'list', 'delete'])]),
    { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'ClusterRole', metadata: meta(r, `${CONTROL_ACCOUNT}-nodes`), rules: [rule([''], ['nodes'], ['get', 'list', 'patch'])] },
    // the databases' records: the Database objects of every namespace, their status and their finalizer (the API makes one in the database namespace, or the namespace it is asked for)
    { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'ClusterRole', metadata: meta(r, `${CONTROL_ACCOUNT}-databases`), rules: [rule([GROUP], ['databases'], ['get', 'list', 'watch', 'create', 'patch', 'update', 'delete']), rule([GROUP], ['databases/status'], ['get', 'patch', 'update']), rule([''], ['events'], ['create'])] },
    { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'ClusterRoleBinding', metadata: meta(r, `${CONTROL_ACCOUNT}-databases`), roleRef: { apiGroup: 'rbac.authorization.k8s.io', kind: 'ClusterRole', name: `${CONTROL_ACCOUNT}-databases` }, subjects: [{ kind: 'ServiceAccount', name: CONTROL_ACCOUNT, namespace: n.namespace }] },
    { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'ClusterRoleBinding', metadata: meta(r, `${CONTROL_ACCOUNT}-nodes`), roleRef: { apiGroup: 'rbac.authorization.k8s.io', kind: 'ClusterRole', name: `${CONTROL_ACCOUNT}-nodes` }, subjects: [{ kind: 'ServiceAccount', name: CONTROL_ACCOUNT, namespace: n.namespace }] },
  ]
}

export function control(r: Resolved, images = r.images): Manifest[] {
  const n = r.names
  const labels = { app: 'peat-control' }
  const probe = { httpGet: { path: '/healthz', port: PORTS.control }, periodSeconds: 3 }
  // the authority's certificate (and, when this layer signs with it, its key) at /ca: the platform's own, or with an issuer (and the pooled address) the one keys.caSecret gives
  const ca = r.spec.certificates.issuer ? (poolerOffered(r.spec) ? SECRETS.issuerCa : undefined) : SECRETS.caKey
  return [
    ...controlAccount(r),
    // with `control.outside` only the acting pod is sent calls: it labels itself (leader.ts: actingLabelTick) and the pods of the Deployment do not carry the label, so the Service's selector is the label's alone
    { apiVersion: 'v1', kind: 'Service', metadata: meta(r, 'peat-control', n.namespace), spec: { selector: r.spec.control.outside ? { ...labels, [ACTING_LABEL]: 'true' } : labels, ports: [{ name: 'http', port: PORTS.control }] } },
    {
      apiVersion: 'apps/v1', kind: 'Deployment', metadata: meta(r, 'peat-control', n.namespace),
      spec: {
        replicas: r.halted.control ? 0 : r.spec.control.replicas, strategy: { type: 'RollingUpdate', rollingUpdate: { maxSurge: 0, maxUnavailable: 1 } }, selector: { matchLabels: labels },
        // `peat-ha` marks the pods the control layer replaces at once when their machine is declared dead
        template: { metadata: { labels: { ...labels, 'peat-ha': 'true' } }, spec: controlPod(r, labels, {
          serviceAccountName: CONTROL_ACCOUNT,
          securityContext: RESTRICTED_POD,
          containers: [{
            name: 'control', image: images.control, args: ['control'], env: controlEnv(r, images), ports: [{ containerPort: PORTS.control }],
            resources: { requests: { cpu: '20m', memory: r.spec.control.memory.request }, limits: { memory: r.spec.control.memory.limit } },
            securityContext: RESTRICTED_CONTAINER, readinessProbe: probe, livenessProbe: { ...probe, failureThreshold: 10 },
            volumeMounts: [{ name: 'key', mountPath: '/keys', readOnly: true }, ...(ca ? [{ name: 'ca', mountPath: '/ca', readOnly: true }] : []), ...storeCaMount(r), { name: 'tmp', mountPath: '/tmp' }],
          }],
          volumes: [{ name: 'key', secret: { secretName: SECRETS.controlKey } }, ...(ca ? [{ name: 'ca', secret: { secretName: ca } }] : []), ...storeCaVolume(r), { name: 'tmp', emptyDir: { sizeLimit: '64Mi' } }],
        }) },
      },
    },
    // none for a single pod, which it would hold on its machine for good
    ...(r.spec.control.replicas > 1 ? budget(r, 'peat-control', n.namespace, 'peat-control') : []),
    ...controlPolicies(r),
  ]
}

/** The control layer's own policy and the computes'. */
export function controlPolicies(r: Resolved): Manifest[] {
  const n = r.names, ns = n.namespace
  const inPeat = (app: string) => piece(ns, app)
  const computes = piece(n.computeNamespace, 'peat-compute')
  const gateways = piece(n.gatewayNamespace, 'peat-gateway')
  const moveTarget = { ...inNamespace(n.computeNamespace), podSelector: { matchLabels: { app: 'peat-compute', [MOVE_TARGET_LABEL]: 'target' } } }
  return [
    policy(r, ns, 'peat-control', [{ from: [inPeat('storage-controller'), inPeat('safekeeper'), gateways, computes, OPERATOR_PODS, SCRAPER], ports: tcp(PORTS.control) }], [
      DNS, API_SERVER(r),
      { to: [inPeat('storage-controller')], ports: tcp(PORTS.controller) },
      { to: [inPeat('pageserver')], ports: tcp(PORTS.pageserverHttp) },
      { to: [inPeat('safekeeper')], ports: tcp(PORTS.safekeeperHttp) },
      { to: [computes], ports: tcp(3080, 5432) },
      // the gateways' pooler, which it asks to hold a database's pooled transactions around a rollover's switch
      { to: [gateways], ports: tcp(PORTS.gatewayMetrics) },
      // the kubelet port of every platform machine, the probe that tells a dead machine; and the store, for the WAL trim
      KUBELET(r),
      STORE(r),
    ]),
    policy(r, n.computeNamespace, 'peat-compute', [{ from: [gateways], ports: tcp(5432) }, { from: [inPeat('peat-control')], ports: tcp(3080, 5432) }, { from: [moveTarget], ports: tcp(5432) }],
      [DNS, { to: [inPeat('pageserver')], ports: tcp(PORTS.pageserverPg) }, { to: [inPeat('safekeeper')], ports: tcp(PORTS.safekeeperPg) }, { to: [inPeat('peat-control')], ports: tcp(PORTS.control) }]),
    // a move's target compute (its own label, set by its own template) reads its source on 5432; no other compute reaches another
    { apiVersion: 'networking.k8s.io/v1', kind: 'NetworkPolicy', metadata: meta(r, 'peat-move-target', n.computeNamespace), spec: { podSelector: { matchLabels: { [MOVE_TARGET_LABEL]: 'target' } }, policyTypes: ['Egress'], egress: [{ to: [computes], ports: tcp(5432) }] } },
    // the move's script, which only a move's target compute mounts: the control layer's account cannot write a ConfigMap here
    { apiVersion: 'v1', kind: 'ConfigMap', metadata: meta(r, MOVE_SCRIPT_CONFIG_MAP, n.computeNamespace), data: { 'copy.sh': MOVE_SCRIPT } },
  ]
}

// ---- the gateways

/**
 * How many of one compute's connections each gateway may give time to close (gateway.ts `computeCloseLimit`). Each counts its own, and each such connection holds one of the compute's connection slots
 * (100 at the fewest), so the gateways share about 20: at least 1 each, and no more than the 10 a gateway takes where it is told nothing.
 */
export const closeLimitOf = (gateways: number): number => Math.min(10, Math.max(1, Math.floor(20 / gateways)))
/** The share, in a ConfigMap the gateways read as a file: not in the pod's template, where a change of gateways.count would restart them all. */
const GATEWAY_SHARE = 'peat-gateway-share'

export function gateways(r: Resolved, images = r.images): Manifest[] {
  const n = r.names
  const labels = { app: 'peat-gateway' }
  const probe = { httpGet: { path: '/health', port: PORTS.gatewayMetrics }, periodSeconds: 3 }
  // ready once it has tried to listen on each of its routes (gateway.ts `ready`): liveness does not wait, and is not restarted for waiting
  const readiness = { ...probe, httpGet: { ...probe.httpGet, path: '/health?ready=1' } }
  const svc = r.spec.gateways.service
  return [
    { apiVersion: 'v1', kind: 'Service', metadata: { ...meta(r, 'pg-front', n.gatewayNamespace), ...(svc.annotations ? { annotations: svc.annotations } : {}) }, spec: { type: svc.type, selector: labels, ports: [{ name: 'pg', port: PORTS.gatewayPg, targetPort: PORTS.gatewayPg }] } },
    { apiVersion: 'v1', kind: 'ConfigMap', metadata: meta(r, GATEWAY_SHARE, n.gatewayNamespace), data: { [CLOSE_LIMIT_KEY]: String(closeLimitOf(r.spec.gateways.count)) } },
    {
      apiVersion: 'apps/v1', kind: 'Deployment', metadata: meta(r, 'peat-gateway', n.gatewayNamespace),
      spec: {
        replicas: r.halted.gateways ? 0 : r.spec.gateways.count, strategy: { type: 'RollingUpdate', rollingUpdate: { maxSurge: 0, maxUnavailable: 1 } }, selector: { matchLabels: labels },
        template: { metadata: { labels: { ...labels, 'peat-ha': 'true' } }, spec: platformPod(n, {
          ...twoMachines(r.spec.spread, labels),
          tolerations: leaveLostMachine(n),
          terminationGracePeriodSeconds: 10,
          securityContext: RESTRICTED_POD,
          containers: [{
            name: 'gateway', image: images.control, args: ['gateway'],
            env: [...toEnv(n), { name: 'HOME', value: '/tmp' }, { name: 'IDLE_MINUTES', value: String(idleMinutesOf(r.spec.computes.idleAfter)) }, { name: 'POD_NAME', valueFrom: { fieldRef: { fieldPath: 'metadata.name' } } },
              { name: 'POOLER_ENABLED', value: String(poolerOffered(r.spec)) }, { name: 'POOLER_POOL_SIZE', value: String(r.spec.gateways.pooler.poolSize) }, { name: 'POOLER_MAX_CLIENTS', value: String(r.spec.gateways.pooler.maxClients) }, { name: 'POOLER_HANDSHAKE_S', value: String(r.spec.gateways.pooler.handshakeSeconds) }],
            ports: [{ name: 'pg', containerPort: PORTS.gatewayPg }, { name: 'metrics', containerPort: PORTS.gatewayMetrics }],
            resources: { requests: { cpu: '20m', memory: r.spec.gateways.memory.request }, limits: { memory: r.spec.gateways.memory.limit } },
            securityContext: RESTRICTED_CONTAINER, readinessProbe: readiness, livenessProbe: { ...probe, failureThreshold: 10 },
            volumeMounts: [{ name: 'tmp', mountPath: '/tmp' }, { name: 'share', mountPath: CLOSE_LIMIT_MOUNT, readOnly: true }],
          }],
          volumes: [{ name: 'tmp', emptyDir: { sizeLimit: '16Mi' } }, { name: 'share', configMap: { name: GATEWAY_SHARE, optional: true } }],
        }) },
      },
    },
    // the front door is every database's way in: a drain takes one gateway at a time. None for a lone gateway, which it would protect from nothing or hold for good
    ...(r.spec.gateways.count > 1 ? budget(r, 'peat-gateway', n.gatewayNamespace, 'peat-gateway') : []),
    // In: the front door's 5432 from any pod, and from outside from gateways.allowFrom (all by default; a client is a pod of the cluster or comes through the Service; the databases' own logins keep the wrong caller out: TLS and a password),
    // the other gateway's and a scraper's 9090. Out: DNS, the control layer, the computes' 5432 and the other gateway's 9090.
    policy(r, n.gatewayNamespace, 'peat-gateway', [{ from: [{ namespaceSelector: {} }, ...r.spec.gateways.allowFrom.map((cidr) => ({ ipBlock: { cidr } }))], ports: tcp(PORTS.gatewayPg) }, { from: [SCRAPER, piece(n.gatewayNamespace, 'peat-gateway'), piece(n.namespace, 'peat-control')], ports: tcp(PORTS.gatewayMetrics) }],
      [DNS, { to: [piece(n.namespace, 'peat-control')], ports: tcp(PORTS.control) }, { to: [piece(n.computeNamespace, 'peat-compute')], ports: tcp(5432) }, { to: [piece(n.gatewayNamespace, 'peat-gateway')], ports: tcp(PORTS.gatewayMetrics) }]),
  ]
}

// ---- a keeper machine's directory: the control layer makes a member's StatefulSet there, and cannot make the directory its hostPath names

export const KEEPER_PREP_JOB = 'keeper-prep'
export function keeperPrep(r: Resolved, image = r.images.storage): Manifest[] {
  const outside = r.spec.safekeepers.outside
  if (!outside?.machines?.length) return []
  const root = r.spec.safekeepers.storage.hostPath!.path
  const parent = root.replace(/\/[^/]+\/?$/, '') || '/'
  const dir = root.slice(parent.length).replace(/^\//, '')
  return [{
    apiVersion: 'batch/v1', kind: 'Job', metadata: meta(r, KEEPER_PREP_JOB, r.names.namespace),
    spec: { backoffLimit: 3, template: { metadata: { labels: { app: KEEPER_PREP_JOB } }, spec: {
      restartPolicy: 'OnFailure', automountServiceAccountToken: false, enableServiceLinks: false,
      nodeSelector: { [outside.label.key]: outside.label.value }, tolerations: [...(outside.tolerations ?? []), ...stayOnLostMachine(r.names)],
      containers: [{ name: 'mkdir', image, securityContext: { runAsUser: 0 }, command: ['/bin/sh', '-c', `set -eu; mkdir -p /vol/${dir}; chown 1000:1000 /vol/${dir}`], resources: { requests: { cpu: '10m', memory: '16Mi' }, limits: { memory: '64Mi' } }, volumeMounts: [{ name: 'parent', mountPath: '/vol' }] }],
      volumes: [{ name: 'parent', hostPath: { path: parent, type: 'Directory' } }],
    } } },
  }]
}

// ---- the guards

/**
 * Admission rules for the control layer's account. It may patch Nodes (to taint a dead machine) and make StatefulSets in a privileged
 * namespace and Services: verbs that, left alone, let a misread probe or a bug taint a machine that is not the platform's, make a pod that
 * mounts any host path, or capture traffic with a Service's external address. RBAC cannot say "only these nodes" or "only this shape"; an
 * admission rule can. Each judges that account's requests and no one else's, and fails closed for them.
 *   - Nodes: no create or delete; an update only of a node that carries the machine label, changing nothing but the one dead taint.
 *   - StatefulSets: only in the platform namespace, every container of the storage images admitted (`storageImages`: the release's, and
 *     the one before while an upgrade is under way), no host namespaces, nothing privileged or with added capabilities, no host port, only
 *     the default account, no unconfined seccomp profile, and a hostPath only on the safekeepers' volume: the safekeeper's shape.
 *   - Services: ClusterIP or ExternalName only, no external IPs, and an ExternalName only in the database namespace and only to the front door.
 *   - Deployments: only in the compute namespace, of the compute images (`computeImages`: the release's, and the one before it, which the last
 *     upgrade's two ends name), with no host namespace, nothing privileged, no host port or volume and no account token. A change that keeps
 *     every image of a compute is not judged on its images: a compute made on the release before an upgrade keeps that image until its next
 *     start, and is stopped on it. The release before is admitted so that the clean-up of a rollover an upgrade came in the middle of can put
 *     back the template the Deployment had (it holds the release before's image); two releases back is not.
 */
export const NODE_POLICY = 'peat-control-keeps-to-peat-nodes'
export const STATEFULSET_POLICY = 'peat-control-statefulsets-keep-to-the-safekeeper'
export const SERVICE_POLICY = 'peat-control-services-stay-inside'
export const COMPUTE_POLICY = 'peat-control-computes-of-the-compute-images'
export const EXEC_SHAPE_POLICY = 'peat-control-exec-only-psql-in-a-compute'
export const NODE_SPEC_FIELDS = ['configSource', 'externalID', 'podCIDR', 'podCIDRs', 'providerID', 'unschedulable'] as const

export function guards(r: Resolved, storageImages: string[] = [r.images.storage], computeImages: string[] = [r.images.compute[18], r.images.compute[19]]): Manifest[] {
  const n = r.names
  const user = controlUser(n)
  const byControl = [{ name: 'by-the-control-layer', expression: `request.userInfo.username == '${user}'` }]
  const binding = (name: string): Manifest => ({ apiVersion: 'admissionregistration.k8s.io/v1', kind: 'ValidatingAdmissionPolicyBinding', metadata: meta(r, name), spec: { policyName: name, validationActions: ['Deny'] } })
  const unchanged = (path: string) => `(has(object.${path}) == has(oldObject.${path})) && (!has(object.${path}) || object.${path} == oldObject.${path})`
  const taints = (o: 'object' | 'oldObject') => `(variables.updating && has(${o}.spec.taints) ? dyn(${o}.spec.taints) : dyn([]))`
  const whenUpdating = (e: string) => `!variables.updating || (${e})`
  const dead = n.deadTaint
  const label = n.machineLabel
  const pod = 'object.spec.template.spec'
  const all = (list: string, e: string) => `(!has(${pod}.${list}) || ${pod}.${list}.all(c, ${e}))`
  const containers = (e: string) => `${all('containers', e)} && ${all('initContainers', e)}`
  const imagesOf = (o: 'object' | 'oldObject', list: string) => `(has(${o}.spec.template.spec.${list}) ? dyn(${o}.spec.template.spec.${list}.map(c, c.image)) : dyn([]))`
  const falseOrUnset = (path: string) => `(!has(${path}) || ${path} == false)`
  const skVolume = r.spec.safekeepers.storage.hostPath!.path
  // made when missing: unchecked ('', what a safekeeper made by this release carries) or DirectoryOrCreate (one made by an earlier release)
  const skVolumeTypes = r.spec.safekeepers.storage.hostPath!.create ? `['Directory', 'DirectoryOrCreate', '']` : `['Directory']`
  const front = frontDoor(n)
  return [
    {
      apiVersion: 'admissionregistration.k8s.io/v1', kind: 'ValidatingAdmissionPolicy', metadata: meta(r, NODE_POLICY),
      spec: {
        failurePolicy: 'Fail',
        matchConstraints: { resourceRules: [{ apiGroups: [''], apiVersions: ['v1'], operations: ['CREATE', 'UPDATE', 'DELETE'], resources: ['nodes'] }] },
        matchConditions: byControl,
        variables: [
          { name: 'updating', expression: "request.operation == 'UPDATE'" },
          { name: 'deadKey', expression: `'${dead.key}'` },
          { name: 'oldTaints', expression: taints('oldObject') },
          { name: 'newTaints', expression: taints('object') },
          { name: 'otherOldTaints', expression: 'variables.oldTaints.filter(t, t.key != variables.deadKey)' },
          { name: 'otherNewTaints', expression: 'variables.newTaints.filter(t, t.key != variables.deadKey)' },
          { name: 'deadTaints', expression: 'variables.newTaints.filter(t, t.key == variables.deadKey)' },
        ],
        validations: [
          { expression: 'variables.updating', message: "the control layer's account may only update a node's taints: it may not create or delete a node" },
          { expression: whenUpdating(`has(oldObject.metadata.labels) && '${label.key}' in oldObject.metadata.labels && oldObject.metadata.labels['${label.key}'] == '${label.value}'`), message: `the control layer's account may change only a node that carries the label ${label.key}=${label.value} (a platform machine)` },
          { expression: whenUpdating(NODE_SPEC_FIELDS.map((f) => `(${unchanged(`spec.${f}`)})`).join(' && ')), message: "the control layer's account may change a node's taints only, not any other field of its spec (it may not cordon a node)" },
          { expression: whenUpdating('variables.otherOldTaints == variables.otherNewTaints'), message: `the control layer's account may change only the taint ${dead.key}, not another taint of the node` },
          { expression: whenUpdating(`size(variables.deadTaints) <= 1 && variables.deadTaints.all(t, has(t.value) && t.value == '${dead.value}' && t.effect == '${dead.effect}')`), message: `the control layer's account may put the taint ${dead.key} on a node once, with the value ${dead.value} and the effect ${dead.effect}` },
          { expression: whenUpdating(unchanged('metadata.labels')), message: "the control layer's account may change a node's taints only, not its labels" },
          { expression: whenUpdating(unchanged('metadata.annotations')), message: "the control layer's account may change a node's taints only, not its annotations" },
          { expression: whenUpdating(unchanged('metadata.finalizers')), message: "the control layer's account may change a node's taints only, not its finalizers" },
          { expression: whenUpdating(unchanged('metadata.ownerReferences')), message: "the control layer's account may change a node's taints only, not its owner references" },
        ],
      },
    },
    binding(NODE_POLICY),
    {
      apiVersion: 'admissionregistration.k8s.io/v1', kind: 'ValidatingAdmissionPolicy', metadata: meta(r, STATEFULSET_POLICY),
      spec: {
        failurePolicy: 'Fail',
        matchConstraints: { resourceRules: [{ apiGroups: ['apps'], apiVersions: ['v1'], operations: ['CREATE', 'UPDATE'], resources: ['statefulsets'] }] },
        matchConditions: byControl,
        validations: [
          { expression: `object.metadata.namespace == '${n.namespace}'`, message: `the control layer's account may make a StatefulSet only in ${n.namespace} (a safekeeper)` },
          { expression: containers(`c.image in [${storageImages.map((i) => `'${i}'`).join(', ')}]`), message: "the control layer's account may make a StatefulSet only of the platform's storage image (the release's, or the one before it while an upgrade is under way)" },
          { expression: `${falseOrUnset(`${pod}.hostNetwork`)} && ${falseOrUnset(`${pod}.hostPID`)} && ${falseOrUnset(`${pod}.hostIPC`)}`, message: "the control layer's account may not make a StatefulSet that uses the host's network, PID or IPC namespace" },
          { expression: containers(`(!has(c.securityContext) || ${falseOrUnset('c.securityContext.privileged')})`), message: "the control layer's account may not make a StatefulSet with a privileged container" },
          { expression: containers('(!has(c.securityContext) || !has(c.securityContext.capabilities) || !has(c.securityContext.capabilities.add) || size(c.securityContext.capabilities.add) == 0)'), message: "the control layer's account may not make a StatefulSet that adds Linux capabilities" },
          { expression: `(!has(${pod}.volumes) || ${pod}.volumes.all(v, has(v.hostPath) || has(v.secret) || has(v.emptyDir) || has(v.configMap) || has(v.projected)))`, message: "the control layer's account may mount a hostPath, secret, emptyDir, configMap or projected volume only (no network or inline CSI volume)" },
          { expression: containers('(!has(c.ports) || c.ports.all(p, !has(p.hostPort) || p.hostPort == 0))'), message: "the control layer's account may not make a StatefulSet that opens a host port" },
          { expression: `(!has(${pod}.serviceAccountName) || ${pod}.serviceAccountName == 'default')`, message: "the control layer's account may make a StatefulSet that runs as the default account only" },
          { expression: `(!has(${pod}.securityContext) || !has(${pod}.securityContext.seccompProfile) || ${pod}.securityContext.seccompProfile.type != 'Unconfined') && ${containers("(!has(c.securityContext) || !has(c.securityContext.seccompProfile) || c.securityContext.seccompProfile.type != 'Unconfined')")}`, message: "the control layer's account may not make a StatefulSet with an unconfined seccomp profile" },
          { expression: `(!has(${pod}.volumes) || ${pod}.volumes.all(v, !has(v.hostPath) || (v.hostPath.path == '${skVolume}' && has(v.hostPath.type) && v.hostPath.type in ${skVolumeTypes})))`, message: `the control layer's account may mount a host path only on ${skVolume}` },
        ],
      },
    },
    binding(STATEFULSET_POLICY),
    {
      apiVersion: 'admissionregistration.k8s.io/v1', kind: 'ValidatingAdmissionPolicy', metadata: meta(r, SERVICE_POLICY),
      spec: {
        failurePolicy: 'Fail',
        matchConstraints: { resourceRules: [{ apiGroups: [''], apiVersions: ['v1'], operations: ['CREATE', 'UPDATE'], resources: ['services'] }] },
        matchConditions: byControl,
        variables: [{ name: 'type', expression: "has(object.spec.type) ? object.spec.type : 'ClusterIP'" }],
        validations: [
          { expression: "variables.type in ['ClusterIP', 'ExternalName']", message: "the control layer's account may make a Service of type ClusterIP or ExternalName only (not NodePort or LoadBalancer)" },
          { expression: '!has(object.spec.externalIPs) || size(object.spec.externalIPs) == 0', message: "the control layer's account may not give a Service external IPs" },
          { expression: `variables.type != 'ExternalName' || (object.metadata.namespace == '${n.dbNamespace}' && has(object.spec.externalName) && object.spec.externalName == '${front}')`, message: `the control layer's account may make an ExternalName Service only in ${n.dbNamespace}, and only to ${front}` },
          { expression: `object.metadata.namespace != '${n.dbNamespace}' || variables.type == 'ExternalName'`, message: `in ${n.dbNamespace} the control layer's account may make ExternalName Services only` },
        ],
      },
    },
    binding(SERVICE_POLICY),
    {
      apiVersion: 'admissionregistration.k8s.io/v1', kind: 'ValidatingAdmissionPolicy', metadata: meta(r, COMPUTE_POLICY),
      spec: {
        failurePolicy: 'Fail',
        matchConstraints: { resourceRules: [{ apiGroups: ['apps'], apiVersions: ['v1'], operations: ['CREATE', 'UPDATE'], resources: ['deployments'] }] },
        matchConditions: byControl,
        // a compute made on the release before keeps its image until its next start, so a change that keeps every image (a stop) is let through: only a new image is judged
        variables: [{ name: 'keepsImages', expression: `request.operation == 'UPDATE' && ${['containers', 'initContainers'].map((list) => `${imagesOf('object', list)} == ${imagesOf('oldObject', list)}`).join(' && ')}` }],
        validations: [
          { expression: `object.metadata.namespace == '${n.computeNamespace}'`, message: `the control layer's account may make a Deployment only in ${n.computeNamespace} (a database's compute)` },
          { expression: `variables.keepsImages || (${containers(`c.image in [${[...new Set(computeImages)].map((i) => `'${i}'`).join(', ')}]`)})`, message: "the control layer's account may make a Deployment only of the platform's compute images (a change that keeps a compute's images is not judged on them)" },
          { expression: `${falseOrUnset(`${pod}.hostNetwork`)} && ${falseOrUnset(`${pod}.hostPID`)} && ${falseOrUnset(`${pod}.hostIPC`)}`, message: "the control layer's account may not make a compute that uses the host's network, PID or IPC namespace" },
          { expression: containers(`(!has(c.securityContext) || ${falseOrUnset('c.securityContext.privileged')})`), message: "the control layer's account may not make a compute with a privileged container" },
          { expression: `(!has(${pod}.volumes) || ${pod}.volumes.all(v, has(v.secret) || has(v.emptyDir) || has(v.configMap)))`, message: "a compute mounts secrets, configMaps and emptyDirs only (no host path, no network volume)" },
          { expression: `(!has(${pod}.serviceAccountName) || ${pod}.serviceAccountName == 'default') && has(${pod}.automountServiceAccountToken) && ${pod}.automountServiceAccountToken == false`, message: "a compute runs as the default account, with no service account token" },
          { expression: containers('(!has(c.ports) || c.ports.all(p, !has(p.hostPort) || p.hostPort == 0))'), message: "a compute opens no host port" },
        ],
      },
    },
    binding(COMPUTE_POLICY),
    // An exec is a CONNECT: a policy sees its options (the container and the command) and the pod's name, not the pod. Which pods the
    // control layer may exec into is RBAC's: a Role the operator grants per move naming the move's own pods (moveExecGrant). This rule
    // holds the shape, with no parameter (a parameter object's copy in the API server can go stale for good: kubernetes#141015): only a
    // compute's container, only psql or the move's script. What it does not bound: psql's arguments are free, so within a granted pod the
    // account may run any SQL as the pod's local superuser while the move lasts.
    {
      apiVersion: 'admissionregistration.k8s.io/v1', kind: 'ValidatingAdmissionPolicy', metadata: meta(r, EXEC_SHAPE_POLICY),
      spec: {
        failurePolicy: 'Fail',
        matchConstraints: { resourceRules: [{ apiGroups: [''], apiVersions: ['v1'], operations: ['CONNECT'], resources: ['pods/exec', 'pods/attach'] }] },
        matchConditions: byControl,
        validations: [
          { expression: `request.namespace == '${n.computeNamespace}' && request.resource.resource == 'pods' && request.subResource == 'exec'`, message: `the control layer's account may exec only into a compute, in ${n.computeNamespace} (never attach)` },
          { expression: "object.container == 'compute'", message: "the control layer's account may exec only into a compute's container" },
          { expression: `size(object.command) > 0 && (object.command[0] == 'psql' || (size(object.command) > 1 && object.command[0] == 'bash' && object.command[1] == '${MOVE_SCRIPT_PATH}'))`, messageExpression: `'the control layer may run psql or bash ${MOVE_SCRIPT_PATH} only, not ' + (size(object.command) > 0 ? object.command[0] : 'nothing')` },
        ],
      },
    },
    binding(EXEC_SHAPE_POLICY),
  ]
}

/**
 * The Role and RoleBinding by which the control layer may exec into a move's own pods (`pods`, from moveExecPods: exactly those names),
 * in the compute namespace. The operator renders them while a Database's move needs them; what it no longer renders it removes.
 */
export function moveExecGrant(r: Resolved, database: string, pods: string[]): Manifest[] {
  if (pods.length === 0) return []
  const n = r.names
  const name = moveExecRole(database)
  return [
    // an exec over a WebSocket is a GET, so it needs get as well as create
    { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'Role', metadata: meta(r, name, n.computeNamespace), rules: [{ apiGroups: [''], resources: ['pods/exec'], resourceNames: pods, verbs: ['create', 'get'] }] },
    { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'RoleBinding', metadata: meta(r, name, n.computeNamespace), roleRef: { apiGroup: 'rbac.authorization.k8s.io', kind: 'Role', name }, subjects: [{ kind: 'ServiceAccount', name: CONTROL_ACCOUNT, namespace: n.namespace }] },
  ]
}

/** The annotation each workload carries: the release it was rendered at (what the status reports, whatever its image's name says). */
export const RELEASE_ANNOTATION = `${GROUP}/release`
/** The upgrade's piece a workload belongs to: the controller with the broker, a pageserver, the gateways, the control layer. */
const pieceOf = (m: Manifest): Piece => (m.metadata.name === 'storage-controller' || m.metadata.name === 'storage-broker' ? 'controller' : m.metadata.name === 'peat-gateway' ? 'gateways' : m.metadata.name === 'peat-control' || m.metadata.name === KEEPER_PREP_JOB ? 'control' : m.metadata.name)
const stamped = (ms: Manifest[], release: (m: Manifest) => string): Manifest[] =>
  ms.map((m) => (m.kind === 'Deployment' || m.kind === 'StatefulSet' ? { ...m, metadata: { ...m.metadata, annotations: { ...(m.metadata.annotations ?? {}), [RELEASE_ANNOTATION]: release(m) } } } : m))

/** Every object of the platform, in the order it is applied: the base first, the guards before the account they hold. */
export function render(r: Resolved, kept: Record<string, string>, at: ImagesAt = () => r.images, storageImages: string[] = [r.images.storage], earlierCompute: string[] = []): Manifest[] {
  return stamped([...base(r), ...keySecrets(r, kept), ...guards(r, [...new Set(storageImages)], [...new Set([r.images.compute[18], r.images.compute[19], at('control').compute[18], at('control').compute[19], ...earlierCompute])]), ...storage(r, at), ...keeperPrep(r, at('control').storage), ...control(r, at('control')), ...gateways(r, at('gateways'))], (m) => at(pieceOf(m)).release)
}

export { SAFEKEEPER_RESOURCES }
