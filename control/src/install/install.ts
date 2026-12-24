// The install file: what a user applies once (`kubectl apply --server-side -f peat.yaml`) before declaring a Platform. It holds Peat's two
// object kinds, the storage controller's record kinds (when records are kept in Kubernetes), the operator's namespace, its account and
// what that account may do, and the operator's Deployment, which runs the control image of the release.
//
//   bun src/install/install.ts --image ghcr.io/zabaca/peat/control:<tag> [--out peat.yaml]
//   bun src/install/install.ts --images images.json [--image <control image>] [--out peat.yaml]
//
// `--images` takes a release's image map (images.json, which the publish job writes with each image's digest): the operator runs the
// map's control image (unless `--image` names another) and is handed the map, so a Platform of that release runs every piece it does not
// pin by digest. The publish job makes the release's own install file this way.
// The operator makes every other piece (namespaces, accounts, Roles, admission rules, the storage, the control layer, the gateways), so its
// account may make those kinds. It holds every rule it grants the pieces' accounts, so it needs neither `bind` nor `escalate`. Narrowed
// where a default install allows: it deletes no namespace; on Secrets it has get, create and patch cluster-wide (each database's login,
// in the database's own namespace) and every other right only in the platform's four namespaces (bound there by this file, `--namespaces`
// when the Platform names its own); exec only in the compute namespace, to grant it; and on admission policies only those it makes, by
// name. The guards it installs hold the control layer, the platform's piece with node rights.
// Re-applied with each release: a Platform that uses a right a release added (control.outside: patch on pods in the platform namespace) needs the
// install file of that release applied first, or the API server refuses the control layer's Role.
import { existsSync, readFileSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { crds } from '../api/crds'
import { DEFAULT_NAMES, GROUP } from '../names'
import { COMPUTE_POLICY, EXEC_SHAPE_POLICY, LEAVE_A_DEAD_MACHINE, NODE_POLICY, OPERATOR_NAMESPACE, PORTS, SERVICE_POLICY, STATEFULSET_POLICY, STATS_ACCOUNT } from '../operator/render'
import { RELEASE_IMAGES_ENV, parseReleaseImages, type ReleaseImages } from '../operator/platform'

export const OPERATOR_ACCOUNT = 'peat-operator'
export const OPERATOR_EXEC_POLICY = 'peat-operator-runs-no-exec'
const RECORDS_CRDS = join(import.meta.dir, '../../../storage_controller/kubernetes/crds.yaml')
const labels = { 'app.kubernetes.io/name': 'peat', 'app.kubernetes.io/component': 'operator' }
const ALL = ['get', 'list', 'watch', 'create', 'update', 'patch', 'delete']

/** The storage controller's record kinds, from the controller's own contract (storage_controller/kubernetes/crds.yaml), when it is in the tree. */
export function recordsCrds(path = RECORDS_CRDS): Record<string, unknown>[] {
  if (!existsSync(path)) return []
  const docs = readFileSync(path, 'utf8').split(/^---\s*$/m).map((d) => Bun.YAML.parse(d) as any).filter((d) => d && d.kind === 'CustomResourceDefinition')
  return docs
}

/** The platform's four namespaces, as the Platform will name them (the defaults unless the install says otherwise). */
export interface InstallNamespaces { platform: string; computes: string; gateways: string; databases: string }
export const DEFAULT_INSTALL_NAMESPACES: InstallNamespaces = { platform: DEFAULT_NAMES.namespace, computes: DEFAULT_NAMES.computeNamespace, gateways: DEFAULT_NAMES.gatewayNamespace, databases: DEFAULT_NAMES.dbNamespace }
/** The admission policies the operator makes (the guards it renders), and those an earlier release made that it removes: the only ones it may change. */
export const OPERATOR_POLICIES = [NODE_POLICY, STATEFULSET_POLICY, SERVICE_POLICY, COMPUTE_POLICY, EXEC_SHAPE_POLICY, 'peat-control-exec-only-for-a-move']
export const SECRETS_ROLE = 'peat-operator-secrets'
export const EXEC_ROLE = 'peat-operator-exec'
export const STATS_TOKEN_ROLE = 'peat-operator-stats-token'
export const POD_PATCH_ROLE = 'peat-operator-pod-patch'

/** The address ranges the operator may reach the API server at: any, on its usual ports, unless the install names them (--api-server). */
export const ANY_API_SERVER = ['0.0.0.0/0']
export const ENDPOINT_ROLE = 'peat-operator-api-endpoint'

export function installManifests(image: string, ns: InstallNamespaces = DEFAULT_INSTALL_NAMESPACES, map?: ReleaseImages, opts: { apiServer?: string[] } = {}): Record<string, unknown>[] {
  const meta = (name: string, namespace?: string) => ({ name, ...(namespace ? { namespace } : {}), labels })
  const subject = { kind: 'ServiceAccount', name: OPERATOR_ACCOUNT, namespace: OPERATOR_NAMESPACE }
  const platformNamespaces = [ns.platform, ns.computes, ns.gateways, ns.databases]
  return [
    ...crds(),
    ...recordsCrds(),
    { apiVersion: 'v1', kind: 'Namespace', metadata: { ...meta(OPERATOR_NAMESPACE), labels: { ...labels, 'pod-security.kubernetes.io/enforce': 'restricted' } } },
    { apiVersion: 'v1', kind: 'ServiceAccount', metadata: meta(OPERATOR_ACCOUNT, OPERATOR_NAMESPACE) },
    {
      apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'ClusterRole', metadata: meta(OPERATOR_ACCOUNT),
      rules: [
        { apiGroups: [GROUP], resources: ['platforms', 'databases'], verbs: ALL },
        { apiGroups: [GROUP], resources: ['platforms/status', 'databases/status'], verbs: ['get', 'update', 'patch'] },
        { apiGroups: [`storagecontroller.${GROUP}`], resources: ['*'], verbs: ALL },
        // namespaces: made, never deleted (what is in one may not be the platform's)
        { apiGroups: [''], resources: ['namespaces'], verbs: ['get', 'list', 'watch', 'create', 'update', 'patch'] },
        { apiGroups: [''], resources: ['configmaps', 'services', 'serviceaccounts'], verbs: ALL },
        // Secrets anywhere: read, made and patched only (each database's login, published in its own namespace and removed with it by its
        // owner reference); every other right on Secrets is a Role's in the platform's own namespaces (below)
        { apiGroups: [''], resources: ['secrets'], verbs: ['get', 'create', 'patch'] },
        // pods: read, and deleted (an upgrade restarts a pageserver by deleting its pod); the operator makes none and patches none (patch is held in the platform namespace alone, below). patch on nodes: the control layer's grant, held so it can be given
        { apiGroups: [''], resources: ['pods'], verbs: ['get', 'list', 'watch', 'delete'] },
        { apiGroups: [''], resources: ['nodes'], verbs: ['get', 'list', 'watch', 'patch'] },
        // a node's stats, as its kubelet gives them: held so that it can be given to the account peat-stats (what the control layer shows a kubelet)
        { apiGroups: [''], resources: ['nodes/stats'], verbs: ['get'] },
        // an event on a Database (the control layer's, when a rollover fails or stops): held so that it can be given
        { apiGroups: [''], resources: ['events'], verbs: ['create'] },
        // a disruption budget on each awake compute, so that a drain waits for its rollover (the control layer's grant, held so it can be given); an event on the Platform, when every automatic rollover stops.
        // And the budgets the operator makes itself (safekeepers, pageservers, control layer, gateways) by server-side apply (so it also patches and updates).
        { apiGroups: ['policy'], resources: ['poddisruptionbudgets'], verbs: ['get', 'list', 'create', 'update', 'patch', 'delete'] },
        { apiGroups: ['apps'], resources: ['deployments', 'statefulsets'], verbs: ALL },
        { apiGroups: ['batch'], resources: ['jobs'], verbs: ALL },
        { apiGroups: ['networking.k8s.io'], resources: ['networkpolicies'], verbs: ALL },
        { apiGroups: ['coordination.k8s.io'], resources: ['leases'], verbs: ALL },
        { apiGroups: ['cert-manager.io'], resources: ['certificates'], verbs: ALL },
        // the issuer a Platform names (certificates.issuer), read to say when it is not there
        { apiGroups: ['cert-manager.io'], resources: ['issuers', 'clusterissuers'], verbs: ['get'] },
        { apiGroups: ['rbac.authorization.k8s.io'], resources: ['roles', 'rolebindings', 'clusterroles', 'clusterrolebindings'], verbs: ALL },
        // admission policies: made (a create cannot name its object), then read, changed and removed only by the names of its own
        { apiGroups: ['admissionregistration.k8s.io'], resources: ['validatingadmissionpolicies', 'validatingadmissionpolicybindings'], verbs: ['create'] },
        { apiGroups: ['admissionregistration.k8s.io'], resources: ['validatingadmissionpolicies', 'validatingadmissionpolicybindings'], resourceNames: OPERATOR_POLICIES, verbs: ['get', 'update', 'patch', 'delete'] },
      ],
    },
    // the platform's namespaces, made here so that the operator's rights in them can be bound before its first pass (it then labels them)
    ...platformNamespaces.map((n) => ({ apiVersion: 'v1', kind: 'Namespace', metadata: meta(n) })),
    // every right on Secrets, in the platform's own namespaces only: its keys, the pieces' credentials, and what it grants the control layer
    { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'ClusterRole', metadata: meta(SECRETS_ROLE), rules: [{ apiGroups: [''], resources: ['secrets'], verbs: ALL }] },
    ...platformNamespaces.map((n) => ({ apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'RoleBinding', metadata: meta(SECRETS_ROLE, n), roleRef: { apiGroup: 'rbac.authorization.k8s.io', kind: 'ClusterRole', name: SECRETS_ROLE }, subjects: [subject] })),
    // a token of the account peat-stats, in the platform namespace only: held so that the control layer can be granted exactly that (it shows
    // a kubelet that token, never its own); no other account's token, in no other namespace
    { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'ClusterRole', metadata: meta(STATS_TOKEN_ROLE), rules: [{ apiGroups: [''], resources: ['serviceaccounts/token'], resourceNames: [STATS_ACCOUNT], verbs: ['create'] }] },
    { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'RoleBinding', metadata: meta(STATS_TOKEN_ROLE, ns.platform), roleRef: { apiGroup: 'rbac.authorization.k8s.io', kind: 'ClusterRole', name: STATS_TOKEN_ROLE }, subjects: [subject] },
    // patch on pods, in the platform namespace only: held so that the control layer can be given it there (control.outside: the acting pod labels
    // itself, which the Service of the control layer selects by). The operator patches no pod: its own pod rule (above) has no patch, as the API
    // server refuses a grant of a right the granter does not hold, and this is the narrowest place to hold it.
    { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'ClusterRole', metadata: meta(POD_PATCH_ROLE), rules: [{ apiGroups: [''], resources: ['pods'], verbs: ['patch'] }] },
    { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'RoleBinding', metadata: meta(POD_PATCH_ROLE, ns.platform), roleRef: { apiGroup: 'rbac.authorization.k8s.io', kind: 'ClusterRole', name: POD_PATCH_ROLE }, subjects: [subject] },
    // exec, in the compute namespace only: held so that a move's grant to the control layer can be given; the operator runs none (below).
    // And the resize of a pod there, held for the same reason: the control layer changes a running compute's memory, the operator none.
    { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'ClusterRole', metadata: meta(EXEC_ROLE), rules: [{ apiGroups: [''], resources: ['pods/exec'], verbs: ['create', 'get'] }, { apiGroups: [''], resources: ['pods/resize'], verbs: ['patch'] }] },
    { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'RoleBinding', metadata: meta(EXEC_ROLE, ns.computes), roleRef: { apiGroup: 'rbac.authorization.k8s.io', kind: 'ClusterRole', name: EXEC_ROLE }, subjects: [subject] },
    { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'ClusterRoleBinding', metadata: meta(OPERATOR_ACCOUNT), roleRef: { apiGroup: 'rbac.authorization.k8s.io', kind: 'ClusterRole', name: OPERATOR_ACCOUNT }, subjects: [{ kind: 'ServiceAccount', name: OPERATOR_ACCOUNT, namespace: OPERATOR_NAMESPACE }] },
    // The operator holds exec only to grant it to the control layer (the API server refuses a grant of a right the granter does not hold,
    // and does not look at admission rules), and runs none: this rule refuses every exec and attach by its account, in any namespace.
    {
      apiVersion: 'admissionregistration.k8s.io/v1', kind: 'ValidatingAdmissionPolicy', metadata: meta(OPERATOR_EXEC_POLICY),
      spec: {
        failurePolicy: 'Fail',
        matchConstraints: { resourceRules: [{ apiGroups: [''], apiVersions: ['v1'], operations: ['CONNECT'], resources: ['pods/exec', 'pods/attach'] }] },
        matchConditions: [{ name: 'by-the-operator', expression: `request.userInfo.username == 'system:serviceaccount:${OPERATOR_NAMESPACE}:${OPERATOR_ACCOUNT}'` }],
        validations: [{ expression: 'false', message: "the operator's account runs no exec and attaches to no pod: it holds pods/exec only to grant it to the control layer" }],
      },
    },
    { apiVersion: 'admissionregistration.k8s.io/v1', kind: 'ValidatingAdmissionPolicyBinding', metadata: meta(OPERATOR_EXEC_POLICY), spec: { policyName: OPERATOR_EXEC_POLICY, validationActions: ['Deny'] } },
    // the API server's own endpoint, read by name only, for the pieces' way out to it (the EndpointSlice kubernetes in default)
    { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'Role', metadata: meta(ENDPOINT_ROLE, 'default'), rules: [{ apiGroups: ['discovery.k8s.io'], resources: ['endpointslices'], resourceNames: ['kubernetes'], verbs: ['get'] }] },
    { apiVersion: 'rbac.authorization.k8s.io/v1', kind: 'RoleBinding', metadata: meta(ENDPOINT_ROLE, 'default'), roleRef: { apiGroup: 'rbac.authorization.k8s.io', kind: 'Role', name: ENDPOINT_ROLE }, subjects: [subject] },
    // the operator's namespace takes nothing and sends nothing but what the operator needs: in, its metrics and health (8081); out, DNS, the
    // API server (any address on 443 and 6443, or --api-server), and the platform's pieces it reads (the storage controller, the pageservers',
    // the safekeepers' and the control layer's APIs). Its way out to the store is the operator's own rule (peat-operator-store), made from
    // the Platform, which alone names the store.
    { apiVersion: 'networking.k8s.io/v1', kind: 'NetworkPolicy', metadata: meta('default-deny', OPERATOR_NAMESPACE), spec: { podSelector: {}, policyTypes: ['Ingress', 'Egress'] } },
    {
      apiVersion: 'networking.k8s.io/v1', kind: 'NetworkPolicy', metadata: meta(OPERATOR_ACCOUNT, OPERATOR_NAMESPACE),
      spec: {
        podSelector: { matchLabels: { app: 'peat-operator' } }, policyTypes: ['Ingress', 'Egress'],
        ingress: [{ ports: [{ protocol: 'TCP', port: 8081 }] }],
        egress: [
          { to: [{ namespaceSelector: { matchLabels: { 'kubernetes.io/metadata.name': 'kube-system' } }, podSelector: { matchLabels: { 'k8s-app': 'kube-dns' } } }], ports: [{ protocol: 'UDP', port: 53 }, { protocol: 'TCP', port: 53 }] },
          { to: (opts.apiServer ?? ANY_API_SERVER).map((cidr) => ({ ipBlock: { cidr } })), ports: [{ protocol: 'TCP', port: 443 }, { protocol: 'TCP', port: 6443 }] },
          ...([['storage-controller', PORTS.controller], ['pageserver', PORTS.pageserverHttp], ['safekeeper', PORTS.safekeeperHttp], ['peat-control', PORTS.control]] as const).map(([app, port]) => ({
            to: [{ namespaceSelector: { matchLabels: { 'kubernetes.io/metadata.name': ns.platform } }, podSelector: { matchLabels: { app } } }], ports: [{ protocol: 'TCP', port }],
          })),
        ],
      },
    },
    {
      apiVersion: 'apps/v1', kind: 'Deployment', metadata: meta(OPERATOR_ACCOUNT, OPERATOR_NAMESPACE),
      spec: {
        replicas: 1, strategy: { type: 'Recreate' }, selector: { matchLabels: { app: 'peat-operator' } },
        template: { metadata: { labels: { app: 'peat-operator' } }, spec: {
          serviceAccountName: OPERATOR_ACCOUNT, enableServiceLinks: false,
          // Kubernetes adds a 300 s toleration of an unreachable or not-ready machine to a pod: the operator that was on a machine that is lost would leave
          // the platform without one for five minutes. Left after 5 s, as the platform's own pieces are; two operators are never both acting (the Lease, lease.ts).
          tolerations: LEAVE_A_DEAD_MACHINE,
          securityContext: { runAsNonRoot: true, runAsUser: 1000, runAsGroup: 1000, seccompProfile: { type: 'RuntimeDefault' } },
          containers: [{
            name: 'operator', image, args: ['operator'],
            env: [{ name: 'POD_NAME', valueFrom: { fieldRef: { fieldPath: 'metadata.name' } } }, { name: 'HOME', value: '/tmp' }, ...(map ? [{ name: RELEASE_IMAGES_ENV, value: JSON.stringify(map) }] : [])],
            ports: [{ name: 'metrics', containerPort: 8081 }],
            resources: { requests: { cpu: '20m', memory: '64Mi' }, limits: { memory: '512Mi' } },
            securityContext: { allowPrivilegeEscalation: false, readOnlyRootFilesystem: true, capabilities: { drop: ['ALL'] } },
            readinessProbe: { httpGet: { path: '/healthz', port: 8081 }, periodSeconds: 5 },
            volumeMounts: [{ name: 'tmp', mountPath: '/tmp' }],
          }],
          volumes: [{ name: 'tmp', emptyDir: { sizeLimit: '16Mi' } }],
        } },
      },
    },
  ]
}

export const toYaml = (docs: Record<string, unknown>[]): string => docs.map((d) => `---\n${Bun.YAML.stringify(d, null, 2)}`).join('\n') + '\n'

if (import.meta.main) {
  const arg = (name: string) => { const i = process.argv.indexOf(name); return i > 0 ? process.argv[i + 1] : undefined }
  const mapFile = arg('--images')
  let map: ReleaseImages | undefined
  try { map = mapFile ? parseReleaseImages(readFileSync(mapFile, 'utf8')) : undefined } catch (e) { console.error(`${mapFile}: ${String(e)}`); process.exit(2) }
  const image = arg('--image') ?? map?.control
  if (!image) { console.error('usage: install.ts --image <control image> [--images <image map>] [--namespaces <platform>,<computes>,<gateways>,<databases>] [--api-server <cidr>,...] [--out <file>] (or --images naming a control image)'); process.exit(2) }
  // the Platform's namespaces, when it names its own (its spec.namespaces): the operator's rights on Secrets and exec are bound in them
  const given = arg('--namespaces')?.split(',')
  if (given && given.length !== 4) { console.error('--namespaces is four names: <platform>,<computes>,<gateways>,<databases>'); process.exit(2) }
  const ns = given ? { platform: given[0]!, computes: given[1]!, gateways: given[2]!, databases: given[3]! } : DEFAULT_INSTALL_NAMESPACES
  // where the operator reaches the API server, when the install names it (its endpoint's addresses as CIDRs): any address otherwise
  const apiServer = arg('--api-server')?.split(',').filter(Boolean)
  if (apiServer && !apiServer.every((c) => /^[0-9a-fA-F:.]+\/\d{1,3}$/.test(c))) { console.error('--api-server is CIDRs, comma separated, as 192.0.2.10/32,192.0.2.11/32'); process.exit(2) }
  const text = `# Peat's install file${map ? ` for release ${map.release}` : ''}. Apply it once, then declare a Platform (see control/examples/).\n${toYaml(installManifests(image, ns, map, { ...(apiServer ? { apiServer } : {}) }))}`
  const out = arg('--out')
  if (out) writeFileSync(out, text)
  else process.stdout.write(text)
}
