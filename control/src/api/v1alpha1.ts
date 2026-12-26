// Peat's two object kinds, `Platform` and `Database`, in the API group `peat.zabaca.com`, version `v1alpha1`: their fields, what each
// means and its default. This file is the one definition: the install file's CustomResourceDefinitions are rendered from it (crds.ts),
// `kubectl explain platform.spec` prints its descriptions, and the operator, the control layer and the command read objects through its
// types. Field names follow Kubernetes's conventions (camelCase; a Secret named by `...Secret`; durations as strings).
import { GROUP, VERSION } from '../names'
import { DEFAULT_UPLOAD_CONCURRENCY, type UploadLimits } from '../storage-spec'
import type { Window } from '../quiet-hours'
import { bool, duration, int, list, map, obj, rules, str, type Schema } from './schema'

export { GROUP, VERSION }
/** An IPv4 or IPv6 range, a.b.c.d/n or x:y::z/n. */
const CIDR = '^((((25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])\\.){3}(25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])/([0-9]|[12][0-9]|3[0-2]))|([0-9a-fA-F:]*:[0-9a-fA-F:.]*/([0-9]|[1-9][0-9]|1[01][0-9]|12[0-8])))$'
export const API_VERSION = `${GROUP}/${VERSION}`
export const PG_VERSIONS = [18, 19] as const
export type PgVersion = (typeof PG_VERSIONS)[number]

// ---- shared shapes

/** A size as a Kubernetes quantity of bytes (1Gi, 512Mi, 2G): what usage.ts's quantityBytes reads. */
const QUANTITY = '^[0-9]+(\\.[0-9]+)?(Ki|Mi|Gi|Ti|k|M|G|T)?$'
/** What a /dev/shm size may be: a percentage of the memory limit (1% to 100%) or a quantity (usage.ts: SHM_SETTING, the same rule). */
const SHM_PATTERN = '^((100|[1-9][0-9]?)%|[0-9]+(\\.[0-9]+)?(Ki|Mi|Gi|Ti|k|M|G|T)?)$'

const memory = (what: string, request: string, limit: string, rule = ''): Schema =>
  obj(`The memory ${what} asks for and may use.${rule}`, {
    request: str('What the pod asks for (a Kubernetes quantity).', { default: request, pattern: QUANTITY }),
    limit: str('What it may use before it is killed.', { default: limit, pattern: QUANTITY }),
  }, { default: { request, limit } })
const label = (description: string, def?: { key: string; value: string }): Schema =>
  obj(description, { key: str('The label key.'), value: str('The label value.') }, { required: ['key', 'value'], ...(def ? { default: def } : {}) })
const taint = (description: string): Schema =>
  obj(description, { key: str('The taint key.'), value: str('The taint value.'), effect: str('The taint effect.', { enum: ['NoSchedule', 'PreferNoSchedule', 'NoExecute'] }) }, { required: ['key', 'effect'] })
const tolerations: Schema = list('Tolerations, as a pod spec carries them.', { type: 'object', 'x-kubernetes-preserve-unknown-fields': true })
const storage = (what: string, defPath: string): Schema =>
  obj(`Where ${what} keep their data on their machine: a host directory (the default) or a volume of a storage class.`, {
    hostPath: obj('A directory on the machine.', {
      path: str('The directory.', { default: defPath }),
      create: bool('Make the directory when it is missing. False (the default) fails the pod instead, so a volume that did not provision never fills the system disk.', { default: false }),
    }),
    storageClass: obj('A PersistentVolumeClaim per piece, of this storage class.', { name: str('The storage class.'), size: str('The size of each volume (a Kubernetes quantity).') }, { required: ['name', 'size'] }),
  }, { default: { hostPath: { path: defPath, create: false } } })
/** The store's endpoint, region, buckets and prefixes are written into the pieces' settings inside quotes (a TOML literal string, and the
 * safekeeper's in a shell's double quotes): a quote, a newline, `$`, a backtick or a backslash would end or change them, so none is taken. */
const storeText: Partial<Schema> = { pattern: String.raw`^[^'"$\x60\\\n\r]*$` }
const store = (what: string): Schema =>
  obj(`The bucket ${what} use, when it is not the platform's one bucket.`, {
    bucket: str('The bucket.', storeText),
    credentialsSecret: str('A Secret in the platform namespace holding AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY for this bucket.'),
    prefix: str("The folder of the bucket this piece writes under; default the piece's own name.", storeText),
  }, { required: ['bucket', 'credentialsSecret'] })
const windows = (description: string): Schema =>
  list(description, obj('A window: a start and an end on the clock of a time zone, on the days listed (every day when none are). An end at or before the start runs past midnight.', {
    start: str('HH:MM, 24-hour.', { pattern: '^([01][0-9]|2[0-3]):[0-5][0-9]$' }),
    end: str('HH:MM, 24-hour.', { pattern: '^([01][0-9]|2[0-3]):[0-5][0-9]$' }),
    timeZone: str('An IANA time zone; UTC when absent.'),
    days: list('The days the window starts on.', str('A day.', { enum: ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'] })),
  }, { required: ['start', 'end'] }), { default: [] })
const condition: Schema = obj('A condition, as Kubernetes objects report them.', {
  type: str('What the condition is about.'),
  status: str('True, False or Unknown.', { enum: ['True', 'False', 'Unknown'] }),
  reason: str('A one-word reason.'),
  message: str('What a person reads.'),
  lastTransitionTime: str('When the status last changed.', { format: 'date-time' }),
  observedGeneration: int('The generation the condition was set from.'),
}, { required: ['type', 'status'] })

// ---- Platform

const imagesSchema = (description: string): Schema => obj(description, {
  release: str('The release these images are.'),
  storage: str('The storage image.'), control: str('The control image.'),
  compute: obj('The compute image of each Postgres version.', { '18': str('Postgres 18.'), '19': str('Postgres 19.') }),
})

export const DATABASE_NAME = '^[a-z][a-z0-9-]{0,30}$'

export const platformSpec: Schema = obj('One Peat platform: its storage, its control layer, its gateways and how its databases run. One per cluster.', {
  release: str('The Peat release every piece runs: a release tag (release-...) or a commit of Peat main. Changing it upgrades the platform in the safe order; setting the earlier one back takes back what had moved.'),
  images: obj('The images, when they are not the release\'s own from the registry (an install that pins images by digest names them here).', {
    registry: str('Where the release\'s images are.', { default: 'ghcr.io/zabaca/peat' }),
    storage: str('The storage image (pageserver, safekeeper, storage controller, broker).'),
    control: str('The control image (the operator, the control layer and the gateways).'),
    compute: obj('The compute image of each Postgres version.', { '18': str('Postgres 18.'), '19': str('Postgres 19.') }),
  }, { default: { registry: 'ghcr.io/zabaca/peat' } }),
  namespaces: obj('The namespaces the platform uses (the status records them). They cannot change once the platform is made (its pieces and its data live in them), and none may be a namespace of the cluster\'s own.', {
    platform: str('The storage, the control layer and its records.', { default: 'peat' }),
    computes: str("The databases' computes.", { default: 'peat-compute' }),
    gateways: str('The gateways and the front door.', { default: 'peat-gateway' }),
    databases: str("Each database's name inside the cluster (an ExternalName Service per database), and the ConfigMap peat-ca: the authority's public certificate (ca.crt), which every namespace that holds a Database also gets.", { default: 'peat-db' }),
  }, { default: { platform: 'peat', computes: 'peat-compute', gateways: 'peat-gateway', databases: 'peat-db' }, ...rules(
    ['self == oldSelf', 'the namespaces cannot change: the platform\'s pieces and its data live in them'],
    ["[self.platform, self.computes, self.gateways, self.databases].all(n, n != 'default' && n != 'peat-system' && !n.startsWith('kube-'))", "a namespace of the platform may not be default, the operator's peat-system or one of the kube- namespaces"],
  ) }),
  machines: obj('The machines the platform runs on.', {
    label: label('The label that marks them: the operator places every piece on these and the control layer probes and taints these and no other.', { key: `${GROUP}/machine`, value: 'true' }),
    taint: taint('A taint the machines carry, which every piece tolerates (none: the machines are shared with other work).'),
    deadTaint: taint('The taint the control layer puts on a machine it has declared dead.'),
    unreachablePatience: str("How long a piece of the platform waits when Kubernetes loses sight of its machine (a link that drops, a machine that stops answering: the node is marked unreachable or not ready) before the cluster removes the pod. unlimited: for as long as it lasts, with no time limit, which is right where a piece has nowhere else to run: a machine whose link was cut but which never stopped keeps every piece and database it ran, where a removal would end each one and start it cold when the link came back. short: the pieces that are made again on another machine (the computes, the gateways and the control layer) leave after 5 s, so that a lost machine is replaced at once; the pieces pinned to a machine (the pageservers, the safekeepers, the storage controller and the broker) keep the 300 s Kubernetes gives every pod. Default: unlimited with spread none (one machine: there is nowhere else), short otherwise. Under unlimited on several machines Kubernetes no longer removes a pod from a machine it lost sight of: the control layer's own replacement of a machine it declares dead (deadTaint) still moves the computes and the pieces made again, but a pinned piece waits for its machine. A toleration of these taints with tolerationSeconds in controller.outside.tolerations, control.outside.tolerations or safekeepers.outside.tolerations still wins (Kubernetes keeps the shortest matching one). A change reaches every piece when it is next restarted: the platform's upgrade restarts them in its order, and a running compute is replaced by a warm rollover (guide/rollover.md) like one made from other settings.", { enum: ['unlimited', 'short'] }),
  }, { default: { label: { key: `${GROUP}/machine`, value: 'true' } } }),
  spread: str('machines (the default): keepers on distinct zones, the controller never beside a pageserver, and a placement that breaks these is refused. none: a one-machine trial in which every piece may share a machine; the status says the platform survives no machine\'s loss.', { enum: ['machines', 'none'], default: 'machines' }),
  objectStore: obj('The S3-compatible store that holds the data. One bucket and one Secret serve every piece (each under a folder of its own), unless a piece is given its own.', {
    endpoint: str('The store\'s URL.', storeText),
    region: str('The region of its buckets.', { default: 'us-east-1', ...storeText }),
    bucket: str('The one bucket.', storeText),
    credentialsSecret: str('A Secret in the platform namespace holding AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY.'),
    pageservers: store('the pageservers'),
    safekeepers: store('the safekeepers'),
    records: store("the copy of the storage controller's records"),
    egressExcept: list("The address ranges the pieces' way out to the store leaves out, as CIDRs (IPv4). Default: when the endpoint is a public host, the private ranges (10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16, 169.254.0.0/16, 100.64.0.0/10), so a piece on a machine of a home or office network cannot reach that network's devices on the store's port; when it is a cluster Service, a single-label or private name, or a private address, none, so an in-cluster or private-network store keeps working. [] leaves none out.", str('A CIDR, a.b.c.d/n.', { pattern: '^((25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])\\.){3}(25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])/([0-9]|[12][0-9]|3[0-2])$' })),
    ca: obj("A certificate authority the store's certificate is signed by, when it is a private one (a store inside the cluster or on the local network that serves its own TLS). The certificate is kept in a ConfigMap in the platform namespace; every piece that reaches the store (the pageservers, the safekeepers, the storage controller, the control layer and the operator's own bucket check) trusts it in addition to the public authorities. Changing the ConfigMap's content is not noticed: set the field to a ConfigMap of another name to change it, and, like any change of the store, only while the platform is stopped.", {
      configMap: str('A ConfigMap in the platform namespace.', { pattern: '^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$', maxLength: 253 }),
      key: str('The entry of the ConfigMap that holds the certificate (PEM; more than one in a file is fine).', { default: 'ca.crt', pattern: '^[-._a-zA-Z0-9]+$', maxLength: 253 }),
    }, { required: ['configMap'] }),
    concurrency: int("The most requests to the store that each pageserver, each safekeeper and the storage controller has in flight at once, reads included; the rest wait their turn. Not set (the default): each piece's own limit, 100 (Neon's). A store shared with other work, or small, is spared by a lower one. The writes alone are held by `uploads.concurrency`, which applies besides this.", { minimum: 1, maximum: 1000 }),
    uploads: obj("How the pageservers and the safekeepers send to the store. A link slower than the data written to it (a home or office uplink, shared with other work) is the case this is for: an upload that fails starts over from its first byte, and the uploads running together share the link, so a link given too many at once gives each so little that none finishes before something ends it (a timer, a router), and what was sent is lost each time. Both limits are of each pageserver and each safekeeper on its own, not of the platform: a pageserver and the one safekeeper that is sending a database's log send at the same time.", {
      concurrency: int('The most uploads (with the deletes and copies that go through the same gate) each pageserver and each safekeeper has in flight at once; the rest wait their turn. A layer is up to 128 MiB (an image layer; the newest ones reach 256 MiB when the pageserver memory limit is raised) and a segment of the log 16 MiB. Reads from the store are not held to it. With maxMbit, concurrency times 128 MiB over maxMbit must stay within the 20 minutes a request is given (1200 s), or the Platform is refused: four at once need at least 4 Mbit a second.', { minimum: 1, maximum: 100, default: DEFAULT_UPLOAD_CONCURRENCY }),
      maxMbit: int('The most megabits a second each pageserver and each safekeeper sends to the store, all its uploads together. Set it to what the link can give the platform, divided by the pieces that send at the same time (two or three), so that what else uses the link still gets through. The uploads of a piece share it, so with concurrency at once the last layer takes concurrency times 128 MiB over this rate: the Platform is refused when that is more than the 1200 s a request is given (the layer would be ended and sent again from its first byte). Not set (the default): an upload sends as fast as the link lets it.', { minimum: 1 }),
    }, { default: { concurrency: DEFAULT_UPLOAD_CONCURRENCY } }),
    walTrim: obj("The key the control layer reaches the safekeepers' bucket with, when it is not the safekeepers' own: its WAL trim lists and deletes the safekeepers' old WAL with it, and it writes, reads and deletes the databases' saved cache lists (`cache-state/` in the safekeepers' folder; see computes.cacheState) with it. A key that may not write there leaves the lists unsaved (a woken database starts with an empty cache, as before the lists existed) and the Secrets an earlier release kept where they are. On AWS S3 the key also needs `s3:ListBucket`: without it S3 answers 403, not 404, for an object that is not there, and no list is ever saved.", { credentialsSecret: str('A Secret holding AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY.') }, { required: ['credentialsSecret'] }),
  }, { required: ['endpoint'], ...rules(['(has(self.bucket) && has(self.credentialsSecret)) || (has(self.pageservers) && has(self.safekeepers) && has(self.records))', 'the store needs the one bucket and its credentialsSecret, or a bucket of their own for the pageservers, the safekeepers and the records']) }),
  pageservers: obj('The pageservers: where the databases\' pages are kept and served.', {
    count: int('How many; default 2, and 1 with spread none (which allows no more: two would share one machine\'s directory).', { minimum: 1, maximum: 64 }),
    machines: list('The machine of each, by node name, in order; default the operator chooses from the labelled machines.', str('A node name.')),
    zones: list('The availability zone each registers under with the storage controller, in order, for a pageserver the platform has not placed before; default `pageserver-<id>`. A zone belongs to the pageserver, not to its machine, so that it can run on another machine: the controller refuses a pageserver that registers again under another zone. Name them only for a platform made again over a store whose controller records are restored, whose pageservers were registered under the names the earlier install gave (the machine names, for an install before zones were kept); a platform that has placed a pageserver keeps the zone it has.', str('A zone name.', { pattern: '^[A-Za-z0-9][A-Za-z0-9._-]*$' })),
    memory: memory('a pageserver', '768Mi', '1536Mi', ' The pageserver\'s own settings follow the limit, so that it is not killed under load: the size of the layers it writes (a thirty-second of the limit, 48 MiB at the default, from 16 MiB to Neon\'s 256 MiB), how many wait before it merges them (4 at the default, from 2 to Neon\'s 10), at most twice that many before writes are slowed, and a page cache of a sixteenth of the limit (at most 64 MiB). One merge then holds a quarter of the limit at most. Raise the limit and they grow with it.'),
    storage: storage('the pageservers', '/var/lib/peat/pageserver'),
  }, { default: {} }),
  safekeepers: obj('The safekeepers: the write-ahead log, kept on a majority before a commit is acknowledged.', {
    count: int('Three or five.', { enum: [3, 5], default: 3 }),
    zoneLabel: str('The node label whose value is a machine\'s zone: no two members of a timeline\'s set are in one zone.', { default: 'kubernetes.io/hostname' }),
    machines: list('The machine of each of the first members, by node name, in order; default the operator chooses.', str('A node name.')),
    outside: obj('Machines outside the platform\'s that may hold one member, so a timeline\'s set does not live on the platform\'s machines alone. A member is moved there by an operator\'s call; a replacement of that member comes back to it.', {
      machines: list('The machines, by node name.', str('A node name.')),
      label: label('The label those machines carry.', { key: `${GROUP}/keeper`, value: 'true' }),
      tolerations,
    }),
    memory: memory('a safekeeper', '128Mi', '512Mi'),
    storage: storage('the safekeepers', '/var/lib/peat/safekeeper'),
  }, { default: {} }),
  controller: obj("The storage controller and the broker: where each database's data is placed, and the storage pieces' meeting point.", {
    records: str("Where the controller keeps its records: kubernetes (the default: objects in the platform namespace, copied to the store after every change) or postgres (a database you run, named below).", { enum: ['kubernetes', 'postgres'], default: 'kubernetes' }),
    postgres: obj('The Postgres the records are kept in, for records postgres.', { urlSecret: str('A Secret in the platform namespace holding the database URL.'), key: str('The key of that Secret.', { default: 'uri' }) }, { required: ['urlSecret'] }),
    machine: str('The machine of the controller and the broker, by node name, one of the platform\'s (it carries the machine label); never a pageserver\'s (spread machines); default the operator chooses. A machine named here wins over the one they ran on before (they keep nothing on it), so changing it moves them.'),
    outside: obj('A machine outside the platform\'s for the controller and the broker, for one: the machine of a control plane, say. They run there by its name and nothing else of the platform does, since it carries no machine label and no other piece is ever placed by name on it. The control layer probes it with the platform\'s machines and counts it in the rule that nothing is declared dead when half or more of the machines fail at once, so that a platform of two machines can still declare one dead; it never declares this machine dead and never taints it. Like machine, it wins over the machine they ran on before. Name the controller\'s machine here or in machine, not both.', {
      machine: str('The machine, by node name. It must exist, must not carry the machine label, and may not be a pageserver\'s.'),
      tolerations,
    }, { required: ['machine'] }),
    memory: memory('the controller', '64Mi', '256Mi'),
  }, { default: {}, ...rules(["!has(self.records) || self.records != 'postgres' || has(self.postgres)", 'records postgres needs controller.postgres: the Secret holding the database\'s URL'], ['!has(self.machine) || !has(self.outside)', 'name the controller\'s machine in machine or in outside, not both']) }),
  gateways: obj('The gateways: the one front door every database is reached through, which wakes a sleeping database when a client connects.', {
    count: int('How many, each on its own machine.', { minimum: 1, maximum: 16, default: 2 }),
    domain: str('The domain the databases are reached under from outside the cluster: a client connects to <database>.<domain> and the front door reads the name from TLS. Point its wildcard at the front door.'),
    service: obj('How the front door is exposed.', {
      type: str('The Service type.', { enum: ['ClusterIP', 'LoadBalancer', 'NodePort'], default: 'ClusterIP' }),
      annotations: map('Annotations of the Service (a load balancer\'s settings).'),
    }, { default: { type: 'ClusterIP' } }),
    memory: memory('a gateway', '64Mi', '512Mi'),
    pooler: obj("The pooled address: beside its own name, each database has a second, `<database>-pooled`, at the same front door. A client of it ends its encryption at the front door and goes through one PgBouncer in transaction mode (one in each gateway), shared by every database, so that thousands of clients share a database's connections and a warm rollover holds their transactions for the length of its switch (one to two seconds) instead of cutting them. No state survives between transactions on it (session settings, temporary tables, session locks, notifications, cursors kept across transactions): an app that needs that uses the direct name. It reaches the database `app`. A platform whose certificates come from an issuer (`certificates.issuer`) has it when `keys.caSecret` gives the issuer's certificate (the pooler checks the databases' certificates against it): the pooled names' certificates are then asked of the same issuer, one Certificate for each database, in the compute namespace.", {
      enabled: bool('True (the default): the gateways run the pooler and serve the pooled names, and the control layer makes a pooled name for each database and, in each awake database, a `peat_pool` schema, a lookup function and a `peat_pool_<database>` role (checked about once a minute as the database\'s own login). False: the gateways run no pooler, the pooled names answer as no database, and the control layer makes no pooler Secret, no pooled Service and no pooled certificate, writes nothing into any database and logs in to none for it; the pooled Services and what an earlier run wrote into databases are left for you to drop (guide/upgrading.md).', { default: true }),
      poolSize: int('The most connections the pooler keeps open to one database. Keep it below the database\'s connection limit (100 in its first memory step) with room for the clients of its direct name.', { minimum: 1, maximum: 1000, default: 20 }),
      maxClients: int('The most client connections one gateway\'s pooler takes, over every database. Each costs the gateway about 35 KB, so 10,000 of them need about 350 MB: raise `gateways.memory` with this. Each database takes about 16 KB of the limit beside them. A gateway whose memory limit holds fewer takes fewer (it says so in its log), not more than it can hold.', { minimum: 100, maximum: 100000, default: 10000 }),
      handshakeSeconds: int('How long a client of a pooled name has, from its connecting, to finish its TLS handshake and send its startup message, in seconds: 15 by default. A client that has not by then is cut, so that connections that start and stop cannot fill `maxClients`. Raise it for clients on slow or lossy networks (a phone that loses a packet at a 600 ms round trip needs several seconds).', { minimum: 1, maximum: 120, default: 15 }),
    }, { default: {} }),
    allowFrom: list("The address ranges a client outside the cluster may reach the front door from, as CIDRs. Default: all (0.0.0.0/0). A pod of the cluster may always reach it. A client's own address is seen only where the way in keeps it (a Service with externalTrafficPolicy Local, or a load balancer that does): through one that does not, every client comes from a machine's address.", str('A CIDR.', { pattern: CIDR }), { default: ['0.0.0.0/0'] }),
  }, { default: {} }),
  network: obj('How the pieces reach the cluster itself.', {
    apiServer: obj("Where the control layer and the storage controller (with records kubernetes) may reach the API server. Default: the addresses and ports of the cluster's own endpoint for it (the EndpointSlice kubernetes in default), read at every pass; given here, these instead (a cluster whose pods reach the API server through another address).", {
      addresses: list('Its addresses, as CIDRs.', str('A CIDR.', { pattern: CIDR }), { minItems: 1 }),
      ports: list('Its ports.', int('A port.', { minimum: 1, maximum: 65535 }), { minItems: 1 }),
    }, { required: ['addresses', 'ports'] }),
  }, { default: {} }),
  certificates: obj("The databases' certificates.", {
    issuer: obj('A cert-manager issuer to sign them; none (the default): the platform\'s own certificate authority signs them. With an issuer, the ConfigMap peat-ca clients verify with carries the authority keys.caSecret names, or is not published (the platform\'s own authority would sign nothing).', {
      name: str('The issuer.'), kind: str('Issuer (in the compute namespace) or ClusterIssuer.', { enum: ['Issuer', 'ClusterIssuer'], default: 'Issuer' }),
    }, { required: ['name'] }),
  }, { default: {} }),
  computes: obj('How the databases\' computes run.', {
    defaultPgVersion: int('The Postgres version of a database that names none.', { enum: [...PG_VERSIONS], default: 19 }),
    idleAfter: duration('A database with no session for this long is put to sleep (its compute removed); the next connection wakes it. A duration (30m).', { default: '30m' }),
    // (a compute's: made larger, it reaches running computes without a restart; made smaller, each takes it at its next start. guide/resizing.md)
    memory: memory('a compute', '512Mi', '1Gi'),
    scratch: str('The room for a compute\'s temporary files (sorts, index builds, spilled hashes). A Kubernetes quantity. The compute\'s write-ahead log has 2Gi of room besides, which this does not change, so a compute\'s data volume is this plus 2Gi. A query that needs more temporary files than this ends the compute (the kubelet evicts it: its connections are cut and its cache is lost). A primary key on 25 million rows (a table of 3 GB) needed about 0.5 GB when measured.', { default: '2Gi', pattern: QUANTITY }),
    shm: str("The size of a compute's /dev/shm, the memory-backed volume Postgres keeps what parallel queries and parallel index builds share in (dynamic shared memory): a percentage of the compute's memory limit (`25%`) or a Kubernetes quantity (`512Mi`). Default: half of the limit, but no more than what the limit leaves after the buffer (`shared_buffers`) and 128Mi of headroom, never under 64Mi, the container's own (a 256Mi compute gets 64Mi). It is the compute's own memory, charged to its limit, so a build that needs more than this fails with `could not resize shared memory segment ... No space left on device` (raise it, or lower `maintenance_work_mem`) instead of the kubelet ending the compute for memory. A value set here is used as it is (cut to the limit), whatever the room. The size is fixed when the compute starts, from the limit it starts with: a resize or autoscale growth of a running compute does not change it (nor does a shrink make it smaller), and the next start does. A Database's own `shm` wins over this. A change reaches a running compute when it is rolled (a stale compute is, as the guide's rollover page says).", { pattern: SHM_PATTERN }),
    cache: str('Only 0 is read: it turns the local cache off for every compute. Any other value is ignored (a compute\'s cache may be as large as its database\'s own ceiling, whatever this says: a Platform made before that held a stored default here that could not be told from a choice); computes.cacheMax is the bound an operator sets. Default: none (the cache is on).', { pattern: QUANTITY }),
    cacheMax: str('An upper bound on a compute\'s local cache, for an operator who must protect the machines\' disks: the cache is as large as its database\'s ceiling (the most of its range, or for a fixed size the top of its step), and no larger than this. 0 turns the cache off, as computes.cache 0 does. The cache is a file on the machine\'s disk that grows only as pages are cached, up to the memory the compute has; a volume of its own is made this large and costs no disk until it fills. A Kubernetes quantity in whole MiB. A change reaches a database at its next start. Default: none (no bound).', { pattern: QUANTITY }),
    cacheState: obj("What a compute's local cache holds across a sleep (guide/sleep-and-wake.md). A database woken from sleep starts with an empty cache file, so its first reads each wait for the storage. With this on, the compute saves the list of pages its cache holds (a few tens of bytes per MiB of cache, at most the hottest 16 GiB) to the control layer, which keeps it as one object in the safekeepers' bucket (under `cache-state/` in the safekeepers' folder; the cluster's own database holds none): every `saveEvery` while awake and as it is put to sleep; the next compute of the database reads those pages back from the storage in the background, once it is running, and serves while it does. Nothing waits for it: a compute is Ready as before. Only a database with a cache has one, and a rollover's new compute is warmed from the old one as before. A change reaches a database at its next start.", {
      enabled: bool('False: nothing is saved and a woken compute starts with an empty cache, as before.', { default: true }),
      saveEvery: duration('How often an awake compute saves the list, besides as it is put to sleep (a database awake for less than this is saved only then). A duration (5m), at least 10s.', { default: '5m' }),
      prewarmMax: duration('How long a compute may read its saved pages back before the rest is left: the prewarm is cancelled and the pages already read stay. A duration (2m), at least 1s.', { default: '2m' }),
    }, { default: {} }),
    steps: obj("The memory steps: a database's memory sits in one step of a fixed table, inside the least and most its owner sets, and the settings Postgres fixes when it starts come from the step (a database up to 1 GiB gets the settings every compute had before steps: a 128 MB buffer, 100 connections). Each step is `width` times as wide as the one below: up to 1 GiB, then 1 GiB to `width` GiB, and so on. The connection limit is `connectionsPerGiB` for each GiB of the step's top, cut to the database's most. A change reaches a database at its next start.", {
      width: int('How many times wider each step is than the one below: 2 (up to 1 GiB, 1 to 2, 2 to 4, 4 to 8, 8 to 16, 16 to 32, 32 to 64 GiB), or 4 for wider steps (1 to 4, 4 to 16, 16 to 64 GiB), fewer changes of step and a buffer that can fall to a sixteenth of the memory. A buffer at a quarter of memory measurably speeds reads where one at a sixteenth barely does, so the default keeps the buffer within an eighth of the memory at worst, at the cost of twice as many rollovers as a database grows. A running compute keeps the step it started in: a change here reaches a database at its next start or rollover.', { minimum: 2, maximum: 16, default: 2 }),
      bufferShare: { type: 'number', description: "The part of a step's bottom that is its buffer (Postgres's shared_buffers): a quarter by default, never below 128 MB. The buffer a filled step never gives back is then at most this share of the memory a compute holds.", minimum: 0.05, maximum: 0.5, default: 0.25 },
      connectionsPerGiB: int("The connection limit for each GiB of the step's top (or of the database's most, when that is lower), set when a compute starts: 100 by default, never below 100. A warm rollover keeps the higher limit of the compute it replaces, so it comes down only at a wake from sleep.", { minimum: 1, maximum: 1000, default: 100 }),
      maxConnections: int('The most connections any step gives.', { minimum: 100, maximum: 100000, default: 4000 }),
      requestBuffers: { type: 'number', description: 'A compute above the first step asks its machine for at least this many times its buffer, so a machine is never promised more buffers than it has memory.', minimum: 1, maximum: 8, default: 2 },
    }, { default: {} }),
    rollover: obj("The warm rollover: how an awake database's compute is replaced by one that is already running (guide/rollover.md). It starts when a person asks (`requests.rollover` of the Database), when its owner's size is above the step its compute runs in, when its memory need has stayed above the top of its step for 15 minutes (`stepUp`), and when its compute runs an older image or settings than the platform's now (inside `upgrades.restartHours` when there are some, else at once, or after `staleAfter` when that is set). It never starts inside `upgrades.quietHours` when the platform sets some, never on a machine another rollover is using, and waits for a long transaction.", {
      enabled: bool('False: no rollover starts by itself (a person may still ask for one), and a stale compute is replaced at its next sleep or by `upgrades.restartHours` as before.', { default: true }),
      longTransaction: duration('A transaction open longer than this makes the moment of the switch wait. A duration (5s).', { default: '5s' }),
      wait: duration('How long the switch waits for such a transaction to end before the rollover is put off. A duration (2m).', { default: '2m' }),
      putOff: duration('How long a put-off rollover waits before it is tried again. A duration (15m).', { default: '15m' }),
      failuresPerDay: int('Rollovers of one database that may fail in a day before it stops starting them by itself and asks a person (status.rollover says so; requests.rollover asks again).', { minimum: 1, maximum: 100, default: 3 }),
      staleAfter: duration('With no upgrades.restartHours: how long after a compute is first seen stale it is rolled. A duration; 0s (the default) rolls it as soon as it is seen, 24h waits a day.', { default: '0s' }),
      drainWait: duration('How long a drain (a machine cordoned or tainted for removal) waits for the computes on it to roll to other machines before it goes on and evicts them, cutting their sessions: each awake compute has a disruption budget that holds the drain until then. A duration (10m).', { default: '10m' }),
      stepUp: bool('True: a database whose size is left to its use (a range) and whose memory need (what its sessions hold, or the data it reads when that is more) stays above the top of its step for 15 minutes rolls over into the step it needs by itself, at most once an hour, not inside `upgrades.quietHours`. False: it takes that step at its next start. A database whose name begins `drill` is stepped whatever this says.', { default: true }),
      stepUpsPerDay: int('How many times a day one database steps up by itself: one that needs more than the top of its step after that many keeps its step until the day is over (the `next` field of its status.step says so), or until a person asks for a rollover (it takes the step it needs). It keeps a database that fills whatever memory it is given from being followed up the table for ever.', { minimum: 1, maximum: 24, default: 3 }),
      concurrency: int('How many rollovers may be under way at once across the platform when one that the platform starts by itself (a stale compute, a database that outgrew its step) is about to begin. Rollovers that fall due together start one after another, so that no standby is placed on the machine of another rollover and put off. A person\'s request, a drain, and your resize (a larger size, or one its machine cannot hold) are never held by it.', { minimum: 1, maximum: 10, default: 1 }),
      resumeAfter: str('Clears the platform-wide stop of automatic rollovers: set it to the time now (an RFC 3339 date and time) and the failed switches before it are not counted. Only the platform operator does this: no rollover of any database, a person\'s included, clears the stop.', { format: 'date-time' }),
    }, { default: {} }),
  }, { default: {} }),
  databases: obj('How databases are kept.', {
    deleteHold: str("How long a deleted database's data stays in the store before it is removed: a duration (7d, 36h), or never.", { pattern: '^(never|[0-9]+(s|m|h|d))$', default: '7d' }),
  }, { default: {} }),
  upgrades: obj('How an upgrade moves.', {
    quietHours: windows('Windows in which no upgrade step and no drill starts, and no rollover of an awake database starts or switches by itself (a stale compute, a larger step). An upgrade under way pauses at the next step and goes on when they end. None by default.'),
    restartHours: windows('Windows in which an awake database is rolled onto a new compute image (a warm rollover); outside them a compute waits for them, or takes it at its next sleep. None (the default): a stale compute is rolled as soon as it is seen, or after computes.rollover.staleAfter when that is set; with computes.rollover.enabled false, only at sleep.'),
    checkTimeout: duration('How long each check between steps waits for the platform to settle before the upgrade halts there. A duration (10m).', { default: '10m' }),
  }, { default: {} }),
  keys: obj('The keys the platform signs with. None given: the operator makes them once and keeps them.', {
    authSecret: str("A Secret in the platform namespace holding the Ed25519 pair the storage's tokens are signed with (auth_private_key.pem, auth_public_key.pem)."),
    caSecret: str("A Secret in the platform namespace holding the certificate authority that signs the databases' certificates (tls.crt, tls.key): the platform namespace holds every key; clients get only its certificate (the ConfigMap peat-ca). Any subject name will do, with an ECDSA (P-256, P-384 or P-521) or an RSA key of at least 2048 bits; an intermediate authority goes with its chain in tls.crt (this certificate first, each issuer after it up to the root), which is what clients verify against; a certificate that is not an authority, or is an intermediate with nothing above it, has expired or is not yet valid, a key that is not its own, or a key of another kind fails the platform with that said in its status, and nothing is signed. With certificates.issuer, a Secret holding the issuer's certificate alone (ca.crt, the authority above an intermediate issuer, or tls.crt), so peat-ca carries the certificate that signs the databases': its key is never needed or kept, and a Secret that holds it (tls.key) is refused. The status warns 30 days before the certificate expires."),
  }, { default: {} }),
  control: obj('The control layer.', {
    replicas: int('How many pods; one acts at a time. With outside, no more than the machines it names.', { minimum: 1, maximum: 5, default: 2 }),
    outside: obj("Named machines outside the platform's for the control layer's pods, so that a drain or the loss of a platform machine cannot take the acting one (the machine of a control plane and a workstation's virtual machine, say). Default: the pods run on the platform's machines, on distinct ones. Here a pod is placed on one of these machines by its node name, at most one on each, and nothing else of the platform is placed on them (they carry no machine label); a machine that is lost leaves its pod waiting for it, as the pod is not made elsewhere. The first machine named is preferred to act: its pod takes the lease when none holds it or its holder has gone, and the others wait a few seconds before they contend. A pod that holds the lease keeps it, so after a failover the pod that took over goes on acting until it ends (delete it to hand the lease back). Only the acting pod is sent calls: the Service of the control layer selects the pod that carries the acting label, which the pod that holds the lease puts on itself and the one that gave the lease up (or lost it) loses; a pod that has not renewed the lease within seven of its ten seconds stops acting on its own (as every platform's does), and the pod told to stop gives the lease up as it goes, so the other takes it within a few seconds. A handover leaves the control layer without an endpoint for about 2 to 4 seconds (7 to 10 when the pod that takes over is not the preferred one), and a pod lost without being told leaves it 11 to 19. The control layer's account may patch pods in the platform namespace for the label: apply the install file of this release before a Platform sets outside. Everything the acting pod does it does from its own machine: on a machine far from the platform each call to the storage, the computes and the API server crosses that link, so name the nearest machine first. A pod here is not on a platform machine, so the other machines it probes (the keeper's, the controller's) count in the rule that nothing is declared dead when half or more of the machines fail at once only while at least one platform machine answers it: with none answering it reads the platform's machines alone, as a pod cut from them with those machines on its own side could not tell a cut from a loss. A machine named here that the cluster does not have is said in the status and leaves its pod waiting.", {
      machines: list('The machines, by node name, the preferred one first. Each must exist (one that does not is said in the status), must not carry the machine label, and is named once.', str('A node name.'), { minItems: 1, maxItems: 5, 'x-kubernetes-list-type': 'set' }),
      tolerations,
    }, { required: ['machines'] }),
    memory: memory('a control layer pod', '64Mi', '256Mi'),
  }, { default: {}, ...rules(['!has(self.outside) || !has(self.replicas) || self.replicas <= size(self.outside.machines)', 'control.replicas is more than the machines control.outside.machines names: a pod goes on one machine, at most one on each']) }),
  // the fields of adoption, not in this release: kept in the kind so that a Platform naming them is refused, never stripped in silence
  adopt: list('Not in this release: a Platform that names it is refused (the operator takes over nothing it did not make).', obj('An object.', { kind: str('Its kind.'), namespace: str('Its namespace.'), name: str('Its name.') })),
  stopped: bool("True: the platform is stopped as a whole, in order: the gateways (the door: new connections are refused and open ones end), the control layer, every compute (each database is put to sleep by Postgres's own shutdown), the storage controller, the pageservers (each flushes and uploads within its grace period), then the safekeepers; the status says Stopped when no piece that writes to the store runs. Set false, every piece starts at once on the Platform as it is then, and the gateways open when the storage is settled. Moving the store, which is changed only while the platform is stopped, is the use it is for (guide: Moving the store). A stop is a person's request: it waits while an upgrade or a change of settings runs, and it ignores the quiet hours.", { default: false }),
  suspend: bool('True: the operator changes nothing (it reports). The way to hand the platform back to another way of running it.', { default: false }),
  requests: obj('One-off requests: set a new value to ask again.', {
    retry: str('Go on with a halted upgrade from the step that halted.'),
    applyPending: str('Not in this release (it belonged to adoption): a Platform that names it is refused.'),
  }),
}, { required: ['release', 'objectStore'], ...rules(
  ['!has(self.adopt)', 'adopt is not in this release: the operator takes over nothing it did not make; an existing object it did not make is refused and left alone'],
  ['!has(self.requests) || !has(self.requests.applyPending)', 'requests.applyPending is not in this release (it belonged to adoption)'],
  ["!has(self.spread) || self.spread != 'none' || !has(self.pageservers) || !has(self.pageservers.count) || self.pageservers.count == 1", 'spread none runs one pageserver: two would share one machine and its directory'],
) })

export const platformStatus: Schema = obj('What the operator found and did.', {
  observedGeneration: int('The generation of the spec this status is about.'),
  phase: str('Installing, Ready, Upgrading, Paused (quiet hours), Halted (a check failed: waiting for a person), Stopping, Stopped, Starting (the platform was set stopped, or set running again: spec.stopped), Suspended or Failed.', { enum: ['Installing', 'Ready', 'Upgrading', 'Paused', 'Halted', 'Stopping', 'Stopped', 'Starting', 'Suspended', 'Failed'] }),
  release: str('The release every piece runs, once they all run one.'),
  images: imagesSchema('The images of that release: what the next upgrade starts from.'),
  message: str('What a person reads first.'),
  rollover: obj('The automatic rollovers of the databases, when they are stopped for the whole platform.', {
    stopped: bool('True: the switch of an automatic rollover failed on three databases, so none starts by itself (a person may still ask for one). Only the platform operator starts them again, by setting computes.rollover.resumeAfter to the time now.'),
    message: str('Why.'), databases: list('The databases whose switch failed.', { type: 'string' }),
  }),
  survives: str("What the platform survives: one machine's loss, or none (spread none)."),
  routePorts: obj("The gateway ports databases' routes take: one for every database, replica and branch (a deleted one keeps its own while its data is held). With none left, no database can be made. A platform is supported with 5,000 databases, replicas and branches, far fewer than there are ports.", { used: int('Ports taken.'), total: int('Ports there are.') }),
  checkedAt: str('When the operator last finished a pass over the platform, refreshed about once a minute while its passes end: a status that says Ready with a time here long past is the last the operator wrote, not what is now (the operator is not running, cannot reach the cluster, or its passes keep failing: its log and the metric peat_operator_pass_failures_total say which).', { format: 'date-time' }),
  firstReadyAt: str('When every piece was first ready: the platform was then Ready, or kept from it only by something the operator was refused, which its message says. The checks a first install needs from the store are made only before it, and from then on a change is applied a piece at a time.', { format: 'date-time' }),
  namespaces: obj('The namespaces the platform runs in, recorded: a Platform that names others is refused.', { platform: str('The platform namespace.'), computes: str('The computes\' namespace.'), gateways: str('The gateways\' namespace.'), databases: str('The database namespace.') }),
  store: obj("The store the pieces run on, recorded, in the fields of objectStore: a change of the endpoint, the region, a bucket, a Secret or the ca is applied only while the platform is stopped, and until then the platform keeps this one.", {
    endpoint: str('The endpoint.'), region: str('The region.'), bucket: str('The one bucket.'), credentialsSecret: str("The one bucket's Secret."),
    pageservers: obj('The pageservers.', { bucket: str('The bucket.'), credentialsSecret: str('The Secret.'), prefix: str('The folder.') }),
    safekeepers: obj('The safekeepers.', { bucket: str('The bucket.'), credentialsSecret: str('The Secret.'), prefix: str('The folder.') }),
    records: obj("The storage controller's records copy.", { bucket: str('The bucket.'), credentialsSecret: str('The Secret.'), prefix: str('The folder.') }),
    walTrim: obj('The WAL trim.', { credentialsSecret: str('The Secret.') }),
    ca: obj("The store's certificate authority.", { configMap: str('The ConfigMap.'), key: str('The entry.') }),
  }),
  stop: obj('The stop or the start under way, or the platform stopped.', {
    phase: str('door (gateways stopped), control (the control layer), computes (every database asleep), controller (the storage controller and the broker), pageservers, keepers, stopped; or starting (every piece started, the gateways waiting for the storage to settle).', { enum: ['door', 'control', 'computes', 'controller', 'pageservers', 'keepers', 'stopped', 'starting'] }),
    since: str('When the platform entered this phase.', { format: 'date-time' }),
    stoppedAt: str('When the platform was Stopped (every piece that writes to the store gone).', { format: 'date-time' }),
  }),
  pieces: list('Every piece and the release it runs.', obj('A piece.', {
    kind: str('Its kind.'), namespace: str('Its namespace.'), name: str('Its name.'),
    release: str('The release it runs.'), ready: bool('Whether it is ready.'), message: str('Why not, when not.'),
  })),
  upgrade: obj('The upgrade under way, or the last one.', {
    from: str('The release it started from.'), to: str('The release it goes to.'),
    direction: str('forward, or back (the earlier release set again: only what had moved goes back, in reverse order).', { enum: ['forward', 'back'] }),
    step: str('The step it is on.'), steps: list('Every step, in order.', str('A step.')), moved: list('The pieces on the release it goes to, in the order they moved.', str('A step.')),
    phase: str('Where the step is: precheck, draining, applying, restarting, waiting, filling, postcheck.', { enum: ['precheck', 'draining', 'applying', 'restarting', 'waiting', 'filling', 'postcheck'] }),
    since: str('When the step\'s phase began: its wait is bounded by upgrades.checkTimeout.', { format: 'date-time' }),
    fromImages: imagesSchema('The images it started from.'), toImages: imagesSchema('The images it goes to.'),
    complete: bool('Whether it is done.'),
    startedAt: str('When it started.', { format: 'date-time' }),
    lastCheck: obj('The last check between steps.', { at: str('When.', { format: 'date-time' }), passed: bool('Whether it passed.'), message: str('What it found.') }),
    halted: obj('Where and why it halted.', { at: str('When.', { format: 'date-time' }), step: str('The step.'), reason: str('Why.') }),
    retried: str('The last retry request answered.'),
    refill: int('A pageserver whose drain the way back dropped: filled again before the next step.'),
    reason: str('Why the way back was taken without the earlier release being set.'),
    earlierCompute: list('Only on a change of settings: the compute images of the release before the last upgrade of release, kept so that the admission rule goes on naming them.', str('A compute image.')),
  }),
  conditions: list('Conditions.', condition),
})

// ---- Database

export const databaseSpec: Schema = obj('A database on the platform. Its name is the object\'s name (1 to 31 lowercase letters, digits or hyphens, starting with a letter), unique across the platform; it is reached at <name>.<the platform\'s domain> through the front door, and inside the cluster at <name>.<database namespace>.svc.', {
  pgVersion: int("Its Postgres version; default the platform's. Raising it moves the database to the newer version under its own name, address and login (the door is shut for the copy, the two sides are checked as moveVerify says, the old copy is kept stopped); lowering it is refused, and so is any version below the one it runs (status.pgVersion), as for a database made without one and later given an older one.", { enum: [...PG_VERSIONS] }),
  parent: str('A database (in the same namespace) this one is made from: a copy-on-write branch of it, or, with at, a restore of it to a moment. The parent is untouched.', { pattern: DATABASE_NAME }),
  at: str('With parent: the moment (an RFC 3339 time) or the log position (X/Y) the copy is made at; none: now.'),
  throwaway: bool('True: a database for tests, whose data may be lost. It keeps about ten minutes of history, so there is no restore to an earlier moment, and when it is deleted its data goes from the store at once, with no hold. Said when it is made and never changed. A branch of one is one and must say so; a branch of any other database cannot be one. It has no replicas, no restore, no move to a newer Postgres and no warm rollover (guide/throwaway.md).'),
  replicaOf: str("A database this one is a read replica of: a second compute on its parent's data, read only.", { pattern: DATABASE_NAME }),
  idleAfter: duration("How long with no session before it sleeps; default the platform's (computes.idleAfter). A duration (30m), taken in whole minutes, at least one; a change applies to an awake database too."),
  memory: obj('The memory of its compute; default the platform\'s, each part where none is named. A change reaches an awake database without a restart where the cluster can resize a running pod (Kubernetes 1.33 or newer; status.resize says when it cannot yet), and a sleeping one at its next start.', { request: str('What it asks for.', { pattern: QUANTITY }), limit: str('What it may use.', { pattern: QUANTITY }) }),
  autoscale: obj('Its size left to its use: the platform sets the memory its compute may use between these two, growing it at once when it holds most of its limit and shrinking it after some quiet minutes, without a restart (Kubernetes 1.33 or newer; elsewhere it runs at min). It starts at min. With this, memory.limit is not read; memory.request is, lowered to min where it is more.', {
    min: str('The least it may use, and what it starts with.', { pattern: QUANTITY }),
    max: str('The most it may use.', { pattern: QUANTITY }),
  }, { required: ['min', 'max'] }),
  shm: str("The size of its compute's /dev/shm (what parallel queries and parallel index builds share): a percentage of its memory limit (`25%`) or a Kubernetes quantity (`512Mi`); default the platform's (computes.shm), which is half of the limit or less where the limit has little room after the buffer. Fixed when the compute starts, from the limit it starts with: a change reaches an awake database at its next start (a sleep and wake, or requests.rollover), and a resize of a running one does not change it.", { pattern: SHM_PATTERN }),
  closed: bool('True: every connection is refused and it stays asleep until this is false again.', { default: false }),
  pooled: bool('False: this database has no pooled address (`<database>-pooled`): the platform makes no pooled name for it, writes nothing into it for the pooler, and its login names no pooled address. Default true (it has one where the platform offers it: gateways.pooler.enabled). Setting it false refuses new pooled clients within about 30 seconds and removes the pooled name within a minute (a pooled client already connected stays until it leaves), and leaves what was written into the database before (the `peat_pool` schema and the `peat_pool_<database>` role: guide/upgrading.md says how to drop them).'),
  keepOldFor: duration('After a move to a newer Postgres version, how long the old copy is kept, stopped, as the way back. A duration (30d).', { default: '30d' }),
  moveVerify: str("How a real move checks its copy before it switches: counts (the default: the same databases, roles, settings and objects, and every table's row count) or full (every row compared as well, as a rehearsal always does).", { enum: ['counts', 'full'] }),
  rollover: obj("How the platform replaces its running compute (guide/rollover.md). After an upgrade the platform rolls every awake database's compute onto the new release by itself, as soon as it sees it stale (`staleAfter` can make it wait), and a rollover cuts the sessions that are open at the switch; a database that must not be touched this way opts out here and is replaced at its next sleep or in `upgrades.restartHours` as before (a person may still ask for a rollover with requests.rollover).", {
    automatic: bool('False: the platform never rolls this database by itself (not for a new release, not for a larger size).', { default: true }),
  }),
  requests: obj('One-off requests: set a new value to ask again; the status says which value was answered.', {
    stop: str('Put it to sleep now (the next connection wakes it).'),
    rehearseMove: str('Copy and compare to a newer version without shutting the door or switching, to learn how long the move would take: the version, then @ and anything (19@2026-12-01T12:00:00Z; a new value asks again).'),
    retryMove: str('Try a failed move again (a new value asks again).'),
    moveBack: str('Go back to the version the last move came from, while its old copy is kept: refused when the database was written since the move (a new value asks again).'),
    rollover: str('Replace its running compute now by a warm one (a new value asks again; peat rollover <name> sets it), at any hour. It waits for a free machine and for a moment with no long transaction; one that ends well clears the failures and the stop counted against the database (one that is only put off clears nothing). A database with unlogged tables that hold rows is not rolled unless the value ends in " unlogged" (peat rollover <name> --unlogged): their rows are in no log, and come up empty.'),
    reset: str('Reset a child to its parent\'s current head, retaining the database name, address, port and login.'),
    restore: obj('Restore this database in place from a point in its own history, or from a copy one of its own restores kept, retaining its connection identity.', {
      id: str('The operation id.'),
      source: str('The source database: this database itself, or a copy that one of its own restores kept with preserveAs (the way back from that restore). Any other is refused.', { pattern: DATABASE_NAME }),
      at: str('The RFC 3339 timestamp or LSN (X/Y) to restore to. Required when the source is this database; with a kept copy as the source, none restores to the copy as it stands.'),
      preserveAs: str('A new database name: what the restore replaces is kept under it, as a database of its own with no compute until a client connects, so the restore can be undone (a later restore of this database with that name as its source brings it back). The name must be free, or the request is refused before anything changes. The copy is never deleted by the platform: delete it when it is not wanted (its data is then held for databases.deleteHold). None: what was written after the restore point stays in storage but is reached by no time or log position.', { pattern: DATABASE_NAME }),
    }, { required: ['id', 'source'] }),
  }),
}, rules(
  ['!has(self.at) || has(self.parent)', 'at is the moment of a parent: name the parent'],
  ['!(has(self.parent) && has(self.replicaOf))', 'a database is made from a parent or is a replica of one, not both'],
  ['(has(self.parent) == has(oldSelf.parent)) && (!has(self.parent) || self.parent == oldSelf.parent)', 'parent cannot change: it is what the database was made from'],
  ['(has(self.at) == has(oldSelf.at)) && (!has(self.at) || self.at == oldSelf.at)', 'at cannot change: it is the moment the database was made from'],
  ['(has(self.throwaway) && self.throwaway) == (has(oldSelf.throwaway) && oldSelf.throwaway)', 'throwaway cannot change: it is said when the database is made'],
  ['!(has(self.throwaway) && self.throwaway) || !(has(self.at) || has(self.replicaOf))', 'a throwaway database keeps no history to be made from a moment of, and has no replicas'],
  // (refused here, or it would sit unanswered: nothing rolls a throwaway database)
  ['!(has(self.throwaway) && self.throwaway) || !(has(self.requests) && has(self.requests.rollover))', 'a throwaway database is not rolled warm: put it to sleep (requests.stop) and it wakes on what is new'],
  ['(has(self.replicaOf) == has(oldSelf.replicaOf)) && (!has(self.replicaOf) || self.replicaOf == oldSelf.replicaOf)', 'replicaOf cannot change'],
  ['!has(oldSelf.pgVersion) || (has(self.pgVersion) && self.pgVersion >= oldSelf.pgVersion)', 'pgVersion is never lowered: a database moves to a newer Postgres, never back'],
))

export const databaseStatus: Schema = obj('The database as it is.', {
  observedGeneration: int('The generation of the spec this status is about.'),
  phase: str('Creating, Ready (awake or asleep), Closed, Resetting, Restoring, Moving, Deleting or Failed.', { enum: ['Creating', 'Ready', 'Closed', 'Resetting', 'Restoring', 'Moving', 'Deleting', 'Failed'] }),
  message: str('What a person reads first.'),
  host: str('The name a client connects to: <name>.<domain> when the platform has a domain (from outside the cluster), else the name inside the cluster.'),
  serviceHost: str('The name inside the cluster.'),
  port: int('The port (the front door\'s, 5432).'),
  loginSecret: str('The Secret in this namespace holding its login: username, password, and a connection URL.'),
  caConfigMap: str("The ConfigMap in this namespace holding the certificate authority's public certificate (ca.crt), for sslmode=verify-full."),
  pgVersion: int('The Postgres version it runs.'),
  awake: bool('Whether a compute runs now: false once a stopped compute has ended.'),
  memory: obj('The memory its compute asks for and may use now, while it is awake (a change of spec.memory or of the platform\'s reaches a running compute without a restart, on a cluster that can resize a running pod: Kubernetes 1.33 or newer).', { request: str('What it asks for.'), limit: str('What it may use.') }),
  sizedAt: int('The generation of this object its running compute\'s size was last judged at: memory and resize are about the spec of that generation.'),
  step: obj("The memory step its compute started in, and what the step gave it. Peat picks the step inside the least and most the owner set (never in the spec: a file applied again never fights it); every start picks again from the most memory the database held for 15 minutes in its last awake period, its least when it held none.", {
    bottom: str('The step\'s bottom: its memory is above this (0 for the first step).'), top: str('The step\'s top: its memory is up to this.'),
    sharedBuffers: str("Postgres's shared_buffers for the compute."), maxConnections: int("Postgres's max_connections for the compute."),
    cache: str('The largest its local cache may be (the most of its range, or for a fixed size the top of its step, within the Platform\'s computes.cacheMax), or off.'),
    request: str('What its compute asks its machine for.'), because: str('Why this step.'), at: str('When the compute started in it.', { format: 'date-time' }),
    held: str('The most memory its compute needed for 15 minutes in a row in the awake period it was written in (heldAt), what the next start takes its step from. It is kept through the next start and cleared once that compute is Ready, so a start that fails does not lose it.'),
    cap: int('Set when a start was refused for room, or never reached Ready: the highest step the next start may take (the step below the one that could not be started). Cleared once that start is Ready.'),
    heldAt: str('The start (`at`) of the awake period held was written in. A rollover carries it to the compute that takes over: it goes on with the same awake period.', { format: 'date-time' }),
    next: str('While its compute needs more than the top of its step (held for 15 minutes) and its owner\'s most allows a higher step: what becomes of it, the step-up that is coming, when and what holds it, or why none comes (the platform\'s switch is off, its owner turned automatic rollovers off, no machine can hold the step above, a day\'s step-ups were used). Empty when it needs no more than its step\'s top.'),
  }),
  scaled: str('With spec.autoscale: the last change the platform made to its size by itself, or why it could not (its machine had no room to grow it).'),
  resize: str('Why its compute does not have the size asked for yet: waiting for room on its machine, not fitting it, or a cluster that cannot resize a running pod (the size is then taken at its next start).'),
  stopping: str('While a stop is under way: when it began (no gateway is handed its compute meanwhile; a connection wakes a fresh one once it has ended).', { format: 'date-time' }),
  stoppingBy: str('The stop that marked it: only that stop takes the mark back (another that meets the mark joins it).'),
  tenant: str("The storage's tenant id."),
  timeline: str("The storage's timeline id."),
  createdAt: str('When it was made.', { format: 'date-time' }),
  answered: obj('The requests answered, by the value that was asked.', { stop: str('The stop request answered.'), rehearseMove: str('The rehearsal answered.'), retryMove: str('The retry answered.'), moveBack: str('The way back answered.'), rollover: str('The rollover request answered.'), reset: str('The reset request answered.'), restore: str('The restore request id answered.') }),
  rollover: obj('The warm rollover under way, or the last one: where it is and what it found (guide/rollover.md).', {
    id: str('Its id: the standby pod carries it.'), kind: str('What started it: command (a request), step (its owner asked for a larger size, or its memory need passed the top of its step), release (its compute was stale), drain (its machine is being emptied) or resize (the size its owner asked for does not fit its machine).', { enum: ['command', 'step', 'release', 'drain', 'resize'] }),
    why: str('Why it started.'), phase: str('waiting (put off or not yet), preparing (the standby is starting and warming), switching (the old compute is being stopped and the standby promoted), done, failed or stopped (too many failures: a person asks again).', { enum: ['waiting', 'preparing', 'switching', 'done', 'failed', 'stopped'] }),
    oldPod: str('The compute being replaced.'), standbyPod: str('The pod that takes over.'),
    pods: list('The pods the control layer asks to exec into for this rollover: the operator grants exec on those of them that are this database\'s, while it needs them.', { type: 'string' }),
    nodes: list('The machines the rollover uses: no other rollover starts on them meanwhile.', { type: 'string' }),
    message: str('What a person reads first.'), startedAt: str('When it started.', { format: 'date-time' }), switchedAt: str('When the switch began.', { format: 'date-time' }), putOffUntil: str('When a put-off rollover is tried again.', { format: 'date-time' }),
    failures: int('Rollovers that failed in the last day: a switch that failed, or a standby that never ran (a person\'s request counts too). At the limit (`computes.rollover.failuresPerDay`) the database starts no more by itself.'), failuresSince: str('When that day began.', { format: 'date-time' }),
    completed: str('The id of the last rollover that ended with its standby serving.'), endedAt: str('When the last rollover ended, well or not.', { format: 'date-time' }),
    terminateAskedAt: str('When the old compute was asked to stop: from then on the rollover does not go back to it.', { format: 'date-time' }),
    drainSince: str('When the machine its compute is on was first seen being emptied (cordoned, or tainted for removal): the drain waits for the rollover until `computes.rollover.drainWait` after this, then goes on and cuts the compute.', { format: 'date-time' }),
    stoppedAt: str('When the database\'s own automatic rollovers were stopped by its failures (three failures in a day: see `failures`). Kept until a rollover of it ends well: a person\'s request that is only put off does not clear it.', { format: 'date-time' }),
    switchFailedAt: str('When the switch of an automatic rollover of this database last failed. Kept through rollovers that end well: the platform\'s stop counts it for a day (three databases within a day stop every automatic rollover), and the platform operator can clear it sooner.', { format: 'date-time' }),
    unlogged: int('Unlogged tables that hold rows were found: an automatic rollover waits for a sleep, the restart hours or a person (peat rollover <name> --unlogged).'),
    staleSince: str('When its compute was first seen stale.', { format: 'date-time' }),
    stepUps: int('Step-ups by growth (its memory need passed the top of its step) that ended well in the day that began at `stepUpsSince`: at `computes.rollover.stepUpsPerDay` it takes no more by itself until the day is over.'), stepUpsSince: str('When that day began.', { format: 'date-time' }),
    growth: bool('A rollover under way is a step-up by growth: it counts toward the day\'s step-ups when it ends well, whichever control layer ends it.'),
    carriesHeld: bool('A rollover under way carries the memory need the size loop held to the new compute (so the database wakes in the step it grew into), whichever control layer ends it.'),
    gapMs: int('The last rollover: how long no compute accepted a connection.'), sessionsCut: int('The last rollover: how many sessions the old compute held when it was stopped.'), cache: str('The last rollover: what became of its local cache.'),
  }),
  repoint: obj('An in-place reset or restore, under way or the last completed attempt.', {
    kind: str('The operation kind.', { enum: ['reset', 'restore'] }),
    request: str('The operation id.'),
    state: str('preparing, switching, done, refused or recoverable-failure.'),
    source: str('The source database.'),
    at: str('The requested restore point, for a restore.'),
    fromTimeline: str('The timeline replaced.'),
    toTimeline: str('The replacement timeline.'),
    lsn: str('The resolved restore LSN, when a point was resolved.'),
    preservedAs: str('The database that keeps what a restore replaced (its preserveAs), once it is made; none when no copy was asked for or the name was taken before the switch ended (the message says, and the timeline is held as a reset\'s is).'),
    message: str('What happened.'),
  }),
  move: obj('The move to a newer Postgres version under way, or the last one (or the last rehearsal).', {
    from: int('The version it moved from.'), to: int('The version it moved to.'),
    rehearsal: bool('Whether this was a rehearsal.'), state: str('preparing, copying, comparing, switching, then done; or failed or refused; a way back: going-back, then back.'),
    request: str('What asked for it.'), target: str("The move's own compute, made for the copy."), toTimeline: str('The timeline the copy is made in.'),
    startedAt: str('When it started.', { format: 'date-time' }), switchedAt: str('When the database was switched to the new version.', { format: 'date-time' }),
    seconds: int('How long the copy took, or the door was shut.'), equal: bool('Whether every database, role, table, privilege and extension compared equal.'),
    verify: str('How the copy was checked: counts (row counts) or full (every row).', { enum: ['counts', 'full'] }),
    oldDatabase: str('The old copy, kept stopped.'),
    oldTimeline: str('During a way back: the old copy\'s timeline, the one the name goes back to.'), newerTimeline: str('During a way back: the timeline it leaves, kept in the newer copy.'),
    backRefused: str('The last way back refused: its request and why.'),
    newerDatabase: str('After a way back: the version it left, kept stopped as a database of its own (what was written since the move).'), deleteNewerAfter: str('When that copy is deleted.', { format: 'date-time' }), deleteOldAfter: str('When the old copy is deleted (its data then held as any deleted database\'s).', { format: 'date-time' }),
    message: str('What it found.'),
    pods: list("The pods the control layer asks to exec into for this step (its own compute, the move's target, the old copy): the operator grants exec on those of them that are this database's, while it needs them.", { type: 'string' }),
  }),
  record: obj("The control layer's own record of the database, written by it alone; it keeps a copy in the platform namespace and writes this again from it if it is lost.", {
    mode: str('primary, or replica (a read replica on its parent\'s timeline).', { enum: ['primary', 'replica'] }),
    throwaway: bool('Whether it was made as a throwaway database: its history is minutes and its data goes at once when it is deleted.'),
    root: bool('Whether it is the first database of its tenant (a branch and a replica share their root\'s tenant and login).'),
    parent: str("The root database whose login a branch or a replica uses; empty for a root."),
    from: str('The database it was made from (a branch\'s or a replica\'s parent); empty for a root.'),
    port: int("The gateways' own port for it (inside the gateway pods; clients use the front door)."),
  }),
  deleteAfter: str("When a deleted database's data is removed from the store (never: kept).", { }),
  conditions: list('Conditions.', condition),
})

// ---- the types the program reads objects through

export interface Memory { request: string; limit: string }
export interface Storage { hostPath?: { path: string; create?: boolean }; storageClass?: { name: string; size: string } }
export interface Store { bucket: string; credentialsSecret: string; prefix?: string }
export interface PlatformSpec {
  release: string
  images: { registry: string; storage?: string; control?: string; compute?: { '18'?: string; '19'?: string } }
  namespaces: { platform: string; computes: string; gateways: string; databases: string }
  machines: { label: { key: string; value: string }; taint?: { key: string; value?: string; effect: string }; deadTaint?: { key: string; value?: string; effect: string }; unreachablePatience?: 'unlimited' | 'short' }
  spread: 'machines' | 'none'
  stopped: boolean
  objectStore: { endpoint: string; region: string; egressExcept?: string[]; ca?: { configMap: string; key: string }; concurrency?: number; uploads: UploadLimits; bucket?: string; credentialsSecret?: string; pageservers?: Store; safekeepers?: Store; records?: Store; walTrim?: { credentialsSecret: string } }
  pageservers: { count?: number; machines?: string[]; zones?: string[]; memory: Memory; storage: Storage }
  safekeepers: { count: 3 | 5; zoneLabel: string; machines?: string[]; outside?: { machines?: string[]; label: { key: string; value: string }; tolerations?: Record<string, unknown>[] }; memory: Memory; storage: Storage }
  controller: { records: 'kubernetes' | 'postgres'; postgres?: { urlSecret: string; key: string }; machine?: string; outside?: { machine: string; tolerations?: Record<string, unknown>[] }; memory: Memory }
  gateways: { count: number; domain?: string; service: { type: 'ClusterIP' | 'LoadBalancer' | 'NodePort'; annotations?: Record<string, string> }; memory: Memory; pooler: { enabled: boolean; poolSize: number; maxClients: number; handshakeSeconds: number }; allowFrom: string[] }
  network: { apiServer?: { addresses: string[]; ports: number[] } }
  certificates: { issuer?: { name: string; kind: 'Issuer' | 'ClusterIssuer' } }
  computes: { defaultPgVersion: PgVersion; idleAfter: string; memory: Memory; scratch: string; shm?: string; cache?: string; cacheMax?: string; cacheState: { enabled: boolean; saveEvery: string; prewarmMax: string }; steps: { width: number; bufferShare: number; connectionsPerGiB: number; maxConnections: number; requestBuffers: number }; rollover: { enabled: boolean; longTransaction: string; wait: string; putOff: string; failuresPerDay: number; staleAfter: string; drainWait: string; stepUp: boolean; stepUpsPerDay: number; concurrency: number; resumeAfter?: string } }
  databases: { deleteHold: string }
  upgrades: { quietHours: Window[]; restartHours: Window[]; checkTimeout: string }
  keys: { authSecret?: string; caSecret?: string }
  control: { replicas: number; outside?: { machines: string[]; tolerations?: Record<string, unknown>[] }; memory: Memory }
  adopt?: unknown[]
  suspend: boolean
  requests?: { retry?: string; applyPending?: string }
}
export interface DatabaseSpec {
  pgVersion?: PgVersion
  parent?: string
  at?: string
  replicaOf?: string
  throwaway?: boolean
  idleAfter?: string
  memory?: Partial<Memory>
  shm?: string
  closed: boolean
  pooled?: boolean
  keepOldFor: string
  moveVerify?: 'counts' | 'full'
  rollover?: { automatic?: boolean }
  requests?: { stop?: string; rehearseMove?: string; retryMove?: string; moveBack?: string; rollover?: string; reset?: string; restore?: { id: string; source: string; at?: string; preserveAs?: string } }
}
export interface ObjectMeta { name: string; namespace?: string; uid?: string; generation?: number; resourceVersion?: string; labels?: Record<string, string>; annotations?: Record<string, string>; finalizers?: string[]; deletionTimestamp?: string; creationTimestamp?: string }
export interface Platform { apiVersion: typeof API_VERSION; kind: 'Platform'; metadata: ObjectMeta; spec: PlatformSpec; status?: Record<string, unknown> }
export interface Database { apiVersion: typeof API_VERSION; kind: 'Database'; metadata: ObjectMeta; spec: DatabaseSpec; status?: Record<string, unknown> }

/**
 * The fields that say which store the pieces run on (the endpoint, the region, every bucket and Secret, and the authority): a platform that has
 * been Ready changes them only while it is stopped (spec.stopped). The operator holds it to the same rule where a rule cannot be written (the
 * stop is still under way: status.stop), by keeping the store it recorded (status.store).
 */
export const STORE_FIELDS = ['endpoint', 'region', 'bucket', 'credentialsSecret', 'pageservers', 'safekeepers', 'records', 'walTrim', 'ca'] as const
const sameStore = (f: string) => `(has(self.spec.objectStore.${f}) == has(oldSelf.spec.objectStore.${f}) && (!has(self.spec.objectStore.${f}) || self.spec.objectStore.${f} == oldSelf.spec.objectStore.${f}))`
/** Rules over the whole object (they see the status too), as `rules` writes them. */
const platformRules = rules(
  [`!has(oldSelf.status) || !has(oldSelf.status.firstReadyAt) || (has(self.spec.stopped) && self.spec.stopped) || (has(oldSelf.status.stop) && oldSelf.status.stop.phase == 'stopped') || (${STORE_FIELDS.map(sameStore).join(' && ')})`, "the store (objectStore's endpoint, region, buckets, Secrets or ca) changes only while the platform is stopped: set spec.stopped to true first, wait for the status Stopped, change the store, then set stopped back to false (guide: Moving the store); a platform that reads Stopped may be changed whatever spec.stopped says"],
)

/** The kinds, as the CustomResourceDefinitions name them. */
export const KINDS = {
  Platform: { plural: 'platforms', singular: 'platform', scope: 'Cluster' as const, shortNames: ['peat'], spec: platformSpec, status: platformStatus, validations: platformRules['x-kubernetes-validations'] },
  Database: { plural: 'databases', singular: 'database', scope: 'Namespaced' as const, shortNames: ['peatdb'], spec: databaseSpec, status: databaseStatus, validations: undefined },
}
