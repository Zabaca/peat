// Part of the control layer's program (src/control.ts says what the program is): its settings: the install's names and what the pod's environment says.
import { controlUrl, fromEnv, frontDoor, GROUP, parseLabel, patienceSettings, placement, stayOnLostMachine } from '../names'
import { SAFEKEEPER_RESOURCES } from '../storage-spec'
import { ROUTE_PORTS } from '../route-ports'
import { parseWindows } from '../quiet-hours'
import { dataVolumeMi, quantityBytes, SHM_RULE } from '../usage'
import { type CacheRule, cacheRuleOf, DEFAULT_STEP_SETTINGS, type StepSettings } from '../steps'
import { type RolloverSettings, rolloverSettingsOf, settingsStamp } from '../rollover'
import { type LfcSettings, lfcSettingsOf } from '../lfc'

export const NAMES = fromEnv()
export const NS = NAMES.namespace // the control layer, the storage, the records, the leases
export const CNS = NAMES.computeNamespace // the computes, their specs and certificates
export const GW_NS = NAMES.gatewayNamespace
export const DB_NS = NAMES.dbNamespace // each database's name: an ExternalName Service leading to the gateways' front door
export const FRONT_DOOR = process.env['FRONT_DOOR'] ?? frontDoor(NAMES)
export const STORCON = `http://storage-controller.${NS}.svc:1234`
export const CONTROL_URL = controlUrl(NAMES)
export const SK_MAX_ID = Number(process.env['SK_MAX_ID'] ?? '30')
export const PS_SUFFIX = `.pageserver.${NS}.svc.cluster.local`
export const SK_SUFFIX = `.safekeeper.${NS}.svc.cluster.local`
// the platform's machines, which every pod it makes selects and tolerates, and the label that names them
export const PEAT_LABEL = NAMES.machineLabel.key
export const PEAT_LABEL_VALUE = NAMES.machineLabel.value
export const PLACEMENT = placement(NAMES)
// A keeper machine: a machine outside the platform's that may hold one safekeeper, so that a timeline's set does not live on the platform's
// machines alone (when those share one host, a member elsewhere survives that host). It is chosen by a label of its own (KEEPER_LABEL,
// `key=value`) and its pod tolerates what that machine carries (KEEPER_TOLERATIONS, a JSON list). KEEPER_MACHINES names the machines.
export const KEEPER = parseLabel(process.env['KEEPER_LABEL'] || `${GROUP}/keeper=true`)
export const KEEPER_LABEL = KEEPER.key
export const KEEPER_PLACEMENT = { nodeSelector: { [KEEPER.key]: KEEPER.value }, tolerations: [...(JSON.parse(process.env['KEEPER_TOLERATIONS'] || '[]') as Record<string, unknown>[]), ...stayOnLostMachine(NAMES)] }
export const KEEPER_MACHINES = (process.env['KEEPER_MACHINES'] ?? '').split(',').filter(Boolean)
// The controller's machine when it is outside the platform's (CONTROLLER_OUTSIDE_MACHINE, a node name; none otherwise). With the keeper machines it
// is a witness: probed with the platform's machines and counted in the rule that nothing is declared dead when half or more fail at once, never
// declared dead itself and never tainted. The control layer reads these nodes by name; they carry no platform label.
export const CONTROLLER_OUTSIDE_MACHINE = process.env['CONTROLLER_OUTSIDE_MACHINE'] ?? ''
// The control layer's own machines when the Platform names them (`control.outside`; CONTROL_MACHINES, node names, none otherwise), the one this
// pod is on (NODE_NAME) and the one preferred to act (CONTROL_PREFERRED_MACHINE: the first named). Every pod is then on a machine that is not
// the platform's, and none of those machines is a witness: each is on its pod's own side of a cut, so it would answer exactly when the pod is
// cut from the platform. For the same reason such a pod (OFF_PLATFORM) counts the other witnesses, the keeper's and the controller's machines,
// in the "everything is down" rule only while at least one platform machine answers it (judgeProbes): with none answering it reads the rule
// over the platform's machines alone, as it cannot know which side of its own cut those witnesses are on (the controller's outside machine is
// often the control plane's, which a pod there reaches whatever the platform's link does). They are probed and told when they stop answering either way.
export const CONTROL_MACHINES = (process.env['CONTROL_MACHINES'] ?? '').split(',').filter(Boolean)
export const CONTROL_PREFERRED_MACHINE = process.env['CONTROL_PREFERRED_MACHINE'] ?? ''
export const OWN_MACHINE = process.env['NODE_NAME'] ?? ''
export const OFF_PLATFORM = CONTROL_MACHINES.length > 0
export const WITNESS_MACHINES = [...new Set([...KEEPER_MACHINES, CONTROLLER_OUTSIDE_MACHINE].filter((m) => m && m !== OWN_MACHINE))]
// The Secrets the safekeepers read: the store's key, Neon's public key and the safekeepers' own token
export const SK_SECRETS = { store: process.env['SAFEKEEPER_STORE_SECRET'] || 'peat-store-safekeeper', auth: process.env['AUTH_PUBLIC_SECRET'] || 'peat-auth-public', tokens: process.env['SAFEKEEPER_TOKENS_SECRET'] || 'peat-safekeeper-tokens' }
// The directory on each machine that holds its safekeepers' data (one subdirectory per member), and whether it must exist already
// (`Directory`: a volume that did not provision fails the pod instead of filling the system disk) or is made (`DirectoryOrCreate`)
export const SK_VOLUME = process.env['SAFEKEEPER_VOLUME'] || '/var/lib/peat/safekeeper'
export const SK_VOLUME_CREATE = process.env['SAFEKEEPER_VOLUME_TYPE'] === 'DirectoryOrCreate'
// one StatefulSet of one pod per machine, node id = the machine's number: pageserver-w<id>-0, safekeeper-w<id>-0
const COMPUTE_IMAGE = process.env['COMPUTE_IMAGE'] ?? ''
if (!COMPUTE_IMAGE) throw new Error('COMPUTE_IMAGE is not set')
// A database is of one Postgres version, 19 unless its creation asked for 18 (`pg_version` of `POST /db`; its record's `pg`, and a record
// without one is 18); its timeline is made as that version and its compute pod runs that version's image. COMPUTE_IMAGE serves 18 and
// COMPUTE_IMAGE_PG19 serves 19; with no image for 19, a request that names no version (a request for 19) is refused, and a database already
// made is served by its own version's image as before.
export const COMPUTE_IMAGES: Record<number, string | undefined> = { 18: COMPUTE_IMAGE, 19: process.env['COMPUTE_IMAGE_PG19'] || undefined }
export const ROUTE_ANNOTATION = process.env['ROUTE_ANNOTATION'] || `${GROUP}/route`
export const SLEEP_ENABLED = 'xata.io/scale-to-zero-enabled'
export const SLEEP_IDLE_MINUTES = 'xata.io/scale-to-zero-inactivity-minutes'
export const HIBERNATION = 'cnpg.io/hibernation'
export const IDLE_MINUTES = process.env['IDLE_MINUTES'] ?? '30' // the full-sleep time: a database with no session for this long has its compute removed
export const PORT_BASE = ROUTE_PORTS.first
export const COMPUTE_MEMORY_REQUEST = process.env['COMPUTE_MEMORY_REQUEST'] ?? '512Mi'
export const COMPUTE_MEMORY_LIMIT = process.env['COMPUTE_MEMORY_LIMIT'] ?? '1Gi'
export const PGDATA_LIMIT = process.env['PGDATA_LIMIT'] ?? '2Gi'
// The Platform's `computes.shm` (usage.ts: shmMi): the size of a compute's /dev/shm as a percentage of its memory limit or a quantity; none (the default): half of the limit. A Database's own `shm` wins.
export const COMPUTE_SHM = process.env['COMPUTE_SHM'] || undefined
// The compute's local cache (Neon's local file cache: a file, on a volume of its own, holding pages read from storage). Its ceiling is the database's own most
// memory (steps.ts: cacheCeilingMb), so the Platform's `computes.cache` is read only at 0, which turns the cache off: every Platform made before the ceiling
// was the database's holds a stored 1Gi (or 8Gi) that cannot be told from an operator's choice, and any other value in it is not read. `computes.cacheMax`
// (COMPUTE_CACHE_MAX) is the optional upper bound an operator sets to protect disk; none by default, and 0 turns the cache off as `computes.cache` 0 does. Measured 2026-11-29 on a one-machine trial: a full read of a
// 513 MB table took 2.2 to 3.0 s with it off and 0.2 s with it on (the first read after a start fills it).
export const CACHE_RULE: CacheRule = cacheRuleOf(quantityBytes(process.env['COMPUTE_CACHE']), quantityBytes(process.env['COMPUTE_CACHE_MAX']))
if (process.env['COMPUTE_CACHE_MAX'] && quantityBytes(process.env['COMPUTE_CACHE_MAX']) === undefined) console.log(`COMPUTE_CACHE_MAX: ${JSON.stringify(process.env['COMPUTE_CACHE_MAX'])} is not a size (8Gi, 512Mi): the cache has no upper bound`)
// The memory steps (steps.ts), the Platform's `computes.steps`: a value that is no number is the default
const stepNumber = (name: string, fallback: number): number => { const n = Number(process.env[name]); return process.env[name] && Number.isFinite(n) && n > 0 ? n : fallback }
export const STEP_SETTINGS: StepSettings = {
  width: stepNumber('COMPUTE_STEP_WIDTH', DEFAULT_STEP_SETTINGS.width),
  bufferShare: stepNumber('COMPUTE_STEP_BUFFER_SHARE', DEFAULT_STEP_SETTINGS.bufferShare),
  connectionsPerGiB: stepNumber('COMPUTE_STEP_CONNECTIONS_PER_GIB', DEFAULT_STEP_SETTINGS.connectionsPerGiB),
  maxConnections: stepNumber('COMPUTE_STEP_MAX_CONNECTIONS', DEFAULT_STEP_SETTINGS.maxConnections),
  requestBuffers: stepNumber('COMPUTE_STEP_REQUEST_BUFFERS', DEFAULT_STEP_SETTINGS.requestBuffers),
}
// A woken replica is Ready once it has replayed its primary's write-ahead log up to the safekeepers' commit position at the wake (so its first
// read sees every write acknowledged before it), or, if it cannot within this many seconds of Postgres starting, anyway, said in its status
export const REPLICA_CATCHUP_S = Number(process.env['REPLICA_CATCHUP_S'] ?? '20')
export const DEFAULT_PG = Number(process.env['DEFAULT_PG_VERSION'] || '19')
// How many warm copies of a new database's pages the controller keeps on other pageservers: one (a pageserver's loss fails over in
// seconds), or none when the platform has one pageserver (the controller cannot place a copy, and refuses the tenant)
export const SECONDARIES = Number(process.env['PAGESERVER_SECONDARIES'] ?? '1')
// SPREAD `none` is a one-machine trial: every safekeeper is a zone of its own (the controller picks a timeline's members from distinct zones)
// and a replacement may go to a machine that holds another member. `machines` (the default) keeps a machine's loss from taking two members.
export const SPREAD = process.env['SPREAD'] === 'none' ? 'none' : 'machines'
// The node label whose value is a safekeeper's zone: its machine's name by default
export const SK_ZONE_LABEL = process.env['SAFEKEEPER_ZONE_LABEL'] || 'kubernetes.io/hostname'
export const SK_RESOURCES = { requests: { cpu: '100m', memory: process.env['SAFEKEEPER_MEMORY_REQUEST'] || SAFEKEEPER_RESOURCES.requests.memory }, limits: { memory: process.env['SAFEKEEPER_MEMORY_LIMIT'] || SAFEKEEPER_RESOURCES.limits.memory } }
// The folder of the store's bucket the safekeepers write under (and the WAL trim lists)
export const S3_PREFIX = (process.env['S3_PREFIX'] || 'safekeeper').replace(/\/+$/, '')
// A database's certificate: a cert-manager issuer (`Issuer/<name>` or `ClusterIssuer/<name>`) signs it, or, with none, this layer signs it
// with the platform's own authority (its certificate and key mounted at CA_DIR). DB_DOMAIN, when set, is the domain a client outside the
// cluster reaches the databases under: `<db>.<DB_DOMAIN>` is in each certificate too.
export const certIssuer = (): string => process.env['CERT_ISSUER'] ?? ''
// The pooled address is offered (the operator's `poolerOffered`, pooling.ts): false and the control layer writes nothing for it (no pooler Secret, no pooled Services, no pooled certificates, nothing in any database)
export const poolerEnabled = (): boolean => process.env['POOLER_ENABLED'] !== 'false'
export const CA_DIR = process.env['CA_DIR'] ?? '/ca'
export const DB_DOMAIN = process.env['DB_DOMAIN'] ?? ''
// The windows in which an awake database whose compute runs an image the platform no longer names is restarted onto the current one (the
// Platform's upgrades.restartHours, as JSON): one at a time, a minute apart. Outside them it takes the new image at its next sleep and wake.
export const RESTART_HOURS = parseWindows(process.env['RESTART_HOURS'])
// The warm rollover (rollover.ts): the Platform's `computes.rollover`, and the windows it never starts in (`upgrades.quietHours`). The stamp is what a compute's start fixes that is the platform's
// (the steps, the cache's rule, the scratch): a compute made from other ones is stale, as one on another image is.
export const ROLLOVER: RolloverSettings = rolloverSettingsOf(process.env)
export const QUIET_HOURS = parseWindows(process.env['QUIET_HOURS'])
// The cache's hot set across a sleep (lfc.ts): the Platform's `computes.cacheState`. Not in the settings stamp below: it changes what a compute is told when it starts, never the pod, so no awake compute is rolled for it.
export const LFC_STATE: LfcSettings = lfcSettingsOf(process.env)
// `lostMachine` is there only under `unlimited` (names.ts: patienceSettings): the pod's tolerations of a machine lost from sight are a setting of the pod that a warm rollover replaces, and a platform that stays short has the stamp it had.
// `disk` names the shape of the pod's disk (the cache volume's factor, the log's room in the data volume, the ephemeral-storage request: usage.ts): a compute made before they were what they are now is stale, as the
// eviction that moved them is a risk of an awake compute too. Change it when one of them changes.
export const COMPUTE_SETTINGS_STAMP = settingsStamp({ steps: STEP_SETTINGS, cache: CACHE_RULE, scratch: dataVolumeMi(PGDATA_LIMIT), disk: 'cache-2x, log-room, disk-request', shm: `${SHM_RULE}; ${COMPUTE_SHM ?? 'default'}`, ...patienceSettings(NAMES) })
