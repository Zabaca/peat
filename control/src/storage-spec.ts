import { X509Certificate } from 'node:crypto'
// The safekeeper's pod, in one place. Two readers use it: the operator, which makes the safekeepers a platform starts with, and the
// control layer (control.ts), which makes a new safekeeper when one is lost and so needs the same pod. One definition, two users: a change
// to the safekeeper's command line is made here and reaches both. The rest of this file is the control layer's decisions, kept pure so a
// test can judge them.
//
// What it makes: a StatefulSet of one pod `safekeeper-w<id>`, PINNED to its machine (the id and the machine's data are tied together: a pod
// that finds another id's marker in its directory refuses to start, and one that finds NO marker for an id the storage controller already
// knows refuses too, asking the control layer, `GET /sk/<id>/may-start-empty`: the empty-disk guard). Its data is a directory `sk-<id>` of
// the machine's safekeeper volume: the hostPath is the volume's root and its type is `Directory` by default, never made, so that a volume
// that did not provision fails the pod instead of filling the system disk (an install that keeps its data on the system disk asks for
// `DirectoryOrCreate`); an init container, as root, makes and owns `sk-<id>` and the main container mounts only that directory. Several
// safekeepers (a replacement beside one that is there) therefore share a machine's one volume, each in a directory of its own.
//
// Settings: the safekeepers' partial-backup timeout and eviction residence are Neon's defaults (15 minutes each); offload with local
// deletion is on; upload concurrency is set low (`--wal-backup-parallel-jobs`, and `objectStore.uploads` for all the requests that write) so that the databases keep their share of a slow link to the
// store; the object store's request timeout is 20 minutes (a 16 MiB segment at 1 to 3 MB/s is a minute, a stalled request must not hold a
// worker for Neon's default of two).

/** What a request to the object store is given, as the `timeout` of a `remote_storage` setting, and in seconds. */
export const REMOTE_TIMEOUT = '20m'
export const REMOTE_TIMEOUT_SECONDS = 1200
/** How many writes each pageserver and each safekeeper has in flight at once unless the Platform says otherwise (`objectStore.uploads.concurrency`). */
export const DEFAULT_UPLOAD_CONCURRENCY = 4
/**
 * How long a write may sit only in a pageserver's memory and the safekeepers' log before the pageserver uploads it (the tenant's `checkpoint_timeout`), for a database made now: a tenant is made with it, and
 * `POST /db/<name>/history?checkpoint=` changes it for one database (10 to 600 s). Neon's own default is 600 s. When every safekeeper is lost the writes since the last upload are gone, so this is the most a total loss
 * of the safekeepers costs (measured, README "When every safekeeper is lost"); 60 s uploads about as many bytes as the database writes, where the safekeepers' own partial-segment upload for the same bound costs about 35 times that.
 */
export const DEFAULT_CHECKPOINT_S = 60
/**
 * What a throwaway database's tenant is made with (spec.throwaway). Ten minutes of history, looked at every five; and the three settings without which a small or a sleeping database's cleanup
 * never comes: an old layer goes only once newer full images cover it, and by default those come after several layers of changes, or for a small database after 48 hours.
 * Never `gc_horizon: 0` or `gc_period: 0`: either switches the cleanup OFF.
 */
export const THROWAWAY_TENANT = { pitr_interval: '10m', gc_period: '5m', compaction_threshold: 1, image_creation_threshold: 1, image_layer_creation_check_threshold: 0 } as const
/** The largest layer a pageserver is expected to write: the size compaction aims at for an image layer (`compaction_target_size`, 128 MiB). The newest layers can reach 256 MiB when the memory limit is raised. */
export const LAYER_BYTES = 128 * 1024 * 1024

/** The limits on the uploads of one pageserver or one safekeeper (`objectStore.uploads`). */
/** `requests` is not of the uploads: the most requests of any kind a piece has in flight at once (`objectStore.concurrency`, Neon's `concurrency_limit`). It rides in the same tail of a `remote_storage` setting. */
export interface UploadLimits { concurrency: number; maxMbit?: number; requests?: number }

/**
 * Why a pair of limits would have a layer ended by the request's timeout and sent again from its first byte, or null when it would not. The
 * uploads of a piece share its `maxMbit`, so the last of `concurrency` layers sent together takes `concurrency` times a layer's size over
 * the rate; past the timeout it is ended and starts again, which is the loop the limits exist to prevent.
 */
export function uploadLimitsProblem(u: UploadLimits): string | null {
  if (!u.maxMbit) return null
  const bytesPerSecond = u.maxMbit * 125_000
  const seconds = Math.ceil((u.concurrency * LAYER_BYTES) / bytesPerSecond)
  if (seconds <= REMOTE_TIMEOUT_SECONDS) return null
  const mbit = Math.ceil((u.concurrency * LAYER_BYTES) / (REMOTE_TIMEOUT_SECONDS * 125_000))
  const concurrency = Math.max(1, Math.floor((REMOTE_TIMEOUT_SECONDS * bytesPerSecond) / LAYER_BYTES))
  return `${u.concurrency} uploads at once sharing ${u.maxMbit} Mbit a second: a layer of 128 MiB would take about ${seconds} s to send, and a request is given ${REMOTE_TIMEOUT_SECONDS} s, so it would be ended and sent again from its first byte, as the limits are meant to prevent. Raise maxMbit to ${mbit} or more, or lower concurrency to ${concurrency} or less`
}

/**
 * The limits on what a pageserver or a safekeeper sends to the store, as the keys of its `remote_storage` setting (Peat's
 * libs/remote_storage reads them; the platform's `objectStore.uploads` sets them): at most `concurrency` requests that write at once
 * (reads are held to Neon's own limit), and, when `maxMbit` is given, that many megabits a second in all. A leading comma: they follow the
 * other keys.
 */
export const uploadLimits = (u: UploadLimits): string =>
  `, write_concurrency_limit=${u.concurrency}${u.maxMbit ? `, upload_bytes_per_second=${u.maxMbit * 125_000}` : ''}${u.requests ? `, concurrency_limit=${u.requests}` : ''}`

/**
 * A safekeeper's command with the upload limits the Platform says now (`uploads`): only the end of its `--remote-storage` changes, so one made
 * before the limits existed, or under others, is given them without being made again. The command itself when it has no such end.
 */
export const withUploadLimits = (script: string, u: UploadLimits): string =>
  script.replace(/(--remote-storage "\{[^}"]*?)(?:, write_concurrency_limit=\d+)?(?:, upload_bytes_per_second=\d+)?(?:, concurrency_limit=\d+)?(\}")/, (_m, a: string, b: string) => `${a}${uploadLimits(u)}${b}`)

/** What a safekeeper pod asks for and may use: the platform's three at the start and every replacement the control layer makes. */
export const SAFEKEEPER_RESOURCES = { requests: { cpu: '100m', memory: '128Mi' }, limits: { memory: '512Mi' } }

// ---- the pageserver's memory settings follow its memory limit
// Neon's defaults are sized for a pageserver with many gigabytes: a compaction of the newest layers (the L0s, each about
// `checkpoint_distance` = 256 MiB) takes `compaction_threshold` = 10 of them in one pass, 2.5 GiB of layers (its own comment in
// libs/pageserver_api/src/config.rs puts the pass at that size), and the first pass comes after about 10 layers (2.5 GiB) plus the
// open one have been written, about 3 GB into a load: more than the 1.5 GiB default limit holds. The settings below derive
// from the limit, so that one pass, and the flush backpressure that bounds how many layers wait for one, fit in a quarter of the
// limit (down to the smallest values the pageserver takes: below a 512 MiB limit a pass may be more than a quarter). The rest stays for the page cache, the redo processes (one Postgres child for each database), the layers
// being read and written, and the runtime. Pure; guide/settings.md says the rule.
const MI = 2 ** 20
const clamp = (x: number, lo: number, hi: number) => Math.min(hi, Math.max(lo, x))
export interface PageserverTuning {
  /** `page_cache_size` (8 KiB pages): a sixteenth of the limit, at most Neon's default 64 MiB, at least 8 MiB. */
  pageCachePages: number
  /** The L0 layer size (`checkpoint_distance`, bytes): a thirty-second of the limit, in whole MiB, from 16 MiB to Neon's 256 MiB. */
  checkpointDistance: number
  /** `compaction_threshold`: how many layers fit in an eighth of the limit (half a pass's budget, the other half being the pass's own working copy), from 2 to Neon's 10. */
  compactionThreshold: number
  /** `l0_flush_delay_threshold`: twice the threshold; at that many layers waiting, flushing is slowed so that a pass is never given more. */
  l0FlushDelayThreshold: number
  /** What one pass may hold at most (bytes): the delay threshold times the layer size (a quarter of the limit or less, above the floors). */
  passBytes: number
}
export function pageserverTuning(limitBytes: number): PageserverTuning {
  const budget = Math.floor(limitBytes / 4)
  const checkpointDistance = clamp(Math.floor(budget / 8 / MI) * MI, 16 * MI, 256 * MI)
  const compactionThreshold = clamp(Math.floor(budget / (2 * checkpointDistance)), 2, 10)
  const l0FlushDelayThreshold = 2 * compactionThreshold
  return {
    pageCachePages: clamp(Math.floor(limitBytes / 16 / 8192), 1024, 8192),
    checkpointDistance, compactionThreshold, l0FlushDelayThreshold,
    passBytes: l0FlushDelayThreshold * checkpointDistance,
  }
}

export interface SafekeeperOptions {
  id: number
  /** The machine's name: the StatefulSet is pinned to it by `kubernetes.io/hostname`. */
  node: string
  image: string
  namespace: string
  /** The control layer's URL, for the empty-disk guard. */
  controlUrl: string
  /** The object store: its endpoint, bucket, region and the folder of the bucket the safekeepers write under. */
  remote: { endpoint: string; bucket: string; region: string; prefix: string; uploads: UploadLimits; /** The store's own certificate authority (a ConfigMap of the namespace and its entry). */ ca?: { configMap: string; key: string } }
  /** The Secret that holds the store's key for the safekeepers (`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` entries), the Secret of Neon's public key and the one of the safekeepers' own token. */
  secrets: { store: string; auth: string; tokens: string }
  /** The nodeSelector and tolerations every platform pod carries (`placement` in names.ts). The pin to the machine is added to the selector here. */
  placement: { nodeSelector: Record<string, string>; tolerations: object[] }
  /** The hostPath that is the machine's safekeeper volume (its root). */
  volumeRoot: string
  /** Whether that root must exist (`Directory`, the default) or is made (`DirectoryOrCreate`). */
  /** Make the volume's root when it is missing (`hostDir`). */
  volumeCreate?: boolean
  walBackupParallelJobs: number
  resources: Record<string, unknown>
  /** Labels the object carries beyond its own (the control layer marks the ones it makes). */
  labels?: Record<string, string>
}

/**
 * A piece's host directory as a volume. It is mounted as itself, never through `subPath`, and each piece addresses its own folder inside
 * it: where the kubelet runs in a container of its own (Talos), it resolves a subPath in its own view of the machine, which is not the
 * one the container runtime mounts. A directory made when missing is mounted unchecked (type ''), so the runtime makes it on the machine
 * itself: DirectoryOrCreate makes it in the kubelet's view, which on Talos is read-only under /var/mnt and another folder under /var/lib.
 * One that must exist is checked (Directory), as before.
 */
export const hostDir = (path: string, create = false) => ({ path, type: create ? '' : 'Directory' })

/** Where the store's authority is mounted in a safekeeper, and the bundle it is made into with the image's public roots (the Rust client reads its roots from the one file SSL_CERT_FILE names). */
export const SK_STORE_CA_MOUNT = '/store-ca'
export const SK_STORE_CA_BUNDLE = '/tmp/store-ca-bundle.pem'
/** The command the container runs: the guard, then the safekeeper. */
export function safekeeperScript(o: Pick<SafekeeperOptions, 'id' | 'namespace' | 'controlUrl' | 'remote' | 'walBackupParallelJobs'>): string {
  return `set -eu
id=${o.id}
d=/vol/sk-$id
mkdir -p $d
if [ ! -s $d/identity ]; then
  i=0
  while :; do
    a=$(curl -sS --max-time 3 "${o.controlUrl}/sk/$id/may-start-empty" 2>/dev/null || true)
    case "$a" in
      *'"allowed":true'*) break ;;
      *'"allowed":false'*) echo "refusing to start: the data directory is empty and safekeeper $id is a registered member; it is treated as lost and replaced by a new one" >&2; sleep 20; exit 1 ;;
    esac
    i=$((i + 1)); [ "$i" -le 12 ] || { echo "refusing to start: the data directory is empty and the control layer did not answer" >&2; sleep 20; exit 1; }
    sleep 5
  done
fi
if [ -f $d/identity ] && [ "$(cat $d/identity)" != "$id" ]; then
  echo "refusing to start: this directory belongs to safekeeper $(cat $d/identity), not $id" >&2
  exit 1
fi
echo "$id" > $d/identity
${o.remote.ca ? `{ cat /etc/ssl/certs/ca-certificates.crt; echo; cat ${SK_STORE_CA_MOUNT}/${o.remote.ca.key}; } > ${SK_STORE_CA_BUNDLE}\nexport SSL_CERT_FILE=${SK_STORE_CA_BUNDLE}\n` : ''}exec /usr/local/bin/safekeeper -D $d --id "$id" \\
  --listen-pg 0.0.0.0:5454 --listen-http 0.0.0.0:7676 \\
  --advertise-pg "safekeeper-w\${id}-0.safekeeper.${o.namespace}.svc.cluster.local:5454" \\
  --availability-zone "sk-\${id}" \\
  --broker-endpoint http://storage-broker:50051 \\
  --pg-auth-public-key-path /auth/auth_public_key.pem --pg-tenant-only-auth-public-key-path /auth/auth_public_key.pem --http-auth-public-key-path /auth/auth_public_key.pem \\
  --auth-token-path /tok/safekeeper_peer.jwt \\
  --enable-offload --delete-offloaded-wal --wal-backup-parallel-jobs ${o.walBackupParallelJobs} \\
  --remote-storage "{endpoint='${o.remote.endpoint}', bucket_name='${o.remote.bucket}', bucket_region='${o.remote.region}', prefix_in_bucket='${o.remote.prefix}', timeout='${REMOTE_TIMEOUT}'${uploadLimits(o.remote.uploads)}}"
`
}

export function safekeeperStatefulSet(o: SafekeeperOptions): Record<string, any> {
  const labels = { app: 'safekeeper', 'node-id': String(o.id) }
  const dir = `sk-${o.id}`
  const volume = { name: 'volume', hostPath: hostDir(o.volumeRoot, o.volumeCreate) }
  return {
    apiVersion: 'apps/v1',
    kind: 'StatefulSet',
    metadata: { name: `safekeeper-w${o.id}`, namespace: o.namespace, ...(o.labels ? { labels: o.labels } : {}) },
    spec: {
      serviceName: 'safekeeper',
      replicas: 1,
      selector: { matchLabels: labels },
      template: {
        metadata: { labels },
        spec: {
          // no API credential and no service links: the pod calls nothing of Kubernetes (the namespace's default account has no rights, but a token is one more thing to read)
          automountServiceAccountToken: false,
          enableServiceLinks: false,
          nodeSelector: { ...o.placement.nodeSelector, 'kubernetes.io/hostname': o.node },
          tolerations: o.placement.tolerations,
          initContainers: [
            {
              name: 'prep',
              image: o.image,
              securityContext: { runAsUser: 0 },
              // the directory of this safekeeper in the machine's volume, made and owned for uid 1000 (the safekeeper's); the volume's root is made the
              // safekeeper's too (owner only, nothing in it changed), so a start can make its directory again after a wipe; no other member's
              // directory is touched
              command: ['/bin/sh', '-c', `set -eu; chown 1000:1000 /vol; mkdir -p /vol/${dir}; chown 1000:1000 /vol/${dir}`],
              volumeMounts: [{ name: 'volume', mountPath: '/vol' }],
            },
          ],
          containers: [
            {
              name: 'safekeeper',
              image: o.image,
              env: [
                { name: 'AWS_ACCESS_KEY_ID', valueFrom: { secretKeyRef: { name: o.secrets.store, key: 'AWS_ACCESS_KEY_ID' } } },
                { name: 'AWS_SECRET_ACCESS_KEY', valueFrom: { secretKeyRef: { name: o.secrets.store, key: 'AWS_SECRET_ACCESS_KEY' } } },
              ],
              command: ['/bin/sh', '-c'],
              args: [safekeeperScript(o)],
              ports: [{ containerPort: 5454 }, { containerPort: 7676 }],
              resources: o.resources,
              readinessProbe: { httpGet: { path: '/v1/status', port: 7676 }, periodSeconds: 5 },
              // its folder or its contents gone under it (a volume wiped): the kubelet restarts it, and its start finds the folder empty, which for a
              // registered member is refused (the control layer's may-start-empty): it is treated as lost and replaced, never back as a healthy
              // member. The identity is written before the safekeeper runs; the first look waits out the start's own wait for that answer (60 s).
              // 5 s for each look, three missed in a row (30 to 35 s): a stall of the disk is not taken for a wipe
              livenessProbe: { exec: { command: ['/bin/sh', '-c', `test -s /vol/${dir}/identity`] }, initialDelaySeconds: 90, periodSeconds: 10, timeoutSeconds: 5, failureThreshold: 3 },
              volumeMounts: [
                { name: 'volume', mountPath: '/vol' },
                { name: 'auth', mountPath: '/auth' },
                { name: 'tok', mountPath: '/tok' },
                ...(o.remote.ca ? [{ name: 'store-ca', mountPath: SK_STORE_CA_MOUNT, readOnly: true }] : []),
              ],
            },
          ],
          volumes: [volume, { name: 'auth', secret: { secretName: o.secrets.auth } }, { name: 'tok', secret: { secretName: o.secrets.tokens } }, ...(o.remote.ca ? [{ name: 'store-ca', configMap: { name: o.remote.ca.configMap, items: [{ key: o.remote.ca.key, path: o.remote.ca.key }] } }] : [])],
        },
      },
    },
  }
}

// ---- the control layer's decisions about the safekeepers, pure so that a test can judge them (the control layer runs from a ConfigMap and cannot be imported)

export interface SkRecord { id: number; scheduling_policy: string }
export interface SkPodRecord { nodeId: string; node: string }
export interface MachineRecord { name: string; dead: boolean }
/**
 * The machines a replacement of `lost` may go to: alive platform machines that hold no OTHER member that is not decommissioned (no timeline's set may have two members on one machine: its loss would take two of three). `pods` are the
 * safekeepers' pods with the machine each is on (or pinned to while it waits). The lost one's own machine comes first when it is alive and qualifies (a lost disk: the machine is fine).
 */
export function replacementMachines(lost: number, safekeepers: SkRecord[], pods: SkPodRecord[], machines: MachineRecord[]): string[] {
  // every listed member that is not decommissioned is still in its timelines' sets (a Paused one too), so it occupies its machine
  const others = new Set(safekeepers.filter((x) => !/^decom/i.test(String(x.scheduling_policy)) && x.id !== lost).map((x) => String(x.id)))
  const busy = new Set(pods.filter((p) => p.node && others.has(p.nodeId)).map((p) => p.node))
  const lostNode = pods.find((p) => p.nodeId === String(lost))?.node ?? ''
  return machines.filter((m) => !m.dead && !busy.has(m.name)).map((m) => m.name).sort((a, b) => (a === lostNode ? -1 : 0) - (b === lostNode ? -1 : 0))
}
/**
 * The machines a replacement chooses from: the platform's, plus the lost member's OWN machine when that is a keeper machine and it is ready. A replacement never goes TO a keeper machine from another, but
 * the keeper's own member comes back to it: otherwise the first replacement of the keeper's member puts it on the platform's machines and nothing is on a keeper machine any more (2026-11-20: member 10 became member 11 on a platform machine). `keeperReady` are the
 * keeper machines that carry the label, are Ready and have their directory and image (`keeperProblem` in control.ts); the lost member's machine is then the first candidate (`replacementMachines` sorts it first), and still
 * only when no other member is on it. A keeper machine that is not ready is a dead machine here: the replacement goes to the platform's machines, as it always did.
 */
export function replacementPool(platform: MachineRecord[], lostNode: string, keeperMachines: readonly string[], keeperReady: readonly string[], keeperTried = false): MachineRecord[] {
  // the keeper machine is tried ONCE per loss (`keeperTried`: an earlier replacement of this member failed on it, `markKeeperTried` in control.ts): a machine that Kubernetes calls Ready and cannot run or reach a member would
  // otherwise be chosen every cycle for ever, leaving the set at two members and refusing new databases for the minutes each attempt takes
  if (keeperTried || !lostNode || !keeperMachines.includes(lostNode) || platform.some((m) => m.name === lostNode)) return platform
  return [...platform, { name: lostNode, dead: !keeperReady.includes(lostNode) }]
}
/**
 * The group a seeding makes (after a total loss, or at the platform's first start): the configured members, one per platform machine, except that when a keeper machine is ready its member replaces the LAST configured one
 * (the configured order puts the third slot last: where the platform has two machines of its own, or the third is gone, the slot is one the keeper machine takes, so the group is two members on the platform's machines and one on the keeper machine). With no keeper machine ready, or none configured, the group is the configured one.
 */
export function seedGroup(configured: { id: number; node: string }[], keeperMachines: readonly string[], keeperReady: readonly string[]): { id: number; node: string }[] {
  const keeper = keeperMachines.find((m) => keeperReady.includes(m))
  if (!keeper || configured.length < 2 || configured.some((x) => x.node === keeper)) return configured
  return configured.map((x, i) => (i === configured.length - 1 ? { ...x, node: keeper } : x))
}
/**
 * Whether a timeline has never been written: a safekeeper's status for it where the flushed position is still the timeline's start. It has no WAL file on any member (a recovery makes the timeline at a position inside a segment and
 * the compute's first start is what writes the first record), and the storage controller's `pull_timeline`, which a migration to a new member runs, streams the segment files and breaks off in the middle of the body ("unexpected EOF
 * during chunk size line", seen 2026-11-20 on 10 of 40 timelines of the recovered databases). Such a timeline is made writable by starting its database once; the migration is then tried again.
 */
export function neverWritten(statuses: ({ flush_lsn?: string; timeline_start_lsn?: string } | null | undefined)[]): boolean {
  // the HIGHEST flush position over every member that answered: a member that has not caught up (a keeper machine's after an outage, the third of a set made on a quorum of two) can still show the start for a timeline that was written
  const read = statuses.filter((x): x is { flush_lsn?: string; timeline_start_lsn?: string } => Boolean(x))
  if (read.length === 0) return false
  const starts = read.map((x) => lsnValue(x.timeline_start_lsn)), flushes = read.map((x) => lsnValue(x.flush_lsn))
  if (starts.some((v) => v === null) || flushes.some((v) => v === null)) return false
  const start = starts.reduce((a, b) => (a! > b! ? a : b))!
  const highest = flushes.reduce((a, b) => (a! > b! ? a : b))!
  return highest <= start
}
/** Whether a failed migration's answer is the `pull_timeline` break (the storage controller says which call failed on the new member). */
export function isPullTimelineFailure(message: string): boolean {
  return /pull_timeline/.test(message)
}

/** A toleration as the keeper's pod carries it (`KEEPER_PLACEMENT` in control.ts). */
export interface PodToleration { key?: string; operator?: string; value?: string; effect?: string }
/**
 * Why a keeper machine's node cannot take a new member now, or null: it must carry the keeper label and be Ready, and it must not be cordoned (`spec.unschedulable`), carry a NoSchedule or NoExecute taint the keeper's
 * pod does not tolerate (the kubelet adds `node.kubernetes.io/disk-pressure` and `memory-pressure` on its own, and a drain cordons), or report Disk, Memory or PID pressure (a keeper machine's data may be on its system disk, which
 * the kubelet and containerd share). A Ready node can be all of these: the pod would stay Pending, or be evicted.
 */
export function keeperNodeProblem(node: any, label: { key: string; value: string }, tolerations: readonly PodToleration[]): string | null {
  const name = String(node?.metadata?.name ?? 'the keeper machine')
  const conds = (node?.status?.conditions ?? []) as { type: string; status: string }[]
  if (node?.metadata?.labels?.[label.key] !== label.value || !conds.some((c) => c.type === 'Ready' && c.status === 'True')) return `${name} is not a Ready node carrying ${label.key}=${label.value}`
  if (node?.spec?.unschedulable) return `${name} is cordoned (unschedulable): a new member would stay Pending`
  for (const t of (node?.spec?.taints ?? []) as { key: string; value?: string; effect: string }[]) {
    if (t.effect === 'PreferNoSchedule') continue
    const tolerated = tolerations.some((p) => p.key === t.key && (p.operator === 'Exists' || (p.value ?? '') === (t.value ?? '')) && (!p.effect || p.effect === t.effect))
    if (!tolerated) return `${name} carries the taint ${t.key}=${t.value ?? ''}:${t.effect}, which the keeper's pod does not tolerate`
  }
  for (const p of ['DiskPressure', 'MemoryPressure', 'PIDPressure']) if (conds.some((c) => c.type === p && c.status === 'True')) return `${name} reports ${p}`
  return null
}
/**
 * What a replacement that ended with timelines still on the lost member does about the keeper machine it chose: 'abandon' when it was chosen for a loss (not an operator's move), the job's migrations failed and no timeline refers
 * to the new member and none was moved or left unread (so the keeper machine took the member but could not be reached from the platform's machines, or could not run it), which sends the next attempt to the platform's machines; 'keep' otherwise (progress on the new member shows the machine works, an
 * operator chose it, or it is a platform machine).
 */
export function keeperReplacementVerdict(o: { onKeeper: boolean; operatorMove: boolean; failed: number; referencingNew: number; unknown: number; done: number }): 'abandon' | 'keep' {
  // the new member is deleted only when nothing can be on it: no migration of this job succeeded (`done`), no timeline refers to it, and every timeline was answered about (`unknown`: a final read that came back unknown may hide one)
  return o.onKeeper && !o.operatorMove && o.failed > 0 && o.referencingNew === 0 && o.unknown === 0 && o.done === 0 ? 'abandon' : 'keep'
}

/** What to do about a safekeeper that does not answer: nothing yet (gone for less than the bound: a machine that comes back gets its own safekeeper back), replace (past it, with a machine to go to) or wait (past it, none). */
export function replaceDecision(goneSeconds: number, boundSeconds: number, candidates: string[]): 'nothing' | 'replace' | 'wait' {
  if (goneSeconds <= boundSeconds) return 'nothing'
  return candidates.length ? 'replace' : 'wait'
}
/** A safekeeper as the storage controller lists it. */
export interface ListedSk { id: number; scheduling_policy: string }
const decommissioned = (x: ListedSk) => /^decom/i.test(String(x.scheduling_policy))
/** Whether safekeepers are made from nothing: when a safekeeper StatefulSet exists nothing is (it is not the control layer's to recreate what a person removed); when the storage controller still lists a safekeeper that is not decommissioned and no StatefulSet exists it is refused
 * (a person removed them: new members would be empty disks under the old members' names). When every listed one is decommissioned (a total loss, every one replaced away) or none is listed, the set is made again, under ids no one has used. */
export function seedDecision(statefulsetNames: string[], listed: ListedSk[]): 'seed' | 'exists' | 'refuse' {
  if (statefulsetNames.some((n) => n.startsWith('safekeeper-w'))) return 'exists'
  return listed.some((x) => !decommissioned(x)) ? 'refuse' : 'seed'
}
/** The ids a seeding uses: the configured ones when the controller lists nothing, else the next ones after every id it has ever listed (a decommissioned id is never reused). */
export function seedIds(configured: number[], listed: ListedSk[]): number[] {
  if (listed.length === 0) return configured
  const top = Math.max(...listed.map((x) => x.id))
  return configured.map((_, i) => top + 1 + i)
}

/** What one timeline's members said when asked about it: nobody answered (unknown), or some member answered and the timeline does or does not still list the lost member (or a pending change of members). */
export type TimelineRead = { answered: false } | { answered: true; onLost: boolean }
/**
 * Whether a lost safekeeper may be decommissioned (and its StatefulSet and marks removed): only when EVERY primary timeline was answered about and none still lists it. A timeline nobody answered about is unknown, never
 * "not on the lost one": when the other members blip at the closing count, or every member lost its disk, nothing is known, and a decommission then leaves sets without their replacement (found in review, 2026-11-20).
 */
export function closeDecision(reads: TimelineRead[]): { todo: number; unknown: number; close: boolean } {
  const todo = reads.filter((r) => r.answered && r.onLost).length
  const unknown = reads.filter((r) => !r.answered).length
  return { todo, unknown, close: todo === 0 && unknown === 0 }
}
/**
 * Whether a timeline nobody answered about is lost everywhere: every member its set lists (and any it is moving to) is lost, by a
 * lost-disk mark or by being decommissioned already. Then it is answered for (nothing of it is left on any member to move: the way on is
 * the database's recovery from the store). A member that is alive, or only silent with no mark (a reboot, a blip), keeps it unknown.
 */
export function lostEverywhere(members: number[], lost: ReadonlySet<number>): boolean {
  return members.length > 0 && members.every((id) => lost.has(id))
}
/** A seeded set is recorded on each of its StatefulSets as `7=machine-1,8=machine-2,9=machine-3` (the annotation below), so that a seeding that stopped half way is finished rather than mistaken for a platform that has a safekeeper. */
export const SEED_GROUP_ANNOTATION = 'peat.zabaca.com/seed-group'
export interface SeedMember { id: number; node: string }
export const formatSeedGroup = (g: SeedMember[]): string => g.map((x) => `${x.id}=${x.node}`).join(',')
export function parseSeedGroup(v: string | undefined): SeedMember[] {
  return (v ?? '').split(',').filter(Boolean).map((x) => { const [id, node] = x.split('='); return { id: Number(id), node: node ?? '' } }).filter((x) => Number.isInteger(x.id) && x.id > 0 && x.node !== '')
}
/** The members of a seeded group that were never made: no StatefulSet and never listed by the storage controller (a member that was replaced away is listed, decommissioned, and is not made again). */
export function seedCompletion(group: SeedMember[], statefulsetNames: string[], listedIds: number[]): SeedMember[] {
  return group.filter((m) => !statefulsetNames.includes(`safekeeper-w${m.id}`) && !listedIds.includes(m.id))
}

/**
 * The members the control layer makes to bring the set back to its size (`topUpSafekeepers`): the members the platform should have (`target`) less those it has (every listed member that is not decommissioned, and every
 * StatefulSet the controller does not list yet: it is a member being made). That is what is left after a person retires lost members in any order and at any moment: a replacement job that had not begun, or that
 * stopped when its member was retired, leaves the set short, and no seeding runs while a StatefulSet exists. Each new member is on a machine that holds no other member (`free`, in the order to use them: `spreadNone` lets
 * them share), the last on the keeper machine when one is ready and no member is on one (two on the platform's machines, one off them, as a seeding makes the set); ids follow the highest ever used. `short` is how many could not be placed.
 */
export function topUpPlan(o: { target: number; have: number; topId: number; free: readonly string[]; keeper: string | null; spreadNone: boolean }): { make: SeedMember[]; short: number } {
  const need = Math.max(0, o.target - o.have)
  const nodes: string[] = []
  for (let i = 0; i < need; i++) {
    if (o.keeper && i === need - 1) nodes.push(o.keeper)
    else if (o.spreadNone) { if (o.free.length) nodes.push(o.free[i % o.free.length]!) }
    else if (i < o.free.length) nodes.push(o.free[i]!)
  }
  return { make: nodes.map((node, i) => ({ id: o.topId + 1 + i, node })), short: need - nodes.length }
}
/**
 * Whether a member that was made and never registered is removed: it is not Ready and either its machine's Node is gone or it is older than the bound. It holds no timeline (only a registered member is given one), so removing it
 * loses nothing, and it stops counting as a member (a top-up then makes another on an allowed machine). A member of a seeding is left to the seeding's own pass.
 */
export function staleNewMember(o: { ready: boolean; seeded: boolean; machineGone: boolean; ageS: number; boundS: number }): boolean {
  return !o.ready && !o.seeded && (o.machineGone || o.ageS > o.boundS)
}
/**
 * What `POST /db/<name>/recover` is waiting for, in words: the members that are lost and not yet retired (a person retires them, `POST /sk/<id>/decommission`, once their disks are checked), the members being made that are not
 * Ready or not registered yet, and otherwise the control layer's next pass (it makes the missing members itself).
 */
export function recoveryWaitingFor(o: { target: number; members: { id: number; active: boolean; answers: boolean; lostMark: boolean; nodeGone?: string }[]; starting: number[] }): string {
  const lost = o.members.filter((m) => !m.answers && !m.nodeGone).map((m) => m.id)
  const parts: string[] = []
  for (const m of o.members.filter((x) => !x.answers && x.nodeGone)) parts.push(`safekeeper ${m.id} does not answer and its machine ${m.nodeGone} has no Node: its disk may still hold the newest writes, so bring the machine back; retire it with POST /sk/${m.id}/decommission?force=1, accepting the loss of what was not uploaded, ${ONLY_A_LOST_DISK}`)
  if (lost.length) parts.push(`safekeeper ${lost.join(', ')} ${lost.length === 1 ? 'does' : 'do'} not answer${o.members.some((m) => !m.answers && m.lostMark) ? ' (a lost disk is marked)' : ''} and ${lost.length === 1 ? 'is' : 'are'} not retired: retire it with POST /sk/<id>/decommission, in any order, ${ONLY_A_LOST_DISK}: one that is only away, or that this pod does not reach, is not lost`)
  if (o.starting.length) parts.push(`safekeeper ${o.starting.join(', ')} ${o.starting.length === 1 ? 'is' : 'are'} being made and ${o.starting.length === 1 ? 'is' : 'are'} not Ready and registered yet`)
  const answering = o.members.filter((m) => m.answers && m.active).length
  if (answering + o.starting.length < o.target && !parts.length) parts.push(`the control layer makes the missing members itself on its next pass (every 5 s; each then takes some seconds to start) (${answering} of ${o.target} exist)`)
  return parts.join('; ') || 'nothing is known to be missing: ask again'
}

/**
 * Whether the machine a member is pinned to is gone: the cluster has no Node of that name (a 404), and has had none for `afterS` seconds (a machine that comes back registers its Node again within seconds, and a
 * read that fails any other way says nothing). A machine that is only unreachable, rebooting or NotReady is still a Node; one whose platform label was removed is still a Node: neither is gone. The rule is the one the
 * operator applies to a pageserver's kept machine (a deleted Node is the one way to say a machine is lost). `absentSince` is when the 404 was first seen in an unbroken run (ms), if it was.
 */
export function machineGone(o: { nodeStatus: number | null; absentSince?: number; now: number; afterS: number }): { gone: boolean; absentSince?: number } {
  if (o.nodeStatus !== 404) return o.nodeStatus === null ? { gone: false, absentSince: o.absentSince } : { gone: false }
  const since = o.absentSince ?? o.now
  return { gone: o.now - since >= o.afterS * 1000, absentSince: since }
}

/** A lost-disk mark counts while the member still asks to start on an empty disk: a pod that cannot start asks again at least every 6 minutes (the longest a kubelet backs off, and the start's own 20 s), and one that started on its data never asks again. */
export const LOST_ASKED_WITHIN_MS = 10 * 60_000
/** A mark dated further ahead than this was written by a clock that is wrong. */
const LOST_ASKED_AHEAD_MS = 60_000
/**
 * Whether a lost-disk mark still says its member's disk is empty: renewed lately, by the pod that is there now. With no pod, one being deleted, or one made after the mark was last renewed, nothing says so (the disk may have been
 * mounted since); a disk that is really empty is asked about again as soon as its pod starts.
 */
export function lostMarkStands(at: string | undefined, pod: { metadata?: { creationTimestamp?: string; deletionTimestamp?: string } } | null, now: number): boolean {
  const asked = Date.parse(at ?? '')
  const podMade = Date.parse(pod?.metadata?.creationTimestamp ?? '')
  return !pod?.metadata?.deletionTimestamp && asked >= podMade && now - asked < LOST_ASKED_WITHIN_MS && asked - now < LOST_ASKED_AHEAD_MS
}
/** What goes with every answer that names the call that retires a member. */
export const ONLY_A_LOST_DISK = 'only for a member whose disk is known to be lost (control/README.md, "Before you retire a safekeeper")'
/** What an operator's decommission asks about each OTHER member when nothing answers: a lost-disk mark (its pod refused to start empty), whether its pod is Running on a Ready node, and whether it was still silent after a minute. */
export interface MemberEvidence { lostMark: boolean; podRunningOnReadyNode: boolean; silentAfterWait: boolean }
/** Silence is not evidence: a box reboot, or a blip on the control pod, silences every member. A total loss is shown only when each other member carries a lost-disk mark, or its pod is Running on a Ready node and is still silent after a minute. */
export function totalLossEvidence(others: MemberEvidence[]): boolean {
  return others.every((m) => m.lostMark || (m.podRunningOnReadyNode && m.silentAfterWait))
}
/**
 * Whether an operator may decommission a silent safekeeper (`POST /sk/<id>/decommission`): refused when it answers (even forced); allowed when the closing count for it says close (every timeline answered about, none lists it), or
 * in a total loss that is EVIDENCED (no other member answers, this one itself refused to start on an empty disk, `ownLost`, and each other is shown lost, `totalLossEvidence`); otherwise refused, unless forced. With no other member
 * answering nothing says what this one holds: a member whose machine is rebooting, or that this pod does not reach, may be the only one with the newest writes.
 */
export function decommissionDecision(o: { answers: boolean; othersAnswering: number; ownLost?: boolean; ready?: number[]; lossEvidenced: boolean; count: { todo: number; unknown: number; close: boolean } | null; force: boolean; goneMachine?: string; moving?: boolean }): { allow: boolean; why: string } {
  if (o.answers) return { allow: false, why: 'it answers' }
  if (o.othersAnswering === 0 && o.ownLost && o.lossEvidenced && !o.goneMachine) return { allow: true, why: 'a total loss: no other member answers, it refused to start on an empty disk and each other is shown lost' }
  if (o.count?.close) return { allow: true, why: 'every timeline was answered about and none lists it' }
  // while the replacement job moves its timelines the answer is a wait: it does not point at force
  const force = (advice: string) => (o.moving ? '' : advice)
  // a member known only to have lost its Node: its disk may be whole and hold the newest writes, which no surviving quorum is shown to hold (a closing count that says close is the way without force, and when every timeline was answered about by a surviving member the usual refusal stands: the replacement is moving them)
  if (o.goneMachine && !(o.count && o.count.unknown === 0)) {
    const m = `the disks on ${o.goneMachine} may still hold the newest writes: bring the machine back (its Node, and its label if it is a platform machine)`
    return o.force ? { allow: true, why: `forced; ${m}` } : { allow: false, why: m + force(`, or add force=1 to accept losing what was not uploaded, ${ONLY_A_LOST_DISK}`) }
  }
  if (o.othersAnswering === 0) {
    const silent = o.ready?.length
      ? `no member answers, yet Kubernetes shows safekeeper ${o.ready.join(', ')} Ready, on the same call this pod makes: this control pod does not reach ${o.ready.length > 1 ? 'them' : 'it'}, so nothing is taken for lost. Find out why before retiring any member`
      : `no member answers, which a reboot or a cut-off control pod also causes, and ${o.ownLost ? 'the other members are not shown lost' : 'this one has no current lost-disk mark of its own (it counts while the member still asks to start on an empty disk), so its disk may hold the newest writes'}`
    if (o.force) return { allow: true, why: `forced; ${silent}` }
    return { allow: false, why: o.ready?.length ? silent : silent + force(` (force=1 retires it anyway, ${ONLY_A_LOST_DISK})`) }
  }
  const c = o.count ? `${o.count.todo} timelines still list it and ${o.count.unknown} were not answered about` : 'the timelines could not be read'
  if (o.force) return { allow: true, why: `forced; ${c}` }
  return { allow: false, why: c + force(` (force=1 retires it anyway, ${ONLY_A_LOST_DISK})`) }
}
/**
 * A refusal given while the replacement job is still moving the member's timelines is of this moment, not the last word: it says so and says to ask again, so that nobody forces a member whose timelines are on
 * their way (`force=1` ends the job where it is). A member that answers is never decommissioned by hand, so its refusal stays as it is.
 */
export function refusalWhileMoving(o: { id: number; why: string; answers: boolean; moving: boolean; starting?: boolean }): { why: string; waitingFor?: string; retryAfterS?: number } {
  if (o.answers || !(o.moving || o.starting)) return { why: o.why }
  const now = o.moving ? 'Its replacement is still moving timelines' : 'It was marked lost moments ago and its replacement has not started'
  return {
    why: `${o.why}. ${now}: ask again in about ${CONTROLLER_ASK_AGAIN_S} seconds, and do not force ${o.moving ? 'while the number that lists it falls ' : 'yet '}(GET /sk-replace shows the job)`,
    waitingFor: `the replacement of safekeeper ${o.id} to end`, retryAfterS: CONTROLLER_ASK_AGAIN_S,
  }
}
/** Whether a member that answers again should have its replacement finished: it has a replacement mark (a replacement that ended with failures or unknowns), no job runs, and it was last tried over the bound ago. */
export function reopenDecision(o: { answers: boolean; hasReplacementMark: boolean; jobRunning: boolean; sinceLastTryS: number; everyS: number }): 'rerun' | 'nothing' {
  return o.answers && o.hasReplacementMark && !o.jobRunning && o.sinceLastTryS >= o.everyS ? 'rerun' : 'nothing'
}

// ---- the keeper: one safekeeper on a machine outside the platform's (KEEPER_MACHINES in control.ts)

export interface Placement { nodeSelector: Record<string, string>; tolerations: object[] }
/** The placement a safekeeper on `node` carries: the keeper's (its label, that machine's taints tolerated) on a keeper machine, the platform's everywhere else. */
export function placementFor(node: string, o: { keeperMachines: readonly string[]; platform: Placement; keeper: Placement }): Placement {
  return o.keeperMachines.includes(node) ? o.keeper : o.platform
}
/**
 * Whether a pod template no longer carries the placement `want`: its nodeSelector (the pin to one machine aside) or its tolerations
 * differ. A changed machine label or taint (the Platform's `machines`) is what makes one differ: the template made before it keeps the
 * old one, and a pod made again from it cannot be placed on the machines. Read as the API server gives a template back: a toleration's
 * empty value is left out, an operator left out is Equal, and the order of the tolerations is no difference.
 */
export function placementDiffers(spec: { nodeSelector?: Record<string, string>; tolerations?: object[] } | undefined, want: Placement): boolean {
  const selector = (s: Record<string, string> | undefined) => JSON.stringify(Object.entries(s ?? {}).filter(([k]) => k !== 'kubernetes.io/hostname').sort(([a], [b]) => (a < b ? -1 : 1)))
  const toleration = (t: any) => JSON.stringify([t.key ?? '', t.operator || 'Equal', t.value ?? '', t.effect ?? '', t.tolerationSeconds ?? null])
  const tolerations = (ts: object[] | undefined) => JSON.stringify((ts ?? []).map(toleration).sort())
  return selector(spec?.nodeSelector) !== selector(want.nodeSelector) || tolerations(spec?.tolerations) !== tolerations(want.tolerations)
}
/**
 * The patch that gives a pod template the placement `want`, none when it has it (`placementDiffers`): its nodeSelector and its tolerations
 * replaced whole, the pin to one machine kept when `pin` names it. One for the safekeepers' StatefulSets (the operator's) and the computes'
 * Deployments (the control layer's), which are patched the same way.
 */
export function placementPatch(spec: { nodeSelector?: Record<string, string>; tolerations?: object[] } | undefined, want: Placement, pin?: string): object[] {
  if (!placementDiffers(spec, want)) return []
  return [
    { op: 'add', path: '/spec/template/spec/nodeSelector', value: { ...want.nodeSelector, ...(pin ? { 'kubernetes.io/hostname': pin } : {}) } },
    { op: 'add', path: '/spec/template/spec/tolerations', value: want.tolerations },
  ]
}
/** A listed safekeeper with the machine its pod is on (null when it has no pod). */
export interface MemberAt { id: number; scheduling_policy: string; machine: string | null; answers: boolean }
/**
 * Whether an operator may MOVE a live member to another machine (`POST /sk/<id>/move?to=<machine>`): the one way a member is put on a keeper machine, by migrating it, never by wiping. Refused unless: the member is
 * Active and answers; every other member that is not decommissioned answers too and there are at least two (the set is never below three healthy while it moves: the migration is a joint configuration, and a
 * set that is already short stays short); the target is a keeper machine or a platform machine, is not where the member is, and holds no other member; no replacement is open; and, when the target is a keeper
 * machine, no other member is already on a keeper machine (two on the platform's machines, one off them).
 */
export function moveDecision(o: { id: number; target: string; members: MemberAt[]; keeperMachines: readonly string[]; platformMachines: readonly string[]; replacementOpen: string | null }): { allow: boolean; why: string } {
  const live = o.members.filter((m) => !/^decom/i.test(String(m.scheduling_policy)))
  const me = live.find((m) => m.id === o.id)
  if (!me) return { allow: false, why: `no safekeeper ${o.id} that is not decommissioned` }
  if (me.scheduling_policy !== 'Active') return { allow: false, why: `safekeeper ${o.id} is ${me.scheduling_policy}, not Active` }
  if (!me.answers) return { allow: false, why: `safekeeper ${o.id} does not answer: a member that is gone is replaced, not moved` }
  const others = live.filter((m) => m.id !== o.id)
  if (others.length < 2) return { allow: false, why: 'fewer than two other members: the set is already short' }
  const silent = others.filter((m) => !m.answers).map((m) => m.id)
  if (silent.length) return { allow: false, why: `safekeeper ${silent.join(', ')} does not answer: the set would be below three healthy while a member moves` }
  if (o.replacementOpen) return { allow: false, why: `a replacement is open: ${o.replacementOpen}` }
  const isKeeper = o.keeperMachines.includes(o.target)
  if (!isKeeper && !o.platformMachines.includes(o.target)) return { allow: false, why: `${o.target} is neither a keeper machine nor a platform machine` }
  if (me.machine === o.target) return { allow: false, why: `safekeeper ${o.id} is already on ${o.target}` }
  const holder = others.find((m) => m.machine === o.target)
  if (holder) return { allow: false, why: `${o.target} already holds safekeeper ${holder.id}: no two members on one machine` }
  if (isKeeper && others.some((m) => m.machine !== null && o.keeperMachines.includes(m.machine))) return { allow: false, why: 'a member is already on a keeper machine: two on the platform\'s machines, one off them' }
  return { allow: true, why: `safekeeper ${o.id} moves to ${o.target}` }
}
/** How many members sit on keeper machines (off the platform's machines): the gauge `peat_control_sk_members_off_box`. */
export function membersOffBox(members: MemberAt[], keeperMachines: readonly string[]): number {
  return members.filter((m) => !/^decom/i.test(String(m.scheduling_policy)) && m.machine !== null && keeperMachines.includes(m.machine)).length
}

/**
 * An open replacement mark (`sk-replacement-<id>`, label `peat-sk-open`): the member it is for, when it was made (ms), the machine a move was asked to put its replacement on (empty for a replacement of a lost member), and whether it is
 * `settled`: its job ended with its new member made and registered and nothing left to move except timelines nobody could be asked about (a total loss: nothing is on any member to move), so the mark stays only until a person retires the
 * lost member and no longer holds back another member's replacement.
 */
export interface ReplacementMark { id: number; at: number; moveTo: string; settled?: boolean }
/**
 * The member whose replacement is open and must finish before `forId` may start or rerun one, or null (a settled mark finished its job and holds nobody back). A job (a replacement or a move) starts only when no OTHER member's replacement is open anywhere in the cluster, not only
 * on this pod: `skJob` is in memory, one per control layer pod, and two jobs that each computed the next id from a list read before the other registered would share one new member and could close one timeline on two
 * members (found in review). A member that already has its own mark is a RERUN: only an OLDER other mark blocks it (the oldest proceeds; the lowest id on a tie), so two leftover marks cannot block each other for ever.
 */
export function otherReplacementOpen(marks: ReplacementMark[], forId: number): number | null {
  const mine = marks.find((m) => m.id === forId)
  const blockers = marks.filter((m) => m.id !== forId && !m.settled && (!mine || m.at < mine.at || (m.at === mine.at && m.id < forId)))
  return blockers.length ? blockers[0]!.id : null
}

// ---- a database whose safekeepers no longer know its timeline: recovered under its own name (`POST /db/<name>/recover`, an operator route)
// Two routes were compared: (a) a new timeline made as a branch of the old one at the
// pageserver's last UPLOADED record, the database's record repointed at it (same name, port, certificate, login), the old timeline kept as its ancestor; (b) the same timeline made again on the new safekeepers. (a) is built:
// it uses only the calls a branch already makes. (b) would hand-write the storage controller's own rows and the safekeepers' membership, and a safekeeper restarted at the pageserver's in-memory position rather than its
// uploaded one would leave the two with different histories after a pageserver restart. These functions are the decisions; the calls are `recoverDatabase` in control.ts.

/** What one member said when asked about the timeline: it knows it (200), it answers and does not (404), or it did not answer (anything else). */
export type TimelineProbe = 'knows' | 'unknown' | 'silent'
/** `retired` marks a member the timeline names itself that the storage controller no longer lists (a retirement removes its StatefulSet, so its pod goes within a minute). */
export interface MemberProbe { id: number; active: boolean; probe: TimelineProbe; retired?: boolean }
/** How long a refusal that waits on the control layer's own work asks the caller to wait before asking again, in seconds: a retired member's pod is removed, a missing member made, a replacement job ended, each within a pass or a few. */
export const RECOVER_ASK_AGAIN_S = 30
/** The storage controller picks a new timeline's members from the Active ones, three of distinct machines: fewer than this many that answer and are Active and a branch cannot be made. */
export const RECOVER_MIN_MEMBERS = 3
/**
 * Whether a database may be recovered: only when it is a primary, every member that is not decommissioned answered and none knows its timeline (a member that knows it means the database can start as it is, and a member that
 * is silent may hold it), at least three Active members answered, and no replacement is open (the storage controller could choose a dead Active member for the new timeline). It refuses when it is not needed.
 */
export function recoverDecision(o: { mode: string; probes: MemberProbe[]; replacementOpen: string | null; waitingFor?: string }): { allow: boolean; why: string; retryAfterS?: number } {
  if (o.mode !== 'primary') return { allow: false, why: 'it is a replica: recover its primary, and the replica follows' }
  const knows = o.probes.filter((p) => p.probe === 'knows').map((p) => p.id)
  if (knows.length) return { allow: false, why: `safekeeper ${knows.join(', ')} still knows its timeline: nothing to recover (a start of the database retries on its own)` }
  const silent = o.probes.filter((p) => p.probe === 'silent').map((p) => p.id)
  // a retired member whose pod is still there is a pod being removed (the retirement removes its StatefulSet), not a member that may hold the timeline: the call is asked again in a moment
  const going = silent.filter((id) => o.probes.find((p) => p.id === id)?.retired)
  if (silent.length && going.length === silent.length) return { allow: false, why: `safekeeper ${going.join(', ')} was retired and its pod is not gone yet (the retirement removes it within a minute): ask again in about ${RECOVER_ASK_AGAIN_S} s`, retryAfterS: RECOVER_ASK_AGAIN_S }
  if (silent.length) return { allow: false, why: `safekeeper ${silent.join(', ')} does not answer: it may hold the timeline, so it is not known to be lost${o.waitingFor ? `. Waiting for: ${o.waitingFor}` : ''}` }
  const active = o.probes.filter((p) => p.active).length
  if (active < RECOVER_MIN_MEMBERS) return { allow: false, why: `${active} Active safekeepers answer and a new timeline needs ${RECOVER_MIN_MEMBERS} (the control layer makes the missing members)${o.waitingFor ? `. Waiting for: ${o.waitingFor}` : ''}. Ask again in about ${RECOVER_ASK_AGAIN_S} s`, retryAfterS: RECOVER_ASK_AGAIN_S }
  if (o.replacementOpen) return { allow: false, why: `a safekeeper replacement is open: ${o.replacementOpen}${o.waitingFor ? `. Waiting for: ${o.waitingFor}` : ''}. Ask again in about ${RECOVER_ASK_AGAIN_S} s`, retryAfterS: RECOVER_ASK_AGAIN_S }
  return { allow: true, why: 'no safekeeper knows its timeline and three Active ones answer' }
}

const LSN_FORMAT = /^[0-9A-Fa-f]+\/[0-9A-Fa-f]+$/
/** A log position as the pageserver prints it (`16/B374D848`) as a number, or null when it is not one. */
export function lsnValue(t: string | null | undefined): bigint | null {
  if (typeof t !== 'string' || !LSN_FORMAT.test(t)) return null
  const [hi, lo] = t.split('/')
  return (BigInt('0x' + hi!) << 32n) | BigInt('0x' + lo!)
}
export interface PageserverTimeline { remote_consistent_lsn?: string; remote_consistent_lsn_visible?: string; last_record_lsn?: string; ancestor_lsn?: string | null }
/**
 * Where the new timeline branches off the old: the pageserver's last UPLOADED record (`remote_consistent_lsn_visible`, which has no gap on an idle timeline; else `remote_consistent_lsn`), never `last_record_lsn`: what the
 * pageserver holds only in memory is lost if it restarts, and the safekeepers that would replay it are gone. `heldBytes` is how far the pageserver's last record is ahead of it: a real number, and only a floor for the loss (a
 * wait for the pageserver's own flush, up to the checkpoint timeout, would still save it). It is 0 on a pageserver that was just attached from the store, which holds nothing past the upload because it lost whatever it had, not
 * because nothing was written: 0 never means nothing was lost (`recoveryLoss`). The position must not be behind the timeline's own branch point (the pageserver refuses a branch there).
 */
export function recoveryPoint(info: PageserverTimeline): { ok: true; lsn: string; heldBytes: number } | { ok: false; why: string } {
  const usable = [info.remote_consistent_lsn_visible, info.remote_consistent_lsn].find((x) => { const v = lsnValue(x); return v !== null && v > 0n })
  if (!usable) return { ok: false, why: 'the pageserver reports no uploaded position for the timeline (remote_consistent_lsn is 0/0 or missing)' }
  const at = lsnValue(usable)!
  const branch = lsnValue(info.ancestor_lsn)
  if (branch !== null && at < branch) return { ok: false, why: `the uploaded position ${usable} is behind the timeline's branch point ${info.ancestor_lsn}` }
  const last = lsnValue(info.last_record_lsn)
  return { ok: true, lsn: usable, heldBytes: last !== null && last > at ? Number(last - at) : 0 }
}

/** The moment the pageserver's `get_timestamp_of_lsn` names (a JSON string in RFC 3339), or null when it names none (a 412 for a position before the first commit, an error, a timeout, anything that is not a date). */
export function readReachesAt(answer: unknown): string | null {
  if (typeof answer !== 'string' || answer === '' || Number.isNaN(Date.parse(answer))) return null
  return answer
}

/**
 * What a recovery tells about what it loses. The recovered data is the pageserver's last upload to the store; everything written after it is gone, and how much that was can never be known here: the pageserver that lost
 * its disk does not know what it held, and the safekeepers that would are gone. So the amount is never given as a number that could read as "nothing" (the answer once said `unuploadedBytes: 0` while 31 to 46 s of
 * acknowledged writes were lost). `atLeastBytes` is given only when the pageserver still held something past its upload (a real number, and a floor); `reachesAt` is the last commit's moment when the store can tell it.
 */
export interface RecoveryLoss { amount: 'unknown'; atLeastBytes?: number; note: string }
/** How far the pageserver's last record is ahead of `at` (a position the recovery branches at), 0 when it is not. */
export function bytesPast(last: string | null | undefined, at: string): number {
  const l = lsnValue(last), a = lsnValue(at)
  return l !== null && a !== null && l > a ? Number(l - a) : 0
}
/** `saveable`: a dry answer for a recovery that has not begun, where the position is still the pageserver's last upload and a later upload would move it. A recovery that resumes from its mark has its position fixed. */
export function recoveryLoss(point: { lsn: string; heldBytes: number }, reachesAt: string | null, saveable: boolean): RecoveryLoss {
  const to = reachesAt ? `the last commit at ${reachesAt} (log position ${point.lsn})` : `log position ${point.lsn} (the store could not tell the moment of it)`
  const held = point.heldBytes > 0
    ? ` At least ${point.heldBytes} bytes were still held in the pageserver's memory past it${saveable ? `; asking again after the pageserver's next upload (within the checkpoint timeout) would save them` : ''}.`
    : ''
  return {
    amount: 'unknown',
    ...(held ? { atLeastBytes: point.heldBytes } : {}),
    note: `The recovered data reaches ${to}. Everything written after that is lost, and how much that is cannot be known: a pageserver that lost its disk does not know what it held, and the safekeepers that would are gone.${held}`,
  }
}

/** How long a call that needs the storage controller is asked again when it did not answer. */
export const CONTROLLER_ASK_AGAIN_S = 30
/** How long a call waits for the storage controller's list before it refuses (a controller that is down hangs the ask for the full minute of `storcon`). */
export const CONTROLLER_ASK_MS = 5000
/** The refusal of a call that reads the storage controller's list of safekeepers first, when the list did not come (no answer, or an answer that is not a list): it changes nothing, says what it waits for, and when to ask again. */
export function controllerWait(answer: { status: number; json: unknown } | null): { allow: true; list: any[] } | { allow: false; why: string; waitingFor: string; retryAfterS: number } {
  if (answer && answer.status === 200 && Array.isArray(answer.json)) return { allow: true, list: answer.json }
  const seen = answer ? `it answered ${answer.status}` : `it gave no answer: the connection was refused, or nothing came within ${CONTROLLER_ASK_MS / 1000} s`
  return { allow: false, waitingFor: 'the storage controller to answer', retryAfterS: CONTROLLER_ASK_AGAIN_S, why: `the storage controller is not back (${seen}); nothing was changed. Waiting for: the storage controller to answer. Ask again in about ${CONTROLLER_ASK_AGAIN_S} s` }
}

/** What `pickNode` says when no machine can take a replacement: the retirement's refusal tells the person to label one. */
export const NO_REPLACEMENT_MACHINE = 'no machine without another member of the set is alive'
/**
 * Whether a member whose machine is gone may be retired now. Retiring it before its replacement runs leaves, with the last member of a set, no StatefulSet, and then the control layer SEEDS three new members on the
 * machines its own settings (`SAFEKEEPER_SEED`) still name, which is the one that is gone: they stay Pending, and the operator's step that would correct the settings waits for every piece to be ready. So a member whose
 * Node is gone (read now, or marked `sk-nodegone-<id>`) is refused, with or without `force=1`, until the replacement made for it is Ready, and the refusal says what it waits for. It never refuses a member that answers
 * (a machine that came back), one whose Node exists (a disk that died: `sk-lost`), or one with no pod (a lost cluster's old members, which have no StatefulSet and must be retired before any new member exists).
 */
export function retirementWait(o: { id: number; machineGone: boolean; replacement: { newId: number; ready: boolean } | null; lastJobNote?: string }): { allow: true } | { allow: false; why: string; waitingFor: string; retryAfterS: number } {
  if (!o.machineGone || o.replacement?.ready) return { allow: true }
  const noMachine = !o.replacement && (o.lastJobNote ?? '').includes(NO_REPLACEMENT_MACHINE)
  const waitingFor = o.replacement
    ? `the replacement of safekeeper ${o.id}, member ${o.replacement.newId}, to be Ready`
    : noMachine
      ? 'a machine that can take the replacement: label one that holds no other member (kubectl label node <machine> peat.zabaca.com/machine=true)'
      : `the control layer to make the replacement of safekeeper ${o.id} (it starts about a minute after the machine's Node is gone, one member at a time)`
  return {
    allow: false, waitingFor, retryAfterS: CONTROLLER_ASK_AGAIN_S,
    why: `its machine is gone and its replacement does not run yet; retiring it now would leave the control layer to seed new members on the gone machine, where they stay Pending, and nothing was changed. Waiting for: ${waitingFor}. Ask again in about ${CONTROLLER_ASK_AGAIN_S} s`,
  }
}

/** A database's record as far as the recovery reads it. */
export interface RecoveryRecord { name: string; tenant: string; timeline: string; mode: string }
/**
 * Which records the recovery repoints and which it leaves: the database and its replicas share one timeline and move to the new one (the primary first); every other database of the tenant (its child branches, and a
 * branch's siblings) has a timeline of its own, which keeps its data and its ancestry (the old timeline stays as an ancestor, never deleted) and needs its own call when its safekeeper timeline is gone too.
 */
export function recoveryScope(records: RecoveryRecord[], d: RecoveryRecord): { repoint: string[]; others: string[] } {
  const same = records.filter((r) => r.tenant === d.tenant && r.timeline === d.timeline)
  return {
    repoint: [...same.filter((r) => r.mode === 'primary'), ...same.filter((r) => r.mode !== 'primary')].map((r) => r.name),
    others: records.filter((r) => r.tenant === d.tenant && r.timeline !== d.timeline && r.mode === 'primary').map((r) => r.name).sort(),
  }
}

/**
 * What a call does about the new timeline, which a rerun after a stop half way must not make twice: `absent` makes it (at the point the mark recorded, or the one just read); `ours` (it exists on the pageserver as a branch of
 * the old timeline) is adopted and the records repointed; `foreign` (it exists as something else) refuses.
 */
export function recoverStep(newTimeline: 'absent' | 'ours' | 'foreign'): { do: 'create' | 'adopt' | 'refuse'; why?: string } {
  if (newTimeline === 'absent') return { do: 'create' }
  if (newTimeline === 'ours') return { do: 'adopt' }
  return { do: 'refuse', why: 'the timeline the earlier call recorded exists and is not a branch of the old one' }
}

// ---- the recovery's second round (review of the first): the timeline's own members, a stop half way, and a restore from before the recovery point

/** A recovery's mark (`recovered-<old timeline>`, label `peat-recovered`): the ConfigMap's name, the tenant, the old timeline, the new one, the position it branches at, and how far the call got. */
export interface RecoveryMark { name: string; tenant: string; from: string; to: string; lsn: string; state: string }
/**
 * The members a timeline names itself (the hosts in its compute spec's `safekeeper_connstrings`) that the storage controller's list of members that are not decommissioned does not contain: a member decommissioned while it
 * still held the timeline is among them, and must be asked too. `listedHosts` are the hosts already probed (with or without a port).
 */
export function timelineOwnMembers(connstrings: string[], listedHosts: string[]): { id: number; host: string }[] {
  const listed = new Set(listedHosts.map((h) => h.split(':')[0]))
  const out = new Map<number, string>()
  for (const c of connstrings) {
    const host = c.split(':')[0]!
    const id = /^safekeeper-w(\d+)-0\./.exec(host)?.[1]
    if (id && !listed.has(host)) out.set(Number(id), host)
  }
  return [...out].map(([id, host]) => ({ id, host })).sort((a, b) => a.id - b.id)
}
/**
 * What one of those members said. A member that answers decides (200 knows it, 404 does not); one that does not answer but whose pod exists is silent (it may hold the timeline); one whose pod is gone (the decommission
 * removes the StatefulSet) cannot be asked and is counted as not holding it: that is every old member after a total loss, and a person who retired a member whose disk still held the timeline has taken it out of reach of this question.
 */
export function ownMemberProbe(o: { status: number | null; podExists: boolean }): TimelineProbe {
  if (o.status !== null && o.status >= 200 && o.status < 300) return 'knows'
  if (o.status === 404) return 'unknown'
  return o.podExists ? 'silent' : 'unknown'
}
/**
 * A recovery a stop left half way: the database's record already holds a recovery's new timeline (`to`), and records of the same tenant (its replicas: the primary is repointed first) still hold the old one (`from`). It is finished
 * before anything else is decided, because the new timeline is known to the safekeepers and the decision would refuse it as "nothing to recover". Null when there is nothing left to move.
 */
export function unfinishedRepoint(marks: RecoveryMark[], records: RecoveryRecord[], d: RecoveryRecord): { mark: RecoveryMark; names: string[] } | null {
  for (const mark of marks.filter((m) => m.tenant === d.tenant && m.to === d.timeline)) {
    const names = records.filter((r) => r.tenant === mark.tenant && r.timeline === mark.from).map((r) => r.name)
    if (names.length) return { mark, names }
  }
  return null
}
/**
 * The timeline a branch or restore of `timeline` at `lsn` must be taken from: the timeline itself, or, when the position is before the point a recovery made it branch at (the pageserver refuses a branch below its
 * branch point), the old timeline that recovery kept, and so on back along the recoveries.
 */
export function ancestorFor(marks: RecoveryMark[], timeline: string, lsn: string): string {
  const at = lsnValue(lsn)
  let tl = timeline
  for (let hops = 0; at !== null && hops < 32; hops++) {
    const m = marks.find((x) => x.to === tl)
    const point = m ? lsnValue(m.lsn) : null
    if (!m || point === null || at >= point) break
    tl = m.from
  }
  return tl
}
/** When the pageserver says a moment is before a timeline's records (`past`, or `nodata` on one that has no commit yet), the timeline the recovery that made it kept is where to look; null when there is none. */
export function olderTimelineFor(marks: RecoveryMark[], timeline: string, kind: string): string | null {
  if (kind !== 'past' && kind !== 'nodata') return null
  return marks.find((m) => m.to === timeline)?.from ?? null
}

// ---- a running compute's certificate (2026-11-21: nothing reloaded it)
// cert-manager renews a database's certificate 30 days before it expires (`renewBefore` 720 h of `duration` 8760 h, control.ts `certificate`) and updates the Secret `tls-<name>`; the kubelet updates the file the compute mounts,
// and Postgres reads `ssl_cert_file` only at start or on a reload (SIGHUP). A compute that stays up past the renewal serves the old certificate until it expires: the adapter (which verifies, against the platform CA and the
// name `<db>.peat-db.svc`) and every client that verifies then refuse it. Every database sleeps after 30 idle minutes (a start reads the new file), so only a compute that never goes 30 minutes quiet is exposed.

/**
 * The serial (hex) and the issue time (`notBefore`, in ms) of the first certificate of a PEM, or null when it cannot be read. **The reload is decided on the certificate itself, never on when its Secret was written**: a
 * database's first pod is admitted before cert-manager writes the Secret, and a label or an annotation on the Secret moves its managed fields' times, and neither is a new certificate (the review of 2026-11-21).
 */
export function certInfo(pem: string): { serial: string; notBeforeMs: number } | null {
  try {
    const c = new X509Certificate(pem)
    const notBeforeMs = Date.parse(c.validFrom)
    return Number.isFinite(notBeforeMs) ? { serial: c.serialNumber, notBeforeMs } : null
  } catch {
    return null
  }
}
/**
 * Whether a compute's Postgres is to be asked to reload now: the certificate in its Secret was issued AFTER the compute's container started (`startedAtMs` is the container's `state.running.startedAt`, which comes after
 * the volume is mounted, so a container that started later read this certificate or a newer one), the mounted file has had `settleMs` since the issue to follow (the kubelet updates a mounted Secret within a minute or two,
 * and a reload before that would read the old file), and this certificate, by its serial, was not already reloaded for.
 */
export function certNeedsReload(o: { notBeforeMs: number; startedAtMs: number; nowMs: number; serial: string; reloadedFor: string | undefined; settleMs: number }): boolean {
  if (!(o.notBeforeMs > 0) || !(o.startedAtMs > 0) || !o.serial) return false
  if (o.notBeforeMs <= o.startedAtMs) return false
  if (o.nowMs - o.notBeforeMs < o.settleMs) return false
  return o.reloadedFor !== o.serial
}

// ---- the machines' probes: which platform machine is declared dead

/**
 * How many seconds beyond the lease's own this control layer pod waits before it contends for the lease: none when no machine is preferred
 * (the default) or when this pod is on the preferred one, `waitS` on any other. So the preferred pod's contention comes first when the lease
 * is missing or its holder has gone; a pod that holds the lease renews it at once, whoever it is, and is never handed over by this.
 */
export function leaseWaitS(preferred: string, own: string, waitS: number): number {
  return preferred && own !== preferred ? waitS : 0
}

/** What a round of probes keeps of one machine: the answers in a row, and for a platform machine whether it is declared dead. */
export interface Probed { fails: number; oks: number }
export interface ProbedPlatform extends Probed { dead: boolean }
/** A witness also keeps whether it is down (`DEAD_AFTER` failed rounds in a row), for the log and the metric: it is never declared dead. */
export interface ProbedWitness extends Probed { down: boolean }
/**
 * One round of the kubelet probes. `answers` are each machine's answer of this round, the platform's and the witnesses' (the machines
 * outside the platform's that the control layer also probes: a keeper's outside machine, the controller's), in the order of the lists.
 * A platform machine is declared dead after `deadAfter` failed rounds in a row, unless half or more of the machines fail at once
 * ("everything is down" is more likely this program's own network than every machine). That rule is read twice and either reading
 * lets the declaration through: over the platform's machines alone (as it was before witnesses), or over all the machines probed, the
 * witnesses too. So a witness can only help: with two platform machines and two witnesses that answer, one lost machine is declared
 * (it is one of four, where it is half of two); a witness that is down never stops a declaration the platform's machines alone allow
 * (three platform machines, one lost, the keeper machine off). **A failed round counts toward a declaration only in a round where one is allowed**: in a round where half or more fail together the failure counts start again, so when a total cut heals unevenly the machine that is still failing is declared after its own `deadAfter` rounds from then, not at once on the rounds counted during the cut. A witness is never declared dead and so never tainted. **A pod that is not on a platform machine** (`offPlatform`: the control layer on machines of its own, `control.outside`)
 * counts the witnesses only while at least one platform machine answers it. A witness answers such a pod when the witness is on the pod's own
 * side of a cut, which is exactly when every platform machine would fail from where the pod stands; so with no platform machine answering, the
 * rule is read over the platform's machines alone and a total cut declares none. With one answering the pod is not cut off, and the witnesses
 * count as for any pod: a platform of two machines with one lost, and the keepers' and the controller's machines answering, declares the lost one
 * (one of four, not half of two). The witnesses are probed and told when they stop answering either way. The states are updated in
 * place; the machines newly declared dead and the ones that answer again, and the witnesses newly down and answering again, are
 * returned, for the log and the taint.
 */
export function judgeProbes<P extends ProbedPlatform, W extends ProbedWitness>(platform: P[], witnesses: W[], answers: { platform: boolean[]; witnesses: boolean[] }, deadAfter: number, offPlatform = false): { declared: P[]; recovered: P[]; witnessesDown: W[]; witnessesUp: W[] } {
  const failingPlatform = answers.platform.filter((a) => !a).length
  const failingAll = failingPlatform + answers.witnesses.filter((a) => !a).length
  const witnessesCount = !offPlatform || failingPlatform < platform.length
  const allowed = failingPlatform * 2 < platform.length || (witnessesCount && failingAll * 2 < platform.length + witnesses.length)
  const witnessesDown: W[] = [], witnessesUp: W[] = []
  witnesses.forEach((w, i) => {
    if (answers.witnesses[i]) { w.fails = 0; w.oks++ } else { w.oks = 0; w.fails++ }
    if (!w.down && w.fails >= deadAfter) { w.down = true; witnessesDown.push(w) }
    else if (w.down && w.oks >= deadAfter) { w.down = false; witnessesUp.push(w) }
  })
  const declared: P[] = [], recovered: P[] = []
  platform.forEach((s, i) => {
    // a failure counts toward a declaration only in a round in which one is allowed: in a round that is not (the machines failing together are half or more) the count starts again, so
    // that a cut that heals unevenly does not declare the machine that is still failing at once, on a count made while every machine failed
    if (answers.platform[i]) { s.fails = 0; s.oks++ } else { s.oks = 0; s.fails = allowed ? s.fails + 1 : 0 }
    if (!s.dead && s.fails >= deadAfter && allowed) { s.dead = true; declared.push(s) }
    else if (s.dead && s.oks >= deadAfter) { s.dead = false; recovered.push(s) }
  })
  return { declared, recovered, witnessesDown, witnessesUp }
}

// ---- the control layer's memory (2026-11-21: every control pod grew about 10 MiB an hour until the follower was OOM-killed at 256 MiB)
/**
 * Whether `host:port` accepts a TCP connection within `ms`: the probe of each machine's kubelet port (every `PROBE_EVERY_MS`, a few a second for the life of the pod) and of each compute's Postgres port.
 * **It uses Bun's own sockets, not `node:net`:** a loop of `net.connect` and `destroy` (the first form of this probe) took a Bun 1.3.14 process from 115 to 175 MiB in 200,000 connects, in steps and never back,
 * while `Bun.connect` plus `end` stayed at 77 MiB from 40,000 connects on (read 2026-11-21 against a local listener, the same Bun as the pod's image); the control layer's growth is the first, at its probe rate.
 * A connection that opens after the time ran out is ended at once, so a slow host is not left with sockets.
 */
export function tcpUp(host: string, port: number, ms: number): Promise<boolean> {
  return new Promise<boolean>((resolve) => {
    let done = false
    const finish = (up: boolean) => { if (done) return; done = true; clearTimeout(timer); resolve(up) }
    const timer = setTimeout(() => finish(false), ms)
    Bun.connect({
      hostname: host,
      port,
      socket: {
        open(socket) { finish(true); try { socket.end() } catch { /* already closed */ } },
        data() {},
        close() {},
        error() { finish(false) },
        connectError() { finish(false) },
      },
    }).catch(() => finish(false))
  })
}
/** The process's memory as gauges (bytes): resident set, JS heap in use and reserved, native memory outside the heap, and ArrayBuffers: the figures that say whether a growth is garbage, the heap or the native side. */
export function memoryGauges(m: { rss: number; heapUsed: number; heapTotal: number; external: number; arrayBuffers: number }): Record<string, number> {
  return { process_rss_bytes: m.rss, process_heap_used_bytes: m.heapUsed, process_heap_total_bytes: m.heapTotal, process_external_bytes: m.external, process_array_buffers_bytes: m.arrayBuffers }
}


/**
 * Whether a compute's pod has a machine yet (2026-11-21, follow-ups "Tenants wait without saying why when the machines are full"): about five computes fit at once, and a sixth sits Pending with
 * `PodScheduled=False, reason Unschedulable, message "0/3 nodes are available: 3 Insufficient memory..."` while its client's connection runs out its 120 s. `placed` once the pod has a machine, `refused` with
 * the scheduler's own words once it says it cannot be placed, `waiting` while there is no pod yet or the scheduler has not looked (a few hundred milliseconds). A pod that is on its way out is `waiting`, not placed.
 */
export type PlacementVerdict = { kind: 'placed' } | { kind: 'refused'; reason: string } | { kind: 'waiting' }
export function placementVerdict(pod: any | null | undefined): PlacementVerdict {
  if (!pod || pod.metadata?.deletionTimestamp) return { kind: 'waiting' }
  if (pod.spec?.nodeName) return { kind: 'placed' }
  const c = (pod.status?.conditions ?? []).find((x: any) => x?.type === 'PodScheduled' && x?.status === 'False' && x?.reason === 'Unschedulable')
  if (!c) return { kind: 'waiting' }
  return { kind: 'refused', reason: String(c.message ?? 'the scheduler found no machine for it').replace(/\s+/g, ' ').trim().slice(0, 300) }
}

/**
 * Whether the scheduler refused the pod for want of memory: its Unschedulable message says memory is insufficient. The same reason also covers a taint, an affinity rule or too little CPU,
 * which a smaller memory step cannot help; only this is a reason to take a step down.
 */
export const refusedForMemory = (pod: any | null | undefined): boolean => {
  const v = placementVerdict(pod)
  return v.kind === 'refused' && /insufficient memory/i.test(v.reason)
}

/**
 * The Deployment of a compute's pod when the pod is refused where that Deployment has an older placement than the machines now have, else null: the scheduler says it cannot place the pod, and `placementOps` (the patch
 * that gives the Deployment the placement of now) is not empty for it. A machine taint that evicts (NoExecute) makes this of every awake compute at once, and each pod made again from the old template would be
 * unplaceable for as long as the control layer waits before it replaces a stuck pod; replaced now, with the Deployment brought current first (`replaceInOrder`), it is made again where it can run. Only that case: a pod
 * refused by a Deployment that has the placement of now (no room on the machines) is not, and is not replaced over and over. The Deployment is read only for a pod the scheduler has refused, since the loop that asks
 * runs over every compute every few seconds.
 */
export async function deploymentWithOldPlacement(pod: any, readDeployment: () => Promise<any | null>, placementOps: (deployment: any) => object[]): Promise<any | null> {
  if (placementVerdict(pod).kind !== 'refused') return null
  const deployment = await readDeployment()
  return deployment && placementOps(deployment).length > 0 ? deployment : null
}

/**
 * Whether a compute pod's replacement may bring its Deployment's placement current: the pod is the Deployment's sole pod, the one it is
 * running. A pod counts as one the Deployment runs when it is owned (its ReplicaSet made it), not on its way out, and not ended (phase
 * Failed, Succeeded or Unknown, reason Evicted or lost); `podsOfCompute` is every pod of that compute, the pod itself listed or not. (This
 * is not `livePod`'s sense, the newest pod not terminating.) Patching a Deployment's template rolls the pod its ReplicaSet has now, so when
 * the pod being replaced is an ended leftover, one terminating on a dead machine, or a bare pod, the ReplicaSet has usually already made the
 * pod that serves, and a patch would restart a database that is serving a second time; the pod is only deleted then, and its Deployment is
 * left to the path that owns it (the at-once replacement or the stuck one brings it current if its own pod cannot be placed).
 */
export function soleDeploymentPod(pod: any, podsOfCompute: any[]): boolean {
  const runs = (p: any) => !p?.metadata?.deletionTimestamp && Boolean(p?.metadata?.ownerReferences?.length) && !['Failed', 'Succeeded', 'Unknown'].includes(p?.status?.phase) && !['Evicted', 'NodeLost'].includes(p?.status?.reason)
  return runs(pod) && !podsOfCompute.some((p) => p?.metadata?.uid !== pod?.metadata?.uid && runs(p))
}

/**
 * Gives a Deployment the placement of now (`patch` with `placementOps`, none when it has it). Whether it is current: false when there is no
 * Deployment to read, or when it has an older placement and `mayPatch` says no (asked only then: it reads the compute's pods); a refused
 * patch throws.
 */
export async function givePlacement(deployment: any | null, placementOps: (deployment: any) => object[], patch: (ops: object[]) => Promise<void>, mayPatch: () => Promise<boolean> = async () => true): Promise<boolean> {
  if (!deployment) return false
  const ops = placementOps(deployment)
  if (ops.length === 0) return true
  if (!(await mayPatch())) return false
  await patch(ops)
  return true
}

/**
 * A compute pod's replacement, in its order: the spec it will read refreshed, its Deployment given the placement of now (so the pod made next can be placed), the pod deleted. A step that fails is logged and the next is
 * done, as it always was, except where `placementRequired` (the at-once replacement of a pod refused for its Deployment's placement): then a Deployment that could not be brought current ends it with the pod kept, since
 * the pod made next would be refused as this one is. Whether the pod was deleted; `replaceAtOnce` says what a kept pod then waits for.
 */
export async function replaceInOrder(a: { name: string; log: (line: string) => void; placementRequired: boolean; refresh: () => Promise<void>; place: () => Promise<boolean>; remove: () => Promise<void> }): Promise<boolean> {
  await a.refresh().catch((e) => a.log(`refresh spec ${a.name}: ${e}`))
  const placed = await a.place().catch((e) => { a.log(`place compute-${a.name}: ${e}`); return false })
  if (!placed && a.placementRequired) return false
  await a.remove()
  return true
}

/**
 * The at-once replacement of one compute pod (reconcileComputes calls it at every look at every pod, ahead of the ordinary checks). `deleted`: the pod was refused for its Deployment's old placement and was replaced; that is its end.
 * `kept`: it was refused so, but the Deployment could not be brought current (`replace` says it deleted nothing); the pod's uid is put in `refusedUids`. `not this case`: anything else, with nothing read for a pod that is
 * not refused, and for a pod in `refusedUids` nothing read or patched again. A kept pod is left to the ordinary checks, so the stuck one replaces it once it is older than STUCK_S, as it did before the at-once path
 * existed (and deletes whatever the patch does); a refused patch costs one attempt per pod, not one per look. `refusedUids` is the caller's to forget the uids of pods that are gone.
 */
export async function replaceAtOnce(pod: any, refusedUids: Set<string>, readDeployment: () => Promise<any | null>, placementOps: (deployment: any) => object[], replace: (deployment: any) => Promise<boolean>): Promise<'deleted' | 'kept' | 'not this case'> {
  const uid = String(pod?.metadata?.uid ?? '')
  if (refusedUids.has(uid)) return 'not this case'
  const deployment = await deploymentWithOldPlacement(pod, readDeployment, placementOps)
  if (!deployment) return 'not this case'
  if (await replace(deployment)) return 'deleted'
  refusedUids.add(uid)
  return 'kept'
}

/**
 * One look of a start at its compute (control.ts `startPlaced`). `placed` once the pod has a machine; `refused` only when this pod was Unschedulable at `refuseAfter` looks in a row (this one included) AND the look has
 * ended AND no compute pod anywhere is on its way out (a stopping compute frees its memory in seconds, and a wake the gateway would have held for its 120 s would have been placed); otherwise `waiting`, and the caller
 * goes on as before. `refusedLooks` is the count to carry to the next look: it resets whenever the pod is not Unschedulable.
 */
export function startVerdict(a: { mine: any[]; pods: any[]; refusedLooks: number; lookEnded: boolean; refuseAfter: number }): { kind: 'placed' | 'waiting' | 'refused'; refusedLooks: number; reason: string } {
  const live = a.mine.filter((p) => !p?.metadata?.deletionTimestamp).sort((x, y) => (x.metadata?.creationTimestamp < y.metadata?.creationTimestamp ? 1 : -1))
  const v = placementVerdict(live[0])
  if (v.kind === 'placed') return { kind: 'placed', refusedLooks: 0, reason: '' }
  if (v.kind === 'waiting') return { kind: 'waiting', refusedLooks: 0, reason: '' }
  const looks = a.refusedLooks + 1
  const leaving = a.pods.some((p) => !!p?.metadata?.deletionTimestamp)
  if (a.lookEnded && looks >= a.refuseAfter && !leaving) return { kind: 'refused', refusedLooks: looks, reason: v.reason }
  return { kind: 'waiting', refusedLooks: looks, reason: v.reason }
}

/** Waits for a promise for at most `ms`: `{ done: true, value }` when it settles first (a rejection still rejects), `{ done: false }` when the time runs out first (the work goes on, its answer is ignored). */
export async function within<T>(ms: number, work: Promise<T>): Promise<{ done: true; value: T } | { done: false }> {
  let timer: ReturnType<typeof setTimeout> | undefined
  const late = new Promise<{ done: false }>((res) => { timer = setTimeout(() => res({ done: false }), Math.max(0, ms)) })
  try { return await Promise.race([work.then((value) => ({ done: true as const, value })), late]) } finally { clearTimeout(timer) }
}

const policyKey = (v: unknown): string => String(v).toLowerCase().replace(/_/g, '')
/** A secondary location's download progress (the pageserver's `secondary/status`) as a problem, or null when it is warm: a heatmap has been seen and every layer in it is on disk. */
export function secondaryWarmProblem(status: any): string | null {
  if (!status || typeof status !== 'object') return 'its download status is unreadable'
  if (!status.heatmap_mtime) return 'no heatmap has been downloaded yet'
  const have = Number(status.layers_downloaded), total = Number(status.layers_total)
  if (!(have >= total) || !(Number(status.bytes_downloaded) >= Number(status.bytes_total))) return `${have} of ${total} layers downloaded (${Number(status.bytes_downloaded)} of ${Number(status.bytes_total)} bytes)`
  return null
}
/** What the controller holds for a shard and what the pageservers hold, for `staleErrorProblem`: the controller's generation and intent, the locations it has observed, and what each pageserver says it holds attached. */
export interface ShardLocations {
  generation: number | null
  intent: { attached: number | null; secondary: number[] }
  observed: Record<string, { mode: string; generation: number | null } | undefined>
  /** per pageserver node id: the tenant as that pageserver lists it (`GET /v1/tenant`), absent when it does not list it */
  held: Record<string, { attached: boolean; generation: number | null } | undefined>
}
/**
 * The locations `staleErrorProblem` compares, for the shards that carry an error: the controller's (`GET /debug/v1/tenant`) and what each
 * pageserver lists (`GET /v1/tenant`, by tenant id). None when a pageserver did not answer (`undefined` in `held`): the shard then stays a
 * problem.
 */
export function shardLocations(debug: any[], held: Record<string, Map<string, { attached: boolean; generation: number | null }> | undefined>, withError: Set<string>): Map<string, ShardLocations> {
  const out = new Map<string, ShardLocations>()
  if (Object.values(held).some((h) => h === undefined)) return out
  for (const d of debug) {
    const id = String(d.tenant_shard_id)
    if (!withError.has(id)) continue
    out.set(id, {
      generation: typeof d.generation === 'number' ? d.generation : null,
      intent: { attached: d.intent?.attached ?? null, secondary: (d.intent?.secondary ?? []) as number[] },
      observed: Object.fromEntries(Object.entries(d.observed?.locations ?? {}).map(([n, v]: [string, any]) => [n, v?.conf ? { mode: String(v.conf.mode), generation: v.conf.generation ?? null } : undefined])),
      held: Object.fromEntries(Object.entries(held).map(([n, h]) => [n, h!.get(id)])),
    })
  }
  return out
}
/** The shards that carry an error (`last_error`), by id. */
export const shardsWithError = (tenants: any[]): Set<string> => new Set<string>(tenants.flatMap((t) => (t.shards ?? []) as any[]).filter((s) => s.last_error).map((s) => String(s.tenant_shard_id)))
/**
 * Whether a shard's `last_error` is a leftover: this version of the controller never clears one (a reconcile that succeeds leaves it; only a later error replaces it, and a restart empties it), so after a failed
 * compute notification that was retried and settled the string stays. It is a leftover, and so only a warning, when the shard is not reconciling, has no compute notification pending, **and the controller's intent, what it
 * has observed and what the pageservers themselves hold all agree**: the intended attached node holds it attached at the controller's generation (by the controller's observation and by that pageserver's own list), no other
 * pageserver lists it attached, and every intended secondary is observed as a secondary. In every other case (no locations to compare included) it is a problem. Returns null for a leftover, else why not.
 */
export function staleErrorProblem(shard: { is_reconciling?: boolean; is_pending_compute_notification?: boolean }, loc: ShardLocations | undefined): string | null {
  if (shard.is_reconciling) return 'it is reconciling'
  if (shard.is_pending_compute_notification) return 'a compute notification is pending'
  if (!loc) return 'its locations could not be compared'
  const A = loc.intent.attached
  if (A === null || A === undefined || loc.generation === null || loc.generation === undefined) return 'it has no attached intent or no generation'
  const obs = loc.observed[String(A)]
  if (!obs || !/^Attached/.test(obs.mode) || obs.generation !== loc.generation) return `the controller observes node ${A} as ${obs ? `${obs.mode} at generation ${obs.generation}` : 'nothing'}, not attached at generation ${loc.generation}`
  const held = loc.held[String(A)]
  if (!held || !held.attached || held.generation !== loc.generation) return `node ${A} itself lists it as ${held ? `${held.attached ? 'attached' : 'not attached'} at generation ${held.generation}` : 'not held'}, not attached at generation ${loc.generation}`
  for (const [node, h] of Object.entries(loc.held)) if (node !== String(A) && h?.attached) return `node ${node} also lists it attached`
  for (const sec of loc.intent.secondary) { const o = loc.observed[String(sec)]; if (!o || o.mode !== 'Secondary') return `the intended secondary on node ${sec} is observed as ${o ? o.mode : 'nothing'}` }
  return null
}
/**
 * What the platform's storage looks like to the move of an image (the upgrade's check between steps): the storage controller's node list and tenant list, judged. Nothing is a problem that a settled platform
 * does not show: every node `Active` for availability and scheduling, every shard attached to an Active node, no reconciliation or compute notification pending, no splitting or importing, no error left on a shard that
 * is not a leftover (`staleErrorProblem`: a leftover is a warning), as many secondaries as the tenant's policy asks for, **and, when `statuses` is given (key `<shard>/<node>`, the pageserver's `secondary/status` of that
 * secondary), each of them warm**: a second pageserver restarted before the first one's copies have finished downloading would fail over onto cold ones. `locations` (by shard) is what `staleErrorProblem` compares.
 */
export function storageStateReport(nodes: any[], tenants: any[], expectedNodes: number[], statuses?: Map<string, any>, locations?: Map<string, ShardLocations>): { problems: string[]; warnings: string[] } {
  const problems: string[] = []
  const warnings: string[] = []
  const byId = new Map<number, any>(nodes.map((n) => [Number(n.id), n]))
  for (const id of expectedNodes) {
    const n = byId.get(id)
    if (!n) { problems.push(`node ${id} is not registered`); continue }
    if (n.availability !== 'Active') problems.push(`node ${id} availability is ${JSON.stringify(n.availability)}`)
    if (n.scheduling !== 'Active') problems.push(`node ${id} scheduling is ${JSON.stringify(n.scheduling)}`)
  }
  for (const t of tenants) {
    const secondariesWanted = Number(t?.policy?.Attached ?? 0)
    for (const s of (t.shards ?? []) as any[]) {
      const id = String(s.tenant_shard_id ?? t.tenant_id).slice(0, 8)
      const at = s.node_attached
      if (at === null || at === undefined) problems.push(`shard ${id} is attached nowhere`)
      else if (byId.get(Number(at))?.availability !== 'Active') problems.push(`shard ${id} is attached to node ${at}, which is not Active`)
      if (s.last_error) {
        const why = staleErrorProblem(s, locations?.get(String(s.tenant_shard_id)))
        if (why === null) warnings.push(`shard ${id} still shows an old error, a leftover (nothing pending; the controller and both pageservers agree on where it is attached): ${String(s.last_error).slice(0, 120)}`)
        else problems.push(`shard ${id} has an error that is not a leftover (${why}): ${String(s.last_error).slice(0, 120)}`)
      }
      if (s.is_reconciling) problems.push(`shard ${id} is reconciling`)
      if (s.is_pending_compute_notification) problems.push(`shard ${id} has a compute notification pending`)
      if (s.is_splitting) problems.push(`shard ${id} is splitting`)
      if (s.is_importing) problems.push(`shard ${id} is importing`)
      if (s.scheduling_policy && s.scheduling_policy !== 'Active') problems.push(`shard ${id} scheduling policy is ${s.scheduling_policy}`)
      const secondaries = (s.node_secondary ?? []) as number[]
      if (secondaries.length < secondariesWanted) problems.push(`shard ${id} has ${secondaries.length} of ${secondariesWanted} secondaries`)
      if (statuses) for (const sec of secondaries) {
        const why = secondaryWarmProblem(statuses.get(`${s.tenant_shard_id}/${sec}`))
        if (why) problems.push(`shard ${id}'s secondary on node ${sec} is not warm: ${why}`)
      }
    }
  }
  return { problems, warnings }
}
export const storageStateProblems = (nodes: any[], tenants: any[], expectedNodes: number[], statuses?: Map<string, any>, locations?: Map<string, ShardLocations>): string[] => storageStateReport(nodes, tenants, expectedNodes, statuses, locations).problems
/** Whether a drain of node `id` has finished: the controller has put it to `PauseForRestart` (its own last step) and no shard is attached to it. `why` says what is left. */
export function nodeDrainState(nodes: any[], tenants: any[], id: number): { done: boolean; why: string } {
  const n = nodes.find((x) => Number(x.id) === id)
  if (!n) return { done: false, why: `node ${id} is not registered` }
  const attached = tenants.flatMap((t) => (t.shards ?? []) as any[]).filter((s) => Number(s.node_attached) === id).length
  const pol = policyKey(n.scheduling)
  if (pol !== 'pauseforrestart') return { done: false, why: `node ${id} scheduling is ${JSON.stringify(n.scheduling)}, ${attached} shards still attached` }
  if (attached > 0) return { done: false, why: `${attached} shards are still attached to node ${id}` }
  return { done: true, why: '' }
}
/** Whether a fill of node `id` has finished: the node is available and its scheduling is back to `Active` (the controller sets `Filling` while it moves shards onto it). */
export function nodeFillState(nodes: any[], id: number): { done: boolean; why: string } {
  const n = nodes.find((x) => Number(x.id) === id)
  if (!n) return { done: false, why: `node ${id} is not registered` }
  if (n.availability !== 'Active') return { done: false, why: `node ${id} availability is ${JSON.stringify(n.availability)}` }
  if (policyKey(n.scheduling) !== 'active') return { done: false, why: `node ${id} scheduling is ${JSON.stringify(n.scheduling)}` }
  return { done: true, why: '' }
}

// ---- a database's Postgres major version
// A database's timeline carries one version fixed at creation (the storage controller's `pg_version`), and its compute must be that version's image: a branch, a restore and a recovered timeline are of the parent's version
// and the compute that serves any of them is that version's. The version is part of the database's record (`pg`); **a record without it is 18**, every database made before 2026-11-26 (`UNRECORDED_PG_VERSION`: this never moves, it
// is what those records are). **19 is the default of a request that names none** (`DEFAULT_PG_VERSION`, since 2026-11-26); `pg_version: 18` still asks for the old one.
export const PG_VERSIONS = [18, 19] as const
export const UNRECORDED_PG_VERSION = 18
export const DEFAULT_PG_VERSION = 19

/** The version a database's record holds: `pg` absent (made before the field existed) is 18; anything but a version the platform runs is an error, never a guess. */
export function pgVersionOf(recorded: string | undefined): number {
  if (recorded === undefined || recorded === '') return UNRECORDED_PG_VERSION
  const v = Number(recorded)
  if (!(PG_VERSIONS as readonly number[]).includes(v)) throw new Error(`a database record names Postgres ${JSON.stringify(recorded)}, which the platform does not run`)
  return v
}

/** The version a create call asks for (`pg_version`, a number or a numeric string): absent is `DEFAULT_PG_VERSION` (19), and a version the platform does not run is refused. */
export function requestedPgVersion(asked: unknown, byDefault: number = DEFAULT_PG_VERSION): number {
  if (asked === undefined || asked === null || asked === '') return byDefault
  const v = Number(asked)
  if (!(PG_VERSIONS as readonly number[]).includes(v)) throw new Error(`pg_version must be one of ${PG_VERSIONS.join(', ')}, not ${JSON.stringify(asked)}`)
  return v
}

/** The compute image of a version, from the control layer's environment (`COMPUTE_IMAGE` for 18, `COMPUTE_IMAGE_PG19` for 19). A version with no image set is refused: nothing is made that no compute could serve. */
export function computeImageFor(pg: number, images: Record<number, string | undefined>): string {
  const image = images[pg]
  if (!image) throw new Error(`no compute image is set for Postgres ${pg}`)
  return image
}

/**
 * What the control layer answers a caller held to `cls` (its pod address's class) calling `method path`: `pass`, `refuse` (403), or
 * `again` (503, call again) for an address in no class calling what some class may. That is most likely a pod so new that the API server
 * does not list its address yet: a storage controller sends its first notification within a second of starting, and a 403 is an answer it
 * never retries and keeps as the shard's last error. `again` admits nothing.
 */
export function callerVerdict(routes: Record<string, [string, RegExp][]>, cls: string, method: string, path: string): 'pass' | 'again' | 'refuse' {
  const may = (c: string) => routes[c]!.some(([m, re]) => m === method && re.test(path))
  if (may(cls)) return 'pass'
  return cls === 'unknown' && Object.keys(routes).some((c) => c !== 'unknown' && may(c)) ? 'again' : 'refuse'
}
