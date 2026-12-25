// Part of the control layer's program (src/control.ts says what the program is): a compute: its spec, the key compute_ctl trusts, and the Deployment of one pod it is.
import { createHash, createHmac, createPrivateKey, generateKeyPairSync, pbkdf2Sync, randomBytes, sign as edSign } from 'node:crypto'
import { type Db, dbObjectPath } from '../records'
import { READY_ASLEEP, sharedBuffersOf } from '../databases'
import { MOVE_SCRIPT_CONFIG_MAP, MOVE_TARGET_LABEL } from '../move'
import { computePlacement } from '../names'
import { computeImageFor, placementPatch } from '../storage-spec'
import { CACHE_RULE, CNS, COMPUTE_IMAGES, COMPUTE_SHM, CONTROL_URL, LFC_STATE, COMPUTE_SETTINGS_STAMP, COMPUTE_MEMORY_LIMIT, COMPUTE_MEMORY_REQUEST, NAMES, NS, PEAT_LABEL, PEAT_LABEL_VALUE, PGDATA_LIMIT, REPLICA_CATCHUP_S, STEP_SETTINGS } from './config'
import { apply, kube, observedNode, ok, pageserverHost, safekeepersOf, scoped, tenantToken } from './cluster'
import { dbObject, getDb, patchDbStatus } from './db-records'
import { rootOf, tlsSecret } from './database'
import { CACHE_FOLLOWS_MARK, cacheFollowStep, cacheInUseMb, cacheVolumeMi, dataVolumeMi, diskRequestMi, type Memory, quantityBytes, watcherScript, withConfMb } from '../usage'
import { planStart, type StartPlan, STEP_ANNOTATION } from '../steps'
import { isNotCompute, ROLL_LABEL, SETTINGS_ANNOTATION } from '../rollover'
import { endpointOf, lfcConfLine, lfcSpecLines } from '../lfc'

// The gateways read each database's port from `GET /services` (built from the records below): there is no Service per database in the gateways' namespace, only the one front door `pg-front`.

// ---- the compute's spec, as neon_local writes one for an endpoint (control_plane/src/endpoint.rs), reduced to what a pod needs
// The salt is the caller's, kept: a database's stored verifier is then the same at every start of its compute (the pooler keeps the keys a client's login proved and logs in to the compute with them, which a compute
// started again with a new salt would refuse). A database's salt is drawn at random once and kept in its login Secret (`loginSalt`); a role made for one use takes a fresh one.
export function scram(password: string, iterations = 4096, salt: Buffer = randomBytes(16)): string {
  const salted = pbkdf2Sync(password, salt, iterations, 32, 'sha256')
  const clientKey = createHmac('sha256', salted).update('Client Key').digest()
  const storedKey = createHash('sha256').update(clientKey).digest()
  const serverKey = createHmac('sha256', salted).update('Server Key').digest()
  return `SCRAM-SHA-256$${iterations}:${salt.toString('base64')}$${storedKey.toString('base64')}:${serverKey.toString('base64')}`
}
// TLS for logins: the certificate and key are the database's own, from the Secret `tls-<db>` that cert-manager makes for its Certificate (the platform's CA signs it) and the pod mounts at /tls; hba_file is the
// platform's ConfigMap `peat-pg-hba`, mounted at /hba (a remote login must be TLS and scram-sha-256)
const TLS_CONF = ["ssl=on", "ssl_cert_file='/tls/tls.crt'", "ssl_key_file='/tls/tls.key'", "ssl_min_protocol_version='TLSv1.2'", "hba_file='/hba/pg_hba.conf'"]
const BASE_CONF = [...TLS_CONF, 'effective_io_concurrency=2', 'fsync=off', 'wal_level=logical', 'wal_sender_timeout=5s', 'wal_keep_size=0', 'restart_after_crash=off', "shared_preload_libraries='neon'", "listen_addresses='0.0.0.0'"]
// neon.max_cluster_size: the lag limits do nothing while it is negative, which is its default; 0 turns them on and sets no size limit
const PRIMARY_CONF = ['neon.max_cluster_size=0', 'max_replication_write_lag=15MB', 'max_replication_flush_lag=10GB', "synchronous_standby_names='walproposer'"]

// The compute's wait on a pageserver that has stopped answering: a backend with a request in flight on a connection that the pageserver's death did not close waits for the whole of
// `neon.pageserver_response_disconnect_timeout` (150 s by default, read from a running compute) before it drops the connection and reconnects to the pageserver the hook's /configure has since written.
// The stalls work (2026-11-19) found that this is what stalls reads for 135 to 153 s after a pageserver's loss, repoint or no repoint. PS_RESPONSE_DISCONNECT_MS (unset: Neon's default) sets it in the spec.
const PS_RESPONSE_DISCONNECT_MS = process.env['PS_RESPONSE_DISCONNECT_MS']
// A backend that reconnects after that wait dials the address the spec held when it started; to a power-cut host a connect() hangs for the kernel's SYN retries (about 127 s) and no connect timeout applies
// (libpagestore uses PQconnectStartParams and its own wait loop). libpq's `tcp_user_timeout` (ms) is a socket option set before connect(), so it bounds that dial. PS_CONN_OPTS (unset: none) is appended
// to the pageserver connection string, e.g. "?tcp_user_timeout=5000".
const PS_CONN_OPTS = process.env['PS_CONN_OPTS'] ?? ''
export const psConnstr = (host: string) => `postgresql://no_user@${host}:6400${PS_CONN_OPTS}`

/** Where the local cache's file is, on a volume of its own (twice the cache, cacheVolumeMi), so the cache can never take the scratch directory's room nor the scratch the cache's. */
export const CACHE_DIR = '/var/cache/peat'

/** What a compute is started with that depends on the database: its memory limit (the cache's size in use follows it), its buffer and connection limit (the step's), and the largest its cache may be (0: no cache). */
export interface ComputeStart { memoryLimit: string; sharedBuffers: string; maxConnections: number; cacheMb: number }
export const startOf = (plan: StartPlan): ComputeStart => ({ memoryLimit: plan.memory.limit, sharedBuffers: plan.sharedBuffers, maxConnections: plan.maxConnections, cacheMb: plan.cacheMb })
export function computeSpec(d: Db, password: string, pageserver: string, sk: { members: string[]; generation: number }, jwk: any, start: ComputeStart, standbyOfPrimary = false, salt?: Buffer) {
  const conf = [...BASE_CONF, `max_connections=${start.maxConnections}`, `shared_buffers=${start.sharedBuffers}`]
  // the local cache: its largest size (the database's own most, which the cache's volume is made for) is fixed at the compute's start; its size in use is the memory the compute has now and is changed by a reload
  // as that changes (followCacheToMemory below), up to the largest
  // (the file is on the pod's `cache` volume: startCompute writes these lines only for a pod it makes from the current template, which has the volume at this size)
  if (start.cacheMb > 0) conf.push(CACHE_FOLLOWS_MARK, `neon.max_file_cache_size=${start.cacheMb}MB`, `neon.file_cache_size_limit=${cacheInUseMb(quantityBytes(start.memoryLimit) ?? 0, start.cacheMb)}MB`, `neon.file_cache_path='${CACHE_DIR}/file.cache'`)
  // the cache's hot set across a sleep (lfc.ts): the list of pages it holds is saved to the control layer (see the spec lines below) and read back at the next start; this line bounds both
  conf.push(...lfcConfLine(LFC_STATE, { cacheMb: start.cacheMb, standbyOfPrimary }))
  if (PS_RESPONSE_DISCONNECT_MS) conf.push(`neon.pageserver_response_disconnect_timeout=${PS_RESPONSE_DISCONNECT_MS}`)
  if (d.mode === 'primary') conf.push(...PRIMARY_CONF)
  else {
    // a replica streams from the safekeepers (neon_local's Replica configuration)
    const hosts = sk.members.map((m) => m.split(':')[0]).join(',')
    const ports = sk.members.map((m) => m.split(':')[1]).join(',')
    // a rollover's standby takes over as the primary: the settings that Postgres reads only when it starts, and that a promotion therefore cannot change, are the primary's from the start (not the synchronous standby: promotion sets it)
    if (standbyOfPrimary) conf.push(...PRIMARY_CONF.filter((l) => !l.startsWith('synchronous_standby_names')))
    conf.push(`primary_conninfo='host=${hosts} port=${ports} options=''-c timeline_id=${d.timeline} tenant_id=${d.tenant}'' application_name=replica replication=true'`, `primary_slot_name='repl_${d.timeline}_'`, 'hot_standby=on', 'recovery_prefetch=off')
  }
  return {
    spec: {
      format_version: 1.0, suspend_timeout_seconds: -1, skip_pg_catalog_updates: false,
      cluster: { roles: [{ name: 'app', encrypted_password: scram(password, 4096, salt), options: null }], databases: [{ name: 'app', owner: 'app', options: null, restrict_conn: false, invalid: false }], settings: null, postgresql_conf: conf.join('\n') + '\n' },
      tenant_id: d.tenant, timeline_id: d.timeline, endpoint_id: endpointOf(d.name),
      mode: d.mode === 'primary' ? 'Primary' : 'Replica',
      pageserver_connstring: psConnstr(pageserver),
      safekeeper_connstrings: d.mode === 'primary' ? sk.members : [],
      safekeepers_generation: d.mode === 'primary' ? sk.generation : null,
      storage_auth_token: tenantToken(d.tenant), shard_stripe_size: 2048,
      ...lfcSpecLines(LFC_STATE, { cacheMb: start.cacheMb, standbyOfPrimary, controlAddr: CONTROL_URL.replace(/^http:\/\//, ''), token: tenantToken(d.tenant) }),
    },
    compute_ctl_config: { jwks: { keys: [jwk] } },
  }
}

// ---- the key compute_ctl trusts for its /configure (an Ed25519 JWK in the spec's compute_ctl_config; a token with scope compute_ctl:admin and audience compute). One key per platform, kept in a Secret.
let jwtKey: { jwk: any; privatePem: string } | undefined
async function jwtKeyPair() {
  if (jwtKey) return jwtKey
  const got = await kube('GET', `/api/v1/namespaces/${NS}/secrets/peat-compute-jwt`)
  if (got.status === 200) {
    jwtKey = { jwk: JSON.parse(Buffer.from(got.json.data.jwk, 'base64').toString()), privatePem: Buffer.from(got.json.data.private, 'base64').toString() }
    return jwtKey
  }
  const { publicKey, privateKey } = generateKeyPairSync('ed25519')
  const jwk = { ...(publicKey.export({ format: 'jwk' }) as any), kid: 'peat', use: 'sig', alg: 'EdDSA' }
  const privatePem = privateKey.export({ format: 'pem', type: 'pkcs8' }) as string
  const made = await kube('POST', `/api/v1/namespaces/${NS}/secrets`, { apiVersion: 'v1', kind: 'Secret', metadata: { name: 'peat-compute-jwt', namespace: NS }, stringData: { jwk: JSON.stringify(jwk), private: privatePem } })
  if (made.status === 409) return jwtKeyPair() // another call made it first
  ok(made, 'make jwt key')
  jwtKey = { jwk, privatePem }
  return jwtKey
}
const b64u = (b: Buffer | string) => Buffer.from(b).toString('base64url')
export async function adminToken(): Promise<string> {
  const k = await jwtKeyPair()
  const head = b64u(JSON.stringify({ alg: 'EdDSA', typ: 'JWT', kid: 'peat' }))
  const body = b64u(JSON.stringify({ scope: 'compute_ctl:admin', aud: ['compute'], exp: Math.floor(Date.now() / 1000) + 300 }))
  const sig = edSign(null, Buffer.from(`${head}.${body}`), createPrivateKey(k.privatePem))
  return `${head}.${body}.${b64u(sig)}`
}

// ---- a compute is a Deployment of one pod
// A bare pod is not enough: when its machine was power cut the pod stayed `Unknown` and nothing replaced it (13 to 27 minutes in the first drills, until a hand repair). So the owner is a Deployment
// `compute-<name>` (replicas 1 awake, 0 asleep), so Kubernetes makes the pod again, and the reconciler below treats a compute that is unknown, stuck or on a dead machine as gone and replaces it faster than
// Kubernetes does. The spec each pod reads is the Secret `compute-<name>`, kept current by `refreshSpec` before every replacement, so a pod made after a pageserver moved reads the new address.
export const computeSelector = (name: string) => `app=peat-compute,compute=${name}`
export const depPath = (name: string) => `/apis/apps/v1/namespaces/${CNS}/deployments/compute-${name}`
export const STUCK_S = Number(process.env['STUCK_S'] ?? '120') // a compute pod that has been not Ready this long (`notReadyFor`) is stuck
export const START_GRACE_S = Number(process.env['START_GRACE_S'] ?? '20') // a young pod is not probed
export const PROBE_EVERY_MS = Number(process.env['PROBE_EVERY_MS'] ?? '2000')
export const DEAD_AFTER = Number(process.env['DEAD_AFTER'] ?? '3') // consecutive failed probes before a machine or a pod counts as down
export const LIVE_NODE_UNREACHABLE_AFTER = Number(process.env['LIVE_NODE_UNREACHABLE_AFTER'] ?? '8') // a pod that answers no probe on a machine that does answer: replaced after this many probes
export const DEAD_TAINT = NAMES.deadTaint.key
/** Every pod of a database's compute, whatever its state. */
export const podsOf = async (name: string): Promise<any[]> => ok(await kube('GET', `/api/v1/namespaces/${CNS}/pods?labelSelector=${encodeURIComponent(computeSelector(name))}`), 'list pods').json.items as any[]
/** The newest compute pod of a database that is not on its way out, or null. */
export async function livePod(name: string): Promise<any | null> {
  const rollover = (await dbObject(name))?.status?.rollover
  // a rollover's standby (or a pod it left behind) is not the compute: it serves nothing until it is promoted, and the newest pod would be it
  const pods = (await podsOf(name)).filter((p) => !p.metadata.deletionTimestamp && !isNotCompute(p, rollover)).sort((a, b) => (a.metadata.creationTimestamp < b.metadata.creationTimestamp ? 1 : -1))
  return pods[0] ?? null
}
export const podReady = (p: any): boolean => !!p?.status?.conditions?.some((c: any) => c.type === 'Ready' && c.status === 'True')
/**
 * How long a pod has been not Ready, in seconds, and 0 when it is Ready: counted from the moment its Ready condition last turned, and for a pod
 * with no such moment (not placed, or the kubelet has not reported yet) from the moment it was made. A compute that served for hours and fails its
 * readiness query for a few seconds (a machine's report late, a slow query) has been not Ready for those seconds, not since it was made, and it is
 * not the stuck pod `STUCK_S` is for: replacing it ends every session it holds.
 */
export function notReadyFor(p: any, nowMs = Date.now()): number {
  if (podReady(p)) return 0
  const turned = Date.parse(String((p?.status?.conditions ?? []).find((c: any) => c.type === 'Ready')?.lastTransitionTime ?? ''))
  const since = Number.isFinite(turned) ? turned : Date.parse(String(p?.metadata?.creationTimestamp ?? ''))
  return Number.isFinite(since) ? Math.max(0, (nowMs - since) / 1000) : 0
}

/**
 * What a database's compute is started with (steps.ts: planStart): its memory (its own over the platform's, or, when its size is left to its use, its least, or its step's bottom
 * when that is more), its step's buffer and connection limit, and the cache's ceiling: the database's own most, inside the platform's optional bound. The step is the one holding the
 * most memory the database held for 15 minutes in its last awake period (`status.step.held`), inside its range. A compute that is no database's (a move's target) has the platform's size.
 */
export async function sizeFor(d: { namespace: string; name: string }, opts: { maxStep?: number; atLeast?: number; measured?: boolean; minConnections?: number } = {}): Promise<StartPlan> {
  const o = await kube('GET', dbObjectPath(d.namespace, d.name))
  const obj = o.status === 200 ? o.json : undefined
  // a replica takes at least its primary's connection limit: a standby with a lower max_connections than its primary can overrun its lock table
  const primary = obj?.spec?.replicaOf ? await kube('GET', dbObjectPath(d.namespace, String(obj.spec.replicaOf))) : undefined
  const primaryConnections = primary?.status === 200 ? Number(primary.json?.status?.step?.maxConnections) : NaN
  return planStart({
    spec: obj?.spec, platform: { request: COMPUTE_MEMORY_REQUEST, limit: COMPUTE_MEMORY_LIMIT }, held: quantityBytes(obj?.status?.step?.held),
    settings: STEP_SETTINGS, cache: CACHE_RULE, shm: COMPUTE_SHM, drillBuffers: sharedBuffersOf(obj), minConnections: highestOf(Number.isFinite(primaryConnections) ? primaryConnections : undefined, opts.minConnections),
    maxStep: lowestOf(opts.maxStep, Number.isInteger(obj?.status?.step?.cap) ? Number(obj.status.step.cap) : undefined), placeable: await placeableBytes(), atLeast: opts.atLeast, measured: opts.measured, now: Date.now(),
  })
}
const lowestOf = (a: number | undefined, b: number | undefined): number | undefined => (a === undefined ? b : b === undefined ? a : Math.min(a, b))
const highestOf = (a: number | undefined, b: number | undefined): number | undefined => (a === undefined ? b : b === undefined ? a : Math.max(a, b))
/** The most memory any of the platform's machines can give a compute (the largest allocatable memory of the machines it runs on), in bytes; undefined when the machines cannot be read. */
export async function placeableBytes(): Promise<number | undefined> {
  const r = await kube('GET', `/api/v1/nodes?labelSelector=${encodeURIComponent(`${PEAT_LABEL}=${PEAT_LABEL_VALUE}`)}`).catch(() => null)
  if (!r || r.status !== 200) return undefined
  const sizes = ((r.json.items ?? []) as any[]).map((n) => quantityBytes(n.status?.allocatable?.memory)).filter((x): x is number => x !== undefined && x > 0)
  return sizes.length ? Math.max(...sizes) : undefined
}
/** The compute's spec as it should be now, written into its Secret (create or replace). */
/** A compute's spec for a database as `as` (a standby is a replica on its primary's timeline): its login, the pageserver that serves its tenant now (not the one the storage controller only intends) and the timeline's safekeepers. */
/**
 * The salt of a root's stored verifier: drawn at random once, then kept in its login Secret (a field the operator's copy for the owner does not carry). A login from before it is given one the
 * first time its compute's spec is built; the verifier then stays the same at every start.
 */
export async function loginSalt(root: string): Promise<Buffer> {
  const path = `/api/v1/namespaces/${NS}/secrets/db-${root}-login`
  const got = ok(await kube('GET', path), `read the login of ${root}`)
  const have = got.json.data?.salt
  if (have) return Buffer.from(String(have), 'base64')
  const salt = randomBytes(16)
  ok(await kube('PATCH', path, { data: { salt: salt.toString('base64') } }, 'application/merge-patch+json'), `keep the salt of ${root}'s verifier`)
  // two layers racing to give the first salt: the one the Secret holds now is the one used
  return Buffer.from(String(ok(await kube('GET', path), `read the login of ${root}`).json.data?.salt ?? ''), 'base64')
}
export async function buildSpec(d: Db, start: ComputeStart, as: Db['mode'] = d.mode, standbyOfPrimary = false): Promise<{ spec: any; compute_ctl_config: any }> {
  const root = d.root ? d.name : rootOf(d)
  const pw = Buffer.from(ok(await kube('GET', `/api/v1/namespaces/${NS}/secrets/db-${root}-login`), 'read login').json.data.password, 'base64').toString()
  const salt = await loginSalt(root)
  const node = await observedNode(d.tenant)
  const sk = await safekeepersOf(d.tenant, d.timeline)
  return computeSpec({ ...d, mode: as }, pw, pageserverHost(node), sk, (await jwtKeyPair()).jwk, start, standbyOfPrimary, salt)
}
export async function writeSpec(d: Db, start: ComputeStart): Promise<void> {
  const cfg = await buildSpec(d, start)
  await apply(`/api/v1/namespaces/${CNS}/secrets`, `compute-${d.name}`, { apiVersion: 'v1', kind: 'Secret', metadata: { name: `compute-${d.name}`, namespace: CNS, labels: { 'peat-compute-spec': 'true' } }, stringData: { 'config.json': JSON.stringify(cfg) } })
}
/** The timeline the stored spec of a database's compute names (what its next pod is told to serve), or null when no spec is stored. */
export async function storedTimeline(name: string): Promise<string | null> {
  const stored = ok(await kube('GET', `/api/v1/namespaces/${CNS}/secrets/compute-${name}`), `read the spec of ${name}'s compute`, [404])
  if (stored.status === 404) return null
  return String(JSON.parse(Buffer.from(stored.json.data?.['config.json'] ?? '', 'base64').toString() || '{}').spec?.timeline_id ?? '')
}
/** Keep the stored spec's pageserver and safekeepers current without touching its login hash: for a compute about to be made again, or one that is not running while the storage moved. */
export async function refreshSpec(d: Db): Promise<void> {
  const routing = await readRouting(d) // the storage reads are slow when a pageserver is lost, and a hook for this compute must not wait for them
  await withComputeLock(d.name, () => applyRouting(d, routing))
}
/** What the storage controller intends a compute to be pointed at: the pageserver it means to attach the tenant to (during a live migration that is the destination, which may not serve the tenant yet) and, for a primary, the safekeepers that hold its timeline with their generation. Read from the storage controller and the safekeepers (the network, slow when a pageserver is lost). */
export interface Routing { pageserver: string; tenantToken: string | null; safekeepers: { members: string[]; generation: number } | null }
export async function readRouting(d: Db): Promise<Routing> {
  const pageserver = psConnstr(pageserverHost(await observedNode(d.tenant)))
  return { pageserver, tenantToken: tenantToken(d.tenant), safekeepers: d.mode === 'primary' ? await safekeepersOf(d.tenant, d.timeline) : null }
}
/** Write a routing into the stored spec (the Secret's reads and writes only, so it can be held under the compute's lock); a spec that is not there is written whole. For a compute that is not running: a running one is pointed by the hooks alone. */
export async function applyRouting(d: Db, routing: Routing): Promise<void> {
  const got = await kube('GET', `/api/v1/namespaces/${CNS}/secrets/compute-${d.name}`)
  if (got.status !== 200) return writeSpec(d, startOf(await sizeFor(d)))
  const cfg = JSON.parse(Buffer.from(got.json.data['config.json'], 'base64').toString())
  cfg.spec.pageserver_connstring = routing.pageserver
  cfg.spec.storage_auth_token = routing.tenantToken
  if (routing.safekeepers) {
    cfg.spec.safekeeper_connstrings = routing.safekeepers.members
    cfg.spec.safekeepers_generation = routing.safekeepers.generation
  }
  await kube('PATCH', `/api/v1/namespaces/${CNS}/secrets/compute-${d.name}`, { stringData: { 'config.json': JSON.stringify(cfg) } }, 'application/merge-patch+json')
}

// ---- one door to compute_ctl's /configure, and one lock for what writes a compute's stored spec
// Four callers post a whole spec to a running compute (the compute hook for a moved pageserver, the one for new safekeepers, a renewed certificate, the cache following the memory) and each read the stored spec, changed
// a part of it and wrote it back. Two of them at once either meet compute_ctl's 412 (it is applying the other's: a hook that gets it replaces the compute, and its sessions end) or write back a spec read before the
// other's change (an old pageserver in the Secret that the next pod reads). So each compute has a lock, held for the whole of read, post and write; compute_ctl's own 412 is waited out by the hooks before they give up.
// (The lock is this process's: the hooks may be served by another replica of the control layer, which is why the cache's write is of its one line on the spec read just before, and why postStoredSpec reads the stored routing again after a post.)
const computeLocks = new Map<string, Promise<void>>()
/** For tests: a test that timed out leaves the lock it held, and every later test would wait for it. */
export const forgetComputeLocks = () => computeLocks.clear()
export async function withComputeLock<T>(name: string, fn: () => Promise<T>): Promise<T> {
  const prev = computeLocks.get(name) ?? Promise.resolve()
  let release!: () => void
  const mine = new Promise<void>((res) => { release = res })
  const tail = prev.then(() => mine)
  computeLocks.set(name, tail)
  await prev
  try { return await fn() } finally { release(); if (computeLocks.get(name) === tail) computeLocks.delete(name) }
}
/** The compute's stored spec (the Secret `compute-<name>`): the whole of it and its Postgres settings; null when there is none. */
export async function readStoredSpec(name: string): Promise<{ cfg: any; conf: string } | null> {
  const got = await kube('GET', `/api/v1/namespaces/${CNS}/secrets/compute-${name}`)
  if (got.status !== 200) return null
  const cfg = JSON.parse(Buffer.from(got.json.data['config.json'], 'base64').toString())
  return { cfg, conf: String(cfg?.spec?.cluster?.postgresql_conf ?? '') }
}
/** Write the stored spec; whether the write was accepted. */
export async function storeSpec(name: string, cfg: unknown): Promise<boolean> {
  const r = await kube('PATCH', `/api/v1/namespaces/${CNS}/secrets/compute-${name}`, { stringData: { 'config.json': JSON.stringify(cfg) } }, 'application/merge-patch+json')
  return r.status >= 200 && r.status < 300
}
/** A spec posted to a running compute's compute_ctl: `ok`, else the status (0: no answer) and why. A 412 (compute_ctl is busy applying another) is asked again `retryBusy` times, `retryMs` apart. */
export async function postConfigure(podIP: string, cfg: unknown, o: { retryBusy?: number; retryMs?: number; timeoutMs?: number } = {}): Promise<{ ok: boolean; status: number; why: string }> {
  for (let i = 0; ; i++) {
    try {
      const r = await fetch(`http://${podIP}:3080/configure`, { method: 'POST', headers: { 'content-type': 'application/json', authorization: `Bearer ${await adminToken()}` }, body: JSON.stringify(cfg), signal: AbortSignal.timeout(o.timeoutMs ?? 20_000) })
      if (r.ok) return { ok: true, status: r.status, why: '' }
      const why = `${r.status} ${(await r.text()).slice(0, 200)}`
      if (r.status === 412 && i < (o.retryBusy ?? 0)) { await new Promise((res) => setTimeout(res, o.retryMs ?? 2000)); continue }
      return { ok: false, status: r.status, why }
    } catch (e) { return { ok: false, status: 0, why: String(e) } }
  }
}

// ---- a post of the stored spec on this replica's own account, that a hook of the other replica does not meet
// The storage controller's hooks are answered by either replica of the control layer, so the per-compute lock (the process's own) does not cover a hook the other replica answers: it can store a new pageserver (or safekeepers)
// and post it while this replica's post, built from the spec it read a moment before, is on its way, and that post points the compute back with a stored spec that says otherwise. A caller that posts on its own account
// (the cache following the memory, a renewed certificate) therefore posts the STORED spec as it is, the pageserver and the safekeepers in it included, and reads the stored spec again after: when its routing is not what was
// posted, it posts again, up to three rounds. It never takes the routing from the storage controller: what the controller gives for a tenant is where it INTENDS to attach it, which in a live migration is the destination
// while that is still a secondary downloading layers; only the controller's own notification (the hooks) says where the tenant is attached and serving, and for a running compute only the hooks write the routing.
const ROUTING_ROUNDS = 3
const routingOf = (cfg: any) => JSON.stringify([cfg?.spec?.pageserver_connstring, cfg?.spec?.safekeeper_connstrings, cfg?.spec?.safekeepers_generation])
/** What a caller wants posted: the stored spec as it is now, changed as it wishes (or null: nothing to post after all). `round` is 1 for the first post and more when the stored routing moved under it and the spec is posted again (it is then posted even if the caller would have nothing new to say). */
export type Prepare = (stored: { cfg: any; conf: string }, round: number) => any | null
/** `commit`, when given, is run under the same hold of the lock right after compute_ctl accepted the post (so that no hook posts the stored spec between the two), and says why it could not (null: done). */
export async function postStoredSpec(name: string, podIP: string, prepare: Prepare, commit?: (cfg: any) => Promise<string | null>, timeoutMs = 8000): Promise<{ posted: false } | { posted: true; ok: true; cfg: any } | { posted: true; ok: false; why: string }> {
  for (let round = 1; round <= ROUTING_ROUNDS; round++) {
    const done = await withComputeLock(name, async () => {
      const stored = await readStoredSpec(name)
      if (!stored) throw new Error(`compute-${name} has no stored spec`)
      const cfg = prepare(stored, round)
      if (!cfg) return null
      const r = await postConfigure(podIP, cfg, { timeoutMs })
      const why = r.ok && commit ? await commit(cfg) : null
      return { cfg, r: why ? { ok: false, status: 0, why } : r }
    })
    if (!done) return { posted: false }
    if (!done.r.ok) return { posted: true, ok: false, why: done.r.why }
    const after = await readStoredSpec(name)
    if (!after || routingOf(after.cfg) === routingOf(done.cfg)) return { posted: true, ok: true, cfg: done.cfg }
  }
  return { posted: true, ok: false, why: `the stored pageserver or safekeepers changed during each of ${ROUTING_ROUNDS} posts` }
}

// ---- a running compute's cache follows its memory
// The cache's size in use is a setting Postgres reloads (`neon.file_cache_size_limit`, up to the largest the compute started with, which is `neon.max_file_cache_size` in its stored spec), so when a compute's memory has
// changed (a resize, autoscale) its spec is posted to compute_ctl's /configure with the new size: no restart, no dropped session (the call the certificate renewal and the compute hook make too). The post carries
// `skip_pg_catalog_updates`, so that compute_ctl reloads the settings and does nothing else: it does not apply the roles again (a password changed in SQL stays) and has no catalog step that could fail and leave it
// refusing every later /configure. The stored spec is changed only after compute_ctl accepted, and only its size line, on the spec read just before (never a whole spec read earlier), so a failed call is tried again and
// nothing else's change is lost. A compute started with no cache, or by an older release (its settings carry no CACHE_FOLLOWS_MARK), has nothing to follow.
const cacheFollowing = new Set<string>()
const cacheFollowTried = new Map<string, number>()
export const CACHE_RETRY_MS = 60_000
/** The result of one look at a compute's cache: `reloaded` (with the size), `failed` (why), or nothing to do. */
export type CacheFollow = { did: 'reloaded'; from: number; to: number } | { did: 'failed'; to: number; why: string } | null
export async function followCacheToMemory(p: any): Promise<CacheFollow> {
  const uid = String(p.metadata?.uid ?? ''), name = String(p.metadata?.labels?.compute ?? '')
  if (!uid || !name || cacheFollowing.has(uid) || !podReady(p) || !p.status?.podIP) return null
  const first = await readStoredSpec(name)
  const step = first ? cacheFollowStep(p, first.conf) : null
  if (!step) return null
  const want = step.to
  if ((cacheFollowTried.get(`${uid}:${want}`) ?? 0) > Date.now() - CACHE_RETRY_MS) return null
  cacheFollowTried.set(`${uid}:${want}`, Date.now())
  cacheFollowing.add(uid)
  try {
    const d = await getDb(name)
    if (!d) return null
    let from = step.from, to = want
    const r = await postStoredSpec(name, p.status.podIP, (stored, round) => {
      const again = cacheFollowStep(p, stored.conf)
      // posted again because the routing moved: the size is stored already, and the spec goes as it is
      if (!again) return round > 1 ? { ...stored.cfg, spec: { ...stored.cfg.spec, skip_pg_catalog_updates: true } } : null
      from = again.from; to = again.to
      return { ...stored.cfg, spec: { ...stored.cfg.spec, skip_pg_catalog_updates: true, cluster: { ...stored.cfg.spec.cluster, postgresql_conf: withConfMb(stored.conf, 'neon.file_cache_size_limit', again.to) } } }
    }, async () => {
      // only the size line, on the spec as it is now, written before the lock is let go
      const fresh = await readStoredSpec(name)
      if (!fresh) return 'the compute took the size, but its stored spec is gone'
      fresh.cfg.spec.cluster.postgresql_conf = withConfMb(fresh.conf, 'neon.file_cache_size_limit', to)
      return (await storeSpec(name, fresh.cfg)) ? null : 'the compute took the size, but its stored spec could not be written'
    })
    if (!r.posted) return null
    if (!r.ok) return { did: 'failed', to: want, why: r.why.startsWith('the compute took') ? r.why : `configure answered ${r.why}` }
    return { did: 'reloaded', from, to }
  } catch (e) {
    return { did: 'failed', to: want, why: String(e) }
  } finally {
    cacheFollowing.delete(uid)
    for (const k of cacheFollowTried.keys()) if (cacheFollowTried.size > 2000 && Date.now() - (cacheFollowTried.get(k) ?? 0) > CACHE_RETRY_MS * 10) cacheFollowTried.delete(k)
  }
}

/**
 * The compute's readiness: the login works (the role and database exist); and for a replica, also caught up: it has replayed up to the
 * wake's position (`wake-lsn` in its spec Secret, the safekeepers' commit position when it was started), or REPLICA_CATCHUP_S have passed
 * since Postgres started (it then answers anyway, and the status says so: replicaCatchup).
 */
const readinessSql = (d: Pick<Db, 'mode'>, roll = false) => {
  const login = "select 1 from pg_roles r, pg_database d where r.rolname = 'app' and r.rolpassword is not null and d.datname = 'app'"
  // a rollover's standby is Ready only once it has been promoted: until then it is in recovery and no client is sent to it
  if (d.mode === 'primary') return `psql -h 127.0.0.1 -U cloud_admin -d postgres -Atc "${login}${roll ? ' and not pg_is_in_recovery()' : ''}" | grep -q 1`
  return `lsn=$(cat /config/wake-lsn 2>/dev/null || echo 0/0); psql -h 127.0.0.1 -U cloud_admin -d postgres -Atc "${login} and (pg_last_wal_replay_lsn() >= '$lsn'::pg_lsn or now() - pg_postmaster_start_time() > interval '${REPLICA_CATCHUP_S} seconds')" | grep -q 1`
}

/** The safekeepers' commit position of a timeline now (the highest a member answers), or null when none answers. */
export async function commitLsnOf(d: Db): Promise<string | null> {
  const members = await safekeepersOf(d.tenant, d.timeline).then((x) => x.members, () => [] as string[])
  let best: string | null = null
  const n = (l: string) => { const [a, b] = l.split('/'); return BigInt(`0x${a}`) * 2n ** 32n + BigInt(`0x${b}`) }
  for (const m of members) {
    const r = await fetch(`http://${m.split(':')[0]}:7676/v1/tenant/${d.tenant}/timeline/${d.timeline}`, { headers: scoped('safekeeperdata'), signal: AbortSignal.timeout(2000) }).catch(() => null)
    const lsn = r?.ok ? String(((await r.json()) as any).commit_lsn ?? '') : ''
    if (/^[0-9A-F]+\/[0-9A-F]+$/i.test(lsn) && (!best || n(lsn) > n(best))) best = lsn
  }
  return best
}

/**
 * After a replica's start, once its pod is Ready: whether it was Ready caught up or only at the bound (its Ready came REPLICA_CATCHUP_S
 * or more after its container started), said in its status; a later wake that catches up takes the note back.
 */
const CATCHUP_NOTE = 'awake, but it answered before it had replayed its primary\'s writes up to the moment it was woken'
export async function replicaCatchup(d: Db, lsn: string | null): Promise<void> {
  const t0 = Date.now()
  while (Date.now() - t0 < (REPLICA_CATCHUP_S + 120) * 1000) {
    const pod = await livePod(d.name)
    const ready = (pod?.status?.conditions ?? []).find((c: any) => c.type === 'Ready' && c.status === 'True')
    const started = pod?.status?.containerStatuses?.find((c: any) => c.name === 'compute')?.state?.running?.startedAt
    if (ready && started) {
      const took = (Date.parse(ready.lastTransitionTime) - Date.parse(started)) / 1000
      const o = await dbObject(d.name)
      const message = String(o?.status?.message ?? '')
      if (lsn && took >= REPLICA_CATCHUP_S) {
        console.log(`replica ${d.name}: Ready ${took} s after starting, at the bound, not seen caught up to ${lsn}`)
        await patchDbStatus(d.namespace, d.name, { message: `${CATCHUP_NOTE} (${lsn}) within ${REPLICA_CATCHUP_S} s: a read may miss the newest writes until it catches up (the safekeepers or the pageserver are slow)` })
      } else if (message.startsWith(CATCHUP_NOTE)) await patchDbStatus(d.namespace, d.name, { message: READY_ASLEEP })
      return
    }
    await new Promise((res) => setTimeout(res, 1000))
  }
}

/**
 * Where a compute may run: only the platform's machines (the nodeSelector and the toleration of the platform's taint; admission rule 10
 * refuses a compute without the selector), and its patience for a machine that is lost from sight (`computePlacement`, names.ts): off it in 5 s, or
 * for good under `unlimited`.
 */
export const COMPUTE_PLACEMENT = computePlacement(NAMES)
/**
 * The patch that gives a compute's Deployment the placement of now, none when it has it. A Deployment made before the machines' label or
 * taint changed keeps the old placement, and a pod it makes again cannot be placed; it is brought current whenever its pod is made again.
 */
export const computePlacementOps = (dep: any): object[] => placementPatch(dep?.spec?.template?.spec, COMPUTE_PLACEMENT)

/**
 * What a pod made for a rollover runs before compute_ctl: it asks the control layer which spec it starts from (`GET /compute/standby`), and asks again until it is told. `standby`: the rollover is under way, the spec is
 * its own (a replica on the primary's timeline); `primary`: the rollover ended with this pod serving, so it starts from the stored spec as every compute does (a restart of its container, or a replacement of the pod
 * from this template, long after); `hold`: the rollover was put back or is another's, and nothing is started (the pod is removed). A pod that cannot reach the control layer waits: the safe side, as for `/compute/current`.
 */
const standbyPrelude = () => `cfg=config.json; until a=$(timeout 3 bash -c 'exec 3<>/dev/tcp/peat-control.${NS}.svc/8080 && printf "GET /compute/standby?name=%s&roll=%s HTTP/1.0\\r\\nHost: peat-control\\r\\n\\r\\n" "$0" "$1" >&3 && cat <&3' "$COMPUTE_NAME" "$ROLL" 2>/dev/null | grep -o '"as":"[a-z]*"'); [ -n "$a" ] && [ "$a" != '"as":"hold"' ]; do [ -n "$term" ] && exit 0; sleep 1; done; [ "$a" = '"as":"standby"' ] && cfg=standby-$ROLL.json; `
/** A compute's pod. A move's target (`moveTarget`) carries the label its network rule selects and mounts the move's script at /move. */
export const computePodTemplate = (d: Db, plan: Pick<StartPlan, 'memory' | 'autoscaled' | 'cacheMb' | 'shmMi' | 'mark'>, moveTarget = false, roll?: string) => {
  const { memory, cacheMb, shmMi } = plan, watch = plan.autoscaled
  const labels = { app: 'peat-compute', compute: d.name, tenant: d.tenant, ...(moveTarget ? { [MOVE_TARGET_LABEL]: 'target' } : {}), ...(roll ? { [ROLL_LABEL]: roll } : {}) }
  return {
    // the step the compute starts in: what a running compute's loops read of it (the memory it never goes below, the request it asks for at least)
    metadata: { labels, annotations: { [STEP_ANNOTATION]: JSON.stringify(plan.mark), [SETTINGS_ANNOTATION]: COMPUTE_SETTINGS_STAMP } },
    spec: {
      restartPolicy: 'Always', terminationGracePeriodSeconds: 10, enableServiceLinks: false,
      // a compute runs a tenant's SQL: it gets no service account token, and only the platform's machines (COMPUTE_PLACEMENT)
      automountServiceAccountToken: false,
      securityContext: { fsGroup: 1000 }, // the postgres user's group: the key file is root-owned with group read, as Postgres allows
      nodeSelector: COMPUTE_PLACEMENT.nodeSelector,
      tolerations: COMPUTE_PLACEMENT.tolerations,
      // a rollover's standby prefers the machine its own database's compute is on (the pods of this database, by machine), so that standbys of rollovers started together do not land on one another's machines;
      // only a preference: a machine with no room for it, a cordoned one, or one too small for a larger size is left to the scheduler's other choices. A plain compute's template has none, so the next start's replaces this one.
      ...(roll ? { affinity: { podAffinity: { preferredDuringSchedulingIgnoredDuringExecution: [{ weight: 100, podAffinityTerm: { topologyKey: 'kubernetes.io/hostname', labelSelector: { matchLabels: { app: 'peat-compute', compute: d.name } } } }] } } } : {}),
      containers: [{
        name: 'compute', image: computeImageFor(d.pg, COMPUTE_IMAGES),
        // compute_ctl is run by a small shell. When compute_ctl exits on its own (a crash, or a fence by a newer compute) the shell asks the control layer whether this pod is still the current compute of its database
        // (`GET /compute/current`, 3 s at most). Yes: it exits, and the pod restarts the container in place (a crash costs a restart, not a replacement). No, or no answer: it stays up and not Ready and never starts
        // compute_ctl again, because a restarted compute re-elects itself at a still higher term and fences the compute that replaced it (seen 2026-11-19, the fence drill: three rounds in 75 s). A pod cut off from the control
        // layer cannot get a yes, so it stays down: the safe side. A pod told to stop (SIGTERM) passes it on and exits.
        // a compute whose size is left to its use (`watch`) runs a watcher of its own memory beside compute_ctl (watcherScript, usage.ts): it ends with the container
        command: ['/bin/sh', '-c', `term=; trap 'term=1; kill -TERM $p 2>/dev/null' TERM INT; ${roll ? standbyPrelude() : ''}${watch ? `bash -c '${watcherScript(`peat-control.${NS}.svc`)}' & ` : ''}/usr/local/bin/compute_ctl "$@" ${roll ? '--config=/config/$cfg ' : ''}& p=$!; wait $p; wait $p; rc=$?; [ -n "$term" ] && exit $rc; if timeout 3 bash -c 'exec 3<>/dev/tcp/peat-control.${NS}.svc/8080 && printf "GET /compute/current?name=%s&pod=%s HTTP/1.0\\r\\nHost: peat-control\\r\\n\\r\\n" "$0" "$1" >&3 && grep -q "\\"current\\":true" <&3' "$COMPUTE_NAME" "$POD_NAME"; then echo "compute_ctl exited ($rc): this pod is still the current compute: restarting in place"; exit $rc; fi; echo "compute_ctl exited ($rc): not the current compute, or the control layer did not answer: not started again here; the control layer replaces this pod"; while :; do sleep 3600 & wait $!; done`, 'compute'],
        args: ['--pgdata=/var/db/postgres/compute', '--connstr=postgresql://cloud_admin@localhost:5432/postgres', ...(roll ? [] : ['--config=/config/config.json']), '--pgbin=/usr/local/bin/postgres', `--compute-id=${d.name}`, '--dev'],
        env: [{ name: 'OTEL_SDK_DISABLED', value: 'true' }, { name: 'COMPUTE_NAME', value: d.name }, { name: 'POD_NAME', valueFrom: { fieldRef: { fieldPath: 'metadata.name' } } }, ...(roll ? [{ name: 'ROLL', value: roll }] : [])],
        ports: [{ containerPort: 5432 }, { containerPort: 3080 }],
        // the disk it asks of its machine (diskRequestMi): the cache at the size it starts with and the log's share; a request only, the volumes below carry the limits
        resources: { requests: { cpu: '250m', memory: memory.request, 'ephemeral-storage': `${diskRequestMi(cacheMb > 0 ? cacheInUseMb(quantityBytes(memory.limit) ?? 0, cacheMb) : 0)}Mi` }, limits: { memory: memory.limit } },
        // Ready means the login works: compute_ctl starts Postgres first and creates the spec's role and database a little later (longer under load), and a pod that is only listening answers a client with
        // "password authentication failed" (found 2026-11-17, making databases in batches of ten); so the probe asks Postgres whether the role and database exist (an exec probe judges only the exit code, so the answer is piped to grep: the first version of it passed on an empty answer). A tcp probe on 5432 was the first version.
        readinessProbe: { exec: { command: ['sh', '-c', readinessSql(d, !!roll)] }, periodSeconds: 1, timeoutSeconds: 3 },
        volumeMounts: [{ name: 'config', mountPath: '/config' }, { name: 'pgdata', mountPath: '/var/db/postgres' }, { name: 'shm', mountPath: '/dev/shm' }, ...(cacheMb > 0 ? [{ name: 'cache', mountPath: CACHE_DIR }] : []), { name: 'tls', mountPath: '/tls', readOnly: true }, { name: 'hba', mountPath: '/hba', readOnly: true }, ...(moveTarget ? [{ name: 'move', mountPath: '/move', readOnly: true }] : [])],
      }],
      volumes: [
        { name: 'config', secret: { secretName: `compute-${d.name}` } },
        ...(cacheMb > 0 ? [{ name: 'cache', emptyDir: { sizeLimit: `${cacheVolumeMi(cacheMb)}Mi` } }] : []),
        // a tenant's temporary files must not fill the machine's 30 GiB system disk (the pod is evicted at the limit); the limit is the room for them (`computes.scratch`) and for the write-ahead log, which lives here too (dataVolumeMi)
        { name: 'pgdata', emptyDir: { sizeLimit: `${dataVolumeMi(PGDATA_LIMIT)}Mi` } },
        // /dev/shm, in memory and sized from the limit the compute starts with (usage.ts: shmMi): the container's own is a fixed 64 MiB, which a parallel index build's shared memory outgrows
        { name: 'shm', emptyDir: { medium: 'Memory', sizeLimit: `${shmMi}Mi` } },
        { name: 'tls', secret: { secretName: tlsSecret(d.name), defaultMode: 0o440 } },
        { name: 'hba', configMap: { name: 'peat-pg-hba' } },
        ...(moveTarget ? [{ name: 'move', configMap: { name: MOVE_SCRIPT_CONFIG_MAP } }] : []),
      ],
    },
  }
}
