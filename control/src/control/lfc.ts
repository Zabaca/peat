// Part of the control layer's program (src/control.ts says what the program is): the cache's hot set across a sleep (src/lfc.ts says what it is). This layer is the "endpoint storage" compute_ctl
// saves its list of cached pages to and reads it from, keeps one object in the object store for each database (not a Secret: etcd holds no per-database list), moves the Secrets an earlier release
// kept into the store, asks a compute to save its list as it is put to sleep, and cancels a prewarm that runs too long.
import { CNS, LFC_STATE, S3_PREFIX } from './config'
import { kube, kubeMetadata, ok, tenantTokenOk } from './cluster'
import { getDb } from './db-records'
import { adminToken, livePod, podReady } from './compute'
import { bump } from './watch'
import { objectStore } from './store'
import { isLeader } from './leader'
import { LFC_PATH, LFC_SAVE_HARD_MS, LFC_SAVE_WAIT_MS, LFC_SECRET_LABEL, LFC_STATE_MAX_BYTES, databaseOfSecret, frameList, isTimelineId, lfcObjectKey, lfcSecretName, nameOfEndpoint, prewarmVerdict, sameBytes, unframeList, type SavedList } from '../lfc'

const keyOf = (name: string): string => lfcObjectKey(S3_PREFIX, name)

/** The seams a test replaces: time, and a call to a pod's compute_ctl. */
export const lfcIo = {
  now: () => Date.now(),
  sleep: (ms: number) => new Promise<void>((res) => setTimeout(res, ms)),
  /** A call to a pod's compute_ctl with the admin token: the status and the JSON it answered (empty when it answered none). */
  async ctl(ip: string, method: 'GET' | 'POST' | 'DELETE', path: string, timeoutMs = 3000): Promise<{ status: number; json: any }> {
    const r = await fetch(`http://${ip}:3080${path}`, { method, headers: { authorization: `Bearer ${await adminToken()}` }, signal: AbortSignal.timeout(timeoutMs) })
    const text = await r.text()
    let json: any = {}
    try { json = text ? JSON.parse(text) : {} } catch { json = {} }
    return { status: r.status, json }
  },
}

const answer = (status: number, body = '') => new Response(body, { status })

/** A request body read up to `max` bytes: null when it is longer (the rest is not read). */
async function readCapped(req: Request, max: number): Promise<Uint8Array | null> {
  const declared = Number(req.headers.get('content-length') ?? '')
  if (Number.isFinite(declared) && declared > max) return null
  if (!req.body) return new Uint8Array(0)
  const parts: Uint8Array[] = []
  let n = 0
  const reader = req.body.getReader()
  for (;;) {
    const { done, value } = await reader.read()
    if (done) break
    n += value.length
    if (n > max) { await reader.cancel().catch(() => {}); return null }
    parts.push(value)
  }
  return Buffer.concat(parts)
}

const secretPath = (name: string): string => `/api/v1/namespaces/${CNS}/secrets/${lfcSecretName(name)}`
const fromBase64 = (v: unknown): Buffer => Buffer.from(String(v ?? ''), 'base64')
/** What a Secret of an earlier release held: the timeline the list was taken on and the list, or null for a Secret that is neither. */
function secretList(secret: any): SavedList | null {
  const timeline = fromBase64(secret?.data?.timeline).toString(), state = fromBase64(secret?.data?.state)
  return isTimelineId(timeline) && state.length > 0 ? { timeline, state } : null
}
/** A database's Secret of an earlier release, or null when there is none; throws for an API server that answered with anything else (a 404 is the only answer that says there is none). */
async function readSecret(name: string): Promise<any | null> {
  const r = ok(await kube('GET', secretPath(name)), `read ${lfcSecretName(name)}`, [404])
  return r.status === 404 ? null : r.json
}
/** A call to the store that failed, as opposed to one to the Kubernetes API (the two are counted apart). */
class StoreFailure extends Error {}
const viaStore = async <T>(call: () => Promise<T>): Promise<T> => { try { return await call() } catch (e) { throw new StoreFailure(String(e)) } }
const storeFailed = (name: string, what: string, e: unknown): void => {
  bump('lfc_state_store_errors_total')
  console.log(`lfc: ${name}: the store did not ${what} (${String(e).slice(0, 200)})`)
}
const storeDown = (name: string, what: string, e: unknown): Response => { storeFailed(name, what, e); return answer(502) }
const kubeDown = (name: string, e: unknown): Response => {
  bump('lfc_state_kube_errors_total')
  console.log(`lfc: ${name}: the API server did not give its old Secret (${String(e).slice(0, 200)})`)
  return answer(502)
}
/**
 * Whether a Secret of an earlier release may still be there: what the last listing (migrateLfcSecrets, on every control layer pod) found. True until a listing has found none, and again as soon as one finds
 * one. While it is false a call does not ask the API server for a database's Secret. Kept in an object so that a test can set it.
 */
export const lfcMigration = { secretsLeft: true }

/**
 * compute_ctl's two calls (`GET` and `PUT <tenant>/<timeline>/<endpoint>/lfc_state`), answered for a database's own compute only: the bearer token is that database's tenant token (the one its spec holds for
 * the storage), the timeline is the one the database is on now, and a list saved on another timeline is not given back. The list is compressed by compute_ctl and opaque here; its size is bounded
 * (LFC_STATE_MAX_BYTES), a bigger one is refused and the list kept stays as it was. 404 is what compute_ctl takes for "nothing saved yet", and is not an error to it; a store that does not answer is a 502,
 * never a 404 (a compute told "nothing saved" would go on to save its own cold list over the kept one).
 *
 * The list is one object in the store (lfcObjectKey). A database whose list is still in the Secret an earlier release kept is given it from there until the migration (migrateLfcSecrets) has moved it.
 */
export async function lfcStateCall(req: Request, path: string): Promise<Response> {
  const m = LFC_PATH.exec(path)
  if (!m || (req.method !== 'GET' && req.method !== 'PUT')) return answer(404)
  const [, tenant, timeline, endpoint] = m as unknown as [string, string, string, string]
  if (!LFC_STATE.enabled) return answer(404)
  if (!tenantTokenOk(req.headers.get('authorization'), tenant)) { bump('lfc_state_refused_total'); return answer(401) }
  const name = nameOfEndpoint(endpoint)
  const d = await getDb(name)
  if (!d || d.tenant !== tenant || d.timeline !== timeline) return answer(404)
  const key = keyOf(name)
  if (req.method === 'GET') {
    let object: Uint8Array | null = null, storeError: unknown
    try { object = await objectStore.get(key) } catch (e) { storeError = e; storeFailed(name, 'give the list', e) }
    let list = object ? unframeList(object) : null
    // No object: the list may still be in the Secret an earlier release kept (not yet moved), and it is given from there. This is also the answer for a store that cannot be read (a key that may not read
    // `cache-state/`, a store that is away): a database with a Secret stays warm. Only a 404 from the API server says there is no Secret; any other answer is not "nothing saved".
    if (!object && lfcMigration.secretsLeft) {
      try { const secret = await readSecret(name); list = secret ? secretList(secret) : null } catch (e) { return kubeDown(name, e) }
    }
    if (!list || list.timeline !== timeline) return storeError === undefined ? answer(404) : answer(502)
    bump('lfc_state_served_total')
    return new Response(Buffer.from(list.state), { status: 200, headers: { 'content-type': 'application/octet-stream' } })
  }
  const body = await readCapped(req, LFC_STATE_MAX_BYTES)
  if (!body) { bump('lfc_state_refused_total'); console.log(`lfc: ${name}: a list over ${LFC_STATE_MAX_BYTES} bytes was refused; the one kept stays`); return answer(413) }
  if (body.length === 0) return answer(400)
  const frame = frameList(timeline, body)
  // A list the same as the one kept is not written again: a database that holds still saves the same list every `saveEvery`, and the store charges for each write.
  let kept: Uint8Array | null
  try { kept = await objectStore.get(key) } catch (e) { return storeDown(name, 'be read', e) }
  if (kept && sameBytes(kept, frame)) { bump('lfc_state_unchanged_total'); return answer(200) }
  try { await objectStore.put(key, frame) } catch (e) { return storeDown(name, 'take the list', e) }
  bump('lfc_state_saved_total')
  // a Secret an earlier release kept is older than the list just saved: it goes once the store gives back what was written
  await dropSupersededSecret(name, frame).catch((e) => console.log(`lfc: ${name}: its old Secret was not removed (${String(e).slice(0, 160)})`))
  return answer(200)
}

/**
 * The old Secret of a database whose list has just been written to the store: removed only when the store gives back exactly the bytes written, and only the version of the Secret that was read (one an earlier
 * release's pod wrote meanwhile is left for the migration). The API server is asked for the Secret after every write (a read of a name, nothing stored), unless the last listing found no Secret anywhere
 * (`lfcMigration.secretsLeft`); the store is read back only when there is one.
 */
async function dropSupersededSecret(name: string, frame: Uint8Array): Promise<void> {
  if (!lfcMigration.secretsLeft) return
  const old = await readSecret(name)
  if (!old) return
  const back = await objectStore.get(keyOf(name))
  if (!back || !sameBytes(back, frame)) return
  ok(await kube('DELETE', secretPath(name), { preconditions: { resourceVersion: old.metadata?.resourceVersion } }), `remove ${lfcSecretName(name)}`, [404, 409])
}

// ---- the Secrets an earlier release kept move to the store
// A list was kept as a Secret `lfc-<database>` in the compute namespace: one per database, up to 700 KiB each, and each rewrite a new version in etcd's quota. At thousands of large databases that fills it. The list is a
// hot set of pages, and the only copy of one is a Secret until it is moved, so a Secret is deleted only after the store has been READ BACK and holds exactly the bytes the Secret held.
export type SecretMove = 'none' | 'moved' | 'kept' | 'superseded' | 'unreadable' | 'not written' | 'changed'
/**
 * One database's Secret moved into the store. The Secret is read; its list is written to the store only if no object has the key (a conditional write: `putIfAbsent`, so a list a compute saved between the look
 * and the write is never written over, whatever the timing); the object is read back; and the Secret is deleted, at the version that was read, only when the bytes read back are the bytes the Secret held.
 * Otherwise it stays, and the answer says why:
 * - `kept`: the store already holds a list for the database that is not the Secret's. It is not known to be newer (nothing orders it against the Secret; both pods' clocks and the store's are not compared),
 *   only that it is not written over. The Secret stays until a later save of the database supersedes it (the call's save removes it), or the database is deleted.
 * - `superseded`: the same, found by the store refusing the conditional write (an object appeared after the look).
 * - `not written`: the store has no object after the write; `unreadable`: the Secret is not one of ours; `changed`: the Secret was written again between the read and the delete.
 * A store that does not answer throws a StoreFailure, an API server that does not a plain error; the Secret stays in both.
 */
export async function migrateLfcSecret(name: string): Promise<SecretMove> {
  const got = await readSecret(name)
  if (!got) return 'none'
  const old = secretList(got)
  if (!old) return 'unreadable'
  const frame = frameList(old.timeline, old.state)
  const key = keyOf(name)
  let there = await viaStore(() => objectStore.get(key))
  if (there === null) {
    if (!(await viaStore(() => objectStore.putIfAbsent(key, frame)))) return 'superseded'
    there = await viaStore(() => objectStore.get(key))
  }
  if (there === null) return 'not written'
  if (!sameBytes(there, frame)) return 'kept'
  const gone = await kube('DELETE', secretPath(name), { preconditions: { resourceVersion: got.metadata?.resourceVersion } })
  if (gone.status === 409) return 'changed'
  ok(gone, `remove ${lfcSecretName(name)}`, [404])
  return 'moved'
}
const MOVES_PER_PASS = 20
const RETRY_STUCK_MS = 3_600_000
const RETRY_ERROR_MS = 300_000
const notBefore = new Map<string, number>()
/**
 * The loop of every control layer pod, every 30 s: the Secrets of an earlier release are listed, by name only (the API server's metadata listing: a list with their data would be up to 700 KiB each), and
 * what the listing found is kept for the calls (`lfcMigration.secretsLeft`). The acting pod then moves them (migrateLfcSecret), at most MOVES_PER_PASS a pass. A Secret that stays, a database that is
 * not there (its list is of no use, and is not copied into the store), or a store or API server that does not answer, is tried again later, not at once. With `computes.cacheState.enabled` false it does nothing:
 * the Secrets are not moved, and stay as they are.
 */
export async function migrateLfcSecrets(): Promise<void> {
  if (!LFC_STATE.enabled) return
  const listed = ok(await kubeMetadata(`/api/v1/namespaces/${CNS}/secrets?labelSelector=${LFC_SECRET_LABEL}%3Dtrue`), 'list the old cache lists')
  const items: any[] = listed.json.items ?? []
  lfcMigration.secretsLeft = items.length > 0
  if (!isLeader) return
  const t = lfcIo.now()
  const moved: string[] = []
  let tried = 0
  for (const item of items) {
    const secret = String(item.metadata?.name ?? '')
    const name = databaseOfSecret(secret)
    if (name === null || (notBefore.get(secret) ?? 0) > t) continue
    if (tried >= MOVES_PER_PASS) break
    if (!(await getDb(name))) { notBefore.set(secret, t + RETRY_STUCK_MS); bump('lfc_state_orphan_total'); console.log(`lfc: ${secret} has no database: left as it is`); continue }
    tried++
    let result: SecretMove
    try { result = await migrateLfcSecret(name) } catch (e) {
      notBefore.set(secret, t + RETRY_ERROR_MS)
      bump(e instanceof StoreFailure ? 'lfc_state_store_errors_total' : 'lfc_state_kube_errors_total')
      console.log(`lfc: ${name}: its Secret was not moved (${String(e).slice(0, 200)}); the pass ends`)
      break
    }
    if (result === 'moved') { moved.push(name); bump('lfc_state_moved_total') }
    else if (result !== 'none') { notBefore.set(secret, t + RETRY_STUCK_MS); bump('lfc_state_kept_total'); console.log(`lfc: ${secret} stays (${result})`) }
  }
  if (moved.length) console.log(`lfc: ${moved.length} cache list(s) moved from Secrets to the store: ${moved.join(', ')}`)
}

/** A database's list removed (its database is deleted, or its old copy is): its object in the store, and its Secret if one is left. */
export const forgetLfcState = async (name: string): Promise<void> => {
  await objectStore.delete(keyOf(name)).catch((e) => console.log(`lfc: ${name}: its list in the store was not removed (${String(e).slice(0, 160)})`))
  await kube('DELETE', secretPath(name)).catch(() => {})
}

/**
 * Before a compute is stopped: it is asked to save its list now (compute_ctl's `POST /lfc/offload`), so that the next wake starts from what this awake period held, however short it was: a database awake for less
 * than the timer's period would otherwise never save one. Waits for the save at most LFC_SAVE_WAIT_MS, and the whole of it (the look at the pod included) is cut at `hardMs` from its start. Not asked while a prewarm is still running (the cache is part filled and its list would be a part of the
 * one kept). Best effort: the stop goes on whatever comes of it; says what happened, for the log.
 */
export async function saveBeforeStop(name: string, hardMs = LFC_SAVE_HARD_MS): Promise<string> {
  if (!LFC_STATE.enabled) return 'off'
  // the whole save, the read of the pod and every call to compute_ctl, is raced against a timer started now: a slow API server or compute_ctl cannot hold the stop past it, and what is left running asks nothing more
  const over = { at: false }
  let timer: ReturnType<typeof setTimeout> | undefined
  const late = new Promise<string>((res) => { timer = setTimeout(() => { over.at = true; res('not saved in time') }, hardMs) })
  try { return await Promise.race([saveSteps(name, over), late]) } finally { clearTimeout(timer) }
}
async function saveSteps(name: string, over: { at: boolean }): Promise<string> {
  const pod = await livePod(name).catch(() => null)
  const ip = pod?.status?.podIP
  if (!ip || !podReady(pod)) return 'no compute to ask'
  if (over.at) return 'not saved in time'
  const end = lfcIo.now() + LFC_SAVE_WAIT_MS
  try {
    const warm = await lfcIo.ctl(ip, 'GET', '/lfc/prewarm', 1500)
    if (warm.json?.status === 'prewarming') return 'its prewarm is still running: the list kept stays'
    if (over.at) return 'not saved in time'
    const asked = await lfcIo.ctl(ip, 'POST', '/lfc/offload', 1500)
    if (asked.status !== 202) return `compute_ctl answered ${asked.status}`
    for (;;) {
      await lfcIo.sleep(150)
      const st = (await lfcIo.ctl(ip, 'GET', '/lfc/offload', 1500)).json?.status
      if (st === 'completed') return 'saved'
      if (st === 'failed' || st === 'skipped') return `not saved (${st})`
      if (over.at || lfcIo.now() >= end) return 'not saved in time'
    }
  } catch (e) { return `not saved (${String(e).slice(0, 120)})` }
}

// ---- a prewarm that runs too long is cancelled
// compute_ctl reads the pages of the list in the background after the compute starts; the pages it has read stay. It is looked at only while a pod is young (the prewarm starts with it), once a loop of the control layer (the sizes') passes it.
const firstPrewarming = new Map<string, number>()
const prewarmOver = new Set<string>()
/** The look at one compute pod: the uid of a pod that is gone is forgotten by `forgetPrewarmsExcept`. Answers `cancelled` when it cancelled the pod's prewarm. */
export async function limitPrewarm(p: any): Promise<'cancelled' | null> {
  const uid = String(p.metadata?.uid ?? ''), ip = p.status?.podIP
  if (!LFC_STATE.enabled || !uid || !ip || prewarmOver.has(uid) || p.status?.phase !== 'Running') return null
  const startedAt = Date.parse(String(p.status?.containerStatuses?.find((c: any) => c.name === 'compute')?.state?.running?.startedAt ?? ''))
  // a pod that has run longer than the prewarm may take, and the pod's start itself, has nothing left to cancel
  if (!Number.isFinite(startedAt) || lfcIo.now() - startedAt > LFC_STATE.prewarmMaxMs + 120_000) { prewarmOver.add(uid); return null }
  const st = await lfcIo.ctl(ip, 'GET', '/lfc/prewarm').catch(() => null)
  const verdict = prewarmVerdict(st?.status === 200 ? String(st.json?.status ?? '') || undefined : undefined, firstPrewarming.get(uid), lfcIo.now(), LFC_STATE.prewarmMaxMs)
  if (verdict === 'over') { prewarmOver.add(uid); firstPrewarming.delete(uid); return null }
  if (verdict === 'wait') { if (!firstPrewarming.has(uid)) firstPrewarming.set(uid, lfcIo.now()); return null }
  if (verdict === 'cancel') {
    await lfcIo.ctl(ip, 'DELETE', '/lfc/prewarm').catch(() => {})
    prewarmOver.add(uid); firstPrewarming.delete(uid)
    bump('lfc_prewarm_cancelled_total')
    console.log(`lfc: ${p.metadata?.labels?.compute}: its prewarm ran past ${Math.round(LFC_STATE.prewarmMaxMs / 1000)} s and was cancelled (the pages read stay)`)
    return 'cancelled'
  }
  return null
}
/** What the look keeps for pods that are gone is let go. */
export function forgetPrewarmsExcept(uids: Set<string>): void {
  for (const k of firstPrewarming.keys()) if (!uids.has(k)) firstPrewarming.delete(k)
  for (const k of prewarmOver) if (!uids.has(k)) prewarmOver.delete(k)
}
