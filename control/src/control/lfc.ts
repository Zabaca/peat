// Part of the control layer's program (src/control.ts says what the program is): the cache's hot set across a sleep (src/lfc.ts says what it is). This layer is the "endpoint storage" compute_ctl
// saves its list of cached pages to and reads it from, keeps one Secret `lfc-<database>` for each, asks a compute to save it as it is put to sleep, and cancels a prewarm that runs too long.
import { CNS, LFC_STATE } from './config'
import { kube, ok, tenantTokenOk } from './cluster'
import { getDb } from './db-records'
import { adminToken, livePod, podReady } from './compute'
import { bump } from './watch'
import { LFC_PATH, LFC_SAVE_HARD_MS, LFC_SAVE_WAIT_MS, LFC_STATE_MAX_BYTES, lfcSecretName, nameOfEndpoint, prewarmVerdict } from '../lfc'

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

/**
 * compute_ctl's two calls (`GET` and `PUT <tenant>/<timeline>/<endpoint>/lfc_state`), answered for a database's own compute only: the bearer token is that database's tenant token (the one its spec holds for
 * the storage), the timeline is the one the database is on now, and a list saved on another timeline is not given back. The list is compressed by compute_ctl and opaque here; its size is bounded
 * (LFC_STATE_MAX_BYTES), a bigger one is refused and the list kept stays as it was. 404 is what compute_ctl takes for "nothing saved yet", and is not an error to it.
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
  const secret = `/api/v1/namespaces/${CNS}/secrets/${lfcSecretName(name)}`
  if (req.method === 'GET') {
    const got = await kube('GET', secret)
    if (got.status !== 200 || Buffer.from(String(got.json.data?.timeline ?? ''), 'base64').toString() !== timeline || !got.json.data?.state) return answer(404)
    bump('lfc_state_served_total')
    return new Response(Buffer.from(got.json.data.state, 'base64'), { status: 200, headers: { 'content-type': 'application/octet-stream' } })
  }
  const body = await readCapped(req, LFC_STATE_MAX_BYTES)
  if (!body) { bump('lfc_state_refused_total'); console.log(`lfc: ${name}: a list over ${LFC_STATE_MAX_BYTES} bytes was refused; the one kept stays`); return answer(413) }
  if (body.length === 0) return answer(400)
  const state = Buffer.from(body).toString('base64'), stamp = Buffer.from(timeline).toString('base64')
  // A list the same as the one kept is not written again: a database that holds still saves the same list every `saveEvery`, and each write of a Secret of up to 700 KiB is a version in etcd's
  // quota (a database per Secret, a rewrite every 5 minutes). The kept Secret's `at` is then the time the list last changed.
  const kept = await kube('GET', secret)
  if (kept.status === 200 && kept.json.data?.state === state && kept.json.data?.timeline === stamp) { bump('lfc_state_unchanged_total'); return answer(200) }
  const obj = { apiVersion: 'v1', kind: 'Secret', metadata: { name: lfcSecretName(name), namespace: CNS, labels: { 'peat-lfc-state': 'true', compute: name } }, data: { state, timeline: stamp, at: Buffer.from(new Date(lfcIo.now()).toISOString()).toString('base64') } }
  const made = await kube('POST', `/api/v1/namespaces/${CNS}/secrets`, obj)
  if (made.status === 409) ok(await kube('PUT', secret, obj), `replace ${lfcSecretName(name)}`)
  else ok(made, `create ${lfcSecretName(name)}`)
  bump('lfc_state_saved_total')
  return answer(200)
}

/** A database's list removed (its database is deleted, or its old copy is). */
export const forgetLfcState = async (name: string): Promise<void> => { await kube('DELETE', `/api/v1/namespaces/${CNS}/secrets/${lfcSecretName(name)}`).catch(() => {}) }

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
