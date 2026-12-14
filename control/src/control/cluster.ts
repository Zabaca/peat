// Part of the control layer's program (src/control.ts says what the program is): what it talks to: the cluster's API as the pod sees it, Neon's own keys, the storage controller and the pageservers.
import { readFileSync } from 'node:fs'
import { createPrivateKey, createPublicKey, randomBytes, sign as edSign, verify as edVerify } from 'node:crypto'
import { NS, PS_SUFFIX, SK_MAX_ID, SK_SUFFIX, STORCON } from './config'
import { isTenantToken, tokenClaims } from '../lfc'

// ---- Kubernetes, as the pod sees it
export const API = `https://${process.env['KUBERNETES_SERVICE_HOST'] ?? 'kubernetes.default.svc'}:${process.env['KUBERNETES_SERVICE_PORT'] ?? '443'}`
export const SA = '/var/run/secrets/kubernetes.io/serviceaccount'
const send = async (method: string, path: string, body: unknown, contentType: string, accept?: string): Promise<{ status: number; json: any }> => {
  const token = readFileSync(`${SA}/token`, 'utf8').trim()
  const ca = readFileSync(`${SA}/ca.crt`, 'utf8')
  const r = await fetch(`${API}${path}`, {
    method,
    headers: { authorization: `Bearer ${token}`, ...(body !== undefined ? { 'content-type': contentType } : {}), ...(accept ? { accept } : {}) },
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(15_000),
    tls: { ca },
  } as RequestInit)
  const text = await r.text()
  // an API group the cluster does not have (cert-manager's, when none is installed) answers 404 in plain text
  return { status: r.status, json: text ? safeJson(text) : {} }
}
export const kube = (method: string, path: string, body?: unknown, contentType = 'application/json'): Promise<{ status: number; json: any }> => send(method, path, body, contentType)
/** A list of objects as the API server's metadata listing gives it: every item's name, labels and versions, and none of its data (a list of Secrets with their data could be hundreds of MiB). */
export const kubeMetadata = (path: string): Promise<{ status: number; json: any }> => send('GET', path, undefined, 'application/json', 'application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1')
/**
 * What a machine's kubelet says its pods hold: `GET /stats/summary` on the kubelet's own port. The kubelet's certificate is its own,
 * signed by no authority this pod knows, so it is not checked, and whoever answers at that address sees the token sent. So the token
 * is never this pod's own: it is a ten-minute token of the account `peat-stats` (STATS_ACCOUNT), which may read a node's stats and
 * nothing else, asked of the API server and kept until two minutes before it ends. The call goes only to the address the Node object
 * gives, on the port the network rule allows. A reading is kept 4 s (every autoscaled compute of a machine reads one), a failure 30 s.
 */
const STATS_ACCOUNT = process.env['STATS_ACCOUNT'] ?? 'peat-stats'
let statsToken: { token: string; until: number } | undefined
async function tokenForStats(): Promise<string> {
  if (statsToken && statsToken.until - 120_000 > Date.now()) return statsToken.token
  const r = await kube('POST', `/api/v1/namespaces/${NS}/serviceaccounts/${STATS_ACCOUNT}/token`, { apiVersion: 'authentication.k8s.io/v1', kind: 'TokenRequest', spec: { expirationSeconds: 600 } })
  if (r.status >= 300 || !r.json?.status?.token) throw new Error(`a token to read the machines' stats with: ${r.status} ${String(r.json?.message ?? '').slice(0, 120)}`)
  statsToken = { token: r.json.status.token, until: Date.parse(r.json.status.expirationTimestamp) || Date.now() + 600_000 }
  return statsToken.token
}
const summaries = new Map<string, { at: number; got: Promise<any>; failed?: boolean }>()
export const kubeletSummary = (address: string): Promise<any> => {
  const had = summaries.get(address)
  if (had && Date.now() - had.at < (had.failed ? 30_000 : 4000)) return had.got
  const entry: { at: number; got: Promise<any>; failed?: boolean } = { at: Date.now(), got: Promise.resolve() }
  entry.got = (async () => {
    const r = await fetch(`https://${address.includes(':') ? `[${address}]` : address}:10250/stats/summary?only_cpu_and_memory=true`, { headers: { authorization: `Bearer ${await tokenForStats()}` }, signal: AbortSignal.timeout(5000), tls: { rejectUnauthorized: false } } as RequestInit)
    if (r.status !== 200) throw new Error(`the kubelet at ${address}: ${r.status} ${(await r.text()).slice(0, 120)}`)
    return r.json()
  })()
  entry.got.catch(() => { entry.failed = true; entry.at = Date.now() })
  summaries.set(address, entry)
  return entry.got
}
export const ok = (r: { status: number; json: any }, what: string, also: number[] = []) => {
  if (r.status >= 300 && !also.includes(r.status)) throw new Error(`${what}: ${r.status} ${JSON.stringify(r.json).slice(0, 300)}`)
  return r
}
export const apply = async (collection: string, name: string, obj: any) => {
  // create, or replace when it exists
  const made = await kube('POST', collection, obj)
  if (made.status === 409) return ok(await kube('PUT', `${collection}/${name}`, obj), `replace ${name}`)
  return ok(made, `create ${name}`)
}
export const del = (path: string) => kube('DELETE', path)

// ---- Neon's own keys
// The control layer is the control plane, so it holds the private key (a Secret mounted at /keys, which the operator makes when the install gives none) and signs what it needs: a token of scope `admin` or `pageserverapi` for the storage
// controller, `pageserverapi` for a pageserver's HTTP API, `safekeeperdata` for a safekeeper's, and for each compute a token of scope `tenant` for its own tenant (the spec's `storage_auth_token`: the compute
// presents it to the pageserver and the safekeepers, which accept it only for that tenant). Neon's tokens carry no expiry. It also checks the token the storage controller sends its compute hook (`generations_api`).
const KEY_DIR = process.env['KEY_DIR'] ?? '/keys'
let signingKey: ReturnType<typeof createPrivateKey> | undefined
let verifyKey: ReturnType<typeof createPublicKey> | undefined
try {
  signingKey = createPrivateKey(readFileSync(`${KEY_DIR}/auth_private_key.pem`, 'utf8'))
  verifyKey = createPublicKey(signingKey)
} catch { throw new Error(`no signing key at ${KEY_DIR}/auth_private_key.pem: the platform's storage pieces all check tokens, so a control layer without it can do nothing`) }
const b64url = (b: Buffer | string) => Buffer.from(b).toString('base64url')
const mintToken = (claims: Record<string, unknown>): string | null => {
  if (!signingKey) return null
  const head = b64url(JSON.stringify({ alg: 'EdDSA', typ: 'JWT' }))
  const body = b64url(JSON.stringify(claims))
  return `${head}.${body}.${b64url(edSign(null, Buffer.from(`${head}.${body}`), signingKey))}`
}
export const scoped = (scope: string): Record<string, string> => { const t = mintToken({ scope }); return t ? { authorization: `Bearer ${t}` } : {} }
export const tenantToken = (tenant: string): string | null => mintToken({ scope: 'tenant', tenant_id: tenant })
export const hookTokenOk = (header: string | null): boolean => {
  if (!verifyKey) return true
  const t = (header ?? '').replace(/^Bearer /, '').split('.')
  if (t.length !== 3) return false
  try {
    if (!edVerify(null, Buffer.from(`${t[0]}.${t[1]}`), verifyKey, Buffer.from(t[2]!, 'base64url'))) return false
    return JSON.parse(Buffer.from(t[1]!, 'base64url').toString()).scope === 'generations_api'
  } catch { return false }
}

/** Whether a bearer header is a token this layer signed for `tenant` (scope `tenant`): the one a compute holds for its own storage. Refuses when there is no key to check against. */
export const tenantTokenOk = (header: string | null, tenant: string): boolean =>
  !!verifyKey && isTenantToken(tokenClaims(header, (signed, sig) => edVerify(null, Buffer.from(signed), verifyKey!, sig)), tenant)

// ---- Neon's storage controller and pageserver
export const storcon = async (method: string, path: string, body?: unknown, timeoutMs = 60_000) => {
  const r = await fetch(`${STORCON}${path}`, { method, headers: { ...scoped(path.startsWith('/control/') || path.startsWith('/debug/') ? 'admin' : 'pageserverapi'), ...(body === undefined ? {} : { 'content-type': 'application/json' }) }, body: body === undefined ? undefined : JSON.stringify(body), signal: AbortSignal.timeout(timeoutMs) })
  const text = await r.text()
  return { status: r.status, json: text ? safeJson(text) : {} }
}
const safeJson = (t: string) => { try { return JSON.parse(t) } catch { return { raw: t } } }
export const hex32 = () => randomBytes(16).toString('hex')
export const pageserverHost = (nodeId: number) => `pageserver-w${nodeId}-0${PS_SUFFIX}`

export async function attachedNode(tenant: string): Promise<number> {
  const r = ok(await storcon('GET', `/control/v1/tenant/${tenant}`), 'describe tenant')
  return r.json.shards[0].node_attached as number
}

/** A pageserver's answer about a tenant is waited for as long as the pageserver itself waits for the tenant to activate (5 s, `ACTIVE_TENANT_TIMEOUT` of its status handler) and a moment more: a shorter wait read a node that was still activating as not serving. */
export const OBSERVE_WAIT_MS = 5500
/**
 * The pageserver a compute should be pointed at now: the one that SERVES the tenant. `attachedNode` is the storage controller's intent, and in a live migration that is the destination, which may not
 * serve the tenant yet (it is still downloading). A compute started or promoted against it would wait on a pageserver that answers nothing. So each node the controller names for the tenant (the intended
 * one first, then its secondaries) is asked at once whether it holds the tenant active and attached (the tenant's status answers only for an attached shard, and says its state). The intended node's answer
 * is waited for first and, when it serves, is the answer at once: a secondary's machine that is powered off is not waited for (its ask only ends at the wait). Only when the intended node does not serve are the
 * secondaries waited for, in their order, and the first that serves is the one; when none does, the intent, as before.
 */
export async function observedNode(tenant: string): Promise<number> {
  const r = ok(await storcon('GET', `/control/v1/tenant/${tenant}`), 'describe tenant')
  const shard = r.json.shards[0]
  const intent = shard.node_attached as number
  const named = [...new Set([intent, ...((shard.node_secondary ?? []) as number[])].filter((n) => Number.isInteger(n)))]
  // every node is asked at once (a restarted pageserver that is still activating its tenants holds its answer for up to the wait), and a node counts as serving only when it says so: the tenant active and
  // attached (a 200 is also what a tenant still attaching answers, once the pageserver's own wait ends)
  const asks = named.map(async (n) => {
    const got = await fetch(`http://${pageserverHost(n)}:9898/v1/tenant/${tenant}`, { headers: scoped('pageserverapi'), signal: AbortSignal.timeout(OBSERVE_WAIT_MS) }).catch(() => null)
    if (!got?.ok) return false
    const j: any = await got.json().catch(() => null)
    return j?.state?.slug === 'Active' && j?.attachment_status?.slug === 'attached'
  })
  for (let i = 0; i < named.length; i++) if (await asks[i]) return named[i]!
  return intent
}

/** The safekeepers' own answer about a timeline: its members and membership generation (the controller creates the timeline on them; the compute must carry the same two facts). */
export async function safekeepersOf(tenant: string, timeline: string): Promise<{ members: string[]; generation: number }> {
  let last = ''
  // any safekeeper that knows the timeline answers with its members; a replaced safekeeper has a new id, so every id up to SK_MAX_ID is tried, not just 1 to 3
  for (let i = 1; i <= SK_MAX_ID; i++) {
    try {
      const r = await fetch(`http://safekeeper-w${i}-0${SK_SUFFIX}:7676/v1/tenant/${tenant}/timeline/${timeline}`, { headers: scoped('safekeeperdata'), signal: AbortSignal.timeout(3000) })
      if (!r.ok) { last = `${r.status}`; continue }
      const m = ((await r.json()) as any).mconf
      return { members: m.members.map((x: any) => `${x.host}:${x.pg_port}`), generation: m.generation }
    } catch (e) { last = String(e) }
  }
  throw new Error(`no safekeeper knows timeline ${timeline}: ${last}`)
}
