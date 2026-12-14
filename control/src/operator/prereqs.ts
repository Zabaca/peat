// What a Platform needs from outside it before its pieces can start, checked by the operator so that a first install says what is missing
// and what to do, instead of waiting in Installing on pods that cannot start: the store's Secrets and their keys, the store's bucket (one
// request to the store, on a first install only), the records' Postgres Secret, and cert-manager and the issuer when
// certificates.issuer names one. And, for a piece that is not ready, why its pods are not: an image that cannot be pulled, a container
// that cannot be made or keeps failing, a pod that cannot be placed.
import { createHash, createHmac } from 'node:crypto'
import { S3Client } from 'bun'
import { ok, type Kube } from '../kube'
import type { Resolved } from './platform'

export const STORE_KEYS = ['AWS_ACCESS_KEY_ID', 'AWS_SECRET_ACCESS_KEY'] as const

type SecretRead = { found: false } | { found: true; data: Record<string, string> }
async function readSecret(k: Kube, ns: string, name: string): Promise<SecretRead> {
  const s = ok(await k.request('GET', `/api/v1/namespaces/${ns}/secrets/${name}`), `read the Secret ${ns}/${name}`, [404])
  if (s.status === 404) return { found: false }
  return { found: true, data: Object.fromEntries(Object.entries((s.json.data ?? {}) as Record<string, string>).map(([key, v]) => [key, Buffer.from(v, 'base64').toString('utf8')])) }
}

/** The Secrets the store's pieces read (one, or one per piece, and the WAL trim's), each named once. */
export const storeSecrets = (r: Resolved): string[] => [...new Set([r.store.pageservers.credentialsSecret, r.store.safekeepers.credentialsSecret, r.store.records.credentialsSecret, r.store.walTrim])]

/**
 * What is missing of the Secrets the pieces read: each named with the command that makes it (the operator cannot: only the installer has
 * the store's credentials, and the records' URL). The store's credentials read, by Secret, for the bucket check.
 */
export async function secretProblems(k: Kube, r: Resolved): Promise<{ problems: string[]; creds: Map<string, { id: string; secret: string }>; ca?: string }> {
  const ns = r.names.namespace
  const problems: string[] = [], creds = new Map<string, { id: string; secret: string }>()
  // the store's own authority (objectStore.ca): its ConfigMap, read here, so a missing one is said and the bucket check trusts it
  let ca: string | undefined
  if (r.store.ca) {
    const cm = ok(await k.request('GET', `/api/v1/namespaces/${ns}/configmaps/${r.store.ca.configMap}`), `read the ConfigMap ${ns}/${r.store.ca.configMap}`, [404])
    if (cm.status === 404) problems.push(`objectStore.ca: the ConfigMap ${ns}/${r.store.ca.configMap} is missing: make it with kubectl -n ${ns} create configmap ${r.store.ca.configMap} --from-file=${r.store.ca.key}=<the authority's certificate, PEM>`)
    else if (!String(cm.json.data?.[r.store.ca.key] ?? '').includes('BEGIN CERTIFICATE')) problems.push(`objectStore.ca: the ConfigMap ${ns}/${r.store.ca.configMap} has no certificate (PEM) in its entry ${r.store.ca.key}`)
    else ca = String(cm.json.data[r.store.ca.key])
  }
  const make = (name: string, keys: string) => `kubectl -n ${ns} create secret generic ${name} ${keys}`
  for (const name of storeSecrets(r)) {
    const s = await readSecret(k, ns, name)
    if (!s.found) { problems.push(`the store's Secret ${ns}/${name} is missing: make it with ${make(name, STORE_KEYS.map((key) => `--from-literal=${key}=<${key === 'AWS_ACCESS_KEY_ID' ? 'key id' : 'secret key'}>`).join(' '))}`); continue }
    const lacking = STORE_KEYS.filter((key) => !s.data[key])
    if (lacking.length) { problems.push(`the store's Secret ${ns}/${name} has no ${lacking.join(' and no ')}: add ${lacking.length > 1 ? 'them' : 'it'} (the store's access key id and secret key)`); continue }
    creds.set(name, { id: s.data['AWS_ACCESS_KEY_ID']!, secret: s.data['AWS_SECRET_ACCESS_KEY']! })
  }
  const pg = r.spec.controller.records === 'postgres' ? r.spec.controller.postgres : undefined
  if (pg) {
    const s = await readSecret(k, ns, pg.urlSecret)
    if (!s.found) problems.push(`controller.postgres: the Secret ${ns}/${pg.urlSecret} is missing: make it with ${make(pg.urlSecret, `--from-literal=${pg.key}=postgresql://<user>:<password>@<host>:5432/<database>`)}`)
    else if (!s.data[pg.key]) problems.push(`controller.postgres: the Secret ${ns}/${pg.urlSecret} has no ${pg.key} (the records' database URL)`)
  }
  return { problems, creds, ...(ca ? { ca } : {}) }
}

/** With certificates.issuer: cert-manager served, and the issuer there (an Issuer in the compute namespace, or a ClusterIssuer). */
export async function issuerProblems(k: Kube, r: Resolved): Promise<string[]> {
  const issuer = r.spec.certificates.issuer
  if (!issuer) return []
  const instead = 'or leave certificates.issuer out, and the platform\'s own authority signs the databases\' certificates'
  const served = await k.request('GET', '/apis/cert-manager.io/v1')
  if (served.status === 404) return [`certificates.issuer names ${issuer.kind}/${issuer.name}, but cert-manager is not installed (the cluster serves no cert-manager.io/v1): install cert-manager, ${instead}`]
  ok(served, 'ask whether the cluster serves cert-manager.io/v1')
  const path = issuer.kind === 'ClusterIssuer' ? `/apis/cert-manager.io/v1/clusterissuers/${issuer.name}` : `/apis/cert-manager.io/v1/namespaces/${r.names.computeNamespace}/issuers/${issuer.name}`
  const found = ok(await k.request('GET', path), `read ${issuer.kind} ${issuer.name}`, [404])
  if (found.status === 404) return [`certificates.issuer names ${issuer.kind}/${issuer.name}, which ${issuer.kind === 'ClusterIssuer' ? 'the cluster does not have' : `is not in ${r.names.computeNamespace}`}: make it, ${instead}`]
  return []
}

/** The store's answer to one request of the pieces' kind (a list of at most one key under the piece's folder). */
export type StoreProbe = (p: { endpoint: string; region: string; bucket: string; prefix: string; id: string; secret: string; ca?: string }) => Promise<{ ok: true } | { ok: false; refused: boolean; error: string }>

const PROBE_TIMEOUT_MS = 10_000
const rfc3986 = (v: string) => encodeURIComponent(v).replace(/[!'()*]/g, (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`)
const hmac = (key: string | Buffer, data: string) => createHmac('sha256', key).update(data).digest()
/**
 * A signed address (AWS signature version 4, in the query) of a request that reads: the path (as the store is addressed, the bucket first) and its own
 * query. Made here, and not by Bun's S3 client, for a list: the client's `presign` signs one key only.
 */
export function presignedRead(p: { endpoint: string; region: string; id: string; secret: string }, path: string, query: Record<string, string>, now: Date = new Date()): string {
  const url = new URL(p.endpoint)
  const stamp = now.toISOString().replace(/[-:]/g, '').replace(/\.\d{3}/, '')
  const day = stamp.slice(0, 8)
  const scope = `${day}/${p.region}/s3/aws4_request`
  const q: Record<string, string> = { ...query, 'X-Amz-Algorithm': 'AWS4-HMAC-SHA256', 'X-Amz-Credential': `${p.id}/${scope}`, 'X-Amz-Date': stamp, 'X-Amz-Expires': '60', 'X-Amz-SignedHeaders': 'host' }
  const canonicalQuery = Object.keys(q).sort().map((k) => `${rfc3986(k)}=${rfc3986(q[k]!)}`).join('&')
  const canonicalPath = path.split('/').map(rfc3986).join('/')
  const canonical = `GET\n${canonicalPath}\n${canonicalQuery}\nhost:${url.host}\n\nhost\nUNSIGNED-PAYLOAD`
  const toSign = `AWS4-HMAC-SHA256\n${stamp}\n${scope}\n${createHash('sha256').update(canonical).digest('hex')}`
  const key = hmac(hmac(hmac(hmac(`AWS4${p.secret}`, day), p.region), 's3'), 'aws4_request')
  return `${url.origin}${canonicalPath}?${canonicalQuery}&X-Amz-Signature=${hmac(key, toSign).toString('hex')}`
}

/** The store's own error text, the code and message it gave; never anything of the credentials. */
export const bunStoreProbe: StoreProbe = async (p) => {
  const client = new S3Client({ accessKeyId: p.id, secretAccessKey: p.secret, endpoint: p.endpoint, region: p.region, bucket: p.bucket })
  // a store with a private authority: Bun's S3 client takes its roots from the process alone (read at the start), so the request is the same list,
  // signed here and sent by fetch with the authority given: a list of at most one key, as without one (the WAL trim's key may list and delete, never read)
  if (p.ca) {
    try {
      const url = presignedRead(p, `/${p.bucket}`, { 'list-type': '2', 'max-keys': '1', prefix: p.prefix })
      const res = await fetch(url, { tls: { ca: p.ca }, signal: AbortSignal.timeout(PROBE_TIMEOUT_MS) } as RequestInit)
      const text = await res.text()
      const code = /<Code>([^<]*)<\/Code>/.exec(text)?.[1] ?? ''
      if (res.ok) return { ok: true }
      const refused = /NoSuchBucket|InvalidAccessKeyId|SignatureDoesNotMatch|AccessDenied|InvalidBucketName|AuthorizationHeaderMalformed|PermanentRedirect/i.test(code)
      const said = `${code || res.status}${/<Message>([^<]*)<\/Message>/.exec(text)?.[1] ? `: ${/<Message>([^<]*)<\/Message>/.exec(text)![1]}` : ''}`.replaceAll(p.secret, '<secret key>').replaceAll(p.id, '<key id>').slice(0, 300)
      return { ok: false, refused, error: said }
    } catch (e: any) {
      return { ok: false, refused: false, error: `${String(e?.code ?? e?.name ?? '')}${e?.message ? `: ${String(e.message)}` : ''}`.replaceAll(p.secret, '<secret key>').replaceAll(p.id, '<key id>').slice(0, 300) }
    }
  }
  try {
    // a store that does not answer holds the pass no longer than this: it is said as not answered, never as a refusal
    let timer: ReturnType<typeof setTimeout> | undefined
    const late = new Promise<never>((_, no) => { timer = setTimeout(() => no(Object.assign(new Error(`no answer in ${PROBE_TIMEOUT_MS / 1000} s`), { code: 'Timeout' })), PROBE_TIMEOUT_MS) })
    try { await Promise.race([client.list({ prefix: p.prefix, maxKeys: 1 }), late]) } finally { clearTimeout(timer) }
    return { ok: true }
  } catch (e: any) {
    const code = String(e?.code ?? e?.name ?? '')
    // a bucket that is not there, or credentials the store refuses: a fault of the settings; anything else (the store not answering, a
    // 5xx) may pass, and is not a reason to fail the Platform
    const refused = /NoSuchBucket|InvalidAccessKeyId|SignatureDoesNotMatch|AccessDenied|InvalidBucketName|AuthorizationHeaderMalformed|PermanentRedirect/i.test(code)
    const text = `${code}${e?.message ? `: ${String(e.message)}` : ''}`.replaceAll(p.secret, '<secret key>').replaceAll(p.id, '<key id>').slice(0, 300)
    return { ok: false, refused, error: text }
  }
}

/** For each piece's bucket and Secret, one request to the store: a bucket not found or credentials refused, with the store's error. */
export async function storeProblems(r: Resolved, creds: Map<string, { id: string; secret: string }>, probe: StoreProbe, ca?: string): Promise<{ problems: string[]; unanswered: string[] }> {
  const problems: string[] = [], unanswered: string[] = []
  // each bucket and Secret once, all asked at the same time: a store that does not answer holds the pass for one wait, not one per bucket
  const asks = new Map<string, (typeof r.store.pageservers) & { id: string; secret: string }>()
  // the WAL trim lists and deletes in the safekeepers' bucket, with its own key when it has one: that key is asked for there
  for (const ref of [r.store.pageservers, r.store.safekeepers, r.store.records, { ...r.store.safekeepers, credentialsSecret: r.store.walTrim }]) {
    const c = creds.get(ref.credentialsSecret)
    const once = `${ref.bucket}|${ref.credentialsSecret}`
    if (c && !asks.has(once)) asks.set(once, { ...ref, ...c })
  }
  const answers = await Promise.all([...asks.values()].map(async (ref) => ({ ref, a: await probe({ endpoint: r.store.endpoint, region: r.store.region, bucket: ref.bucket, prefix: ref.prefix, id: ref.id, secret: ref.secret, ...(ca ? { ca } : {}) }) })))
  for (const { ref, a } of answers) {
    if (a.ok) continue
    const said = `the store at ${r.store.endpoint} answered for the bucket ${ref.bucket} (with the Secret ${r.names.namespace}/${ref.credentialsSecret}): ${a.error}`
    if (a.refused) problems.push(`${said}: make the bucket, or set objectStore's bucket, endpoint or Secret to the store's`)
    // a certificate the platform does not trust is the one error here that the Platform itself can put right
    else unanswered.push(/UNABLE_TO_VERIFY|SELF.SIGNED|CERT_|DEPTH_ZERO|certificate/i.test(a.error) ? `${said}: the store's certificate is not signed by an authority this platform trusts; put the authority's certificate in a ConfigMap in ${r.names.namespace} and name it in objectStore.ca${ca ? ' (the one named is not the authority of this certificate)' : ''}` : said)
  }
  return { problems, unanswered }
}

const STUCK = /^(ErrImagePull|ImagePullBackOff|InvalidImageName|ErrImageNeverPull|CreateContainerConfigError|CreateContainerError|CrashLoopBackOff|RunContainerError)$/
/** Why the pods of a workload that is not ready are not: the first stuck container's reason, image and message, or a pod not placed. */
export async function podReasons(k: Kube, ns: string, workload: any): Promise<string | undefined> {
  const labels = workload?.spec?.selector?.matchLabels as Record<string, string> | undefined
  if (!labels || !Object.keys(labels).length) return undefined
  const sel = Object.entries(labels).map(([a, b]) => `${encodeURIComponent(a)}%3D${encodeURIComponent(b)}`).join('%2C')
  const pods = await k.request('GET', `/api/v1/namespaces/${ns}/pods?labelSelector=${sel}`)
  if (pods.status !== 200) return undefined
  for (const pod of (pods.json.items ?? []) as any[]) {
    const statuses = [...(pod.status?.initContainerStatuses ?? []), ...(pod.status?.containerStatuses ?? [])] as any[]
    for (const c of statuses) {
      const w = c.state?.waiting
      if (w && STUCK.test(String(w.reason ?? ''))) {
        const what = /Image|Pull/.test(w.reason) ? `the image ${c.image} cannot be pulled` : w.reason === 'CrashLoopBackOff' ? `${c.name} keeps failing` : `${c.name} cannot be started`
        return `${what} (${w.reason}${w.message ? `: ${String(w.message).slice(0, 200)}` : ''})`
      }
    }
    const unplaced = (pod.status?.conditions ?? []).find((x: any) => x.type === 'PodScheduled' && x.status === 'False')
    if (unplaced) return `not placed (${unplaced.reason ?? 'Unschedulable'}${unplaced.message ? `: ${String(unplaced.message).slice(0, 200)}` : ''})`
  }
  return undefined
}
