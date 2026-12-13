// Part of the control layer's program (src/control.ts says what the program is): what the pooled address needs of it (gateway/pgbouncer.ts is the pooler, gateway/front.ts the door).
//
//   - the pooler's login: one password for the platform (Secret `pooler-login`, made once), and the authority's public certificate the pooler checks the computes' certificates against;
//   - a pooled name's certificate, signed by the platform's own authority, made here and handed to the gateways over the cluster network. It is never written to a log, a Secret or a file
//     (the gateways keep it in memory; a restart asks again);
//   - a database made ready for pooling: awake, and with the one function the pooler calls in it (`peat_pool.lookup`: the stored verifier of the user who is connecting), made by the
//     database's own login, so that the pooler never reads a password from a file;
//   - the pause of a database's pooled transactions around a rollover's switch.
import { createHash, createHmac, pbkdf2Sync, randomBytes, X509Certificate } from 'node:crypto'
import { existsSync, readFileSync } from 'node:fs'
import { newLeaf } from '../operator/keys'
import { type Db } from '../records'
import { POOLED_SUFFIX, POOLER_LOOKUP, POOLER_ROLE } from '../pooling'
import { CA_DIR, CERT_ISSUER, DB_DOMAIN, DB_NS, GW_NS, NS } from './config'
import { kube, ok } from './cluster'
import { getDb } from './db-records'
import { livePod, podReady } from './compute'
import { startPlaced } from './database'

export const POOLER_SECRET = 'pooler-login'
/** Whether this platform offers the pooled address: its own authority signs the names (a platform whose certificates come from an issuer has no key of its own to make them with). */
export const poolingOffered = (): boolean => !CERT_ISSUER && existsSync(`${CA_DIR}/tls.crt`) && existsSync(`${CA_DIR}/tls.key`)

/** The pooler's login and the authority's certificate: made on first ask, then the same. */
export async function poolerLogin(): Promise<{ password: string; ca: string }> {
  if (!poolingOffered()) throw new Error('the pooled address is not offered: this platform has no authority of its own to sign its names')
  const path = `/api/v1/namespaces/${NS}/secrets/${POOLER_SECRET}`
  let got = await kube('GET', path)
  if (got.status === 404) {
    const made = await kube('POST', `/api/v1/namespaces/${NS}/secrets`, { apiVersion: 'v1', kind: 'Secret', metadata: { name: POOLER_SECRET, namespace: NS }, type: 'Opaque', stringData: { password: randomBytes(24).toString('hex') } })
    ok(made, 'make the pooler login', [409])
    got = await kube('GET', path)
  }
  const password = Buffer.from(String(ok(got, 'read the pooler login').json.data?.password ?? ''), 'base64').toString()
  if (!password) throw new Error('the pooler login has no password')
  return { password, ca: readFileSync(`${CA_DIR}/tls.crt`, 'utf8') }
}

// ---- a pooled name's certificate
const names = (database: string) => { const n = `${database}${POOLED_SUFFIX}`; return [`${n}.${DB_NS}.svc`, `${n}.${DB_NS}.svc.cluster.local`, ...(DB_DOMAIN ? [`${n}.${DB_DOMAIN}`] : [])] }
const LEAF_DAYS = 90
const certs = new Map<string, { cert: string; key: string; notAfter: number }>()
/** The certificate and key of a database's pooled names, or null when it is no database. Kept in memory, made again 30 days before it ends. */
export async function pooledCert(database: string): Promise<{ cert: string; key: string } | null> {
  const d = await getDb(database)
  if (!d || d.closed || d.mode === 'replica') return null
  if (!poolingOffered()) return null
  const hit = certs.get(database)
  if (hit && hit.notAfter - Date.now() > 30 * 86_400_000) return { cert: hit.cert, key: hit.key }
  const leaf = newLeaf({ certPem: readFileSync(`${CA_DIR}/tls.crt`, 'utf8'), keyPem: readFileSync(`${CA_DIR}/tls.key`, 'utf8') }, names(database), new Date(), LEAF_DAYS)
  certs.set(database, { cert: leaf.certPem, key: leaf.keyPem, notAfter: Date.parse(new X509Certificate(leaf.certPem).validTo) })
  return { cert: leaf.certPem, key: leaf.keyPem }
}
export const forgetPooledCert = (database: string) => { certs.delete(database) }

// ---- a database made ready: awake, with its lookup
/** Whether a stored verifier (`SCRAM-SHA-256$iterations:salt$stored:server`) is the one of this password. */
export function scramMatches(password: string, verifier: string): boolean {
  const m = /^SCRAM-SHA-256\$(\d+):([^$]+)\$([^:]+):(.+)$/.exec(verifier)
  if (!m) return false
  const salted = pbkdf2Sync(password, Buffer.from(m[2]!, 'base64'), Number(m[1]), 32, 'sha256')
  const stored = createHash('sha256').update(createHmac('sha256', salted).update('Client Key').digest()).digest()
  return stored.toString('base64') === m[3]
}
/** What the database's own login runs to make the pooler's lookup (idempotent). The password is hexadecimal, so it is safe in a literal. */
export const lookupSql = (password: string): string[] => [
  `do $$ begin if not exists (select from pg_catalog.pg_roles where rolname = '${POOLER_ROLE}') then create role ${POOLER_ROLE} login password '${password}'; end if; end $$`,
  `alter role ${POOLER_ROLE} login password '${password}'`,
  `create schema if not exists ${POOLER_ROLE}`,
  `create or replace function ${POOLER_LOOKUP}(u text) returns table (usename name, passwd text) language sql security definer set search_path = pg_catalog as $$ select s.usename, s.passwd from pg_catalog.pg_shadow s where s.usename = u $$`,
  `revoke all on function ${POOLER_LOOKUP}(text) from public`,
  `grant usage on schema ${POOLER_ROLE} to ${POOLER_ROLE}`,
  `grant execute on function ${POOLER_LOOKUP}(text) to ${POOLER_ROLE}`,
]
const CHECK_SQL = `select (select count(*) from pg_catalog.pg_proc p join pg_catalog.pg_namespace n on n.oid = p.pronamespace where n.nspname = '${POOLER_ROLE}' and p.proname = 'lookup')::int as functions, (select passwd from pg_catalog.pg_shadow where usename = '${POOLER_ROLE}') as verifier`
const madeFor = new Map<string, string>() // database -> the pod it was checked on

async function login(d: Db): Promise<string> {
  const root = d.root ? d.name : (d as any).parent ?? d.name
  const r = ok(await kube('GET', `/api/v1/namespaces/${NS}/secrets/db-${root}-login`), `read the login of ${root}`)
  return Buffer.from(String(r.json.data?.password ?? ''), 'base64').toString()
}

/** Make the lookup in the database, as its own login, when it is not there (or its password is not the pooler's). */
export async function ensureLookup(d: Db, podIP: string, password: string): Promise<void> {
  const sql = new Bun.SQL({ hostname: podIP, port: 5432, username: 'app', password: await login(d), database: 'app', max: 1, connectionTimeout: 20, idleTimeout: 5,
    tls: { ca: readFileSync(`${CA_DIR}/tls.crt`, 'utf8'), rejectUnauthorized: true, servername: `${d.name}.${DB_NS}.svc` } as any })
  try {
    const [row] = await sql.unsafe(CHECK_SQL)
    if (row && Number(row.functions) === 1 && typeof row.verifier === 'string' && scramMatches(password, row.verifier)) return
    for (const stmt of lookupSql(password)) await sql.unsafe(stmt)
  } finally { await sql.close().catch(() => undefined) }
}

/**
 * The database is ready for a pooled client: it is awake (started as a connection would start it), its compute is Ready, and its lookup is made. Answers with the port of its listener
 * at the gateway, which the pooler connects to.
 */
export async function readyForPooling(name: string, deadlineMs = 120_000): Promise<{ ok: true; port: number } | { ok: false; status: number; error: string }> {
  if (!poolingOffered()) return { ok: false, status: 501, error: 'the pooled address is not offered on this platform' }
  const d = await getDb(name)
  if (!d || !d.port) return { ok: false, status: 404, error: `no database ${name}` }
  if (d.closed) return { ok: false, status: 409, error: `${name} is closed` }
  if (d.mode === 'replica') return { ok: false, status: 409, error: `${name} is a replica: it has no pooled address (use its direct name)` }
  const t0 = Date.now()
  let pod = await livePod(name)
  if (!pod) { const r = await startPlaced(d, t0); if ('refused' in r) return { ok: false, status: 503, error: `${name} cannot start: ${r.refused}` } }
  while (Date.now() - t0 < deadlineMs) {
    pod = await livePod(name)
    if (pod && podReady(pod) && pod.status?.podIP) break
    await new Promise((res) => setTimeout(res, 250))
    pod = null
  }
  if (!pod) return { ok: false, status: 504, error: `${name}'s compute was not Ready in ${Math.round(deadlineMs / 1000)} s` }
  if (madeFor.get(name) !== pod.metadata.name) {
    try {
      await ensureLookup(d, String(pod.status.podIP), (await poolerLogin()).password)
      madeFor.set(name, String(pod.metadata.name))
    } catch (e) { return { ok: false, status: 502, error: `its lookup could not be made: ${String((e as any)?.message ?? e).slice(0, 200)}` } }
  }
  return { ok: true, port: d.port }
}

// ---- the pause around a rollover's switch
const POOLER_PORT = 9090
const gatewayIps = async (): Promise<string[]> => ((ok(await kube('GET', `/api/v1/namespaces/${GW_NS}/pods?labelSelector=app%3Dpeat-gateway`), 'list gateway pods').json.items ?? []) as any[])
  .filter((p) => p.status?.podIP && !p.metadata.deletionTimestamp && podReady(p)).map((p) => String(p.status.podIP))

/** What the pause of a database's pooled transactions did, over every gateway's pooler. */
export interface PauseResult { poolers: number; paused: number; ended: number; ms: number; failed: number }
/**
 * Hold the database's pooled transactions at every gateway: new ones wait, running ones finish, and those still running after `maxMs` are ended. A pooler that cannot be reached, or
 * has no client of this database, is not waited for: the rollover goes on (its pooled clients then see what a direct client sees, a cut).
 */
export async function pausePools(name: string, maxMs: number, call: typeof fetch = fetch): Promise<PauseResult> {
  const t0 = Date.now()
  const ips = await gatewayIps().catch(() => [] as string[])
  const out = await Promise.all(ips.map(async (ip) => {
    try {
      const r = await call(`http://${ip}:${POOLER_PORT}/pool/${encodeURIComponent(name)}/pause?maxMs=${maxMs}`, { method: 'POST', signal: AbortSignal.timeout(maxMs + 15_000) })
      return r.ok ? ((await r.json()) as { paused: boolean; ended: number }) : null
    } catch (e) { console.log(`pooler ${ip}: pause of ${name}: ${e}`); return null }
  }))
  return { poolers: ips.length, paused: out.filter((x) => x?.paused).length, ended: out.reduce((n, x) => n + (x?.ended ?? 0), 0), ms: Date.now() - t0, failed: out.filter((x) => x === null).length }
}
export async function resumePools(name: string, call: typeof fetch = fetch): Promise<void> {
  const ips = await gatewayIps().catch(() => [] as string[])
  await Promise.all(ips.map((ip) => call(`http://${ip}:${POOLER_PORT}/pool/${encodeURIComponent(name)}/resume`, { method: 'POST', signal: AbortSignal.timeout(10_000) }).catch((e) => console.log(`pooler ${ip}: resume of ${name}: ${e}`))))
}
