// Part of the control layer's program (src/control.ts says what the program is): what the pooled address needs of it (gateway/pgbouncer.ts is the pooler, gateway/front.ts the door).
//
//   - the pooler's logins: one master secret for the platform (Secret `pooler-login`, made once, never leaving this program), from which each database's own password for the pooler is derived (so that what
//     one database learns opens no other), the key the pause calls carry, and the authority's public certificate the pooler checks the computes' certificates against;
//   - a pooled name's certificate, handed to the gateways over the cluster network, never written to a log or a file (the gateways keep it in memory; a restart asks again). Signed here by the platform's own
//     authority, and then never written to a Secret either; or, on a platform whose certificates come from an issuer, asked of that issuer (cert-manager keeps it in a Secret of the compute namespace);
//   - a database made ready for pooling: awake, and with the one function the pooler calls in it (`peat_pool.lookup`: the stored verifier of the user who is connecting) and the role it calls it as,
//     made by the database's own login so that the pooler never reads a password from a file. They are made by a sweep of this layer (`makeLookups`), never on a pooled client's coming: nothing is
//     written to a database for a client that has not proved it knows the database's login. What is sent to a compute is a SCRAM verifier, never a password;
//   - the pause of a database's pooled transactions around a rollover's switch.
import { createHash, createHmac, pbkdf2Sync, randomBytes, X509Certificate } from 'node:crypto'
import { existsSync, readFileSync } from 'node:fs'
import { newLeaf } from '../operator/keys'
import { type Db } from '../records'
import { POOL_KEY_HEADER, mayBePooled, POOLED_SUFFIX, POOLER_LOOKUP, POOLER_SCHEMA, poolerRoleOf, pooledName } from '../pooling'
import { CA_DIR, CNS, DB_DOMAIN, DB_NS, GW_NS, NS, certIssuer, poolerEnabled } from './config'
import { kube, ok } from './cluster'
import { dbObjects, getDb, listDbs, recordObjects } from './db-records'
import { isLeader } from './leader'
import { livePod, podReady, scram } from './compute'
import { ensurePooledCertificate, startPlaced } from './database'

export const POOLER_SECRET = 'pooler-login'
/**
 * Whether this platform offers the pooled address: the operator says so (`poolerEnabled`: the setting is on, and with an issuer its certificate is given in `keys.caSecret`), and the authority's certificate is
 * mounted, with its key when this layer signs the names itself (with an issuer the key is the issuer's, which this layer never holds). Off, this layer makes no Secret, no pooled Service, no pooled
 * certificate and writes nothing into any database.
 */
export const poolingOffered = (): boolean => poolerEnabled() && existsSync(`${CA_DIR}/tls.crt`) && (!!certIssuer() || existsSync(`${CA_DIR}/tls.key`))

/** The platform's master secret for the pooler: made on first ask, then the same. It never leaves this program: what the gateways get is derived from it. */
async function master(): Promise<string> {
  if (!poolingOffered()) throw new Error('the pooled address is not offered on this platform')
  const path = `/api/v1/namespaces/${NS}/secrets/${POOLER_SECRET}`
  let got = await kube('GET', path)
  if (got.status === 404) {
    const made = await kube('POST', `/api/v1/namespaces/${NS}/secrets`, { apiVersion: 'v1', kind: 'Secret', metadata: { name: POOLER_SECRET, namespace: NS }, type: 'Opaque', stringData: { password: randomBytes(24).toString('hex') } })
    ok(made, 'make the pooler login', [409])
    got = await kube('GET', path)
  }
  const password = Buffer.from(String(ok(got, 'read the pooler login').json.data?.password ?? ''), 'base64').toString()
  if (!password) throw new Error('the pooler login has no password')
  return password
}
const derive = (secret: string, what: string): string => createHmac('sha256', secret).update(what).digest('hex').slice(0, 48)
/** What a database's own password for the pooler is: one for each, made from the master secret, so that a database that learns its own (it can read what is sent to it) learns nothing about another's. */
export const poolerPasswordOf = (secret: string, database: string): string => derive(secret, `database ${database}`)
/** What the pause and resume calls to a gateway carry (the gateways get it with the pooler's login; no one else in the cluster has it). */
export const poolerKeyOf = (secret: string): string => derive(secret, 'pause key')

/** What the gateways need to start their poolers: the authority's certificate, and the key their pause and resume calls carry. */
export async function poolerLogin(): Promise<{ ca: string; key: string }> {
  const secret = await master()
  return { ca: readFileSync(`${CA_DIR}/tls.crt`, 'utf8'), key: poolerKeyOf(secret) }
}

// ---- a pooled name's certificate
// Signed by the platform's own authority, made here and kept in memory; or, with an issuer, asked of it as a cert-manager Certificate (the issuer of the databases' own, database.ts), whose Secret this layer
// reads when a gateway asks (cert-manager renews it, and the gateway asks again within the hour). No compute mounts that Secret.
export const pooledDnsNames = (database: string) => { const n = pooledName(database); return [`${n}.${DB_NS}.svc`, `${n}.${DB_NS}.svc.cluster.local`, ...(DB_DOMAIN ? [`${n}.${DB_DOMAIN}`] : [])] }
/** The Secret (and Certificate) of a database's pooled names, with an issuer. Its prefix is not `tls-`, so that no database's name can make it another's. */
export const pooledTlsSecret = (database: string) => `pooled-tls-${database}`
const LEAF_DAYS = 90
const certs = new Map<string, { cert: string; key: string; notAfter: number }>()
/** The certificate and key of a database's pooled names, or null when it is no database (or, with an issuer, its certificate is not made yet). Signed here: kept in memory, made again 30 days before it ends. */
export async function pooledCert(database: string): Promise<{ cert: string; key: string } | null> {
  const d = await getDb(database)
  if (!d || d.closed || d.mode === 'replica') return null
  if (!poolingOffered() || !(await hasPooledAddress(database))) return null
  if (certIssuer()) {
    await ensurePooledCertificate(database)
    const got = await kube('GET', `/api/v1/namespaces/${CNS}/secrets/${pooledTlsSecret(database)}`)
    const field = (k: string) => Buffer.from(String(got.json?.data?.[k] ?? ''), 'base64').toString()
    return got.status === 200 && field('tls.crt') && field('tls.key') ? { cert: field('tls.crt'), key: field('tls.key') } : null
  }
  const hit = certs.get(database)
  if (hit && hit.notAfter - Date.now() > 30 * 86_400_000) return { cert: hit.cert, key: hit.key }
  const leaf = newLeaf({ certPem: readFileSync(`${CA_DIR}/tls.crt`, 'utf8'), keyPem: readFileSync(`${CA_DIR}/tls.key`, 'utf8') }, pooledDnsNames(database), new Date(), LEAF_DAYS)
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
/**
 * What the database's own login runs to make the pooler's lookup (idempotent). The pooler's role is given its password as a SCRAM verifier made here with a random salt, never as the password:
 * the statement's text can be read by the database's own sessions (pg_stat_activity), and a verifier of a long random password opens nothing.
 */
export const lookupSql = (role: string, verifier: string): string[] => {
  if (!/^SCRAM-SHA-256\$\d+:[A-Za-z0-9+/=]+\$[A-Za-z0-9+/=]+:[A-Za-z0-9+/=]+$/.test(verifier)) throw new Error('the pooler role is made from a SCRAM verifier')
  return [
    `do $$ begin if not exists (select from pg_catalog.pg_roles where rolname operator(pg_catalog.=) '${role}') then create role ${role} login password '${verifier}'; end if; end $$`,
    `alter role ${role} login password '${verifier}'`,
    `create schema if not exists ${POOLER_SCHEMA}`,
    `create or replace function ${POOLER_LOOKUP}(u text) returns table (usename name, passwd text) language sql security definer set search_path = pg_catalog as $$ select s.usename, s.passwd from pg_catalog.pg_shadow s where s.usename = u $$`,
    `revoke all on function ${POOLER_LOOKUP}(text) from public`,
    `grant usage on schema ${POOLER_SCHEMA} to ${role}`,
    `grant execute on function ${POOLER_LOOKUP}(text) to ${role}`,
  ]
}
// every name and operator here is qualified: the session runs as the database's own login, whose owner can put a schema of its own first in a role's search path and define an operator of its own in it (an `=` that sleeps)
export const checkSql = (role: string) => `select (select pg_catalog.count(*) from pg_catalog.pg_proc p join pg_catalog.pg_namespace n on n.oid operator(pg_catalog.=) p.pronamespace where n.nspname operator(pg_catalog.=) '${POOLER_SCHEMA}' and p.proname operator(pg_catalog.=) 'lookup')::pg_catalog.int4 as functions, (select passwd from pg_catalog.pg_shadow where usename operator(pg_catalog.=) '${role}') as verifier`
/** A database whose lookup was found as it should be is not looked at again for this long (a person who changes it is put right within a minute). */
const LOOKUP_RECHECK_MS = 60_000
const madeFor = new Map<string, { pod: string; at: number }>() // database -> the pod it was last found made on, and when
const checkedRecently = (name: string, pod: string): boolean => { const m = madeFor.get(name); return !!m && m.pod === pod && Date.now() - m.at < LOOKUP_RECHECK_MS }

async function login(d: Db): Promise<string> {
  const root = d.root ? d.name : (d as any).parent ?? d.name
  const r = ok(await kube('GET', `/api/v1/namespaces/${NS}/secrets/db-${root}-login`), `read the login of ${root}`)
  return Buffer.from(String(r.json.data?.password ?? ''), 'base64').toString()
}
/**
 * What one database's lookup is allowed to take: the whole of its session (connect, the checks, the statements). The sweep runs one task for each database at once, so a database that is slow, or made
 * slow by its owner, costs the others nothing.
 */
export const LOOKUP_BUDGET_MS = 10_000
export const asApp = async <T>(d: Db, podIP: string, run: (sql: any) => Promise<T>): Promise<T> => {
  const sql = new Bun.SQL({ hostname: podIP, port: 5432, username: 'app', password: await login(d), database: 'app', max: 1, connectionTimeout: 8, idleTimeout: 5,
    tls: { ca: readFileSync(`${CA_DIR}/tls.crt`, 'utf8'), rejectUnauthorized: true, servername: `${d.name}.${DB_NS}.svc` } as any })
  // a database's own login is its owner's: the owner can hold a lock on its pooler role, sit on the connection, or steer what a session runs by what it sets for the login (a search path, a setting
  // read at login). Nothing here waits on it for long, and the session sets its own path and limits before it runs anything else.
  let timer: ReturnType<typeof setTimeout> | undefined
  const limit = new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error(`the database did not answer in ${LOOKUP_BUDGET_MS / 1000} s`)), LOOKUP_BUDGET_MS) })
  try {
    return await Promise.race([(async () => {
      await sql.unsafe('set search_path = pg_catalog')
      await sql.unsafe("set lock_timeout = '3s'")
      await sql.unsafe("set statement_timeout = '6s'")
      return run(sql)
    })(), limit])
  } finally { clearTimeout(timer); await sql.close().catch(() => undefined) }
}
/** Whether the lookup is in the database as it should be (its function there, its role with the password this platform derives): a read only. */
export async function lookupCurrent(d: Db, podIP: string, secret: string): Promise<boolean> {
  const role = poolerRoleOf(d.name)
  const [row] = await asApp<any[]>(d, podIP, (sql) => sql.unsafe(checkSql(role)))
  return !!row && Number(row.functions) === 1 && typeof row.verifier === 'string' && scramMatches(poolerPasswordOf(secret, d.name), row.verifier)
}
/** Make the lookup in the database, as its own login, when it is not there as it should be. */
export async function ensureLookup(d: Db, podIP: string, secret: string): Promise<void> {
  const role = poolerRoleOf(d.name)
  await asApp(d, podIP, async (sql) => {
    const [row] = await sql.unsafe(checkSql(role))
    if (row && Number(row.functions) === 1 && typeof row.verifier === 'string' && scramMatches(poolerPasswordOf(secret, d.name), row.verifier)) return
    for (const stmt of lookupSql(role, scram(poolerPasswordOf(secret, d.name), 4096, randomBytes(16)))) await sql.unsafe(stmt)
  })
}
const inFlight = new Set<string>() // databases whose lookup is being looked at or made now
const failures = new Map<string, { at: number; n: number }>() // database -> when its lookup last failed, and how many times in a row
let lastStarted = '' // the database whose lookup the last pass started last: the next pass goes on after it
const LOOKUP_RETRY_MS = 15_000
const LOOKUP_RETRY_MAX_MS = 300_000
const LOOKUPS_AT_ONCE = 16
/** How long a database whose lookup failed `n` times in a row waits before it is tried again: 15 s, then twice as long each time, to 5 minutes. */
export const lookupBackoffMs = (n: number): number => Math.min(LOOKUP_RETRY_MAX_MS, LOOKUP_RETRY_MS * 2 ** Math.max(0, n - 1))
/**
 * The databases a pass looks at, in order: the names in a circle that goes on after the one the last pass started last (so that a crowd of databases that are slow, or made slow by one owner, cannot
 * keep the first places of every pass ahead of everyone), without those being looked at now or waiting out the backoff of a failure.
 */
export function lookupOrder(names: string[], after: string, busy: ReadonlySet<string>, failed: ReadonlyMap<string, { at: number; n: number }>, now: number): string[] {
  const sorted = [...names].sort()
  const at = sorted.findIndex((n) => n > after)
  const circle = at < 0 ? sorted : [...sorted.slice(at), ...sorted.slice(0, at)]
  return circle.filter((n) => { const f = failed.get(n); return !busy.has(n) && !(f && now - f.at < lookupBackoffMs(f.n)) })
}
/**
 * Make the lookup in every awake database that has none (the acting layer, every few seconds). It is the only thing that writes to a database for the pooled address, and it is not asked by
 * a client: a database has its lookup whether or not anyone has come to its pooled name. A database that sleeps keeps its lookup (it is in its data), so a wake needs nothing made.
 * Each database is its own task with its own short budget (LOOKUP_BUDGET_MS), up to LOOKUPS_AT_ONCE at a time, and a pass does not wait for them: a database that is slow or hostile holds up
 * no other, and one that failed is tried again after a wait that doubles with each failure in a row (lookupBackoffMs). A pass starts where the last one left off (lookupOrder), so a crowd of slow databases cannot hold the first places. Returns the tasks it started.
 */
export async function makeLookups(): Promise<Promise<void>[]> {
  if (!isLeader || !poolingOffered()) return []
  const secret = await master()
  const awake = new Set((await dbObjects()).filter((o) => o.status?.awake).map((o) => String(o.metadata?.name ?? '')))
  const dbs = new Map((await listDbs()).filter((d) => awake.has(d.name) && !d.closed && d.mode !== 'replica' && mayBePooled(d.name)).map((d) => [d.name, d]))
  const tasks: Promise<void>[] = []
  for (const name of lookupOrder([...dbs.keys()], lastStarted, inFlight, failures, Date.now())) {
    if (inFlight.size >= LOOKUPS_AT_ONCE) break
    const d = dbs.get(name)!
    const pod = await livePod(name).catch(() => null)
    if (!pod || !podReady(pod) || !pod.status?.podIP || checkedRecently(name, String(pod.metadata.name))) continue
    if (!(await hasPooledAddress(name))) continue
    inFlight.add(name)
    lastStarted = name
    tasks.push((async () => {
      try {
        await ensureLookup(d, String(pod.status.podIP), secret)
        madeFor.set(name, { pod: String(pod.metadata.name), at: Date.now() })
        failures.delete(name)
      } catch (e) {
        failures.set(name, { at: Date.now(), n: (failures.get(name)?.n ?? 0) + 1 })
        console.log(`pooling: the lookup of ${name} was not made: ${String((e as any)?.message ?? e).slice(0, 200)}`)
      } finally { inFlight.delete(name) }
    })())
  }
  return tasks
}

/** Whether a database has a pooled address: its name may have one, and no database has that name as its own (one made before names ending in -pooled were refused). */
export async function hasPooledAddress(name: string): Promise<boolean> {
  if (!mayBePooled(name)) return false
  // a database whose owner opted it out (`spec.pooled: false`) has none either: nothing is made for it, in it or around it (read from the object that holds its record: a refused Database of the same name in another namespace is not its owner's word)
  if ((await recordObjects()).some((o) => o.metadata?.name === name && o.spec?.pooled === false)) return false
  return !(await getDb(pooledName(name)))
}
/** Whether a platform that does not offer the pooled address has switched it off (the setting, or an issuer whose certificate `keys.caSecret` does not give): its pooled Services and certificates are then taken away. A platform that only lacks its authority's files for a moment is left as it is. */
export const poolingSwitchedOff = (): boolean => !poolerEnabled()

/**
 * The database is ready for a pooled client: it is awake (started as a connection would start it), its compute is Ready, and its lookup is there (made by `makeLookups`, which is waited for
 * for a database that has none yet: nothing is written here). Answers with the port of its listener at the gateway, which the pooler connects to, and the password the pooler logs in to this
 * database with. Whoever asks has proved nothing yet, so the answer to a failure says only that the address is not ready; the reason is in this layer's log.
 */
export async function readyForPooling(name: string, deadlineMs = 120_000): Promise<{ ok: true; port: number; password: string } | { ok: false; status: number; error: string }> {
  if (!poolingOffered()) return { ok: false, status: 501, error: 'the pooled address is not offered on this platform' }
  const d = await getDb(name)
  if (!d || !d.port) return { ok: false, status: 404, error: `no database ${name}` }
  if (d.closed) return { ok: false, status: 409, error: `${name} is closed` }
  if (d.mode === 'replica') return { ok: false, status: 409, error: `${name} is a replica: it has no pooled address (use its direct name)` }
  if (!(await hasPooledAddress(name))) return { ok: false, status: 409, error: `${name} has no pooled address (use its direct name)` }
  const t0 = Date.now()
  let pod = await livePod(name)
  // whoever asks has proved nothing yet (a client is told only that the address is not ready; the reason is in this layer's log)
  const NOT_READY = 'the pooled address of this database is not ready yet: try again in a moment'
  if (!pod) { const r = await startPlaced(d, t0); if ('refused' in r) { console.log(`pooling: ${name} cannot start: ${r.refused}`); return { ok: false, status: 503, error: NOT_READY } } }
  while (Date.now() - t0 < deadlineMs) {
    pod = await livePod(name)
    if (pod && podReady(pod) && pod.status?.podIP) break
    await new Promise((res) => setTimeout(res, 250))
    pod = null
  }
  if (!pod) { console.log(`pooling: ${name}'s compute was not Ready in ${Math.round(deadlineMs / 1000)} s`); return { ok: false, status: 504, error: NOT_READY } }
  const secret = await master()
  if (!checkedRecently(name, String(pod.metadata.name))) {
    // a read only: found made, it is noted; not found, the sweep makes it and this waits for that
    const waited = Date.now()
    for (;;) {
      try {
        if (await lookupCurrent(d, String(pod.status.podIP), secret)) { madeFor.set(name, { pod: String(pod.metadata.name), at: Date.now() }); break }
      } catch (e) { console.log(`pooling: ${name}: its lookup could not be read: ${String((e as any)?.message ?? e).slice(0, 200)}`) }
      if (Date.now() - waited >= 30_000) return { ok: false, status: 503, error: NOT_READY }
      await new Promise((res) => setTimeout(res, 1000))
    }
  }
  return { ok: true, port: d.port, password: poolerPasswordOf(secret, name) }
}

// ---- the pause around a rollover's switch
const POOLER_PORT = 9090
const poolerKey = async (): Promise<string> => poolerKeyOf(await master())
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
  if (!poolingOffered()) return { poolers: 0, paused: 0, ended: 0, ms: 0, failed: 0 } // no pooler: nothing to hold (and no key to read)
  const key = await poolerKey().catch((e) => { console.log(`pooler: the pause key could not be read: ${e}`); return '' })
  const ips = await gatewayIps().catch(() => [] as string[])
  const out = await Promise.all(ips.map(async (ip) => {
    try {
      const r = await call(`http://${ip}:${POOLER_PORT}/pool/${encodeURIComponent(name)}/pause?maxMs=${maxMs}`, { method: 'POST', headers: { [POOL_KEY_HEADER]: key }, signal: AbortSignal.timeout(maxMs + 15_000) })
      return r.ok ? ((await r.json()) as { paused: boolean; ended: number }) : null
    } catch (e) { console.log(`pooler ${ip}: pause of ${name}: ${e}`); return null }
  }))
  return { poolers: ips.length, paused: out.filter((x) => x?.paused).length, ended: out.reduce((n, x) => n + (x?.ended ?? 0), 0), ms: Date.now() - t0, failed: out.filter((x) => x === null).length }
}
export async function resumePools(name: string, call: typeof fetch = fetch): Promise<void> {
  if (!poolingOffered()) return
  const key = await poolerKey().catch(() => '')
  const ips = await gatewayIps().catch(() => [] as string[])
  await Promise.all(ips.map((ip) => call(`http://${ip}:${POOLER_PORT}/pool/${encodeURIComponent(name)}/resume`, { method: 'POST', headers: { [POOL_KEY_HEADER]: key }, signal: AbortSignal.timeout(10_000) }).catch((e) => console.log(`pooler ${ip}: resume of ${name}: ${e}`))))
}
