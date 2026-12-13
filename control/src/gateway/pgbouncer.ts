// The pooler: one PgBouncer in transaction mode per gateway pod (two copies, beside the front door), shared by every database. The gateway program starts it as a child process and
// keeps its list of databases; the front door (front.ts) hands it each pooled client with the database named in the startup message (pooled.ts).
//
//   - **Databases.** Each pooled database is an entry of the pooler's own, pointing at the gateway's local listener for that database (the same listener the direct address ends
//     at, which wakes the database, holds callers while its compute is replaced and counts its sessions). Entries are added when the first client of a database arrives
//     (`ensure`), by a reload that touches no connection.
//   - **Logins.** The pooler logs in to a database as `peat_pool` (one password for the platform, which the control layer keeps) to run one lookup there: the database's own
//     stored verifier of the user who is connecting (`peat_pool.lookup`, a function the control layer makes in each database, in control/pooling.ts). The client is then checked against that, and
//     the pooler logs in to the compute as the client with the proof the client sent (SCRAM passthrough). No file holds the passwords of the databases.
//   - **A rollover** pauses one database (`pause`): new transactions wait, running ones finish, and those still running when the wait is over are ended. `resume` lets them go on.
//   - **Sleep.** The pooler closes a database's idle server connections after a minute, so a database whose clients are quiet has no session at its listener and sleeps at its idle time;
//     the next query of a pooled client opens a connection, which wakes it.
import { type Socket, connect } from 'node:net'
import { randomBytes } from 'node:crypto'
import { mkdirSync, writeFileSync } from 'node:fs'
import { POOLER_LOOKUP, POOLER_ROLE } from '../pooling'
import { buildStartup } from './pooled'

const ADMIN_USER = 'peat_admin'

export interface PoolerSettings {
  /** A directory only this program writes (the pod's /tmp): the configuration, the login file and the admin socket. */
  dir: string
  /** The port the pooler listens on, on the pod's own loopback. */
  port: number
  /** Server connections to one database, at most (below the compute's connection limit, with room for the direct clients). */
  poolSize: number
  maxClients: number
  /** The program that runs the pooler. */
  bin: string
}
export const DEFAULT_POOLER: PoolerSettings = { dir: '/tmp/pooler', port: 6432, poolSize: 20, maxClients: 10_000, bin: 'pgbouncer' }

const hba = (): string => `local all ${ADMIN_USER} trust\nhost all all 127.0.0.1/32 scram-sha-256\n`
// the admin user is listed too (PgBouncer logs in no user it does not know), with a password nobody has: the socket rule of the hba file trusts it, and no connection from the network can use it
const userlist = (password: string, adminPassword: string): string => `"${POOLER_ROLE}" "${password.replace(/"/g, '""')}"\n"${ADMIN_USER}" "${adminPassword}"\n`

/** The pooler's configuration for these databases (each name and the port of its listener). */
export function iniOf(s: PoolerSettings, databases: ReadonlyMap<string, number>): string {
  const entries = [...databases].sort(([a], [b]) => (a < b ? -1 : 1)).map(([name, port]) => `${name} = host=127.0.0.1 port=${port} dbname=app auth_user=${POOLER_ROLE}`)
  return [
    '[databases]', ...entries, '',
    '[pgbouncer]',
    'listen_addr = 127.0.0.1', `listen_port = ${s.port}`, `unix_socket_dir = ${s.dir}`, 'unix_socket_mode = 0700',
    'auth_type = hba', `auth_hba_file = ${s.dir}/hba.conf`, `auth_file = ${s.dir}/userlist.txt`,
    `auth_query = SELECT usename, passwd FROM ${POOLER_LOOKUP}($1)`,
    `admin_users = ${ADMIN_USER}`,
    'pool_mode = transaction', `max_client_conn = ${s.maxClients}`, `default_pool_size = ${s.poolSize}`, 'min_pool_size = 0', 'reserve_pool_size = 0',
    // TLS: none from a client (the front door ended it); to a compute, always, checked against the platform's authority (the listener passes the compute's own certificate)
    'client_tls_sslmode = disable', 'server_tls_sslmode = verify-ca', `server_tls_ca_file = ${s.dir}/ca.crt`,
    'max_prepared_statements = 200',
    'ignore_startup_parameters = extra_float_digits,options',
    // a server connection idle for a minute is closed, so that a database with quiet clients has no session at its listener and sleeps at its idle time
    'server_idle_timeout = 60', 'server_lifetime = 3600',
    // a wake is held up to 120 s by the listener, so the pooler waits longer than that for a server and for the client's turn
    'server_connect_timeout = 130', 'server_login_retry = 1', 'query_wait_timeout = 150', 'client_login_timeout = 60',
    'log_connections = 0', 'log_disconnections = 0', 'stats_period = 60',
    `pidfile = ${s.dir}/pooler-pid`,
    '',
  ].join('\n')
}

// ---- the admin console

export interface AdminResult { tag: string; rows: Record<string, string>[] }
/** One command to the pooler's admin console (its unix socket, as the admin user the hba file trusts), and the answer. */
export function adminQuery(dir: string, port: number, sql: string, ms: number): Promise<AdminResult> {
  return new Promise((resolve, reject) => {
    const sock: Socket = connect({ path: `${dir}/.s.PGSQL.${port}` })
    let buf = Buffer.alloc(0)
    let cols: string[] = []
    const rows: Record<string, string>[] = []
    let tag = ''
    let error = ''
    let sent = false
    const timer = setTimeout(() => { sock.destroy(); reject(new Error(`the pooler did not answer ${JSON.stringify(sql)} in ${ms} ms`)) }, ms)
    const finish = (f: () => void) => { clearTimeout(timer); sock.destroy(); f() }
    sock.on('error', (e) => finish(() => reject(e)))
    sock.on('close', () => { clearTimeout(timer); reject(new Error('the pooler closed the admin connection')) })
    sock.on('connect', () => sock.write(buildStartup({ protocol: 196608, params: [['user', ADMIN_USER], ['database', 'pgbouncer']] })))
    sock.on('data', (d: Buffer) => {
      buf = Buffer.concat([buf, d])
      for (;;) {
        if (buf.length < 5) return
        const len = buf.readUInt32BE(1)
        if (buf.length < 1 + len) return
        const type = String.fromCharCode(buf[0]!), body = buf.subarray(5, 1 + len)
        buf = buf.subarray(1 + len)
        if (type === 'Z') {
          if (!sent) { sent = true; const q = Buffer.from(`${sql}\0`); const h = Buffer.alloc(5); h[0] = 0x51; h.writeUInt32BE(q.length + 4, 1); sock.write(Buffer.concat([h, q])) }
          else return finish(() => (error ? reject(new Error(error)) : resolve({ tag, rows })))
        } else if (type === 'T') {
          cols = []
          let p = 2
          for (let i = 0, n = body.readUInt16BE(0); i < n; i++) { const e = body.indexOf(0, p); cols.push(body.subarray(p, e).toString()); p = e + 1 + 18 }
        } else if (type === 'D') {
          const row: Record<string, string> = {}
          let p = 2
          for (let i = 0, n = body.readUInt16BE(0); i < n; i++) { const l = body.readInt32BE(p); p += 4; row[cols[i] ?? String(i)] = l < 0 ? '' : body.subarray(p, p + l).toString(); p += Math.max(l, 0) }
          rows.push(row)
        } else if (type === 'C') tag = body.subarray(0, body.indexOf(0)).toString()
        else if (type === 'E') {
          let p = 0
          while (p < body.length && body[p] !== 0) { const code = String.fromCharCode(body[p]!); const e = body.indexOf(0, p + 1); if (code === 'M') error = body.subarray(p + 1, e).toString(); p = e + 1 }
          if (!sent) return finish(() => reject(new Error(`the pooler refused the admin login: ${error}`)))
        }
      }
    })
  })
}

// ---- the pooler's keeper

/** What the keeper does that a test replaces. */
export interface PoolerIo {
  /** The control layer: `ensure` readies a database for pooling (wakes it, makes the lookup there) and says the port of its listener; `login` is the pooler's password and the authority's certificate. */
  ensure(database: string): Promise<{ ok: true; port: number } | { ok: false; error: string }>
  login(): Promise<{ password: string; ca: string }>
  admin(sql: string, ms: number): Promise<AdminResult>
  write(file: string, text: string): void
  /** Starts the pooler; the returned promise is its end. */
  spawn(): { exited: Promise<number>; kill: () => void }
  now(): number
  sleep(ms: number): Promise<void>
  log(line: string): void
}

/** How long a database that was readied is taken as still ready without asking again. */
const READY_MS = 30_000
/** A pause that nobody resumed is ended after this long, so that a control layer that died in a rollover never leaves a database held. */
const MAX_PAUSE_MS = 60_000

export class Pooler {
  readonly databases = new Map<string, number>()
  private readyAt = new Map<string, number>()
  private inflight = new Map<string, Promise<{ ok: true } | { ok: false; error: string }>>()
  private paused = new Map<string, number>()
  private up = false
  private chain: Promise<void> = Promise.resolve()
  private stopped = false
  constructor(private readonly io: PoolerIo, readonly settings: PoolerSettings = DEFAULT_POOLER) {}

  /** Whether the pooler runs and has its login. */
  get running(): boolean { return this.up }

  /** Start the pooler, and keep it running: its login is read from the control layer (asked again until it answers), and a pooler that ends is started again with the databases it had. */
  async run(): Promise<void> {
    let login: { password: string; ca: string } | undefined
    while (!login && !this.stopped) { try { login = await this.io.login() } catch (e) { this.io.log(`pooler: its login could not be read yet: ${e}`); await this.io.sleep(2000) } }
    if (!login) return
    const s = this.settings
    this.io.write(`${s.dir}/hba.conf`, hba())
    this.io.write(`${s.dir}/userlist.txt`, userlist(login.password, randomBytes(24).toString('hex')))
    this.io.write(`${s.dir}/ca.crt`, login.ca)
    while (!this.stopped) {
      this.io.write(`${s.dir}/pgbouncer.ini`, iniOf(s, this.databases))
      const child = this.io.spawn()
      this.io.log(`pooler: started with ${this.databases.size} database(s)`)
      for (let i = 0; i < 50 && !this.up; i++) { try { await this.io.admin('SHOW VERSION', 2000); this.up = true } catch { await this.io.sleep(200) } }
      const code = await child.exited
      this.up = false
      this.paused.clear()
      this.io.log(`pooler: ended with ${code}; started again`)
      await this.io.sleep(1000)
    }
  }
  stop(): void { this.stopped = true }

  /** Applies a changed list of databases (one reload at a time). */
  private reload(): Promise<void> {
    this.chain = this.chain.then(async () => {
      this.io.write(`${this.settings.dir}/pgbouncer.ini`, iniOf(this.settings, this.databases))
      await this.io.admin('RELOAD', 5000)
    }).catch((e) => { this.io.log(`pooler: reload: ${e}`) })
    return this.chain
  }

  /** The database is ready to take pooled clients: readied by the control layer (woken, its lookup made) and in the pooler's list. */
  ensure(database: string): Promise<{ ok: true } | { ok: false; error: string }> {
    if (!this.up) return Promise.resolve({ ok: false, error: 'the pooler is not running yet' })
    if (this.databases.has(database) && this.io.now() - (this.readyAt.get(database) ?? 0) < READY_MS) return Promise.resolve({ ok: true })
    const running = this.inflight.get(database)
    if (running) return running
    const p = (async () => {
      const r = await this.io.ensure(database)
      if (!r.ok) return r
      this.readyAt.set(database, this.io.now())
      if (this.databases.get(database) !== r.port) { this.databases.set(database, r.port); await this.reload() }
      return { ok: true as const }
    })().catch((e) => ({ ok: false as const, error: String(e) })).finally(() => this.inflight.delete(database))
    this.inflight.set(database, p)
    return p
  }

  /** Forget a database that is gone. */
  forget(database: string): void { this.databases.delete(database); this.readyAt.delete(database); void this.reload() }

  /**
   * Hold the database: new transactions wait, running ones finish. Those still running after `maxMs` are ended (their clients get an error, and the others go on); the call returns when no
   * transaction of the database is running, with how many it ended.
   */
  async pause(database: string, maxMs: number): Promise<{ paused: boolean; ended: number; ms: number; note?: string }> {
    const t0 = this.io.now()
    if (!this.up || !this.databases.has(database)) return { paused: false, ended: 0, ms: 0, note: this.up ? 'no client of this database has come to this pooler' : 'the pooler is not running' }
    const pausing = this.io.admin(`PAUSE ${database}`, maxMs + 15_000).then(() => true as const)
    pausing.catch(() => undefined)
    const timeout = this.io.sleep(maxMs).then(() => false as const)
    let ended = 0
    if (!(await Promise.race([pausing, timeout]))) {
      // the wait is over: the clients with a transaction still running are ended one by one, so that the clients that wait are not
      try {
        const clients = await this.io.admin('SHOW CLIENTS', 3000)
        for (const c of clients.rows.filter((r) => r['database'] === database && r['state'] === 'active')) {
          await this.io.admin(`KILL_CLIENT ${c['id']}`, 3000).then(() => { ended++ }).catch(() => undefined)
        }
      } catch (e) { this.io.log(`pooler: ${database}: the running transactions could not be listed: ${e}`) }
      const more = this.io.sleep(3000).then(() => false as const)
      if (!(await Promise.race([pausing, more]))) {
        // last resort: every connection of the database is dropped
        await this.io.admin(`KILL ${database}`, 3000).catch(() => undefined)
        await Promise.race([pausing, this.io.sleep(3000)])
      }
    }
    this.paused.set(database, this.io.now())
    void this.io.sleep(MAX_PAUSE_MS).then(() => { if (this.paused.get(database) !== undefined && this.io.now() - this.paused.get(database)! >= MAX_PAUSE_MS) void this.resume(database) })
    return { paused: true, ended, ms: this.io.now() - t0 }
  }
  async resume(database: string): Promise<{ resumed: boolean }> {
    if (!this.paused.has(database) && !this.databases.has(database)) return { resumed: false }
    this.paused.delete(database)
    await this.io.admin(`RESUME ${database}`, 5000).catch((e) => { this.io.log(`pooler: ${database}: resume: ${e}`) })
    return { resumed: true }
  }
}

/** The pooler as it runs in a gateway pod: a PgBouncer child process, its files in the pod's own /tmp. */
export function podPoolerIo(s: PoolerSettings, controlUrl: string, fetchJson: (path: string, init?: RequestInit) => Promise<any>): PoolerIo {
  return {
    ensure: async (database) => {
      const r = await fetchJson(`${controlUrl}/pooling/${encodeURIComponent(database)}`, { method: 'POST' })
      return r?.port ? { ok: true, port: Number(r.port) } : { ok: false, error: String(r?.error ?? 'the control layer could not ready the database') }
    },
    login: async () => { const r = await fetchJson(`${controlUrl}/pooler/login`); if (!r?.password || !r?.ca) throw new Error('the control layer has no login for the pooler yet'); return { password: String(r.password), ca: String(r.ca) } },
    admin: (sql, ms) => adminQuery(s.dir, s.port, sql, ms),
    write: (file, text) => { mkdirSync(s.dir, { recursive: true, mode: 0o700 }); writeFileSync(file, text, { mode: 0o600 }) },
    spawn: () => { const p = Bun.spawn([s.bin, `${s.dir}/pgbouncer.ini`], { stdout: 'inherit', stderr: 'inherit' }); return { exited: p.exited, kill: () => p.kill() } },
    now: () => Date.now(),
    sleep: (ms) => new Promise((res) => setTimeout(res, ms)),
    log: (l) => console.log(l),
  }
}
