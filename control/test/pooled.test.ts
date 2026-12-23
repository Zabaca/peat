import { afterEach, describe, expect, test } from 'bun:test'
import { type Server, type Socket, connect, createServer } from 'node:net'
import { connect as tlsConnect } from 'node:tls'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DB_NAME, NEW_DB_NAME } from '../src/databases'
import { newCa, newLeaf } from '../src/operator/keys'
import { startFront } from '../src/gateway/front'
import { adminQuery, clientsThatFit, ROUTE_BYTES, DEFAULT_POOLER, iniOf, Pooler, type PoolerIo } from '../src/gateway/pgbouncer'
import { isPoolerUser, mayBePooled, pooledDatabase, poolerRoleOf } from '../src/pooling'
import { CODE, buildStartup, fatal, parseStartup, pooledStartup } from '../src/gateway/pooled'

const closers: (() => void)[] = []
afterEach(() => { for (const c of closers.splice(0)) c() })
const freePort = () => new Promise<number>((resolve) => { const s = createServer(); s.listen(0, '127.0.0.1', () => { const p = (s.address() as any).port; s.close(() => resolve(p)) }) })
const SSL_REQUEST = Buffer.from([0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f])
const startup = (user: string, database?: string, extra: [string, string][] = []) => buildStartup({ protocol: CODE.startup3, params: [['user', user], ...(database ? [['database', database] as [string, string]] : []), ...extra] })

describe('the pooled name', () => {
  test('a first label that ends in -pooled names the database before it; nothing else is a pooled name', () => {
    expect(pooledDatabase('orders-pooled')).toBe('orders')
    expect(pooledDatabase('a-b-pooled')).toBe('a-b')
    expect(pooledDatabase('orders')).toBeNull()
    expect(pooledDatabase('-pooled')).toBeNull()
    expect(pooledDatabase('1x-pooled')).toBeNull()
    expect(pooledDatabase('pooled')).toBeNull()
  })
  test('a database cannot be made with a name that ends in -pooled or is pgbouncer, but a name already recorded is read as any other', () => {
    expect(NEW_DB_NAME.test('orders')).toBe(true)
    expect(NEW_DB_NAME.test('pooled')).toBe(true)
    expect(NEW_DB_NAME.test('orders-pooled')).toBe(false)
    expect(NEW_DB_NAME.test('orders-pooled-2')).toBe(true)
    expect(NEW_DB_NAME.test('pgbouncer')).toBe(false)
    expect(NEW_DB_NAME.test('pgbouncer2')).toBe(true)
    // one made before the refusal keeps working at its direct name, in a path and a record
    expect(DB_NAME.test('orders-pooled')).toBe(true)
    expect(DB_NAME.test('pgbouncer')).toBe(true)
    expect(DB_NAME.test('Orders')).toBe(false)
  })
  test('a name that ends in -pooled, or is pgbouncer, has no pooled address of its own', () => {
    expect(mayBePooled('orders')).toBe(true)
    expect(mayBePooled('orders-pooled')).toBe(false)
    expect(mayBePooled('pgbouncer')).toBe(false)
  })
  test('each database has its own user for the pooler, and the pooler\'s users are not a client\'s', () => {
    expect(poolerRoleOf('orders')).toBe('peat_pool_orders')
    expect(poolerRoleOf('a-b')).toBe('peat_pool_a_b')
    expect(poolerRoleOf('a-b')).not.toBe(poolerRoleOf('a-c'))
    expect(isPoolerUser('peat_pool_orders')).toBe(true)
    expect(isPoolerUser('peat_pool')).toBe(true)
    expect(isPoolerUser('peat_admin')).toBe(true)
    expect(isPoolerUser('app')).toBe(false)
    const r = pooledStartup(buildStartup({ protocol: CODE.startup3, params: [['user', 'peat_pool_orders'], ['database', 'app']] }), 'orders')
    expect(r.ok).toBe(false)
    if (!r.ok) expect(r.code).toBe('28P01')
  })
})

describe('the startup message', () => {
  test('is read into its parameters and built again to the same bytes', () => {
    const msg = startup('app', 'app', [['application_name', 'psql'], ['client_encoding', 'UTF8']])
    expect(parseStartup(msg)).toEqual({ protocol: CODE.startup3, params: [['user', 'app'], ['database', 'app'], ['application_name', 'psql'], ['client_encoding', 'UTF8']] })
    expect(buildStartup(parseStartup(msg)).equals(msg)).toBe(true)
  })
  test('the database becomes Peat\'s name for it and every other parameter goes on', () => {
    const r = pooledStartup(startup('app', 'app', [['application_name', 'x']]), 'orders')
    expect(r.ok).toBe(true)
    if (r.ok) expect(parseStartup(r.msg).params).toEqual([['user', 'app'], ['application_name', 'x'], ['database', 'orders']])
  })
  test('no database in the message means the user\'s name, as Postgres has it', () => {
    expect(pooledStartup(startup('app'), 'orders').ok).toBe(true)
    expect(pooledStartup(startup('someone'), 'orders').ok).toBe(false)
  })
  test('a database other than app is refused with the way to another, and a message with no user is refused', () => {
    const r = pooledStartup(startup('app', 'postgres'), 'orders')
    expect(r.ok).toBe(false)
    if (!r.ok) expect(r.error).toContain('direct address')
    expect(pooledStartup(buildStartup({ protocol: CODE.startup3, params: [['database', 'app']] }), 'orders').ok).toBe(false)
  })
  test('a protocol that is not 3 and a message that is cut are refused', () => {
    expect(pooledStartup(buildStartup({ protocol: 2 << 16, params: [['user', 'app']] }), 'orders').ok).toBe(false)
    expect(() => parseStartup(startup('app', 'app').subarray(0, 12))).toThrow()
  })
  test('a FATAL answer carries its code and text in a whole message', () => {
    const f = fatal('57P03', 'not ready')
    expect(f[0]).toBe(0x45)
    expect(f.readUInt32BE(1)).toBe(f.length - 1)
    expect(f.toString()).toContain('57P03')
    expect(f.toString()).toContain('not ready')
  })
})

describe('the pooler\'s configuration', () => {
  const ini = iniOf(DEFAULT_POOLER, new Map([['orders', 40002], ['accounts', 40001]]))
  test('one entry per database, to its listener, each reaching the compute\'s app database', () => {
    expect(ini).toContain('accounts = host=127.0.0.1 port=40001 dbname=app auth_user=peat_pool_accounts')
    expect(ini).toContain('orders = host=127.0.0.1 port=40002 dbname=app auth_user=peat_pool_orders')
    expect(ini.indexOf('accounts =')).toBeLessThan(ini.indexOf('orders ='))
  })
  test('transaction mode, protocol-level prepared statements, 10,000 clients, pools of 20, a server side that is always TLS and checked', () => {
    for (const line of ['pool_mode = transaction', 'max_prepared_statements = 200', 'max_client_conn = 10000', 'default_pool_size = 20', 'server_tls_sslmode = verify-ca', 'client_tls_sslmode = disable', 'listen_addr = 127.0.0.1']) expect(ini).toContain(line)
  })
  test('each login is the database\'s own: a lookup in the database, never a file of passwords', () => {
    expect(ini).toContain('auth_query = SELECT usename, passwd FROM peat_pool.lookup($1)')
    expect(ini).toContain('auth_type = hba')
    expect(ini).not.toMatch(/password/i)
  })
  test('a server connection idle for a minute is closed, so that the database can sleep', () => {
    expect(ini).toContain('server_idle_timeout = 60')
  })
  test('a database named like the admin console is no entry (it would be the console\'s own name, and the pooler\'s load of its whole file is not to depend on it)', () => {
    const withConsole = iniOf(DEFAULT_POOLER, new Map([['pgbouncer', 40009], ['orders', 40002]]))
    expect(withConsole).not.toContain('pgbouncer = ')
    expect(withConsole).toContain('orders = host=127.0.0.1')
  })
})

describe('the admin console client', () => {
  test('logs in, asks, and reads the rows of the answer', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'pool-'))
    closers.push(() => rmSync(dir, { recursive: true, force: true }))
    const seen: string[] = []
    const msg = (type: string, body: Buffer) => { const h = Buffer.alloc(5); h.write(type, 0); h.writeUInt32BE(body.length + 4, 1); return Buffer.concat([h, body]) }
    const server = createServer((s: Socket) => {
      let started = false
      s.on('data', (d: Buffer) => {
        if (!started) { started = true; seen.push('startup'); s.write(Buffer.concat([msg('R', Buffer.alloc(4)), msg('Z', Buffer.from('I'))])); return }
        seen.push(d.subarray(5, d.length - 1).toString())
        const col = (n: string) => Buffer.concat([Buffer.from(n), Buffer.from([0]), Buffer.alloc(18)])
        const t = Buffer.concat([Buffer.from([0, 2]), col('id'), col('state')])
        const cell = (v: string) => { const b = Buffer.alloc(4); b.writeInt32BE(v.length); return Buffer.concat([b, Buffer.from(v)]) }
        const row = (a: string, b: string) => msg('D', Buffer.concat([Buffer.from([0, 2]), cell(a), cell(b)]))
        s.write(Buffer.concat([msg('T', t), row('7', 'active'), row('8', 'idle'), msg('C', Buffer.from('SHOW\0')), msg('Z', Buffer.from('I'))]))
      })
    })
    await new Promise<void>((resolve) => server.listen(`${dir}/.s.PGSQL.6432`, () => resolve()))
    closers.push(() => server.close())
    const r = await adminQuery(dir, 6432, 'SHOW CLIENTS', 3000)
    expect(seen).toEqual(['startup', 'SHOW CLIENTS'])
    expect(r.tag).toBe('SHOW')
    expect(r.rows).toEqual([{ id: '7', state: 'active' }, { id: '8', state: 'idle' }])
  })
  test('an error of the console is the call\'s error', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'pool-'))
    closers.push(() => rmSync(dir, { recursive: true, force: true }))
    const msg = (type: string, body: Buffer) => { const h = Buffer.alloc(5); h.write(type, 0); h.writeUInt32BE(body.length + 4, 1); return Buffer.concat([h, body]) }
    const server = createServer((s: Socket) => {
      let started = false
      s.on('data', () => {
        if (!started) { started = true; s.write(Buffer.concat([msg('R', Buffer.alloc(4)), msg('Z', Buffer.from('I'))])); return }
        s.write(Buffer.concat([msg('E', Buffer.concat([Buffer.from('SERROR\0Mno such database\0\0')])), msg('Z', Buffer.from('I'))]))
      })
    })
    await new Promise<void>((resolve) => server.listen(`${dir}/.s.PGSQL.6432`, () => resolve()))
    closers.push(() => server.close())
    await expect(adminQuery(dir, 6432, 'PAUSE nope', 3000)).rejects.toThrow('no such database')
  })
})

/** A keeper with a console that records what it is asked, and answers as a PgBouncer does (a PAUSE that waits for the running transactions until they are ended). */
function keeper(over: Partial<PoolerIo> = {}) {
  let t = 0
  const asked: string[] = []
  const files: Record<string, string> = {}
  let running = new Set(['5'])
  let pauseDone: (() => void) | undefined
  const io: PoolerIo = {
    ensure: async (db) => (db === 'gone' ? { ok: false, error: 'no database gone' } : { ok: true, port: 40000 + db.length, password: `pw-${db}` }),
    login: async () => ({ ca: 'CA', key: 'KEY' }),
    admin: async (sql) => {
      asked.push(sql)
      if (sql.startsWith('PAUSE')) { if (running.size) await new Promise<void>((res) => { pauseDone = res }); return { tag: 'PAUSE', rows: [] } }
      if (sql === 'SHOW CLIENTS') return { tag: 'SHOW', rows: [...running].map((id) => ({ id, database: 'orders', state: 'active', link: `0x${id}` })).concat([{ id: '9', database: 'other', state: 'active', link: '0x9' }, { id: '11', database: 'orders', state: 'active', link: '' }, { id: '12', database: 'orders', state: 'idle', link: '' }]) }
      if (sql.startsWith('KILL_CLIENT')) { running.delete(sql.split(' ')[1]!); if (!running.size) pauseDone?.(); return { tag: 'KILL', rows: [] } }
      return { tag: 'OK', rows: [] }
    },
    write: (file, text) => { files[file] = text },
    spawn: () => ({ exited: new Promise<number>(() => {}), kill: () => {} }),
    now: () => t,
    sleep: async (ms) => { t += ms },
    log: () => {},
    ...over,
  }
  return { io, asked, files, finish: () => { running = new Set(); pauseDone?.() }, tick: (ms: number) => { t += ms } }
}
const NO_WATCH = { ...DEFAULT_POOLER, healthMs: 0 }
async function started(k: ReturnType<typeof keeper>) {
  const p = new Pooler(k.io, NO_WATCH)
  void p.run()
  for (let i = 0; i < 20 && !p.running; i++) await new Promise((res) => setTimeout(res, 5))
  return p
}

describe('the clients a gateway can hold', () => {
  const MiB = 1024 * 1024
  test('a pod\'s memory limit caps the setting: 192 MiB holds about 3,000, 512 MiB and more hold the 10,000', () => {
    expect(clientsThatFit(192 * MiB, 10_000)).toBe(3355)
    expect(clientsThatFit(512 * MiB, 10_000)).toBe(10_000)
    expect(clientsThatFit(1024 * MiB, 10_000)).toBe(10_000)
    expect(clientsThatFit(512 * MiB, 500)).toBe(500)
  })
  test('the routes take their part of the limit: at 512 MiB the full range of them leaves room for fewer than the 10,000', () => {
    expect(clientsThatFit(512 * MiB, 10_000, 4_000)).toBe(10_000)
    expect(clientsThatFit(512 * MiB, 10_000, 4_989)).toBeGreaterThan(9_500)
    expect(clientsThatFit(512 * MiB, 10_000, 17_758)).toBe(Math.floor((448 * MiB - 17_758 * ROUTE_BYTES) / 40_000))
    expect(clientsThatFit(512 * MiB, 10_000, 17_758)).toBeLessThan(5_000)
    expect(clientsThatFit(192 * MiB, 10_000, 17_758)).toBe(100)
  })
  test('no limit known, or one too small to say, leaves the setting (and never fewer than 100)', () => {
    expect(clientsThatFit(null, 10_000)).toBe(10_000)
    expect(clientsThatFit(64 * MiB, 10_000)).toBe(100)
  })
})

describe('the pooler\'s keeper', () => {
  test('writes its files and starts: the login file holds the console\'s user only until a database comes, the authority\'s certificate is where the server side looks', async () => {
    const k = keeper()
    const p = await started(k)
    expect(p.running).toBe(true)
    expect(k.files['/tmp/pooler/userlist.txt']).toMatch(/^"peat_admin" "[0-9a-f]{48}"\n$/)
    expect(k.files['/tmp/pooler/ca.crt']).toBe('CA')
    expect(k.files['/tmp/pooler/hba.conf']).toContain('scram-sha-256')
    p.stop()
  })
  test('a database is listed at its first client, once, by a reload; a second client asks nothing', async () => {
    const k = keeper()
    const p = await started(k)
    expect(await p.ensure('orders')).toEqual({ ok: true })
    expect(await p.ensure('orders')).toEqual({ ok: true })
    expect(k.asked.filter((s) => s === 'RELOAD')).toHaveLength(1)
    expect(k.files['/tmp/pooler/pgbouncer.ini']).toContain('orders = host=127.0.0.1 port=40006')
    p.stop()
  })
  test('a database that cannot be readied is not listed, and the client is told why', async () => {
    const k = keeper()
    const p = await started(k)
    expect(await p.ensure('gone')).toEqual({ ok: false, error: 'no database gone' })
    expect(p.databases.has('gone')).toBe(false)
    p.stop()
  })
  test('clients that come together for a database ask the control layer once', async () => {
    let asks = 0
    const k = keeper({ ensure: async () => { asks++; await new Promise((res) => setTimeout(res, 20)); return { ok: true, port: 40001, password: 'pw' } } })
    const p = await started(k)
    const all = await Promise.all([1, 2, 3, 4, 5].map(() => p.ensure('orders')))
    expect(all.every((r) => r.ok)).toBe(true)
    expect(asks).toBe(1)
    p.stop()
  })
  test('a pooler that is not running yet answers "not ready", not a hang', async () => {
    const p = new Pooler(keeper().io, NO_WATCH)
    expect(await p.ensure('orders')).toEqual({ ok: false, error: 'the pooler is not running yet' })
  })
  test('a pause that finds no running transaction returns at once; a transaction still running when the wait is over is ended, and only that client\'s', async () => {
    const k = keeper()
    const p = await started(k)
    await p.ensure('orders')
    const r = await p.pause('orders', 5000)
    expect(r.paused).toBe(true)
    expect(r.ended).toBe(1)
    expect(k.asked).toContain('KILL_CLIENT 5')
    // not another database's, and not the clients of this one that are not in a transaction (one idle, one waiting: no server connection linked)
    expect(k.asked).not.toContain('KILL_CLIENT 9')
    expect(k.asked).not.toContain('KILL_CLIENT 11')
    expect(k.asked).not.toContain('KILL_CLIENT 12')
    expect(k.asked.indexOf('PAUSE orders')).toBeLessThan(k.asked.indexOf('SHOW CLIENTS'))
    p.stop()
  })
  test('running transactions that finish within the wait are not ended', async () => {
    const k = keeper({ sleep: (ms) => new Promise((res) => setTimeout(res, ms > 1000 ? 100 : ms)) })
    const p = await started(k)
    await p.ensure('orders')
    setTimeout(() => k.finish(), 10)
    const r = await p.pause('orders', 5000)
    expect(r.ended).toBe(0)
    expect(k.asked.some((s) => s.startsWith('KILL'))).toBe(false)
    p.stop()
  })
  test('a database no client has come for is not paused (nothing to hold), and resume of it is harmless', async () => {
    const k = keeper()
    const p = await started(k)
    expect((await p.pause('orders', 5000)).paused).toBe(false)
    expect(k.asked.some((s) => s.startsWith('PAUSE'))).toBe(false)
    p.stop()
  })
  test('each database has its own password for the pooler in the login file, and a changed one is written and loaded', async () => {
    let pw = 'one'
    const k = keeper({ ensure: async (db) => ({ ok: true, port: 40001, password: `${pw}-${db}` }) })
    const p = await started(k)
    await p.ensure('orders'); await p.ensure('accounts')
    expect(k.files['/tmp/pooler/userlist.txt']).toMatch(/^"peat_pool_accounts" "one-accounts"\n"peat_pool_orders" "one-orders"\n"peat_admin" "[0-9a-f]{48}"\n$/)
    expect(k.files['/tmp/pooler/pgbouncer.ini']).not.toContain('one-')
    pw = 'two'
    k.tick(60_000)
    await p.ensure('orders')
    expect(k.files['/tmp/pooler/userlist.txt']).toContain('"peat_pool_orders" "two-orders"')
    expect(k.files['/tmp/pooler/userlist.txt']).toContain('"peat_pool_accounts" "one-accounts"')
    p.stop()
  })
  test('a pause or resume is for the control layer\'s key only', async () => {
    const k = keeper()
    const p = await started(k)
    expect(p.authorized('KEY')).toBe(true)
    expect(p.authorized('KEY2')).toBe(false)
    expect(p.authorized('')).toBe(false)
    expect(p.authorized(null)).toBe(false)
    expect(new Pooler(keeper().io, NO_WATCH).authorized('')).toBe(false)
    p.stop()
  })
  test('a pooler that stops answering its console is ended, and started again with its databases', async () => {
    let spawned = 0
    const kills: number[] = []
    let hung = false
    let ends: (() => void)[] = []
    const k = keeper({
      spawn: () => { const n = ++spawned; return { exited: new Promise<number>((res) => { ends.push(() => res(137)) }), kill: () => { kills.push(n); ends[n - 1]!() } } },
      sleep: async (ms) => { await new Promise((res) => setTimeout(res, ms >= 1000 ? 1 : 1)) },
    })
    const io = { ...k.io, admin: async (sql: string, ms: number) => { if (hung && sql === 'SHOW VERSION') throw new Error(`the pooler did not answer ${JSON.stringify(sql)} in ${ms} ms`); return k.io.admin(sql, ms) } }
    const p = new Pooler(io, { ...DEFAULT_POOLER, healthMs: 5 })
    void p.run()
    for (let i = 0; i < 100 && !p.running; i++) await new Promise((res) => setTimeout(res, 5))
    await p.ensure('orders')
    hung = true
    for (let i = 0; i < 400 && spawned < 2; i++) await new Promise((res) => setTimeout(res, 5))
    expect(kills).toEqual([1])
    expect(spawned).toBe(2)
    hung = false
    for (let i = 0; i < 100 && !p.running; i++) await new Promise((res) => setTimeout(res, 5))
    expect(p.databases.has('orders')).toBe(true)
    expect(k.files['/tmp/pooler/pgbouncer.ini']).toContain('orders = host=127.0.0.1')
    p.stop()
  })
  test('a pooler that answers is left alone', async () => {
    let spawned = 0
    const k = keeper({ spawn: () => { spawned++; return { exited: new Promise<number>(() => {}), kill: () => { throw new Error('killed') } } }, sleep: async () => { await new Promise((res) => setTimeout(res, 1)) } })
    const p = new Pooler(k.io, { ...DEFAULT_POOLER, healthMs: 5 })
    void p.run()
    await new Promise((res) => setTimeout(res, 150))
    expect(spawned).toBe(1)
    p.stop()
  })
  test('resume lets the database go on, once asked', async () => {
    const k = keeper()
    const p = await started(k)
    await p.ensure('orders')
    await p.pause('orders', 5000)
    expect(await p.resume('orders')).toEqual({ resumed: true })
    expect(k.asked.at(-1)).toBe('RESUME orders')
    p.stop()
  })
})

describe('the front door at a pooled name', () => {
  async function door(opts: { ensure?: (db: string) => Promise<{ ok: true } | { ok: false; error: string }>; own?: Record<string, number>; maxClients?: number; poolClosesOnData?: boolean; handshakeMs?: number } = {}) {
    const ca = newCa()
    const leaf = newLeaf(ca, ['orders-pooled.peat-db.svc'], new Date(), 90)
    const [frontPort, poolPort] = [await freePort(), await freePort()]
    const received: Buffer[] = []
    const pool: Server = createServer((s: Socket) => { s.on('error', () => {}); s.on('data', (d) => { received.push(Buffer.from(d)); s.write(Buffer.from('R\0\0\0\x08\0\0\0\0')); if (opts.poolClosesOnData) s.end() }) })
    await new Promise<void>((resolve) => pool.listen(poolPort, '127.0.0.1', () => resolve()))
    closers.push(() => pool.close())
    const asked: string[] = []
    const handed: { port: number; request: Buffer }[] = []
    const front = startFront({
      port: frontPort, routePort: async (db) => opts.own?.[db] ?? null, log: () => {}, handoff: (port, _client, hello) => { handed.push({ port, request: hello.request }); return true },
      pooled: {
        ensure: async (db) => { asked.push(db); return (opts.ensure ?? (async () => ({ ok: true as const })))(db) },
        cert: async (db) => (db === 'orders' ? { cert: leaf.certPem, key: leaf.keyPem } : null),
        upstream: { host: '127.0.0.1', port: poolPort },
        maxClients: opts.maxClients,
        handshakeMs: opts.handshakeMs,
      },
    })
    closers.push(() => front.close())
    await new Promise((res) => setTimeout(res, 50))
    // allowHalfOpen: a client behind a tunnel (kubectl port-forward) goes on sending after the door's end of the connection, as a socket of its own would not
    const raws: Socket[] = []
    const client = async (name: string) => {
      const raw = connect({ host: '127.0.0.1', port: frontPort, allowHalfOpen: true })
      raws.push(raw)
      closers.push(() => raw.destroy())
      await new Promise<void>((resolve) => raw.once('connect', () => resolve()))
      raw.write(SSL_REQUEST)
      await new Promise<void>((resolve) => raw.once('data', () => resolve()))
      const tls = tlsConnect({ socket: raw, servername: name, ca: ca.certPem })
      tls.on('error', () => {})
      closers.push(() => tls.destroy())
      return tls
    }
    // Direct TLS (sslnegotiation=direct): the ClientHello is the first thing sent, with ALPN `postgresql`, and there is no SSLRequest and no `S`
    const direct = (name: string) => {
      const tls = tlsConnect({ host: '127.0.0.1', port: frontPort, servername: name, ca: ca.certPem, ALPNProtocols: ['postgresql'] })
      tls.on('error', () => {})
      closers.push(() => tls.destroy())
      return tls
    }
    return { client, direct, received, asked, front, ca, handed, raws }
  }
  const secure = (tls: ReturnType<typeof tlsConnect>) => new Promise<void>((resolve, reject) => { tls.once('secureConnect', () => resolve()); tls.once('error', reject) })
  const answer = (tls: ReturnType<typeof tlsConnect>) => new Promise<Buffer>((resolve) => tls.once('data', (d) => resolve(Buffer.from(d))))

  test('its TLS ends at the door with the pooled name\'s certificate, and the pooler gets the startup with the database changed', async () => {
    const d = await door()
    const tls = await d.client('orders-pooled.peat-db.svc')
    await secure(tls)
    expect(tls.authorized).toBe(true)
    tls.write(startup('app', 'app', [['application_name', 'psql']]))
    await answer(tls)
    expect(d.asked).toEqual(['orders'])
    expect(parseStartup(d.received[0]!).params.find(([k]) => k === 'database')![1]).toBe('orders')
    expect(d.front.counts.pooled).toBe(1)
  })
  test('a client in direct TLS (the ClientHello first, ALPN postgresql, no SSLRequest) ends its TLS at the door too, and the pooler gets the startup with the database changed', async () => {
    const d = await door()
    const tls = d.direct('orders-pooled.peat-db.svc')
    await secure(tls)
    expect(tls.authorized).toBe(true)
    expect(tls.alpnProtocol).toBe('postgresql')
    tls.write(startup('app', 'app', [['application_name', 'psql']]))
    await answer(tls)
    expect(d.asked).toEqual(['orders'])
    expect(parseStartup(d.received[0]!).params.find(([k]) => k === 'database')![1]).toBe('orders')
    expect(d.front.counts.pooled).toBe(1)
    expect(d.front.counts.refusedPlain).toBe(0)
  })
  test('what the client sends after the startup reaches the pooler as it was, and the pooler\'s answer reaches the client', async () => {
    const d = await door()
    const tls = await d.client('orders-pooled.peat-db.svc')
    await secure(tls)
    tls.write(Buffer.concat([startup('app', 'app'), Buffer.from('p\0\0\0\x08abcd')]))
    expect((await answer(tls))[0]).toBe(0x52)
    expect(Buffer.concat(d.received).includes(Buffer.from('p\0\0\0\x08abcd'))).toBe(true)
  })
  test('a database whose pooled address cannot be readied is told so, in a Postgres error, and the pooler is never reached', async () => {
    const d = await door({ ensure: async () => ({ ok: false, error: 'its compute was not Ready in 120 s' }) })
    const tls = await d.client('orders-pooled.peat-db.svc')
    await secure(tls)
    tls.write(startup('app', 'app'))
    const a = await answer(tls)
    expect(a[0]).toBe(0x45)
    expect(a.toString()).toContain('57P03')
    expect(a.toString()).toContain('not Ready')
    expect(d.received).toHaveLength(0)
  })
  test('a startup for another database than app is refused before the pooler sees it', async () => {
    const d = await door()
    const tls = await d.client('orders-pooled.peat-db.svc')
    await secure(tls)
    tls.write(startup('app', 'postgres'))
    expect((await answer(tls)).toString()).toContain('3D000')
    expect(d.asked).toEqual([])
    expect(d.received).toHaveLength(0)
  })
  test('a database with no certificate (none made) fails the handshake and nothing reaches the pooler', async () => {
    const d = await door()
    const tls = await d.client('nobody-pooled.peat-db.svc')
    const failed = await secure(tls).then(() => false, () => true)
    expect(failed).toBe(true)
    expect(d.received).toHaveLength(0)
  })
  test('a label that ends in -pooled and is a database\'s own name is that database\'s direct address, not a pooled one', async () => {
    // a database made before such names were refused: the door hands the caller to the gateway at its route (the SSLRequest is what the compute is sent), and the pooler is not asked
    const d = await door({ own: { 'legacy-pooled': 41234 } })
    const tls = await d.client('legacy-pooled.peat-db.svc')
    tls.on('error', () => {})
    await new Promise((res) => setTimeout(res, 300))
    expect(d.handed).toHaveLength(1)
    expect(d.handed[0]!.port).toBe(41234)
    expect(d.handed[0]!.request.equals(SSL_REQUEST)).toBe(true)
    expect(d.asked).toEqual([])
    expect(d.received).toHaveLength(0)
    expect(d.front.counts.pooled).toBe(0)
    tls.destroy()
  })
  test('a pooler that ends the connection (as PgBouncer does at once on a client\'s Terminate) does not make the door reset the client: what the client still sends after it is read, not answered with a reset', async () => {
    const d = await door({ poolClosesOnData: true })
    const tls = await d.client('orders-pooled.peat-db.svc')
    const errors: string[] = []
    tls.on('error', (e: any) => errors.push(String(e?.code ?? e)))
    d.raws.at(-1)!.on('error', (e: any) => errors.push(String(e?.code ?? e)))
    await secure(tls)
    tls.write(Buffer.concat([Buffer.from([0, 0, 0, 0x29, 0, 3, 0, 0]), Buffer.from('user\0app\0database\0app\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0')]))
    // the TLS closing the client sends after its Terminate, which reaches the door after the pooler has ended the connection
    for (let i = 0; i < 100 && !tls.destroyed; i++) { tls.write(Buffer.from('X\0\0\0\x04')); await new Promise((res) => setTimeout(res, 1)) }
    await new Promise((res) => setTimeout(res, 200))
    expect(errors.filter((e) => /ECONNRESET|EPIPE/.test(e))).toEqual([])
  })
  test('a pooled connection that does not get its startup message sent in the handshake time (a client that stops in the handshake, or after it) is ended, and its place is free again', async () => {
    const d = await door({ maxClients: 1, handshakeMs: 300 })
    const stuck = await d.client('orders-pooled.peat-db.svc')
    await secure(stuck) // the handshake done, and nothing more sent
    const t0 = Date.now()
    await new Promise((res) => setTimeout(res, 100))
    // the place is taken: another connection is refused
    const other = await d.client('orders-pooled.peat-db.svc')
    other.on('error', () => {})
    expect(await secure(other).then(() => false, () => true)).toBe(true)
    expect(d.front.counts.refusedFull).toBe(1)
    await new Promise((res) => setTimeout(res, 700))
    expect(Date.now() - t0).toBeGreaterThan(300)
    // the stuck one is gone (the door ended it), and one more is taken
    const again = await d.client('orders-pooled.peat-db.svc')
    await secure(again)
    expect(again.authorized).toBe(true)
  })
  test('by default a pooled client has 15 s, not 5, to get its startup message sent (a phone on a slow network that loses a packet)', async () => {
    const d = await door({ maxClients: 1 })
    const slow = await d.client('orders-pooled.peat-db.svc')
    await secure(slow)
    await new Promise((res) => setTimeout(res, 6000))
    // 6 s on, the connection is still the door's: its place is taken
    expect(slow.destroyed).toBe(false)
    const other = await d.client('orders-pooled.peat-db.svc')
    other.on('error', () => {})
    expect(await secure(other).then(() => false, () => true)).toBe(true)
    expect(d.front.counts.refusedFull).toBe(1)
  }, 20_000)
  test('a door that holds as many pooled connections as the pooler takes refuses one more before any TLS is made for it, and takes one again when a connection ends', async () => {
    const d = await door({ maxClients: 2 })
    const a = await d.client('orders-pooled.peat-db.svc'); await secure(a)
    const b = await d.client('orders-pooled.peat-db.svc'); await secure(b)
    const c = await d.client('orders-pooled.peat-db.svc')
    const refused = await secure(c).then(() => false, () => true)
    expect(refused).toBe(true)
    expect(d.front.counts.refusedFull).toBe(1)
    a.destroy()
    await new Promise((res) => setTimeout(res, 100))
    const e = await d.client('orders-pooled.peat-db.svc')
    await secure(e)
    expect(e.authorized).toBe(true)
  })
  test('a cancel request that arrives through TLS goes to the pooler unchanged', async () => {
    const d = await door()
    const tls = await d.client('orders-pooled.peat-db.svc')
    await secure(tls)
    const cancel = Buffer.alloc(16)
    cancel.writeUInt32BE(16, 0); cancel.writeUInt32BE(CODE.cancel, 4); cancel.writeUInt32BE(1234, 8); cancel.writeUInt32BE(99, 12)
    tls.write(cancel)
    await answer(tls)
    expect(d.received[0]!.equals(cancel)).toBe(true)
    expect(d.asked).toEqual([])
  })
})
