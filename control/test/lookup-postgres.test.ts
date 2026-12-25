import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import { lookupState, NO_VERIFIER, type Sql, writeLookup } from '../src/control/lookup'

// The pooler's lookup (src/control/lookup.ts) on a real Postgres. PEAT_TEST_POSTGRES holds the URL of one or more throwaway servers, separated by spaces, each logged in as a superuser and asking a
// password of TCP logins, as the official images do (CI gives 18 and 19). Without it these tests are skipped. They make roles and databases there.
//   docker run --rm -d -p 127.0.0.1:5418:5432 -e POSTGRES_PASSWORD=postgres postgres:19-alpine
//   PEAT_TEST_POSTGRES=postgres://postgres:postgres@127.0.0.1:5418/postgres bun test test/lookup-postgres.test.ts

const servers = (process.env['PEAT_TEST_POSTGRES'] ?? '').split(/\s+/).filter(Boolean)

test.if(!!process.env['GITHUB_ACTIONS'])('CI gives these tests Postgres 18 and 19', async () => {
  const majors = await Promise.all(servers.map(async (url) => {
    const sql = new Bun.SQL({ url, max: 1, tls: false })
    try { return Math.floor(Number(((await sql.unsafe('show server_version_num')) as any[])[0].server_version_num) / 10_000) } finally { await sql.close() }
  }))
  expect(majors.sort()).toEqual([18, 19])
})

const run = Date.now().toString(36)
const PASSWORD = 'a-long-test-password'

describe.each(servers.length ? servers : ['(none)'])('the lookup on the Postgres at %s', (server) => {
  const opened: InstanceType<typeof Bun.SQL>[] = []
  const connect = (username: string, password: string, database: string) => {
    const u = new URL(server)
    const sql = new Bun.SQL({ hostname: u.hostname, port: Number(u.port || 5432), username, password, database, max: 1, connectionTimeout: 5 })
    opened.push(sql)
    return sql
  }
  const admin = () => { const u = new URL(server); return connect(decodeURIComponent(u.username), decodeURIComponent(u.password), u.pathname.slice(1) || 'postgres') }
  let root: ReturnType<typeof admin>

  /** A database as a compute has it: owned by `app`, which is no superuser and reads pg_shadow as a member of neon_superuser, with its session set as the control layer sets it. */
  async function database(name: string) {
    await root.unsafe(`create database ${name} owner app`)
    const app = connect('app', PASSWORD, name)
    await app.unsafe('set search_path = pg_catalog')
    const pooler = `peat_pool_${name}`
    /** What the pooler asks, as it asks it: logged in as its own role. */
    let asPooler: ReturnType<typeof connect> | undefined
    const ask = async (user: string): Promise<(string | null)[]> => {
      asPooler ??= connect(pooler, PASSWORD, name)
      return ((await asPooler.unsafe('select usename, passwd from peat_pool.lookup($1)', [user])) as any[]).map((r) => r.passwd)
    }
    const made = async () => {
      const inOwner = connect(decodeURIComponent(new URL(server).username), decodeURIComponent(new URL(server).password), name)
      return (await inOwner.unsafe("select pg_catalog.pg_get_userbyid(proowner) as owner, rolsuper from pg_catalog.pg_proc join pg_catalog.pg_roles on pg_roles.oid = proowner where pronamespace = 'peat_pool'::regnamespace and proargtypes[0] = 'text'::regtype")) as any[]
    }
    // the verifier Postgres makes of the password, for the pooler's role (the control layer makes its own)
    const probe = `probe_${name}`
    await root.unsafe(`create role ${probe} login password '${PASSWORD}'`)
    const verifier = await stored(probe)
    return { app, pooler, ask, made, write: (sql: Sql = app) => writeLookup(sql, pooler, PASSWORD, () => verifier), state: () => lookupState(app, pooler, PASSWORD) }
  }
  const stored = async (user: string): Promise<string> => ((await root.unsafe('select passwd from pg_catalog.pg_shadow where usename = $1', [user])) as any[])[0].passwd
  /** Whether Postgres itself lets this login in. */
  const direct = async (user: string, db: string) => connect(user, PASSWORD, db).unsafe('select 1').then(() => true, () => false)

  beforeAll(async () => {
    if (!servers.length) return
    root = admin()
    await root.unsafe(`do $$ begin if not exists (select from pg_roles where rolname = 'neon_superuser') then create role neon_superuser createdb createrole nologin replication bypassrls in role pg_read_all_data, pg_write_all_data; end if; end $$`)
    await root.unsafe(`do $$ begin if not exists (select from pg_roles where rolname = 'app') then create role app inherit createrole createdb bypassrls replication in role neon_superuser login password '${PASSWORD}'; end if; end $$`)
  })
  afterAll(async () => { for (const sql of opened.splice(0)) await sql.close().catch(() => undefined) })

  test.if(servers.length > 0)('is made by a login that is no superuser, and gives a login\'s stored secret while it has not expired', async () => {
    const db = await database(`plain_${run}`)
    await db.write()
    expect(await db.made()).toEqual([{ owner: 'app', rolsuper: false }])
    expect(await db.state()).toEqual({ functions: 1, usable: true, current: true })
    for (const [kind, until] of [['unset', ''], ['infinity', "valid until 'infinity'"], ['future', "valid until '2999-01-01'"]] as const) {
      const user = `${kind}_${run}`
      await db.app.unsafe(`create role ${user} login password '${PASSWORD}' ${until}`)
      expect(await db.ask(user), kind).toEqual([await stored(user)])
      expect(await direct(user, `plain_${run}`), kind).toBe(true)
    }
    expect(await db.ask(`nobody_${run}`)).toEqual([])
  }, 30_000)

  test.if(servers.length > 0)('gives a verifier nothing matches for a login that has expired, from the moment it expires, and the stored one again when the login is renewed', async () => {
    const name = `expiry_${run}`
    const db = await database(name)
    await db.write()
    const past = `past_${run}`, soon = `soon_${run}`
    await db.app.unsafe(`create role ${past} login password '${PASSWORD}' valid until '2000-01-01'`)
    expect(await db.ask(past)).toEqual([NO_VERIFIER])
    expect(await direct(past, name)).toBe(false)
    // expiring between two questions on one connection of the pooler's
    await db.app.unsafe(`create role ${soon} login password '${PASSWORD}' valid until '${new Date(Date.now() + 3000).toISOString()}'`)
    const secret = await stored(soon)
    expect(await db.ask(soon)).toEqual([secret])
    await Bun.sleep(3500)
    expect(await db.ask(soon)).toEqual([NO_VERIFIER])
    expect(await direct(soon, name)).toBe(false)
    await db.app.unsafe(`alter role ${soon} valid until 'infinity'`)
    expect(await db.ask(soon)).toEqual([secret])
    expect(await direct(soon, name)).toBe(true)
  }, 30_000)

  test.if(servers.length > 0)('gives the same for a login with no password, one that had it taken away among them', async () => {
    const name = `nopassword_${run}`
    const db = await database(name)
    await db.write()
    const never = `never_${run}`, taken = `taken_${run}`
    await db.app.unsafe(`create role ${never} login`)
    expect(await db.ask(never)).toEqual([NO_VERIFIER])
    expect(await direct(never, name)).toBe(false)
    await db.app.unsafe(`create role ${taken} login password '${PASSWORD}'`)
    expect(await db.ask(taken)).toEqual([await stored(taken)])
    await db.app.unsafe(`alter role ${taken} password null`)
    expect(await db.ask(taken)).toEqual([NO_VERIFIER])
    expect(await direct(taken, name)).toBe(false)
  }, 30_000)

  test.if(servers.length > 0)('replaces the function an earlier release wrote, which still counts as usable until then, and writes nothing after', async () => {
    const db = await database(`upgrade_${run}`)
    await db.write()
    // the function as earlier releases wrote it
    await db.app.unsafe('create or replace function peat_pool.lookup(u text) returns table (usename name, passwd text) language sql security definer set search_path = pg_catalog as $$ select s.usename, s.passwd from pg_catalog.pg_shadow s where s.usename = u $$')
    const user = `old_${run}`
    await db.app.unsafe(`create role ${user} login password '${PASSWORD}' valid until '2000-01-01'`)
    expect(await db.state()).toEqual({ functions: 1, usable: true, current: false })
    expect(await db.ask(user)).toEqual([await stored(user)])
    await db.write()
    expect(await db.state()).toEqual({ functions: 1, usable: true, current: true })
    expect(await db.ask(user)).toEqual([NO_VERIFIER])
    const ran: string[] = []
    await db.write({ unsafe: (q) => { ran.push(q); return db.app.unsafe(q) } })
    expect(ran).toHaveLength(1)
  }, 30_000)

  test.if(servers.length > 0)('says what to drop when an owner\'s change to the function cannot be undone, and makes it again once that is dropped', async () => {
    const db = await database(`changed_${run}`)
    await db.write()
    await db.app.unsafe('drop function peat_pool.lookup(text)')
    await db.app.unsafe('create function peat_pool.lookup(u text) returns int language sql as $$ select 1 $$')
    await expect(db.write()).rejects.toThrow('peat_pool.lookup(text) was changed and cannot be replaced: drop it')
    await db.app.unsafe('drop function peat_pool.lookup(text)')
    await db.write()
    expect((await db.state()).current).toBe(true)
    await db.app.unsafe('create function peat_pool.lookup(u int) returns int language sql as $$ select 1 $$')
    await expect(db.write()).rejects.toThrow('drop all but peat_pool.lookup(text)')
    expect(await db.state()).toEqual({ functions: 2, usable: false, current: false })
    await db.app.unsafe('drop function peat_pool.lookup(int)')
    expect((await db.state()).current).toBe(true)
  }, 30_000)

  test.if(servers.length > 0)('says what to drop when the function belongs to another role, its schema with it or not, and makes it again once that is dropped', async () => {
    const name = `owned_${run}`
    const db = await database(name)
    const u = new URL(server)
    const su = connect(decodeURIComponent(u.username), decodeURIComponent(u.password), name)
    const earlier = 'create or replace function peat_pool.lookup(u text) returns table (usename name, passwd text) language sql security definer set search_path = pg_catalog as $$ select s.usename, s.passwd from pg_catalog.pg_shadow s where s.usename = u $$'
    const refused = 'peat_pool.lookup(text) belongs to another role: drop schema peat_pool cascade'
    await db.write()
    await db.app.unsafe(earlier)
    await su.unsafe('alter function peat_pool.lookup(text) owner to current_user')
    await expect(db.write()).rejects.toThrow(refused)
    // the schema is the database's own login's, so it can do what the message says
    await db.app.unsafe('drop schema peat_pool cascade')
    await db.write()
    expect((await db.state()).current).toBe(true)
    await db.app.unsafe(earlier)
    await su.unsafe('alter function peat_pool.lookup(text) owner to current_user')
    await su.unsafe('alter schema peat_pool owner to current_user')
    await expect(db.write()).rejects.toThrow(refused)
    await su.unsafe('drop schema peat_pool cascade')
    await db.write()
    expect((await db.state()).current).toBe(true)
  }, 30_000)
})
