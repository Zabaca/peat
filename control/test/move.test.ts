import { describe, expect, test } from 'bun:test'
import { exitCodeOf, execPath, frame } from '../src/exec'
import { ROLES_SQL, SETTINGS_COPY_SQL, WRITES_SQL, backSteps, compareSides, dropRolesSql, endOutsideSessionsSql, filterGlobals, fingerprintSql, makeRoleSql, moveAction, moveFailure, freeCopyName, isCopyOf, newerNamesOf, oldNameOf, moveExecPods, outsideSessionsSql, rehearsalVersion, targetNameOf, writtenSince } from '../src/move'

// The move's pure parts: the globals filtered, the two sides compared, the decision of the database loop; and the exec's framing.

// pg_dumpall --globals-only of a compute, as Postgres 18 prints it (read 2026-11-27 from a compute of the install test; verifiers made up)
const GLOBALS = `--
-- PostgreSQL database cluster dump
--
\\restrict abc
SET default_transaction_read_only = off;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
--
-- Roles
--
CREATE ROLE app;
ALTER ROLE app WITH NOSUPERUSER INHERIT CREATEROLE CREATEDB LOGIN REPLICATION BYPASSRLS PASSWORD 'SCRAM-SHA-256$4096:a$b:c';
CREATE ROLE cloud_admin;
ALTER ROLE cloud_admin WITH SUPERUSER INHERIT CREATEROLE CREATEDB LOGIN REPLICATION BYPASSRLS;
CREATE ROLE lake_reader;
ALTER ROLE lake_reader WITH NOSUPERUSER INHERIT NOCREATEROLE NOCREATEDB LOGIN NOREPLICATION NOBYPASSRLS PASSWORD 'SCRAM-SHA-256$4096:d$e:f';
CREATE ROLE "Lake Writer";
ALTER ROLE "Lake Writer" WITH NOSUPERUSER INHERIT NOCREATEROLE NOCREATEDB LOGIN NOREPLICATION NOBYPASSRLS PASSWORD 'SCRAM-SHA-256$4096:g$h:i';
CREATE ROLE neon_superuser;
ALTER ROLE neon_superuser WITH NOSUPERUSER INHERIT CREATEROLE CREATEDB NOLOGIN REPLICATION BYPASSRLS;
CREATE ROLE peat_move_1a2b;
ALTER ROLE peat_move_1a2b WITH SUPERUSER INHERIT NOCREATEROLE NOCREATEDB LOGIN NOREPLICATION NOBYPASSRLS CONNECTION LIMIT 4 PASSWORD 'SCRAM-SHA-256$4096:j$k:l' VALID UNTIL '2030-01-01 00:00:00+00';
--
-- User Configurations
--
ALTER ROLE lake_reader SET statement_timeout TO '30s';
ALTER ROLE peat_move_1a2b SET work_mem TO '64MB';
--
-- Role memberships
--
GRANT lake_reader TO "Lake Writer" WITH INHERIT TRUE GRANTED BY cloud_admin;
GRANT neon_superuser TO app WITH INHERIT TRUE GRANTED BY cloud_admin;
GRANT neon_superuser TO lake_reader WITH INHERIT TRUE GRANTED BY cloud_admin;
GRANT pg_monitor TO neon_superuser WITH ADMIN OPTION, INHERIT TRUE GRANTED BY cloud_admin;
\\unrestrict abc
`

describe('the globals', () => {
  test('every role but the platform\'s and the moves\' is kept, with its attributes, verifier, settings and memberships; the platform\'s are left out', () => {
    const f = filterGlobals(GLOBALS)
    expect(f.roles).toEqual(['lake_reader', 'Lake Writer'])
    for (const kept of ["ALTER ROLE lake_reader WITH NOSUPERUSER", 'CREATE ROLE "Lake Writer";', "ALTER ROLE lake_reader SET statement_timeout TO '30s';", 'GRANT lake_reader TO "Lake Writer"', 'GRANT neon_superuser TO lake_reader', 'SET client_encoding', '\\restrict abc']) expect(f.sql).toContain(kept)
    for (const left of ['CREATE ROLE app;', 'CREATE ROLE cloud_admin;', 'CREATE ROLE neon_superuser;', 'peat_move_1a2b', 'GRANT neon_superuser TO app', 'GRANT pg_monitor TO neon_superuser']) expect(f.sql).not.toContain(left)
    // a person's role granted to the platform's login is the person's, and kept
    expect(filterGlobals('GRANT reporter TO app WITH INHERIT TRUE GRANTED BY cloud_admin;').sql).toContain('GRANT reporter TO app')
  })
  test('a statement it does not read stops the move rather than pass unread', () => {
    expect(() => filterGlobals("CREATE TABLESPACE x LOCATION '/x';")).toThrow('a statement the move does not read: CREATE TABLESPACE x')
  })
})

describe('the temporary role', () => {
  test('a superuser login of four connections, valid for minutes; leftovers dropped first; only a move role', () => {
    const sql = makeRoleSql('peat_move_ab12', 'SCRAM-SHA-256$4096:c2FsdA==$a2V5:a2V5', 10, ['peat_move_old'])
    expect(sql).toContain('drop role if exists "peat_move_old";')
    expect(sql).toContain(`create role "peat_move_ab12" superuser login connection limit 4 password 'SCRAM-SHA-256$4096:c2FsdA==$a2V5:a2V5' valid until '`)
    expect(() => makeRoleSql('peat_move_ab12', 'a-plain-password', 10)).toThrow('SCRAM verifier')
    expect(() => makeRoleSql('lake_writer', 'SCRAM-SHA-256$4096:c2FsdA==$a2V5:a2V5', 10)).toThrow('not a move role')
    expect(dropRolesSql(['peat_move_ab12'])).toContain('pg_terminate_backend')
  })
})

describe('the door', () => {
  test('the sessions that got in after it shut are every client but the compute\'s own and the move\'s; ending them waits for each to go', () => {
    for (const sql of [outsideSessionsSql('peat_move_ab12'), endOutsideSessionsSql('peat_move_ab12')]) {
      expect(sql).toContain("backend_type = 'client backend' and pid <> pg_backend_pid() and usename is distinct from 'cloud_admin' and usename is distinct from 'peat_move_ab12' and not (")
    }
    expect(endOutsideSessionsSql('')).toContain('pg_terminate_backend(pid, 5000)')
    // who, never what it runs
    expect(outsideSessionsSql('')).not.toContain('query')
  })
  // A backend still logging in is listed with no user and no database (seen as "- on -" in a failed move, 2026-12-14, when the compute's own
  // readiness probe, which connects every second, was the one). The SQL is pinned here as text; its rows were checked on a real Postgres
  // (a table shaped like pg_stat_activity, one row for each case below), as the move's text reads them.
  test('only a backend still connecting from the compute\'s own loopback or socket is left out; one connecting from anywhere else, and any session with a user, is counted', () => {
    for (const sql of [outsideSessionsSql('peat_move_ab12'), endOutsideSessionsSql('peat_move_ab12')]) {
      // left out: no user yet, and an address that is the pod's own (127/8, ::1) or none (a socket in the pod)
      expect(sql).toContain("and not (usename is null and (client_addr is null or client_addr <<= '127.0.0.0/8'::inet or client_addr <<= '::1/128'::inet))")
      // the exclusion is only ever of a backend with no user: nothing excludes by address alone, so a login from loopback (a kubectl port-forward) is counted
      expect(sql.match(/client_addr/g)).toHaveLength(3)
      expect(sql.replace(/and not \(usename is null and \(.*\)\)/, '')).not.toContain('client_addr')
      // and no other way of being left out: not by application_name (set only after the login), not by the query
      expect(sql).not.toContain('application_name')
    }
    // the same rows are read by both statements: the sessions looked for are the ones ended
    const where = (s: string) => s.slice(s.indexOf('from pg_stat_activity'))
    expect(where(outsideSessionsSql('r')).replace(/ order by 1;\n$/, ';\n')).toBe(where(endOutsideSessionsSql('r')))
  })
  test('a client that came, wrote one row and left during the comparison is seen in the write counts; reads and an unchanged count are not', () => {
    expect(WRITES_SQL).toContain('tup_inserted + tup_updated + tup_deleted')
    // the counts as pg_stat_database gives them (read from a Postgres 17, 2026-11-27: `-` is the shared catalogs' row)
    const before = '- 35\napp 50062\npostgres 0\ntemplate1 18426'
    expect(writtenSince(before, before)).toEqual([])
    expect(writtenSince(before, '- 35\napp 50063\npostgres 0\ntemplate1 18426')).toEqual(['app'])
    expect(writtenSince(before, '- 36\napp 50062\npostgres 0\ntemplate1 18426')).toEqual(['-'])
    // a database made since is a write too
    expect(writtenSince(before, `${before}\nnewdb 0`)).toEqual(['newdb'])
  })
})

describe('the settings (ALTER DATABASE ... SET, ALTER ROLE ... [IN DATABASE ...] SET)', () => {
  test('compared for every database and role but the compute\'s own, by name, as the md5 of each list', () => {
    expect(ROLES_SQL).toContain("select 'setting ' || coalesce(d.datname, '*') || '/' || coalesce(r.rolname, '*') || ' md5=' || md5(")
    expect(ROLES_SQL).toContain("r.rolname in ('cloud_admin', 'neon_superuser')")
  })
  test('copied for the databases the compute makes and for the platform login, which the dumps leave out; a list setting as it is held', () => {
    expect(SETTINGS_COPY_SQL).toContain("where (d.datname in ('postgres', 'app') or (s.setdatabase = 0 and r.rolname = 'app'))")
    expect(SETTINGS_COPY_SQL).toContain("'search_path'")
    expect(SETTINGS_COPY_SQL).toContain('quote_literal(')
  })
  test('a setting on one side only is never equal, said apart from the roles', () => {
    const roles = (extra: string): [string, string] => ['role lake_reader verifier=1\nsetting app/* md5=a', `role lake_reader verifier=1${extra}`]
    const sides = (r: [string, string]) => ({ databases: ['app', 'app'] as [string, string], roles: r, fingerprints: { app: ['', ''] as [string, string] } })
    expect(compareSides(sides(roles(''))).why).toBe("the settings differ (a database's, a role's or a role's in a database, as database/role): app/*")
    expect(compareSides(sides(roles('\nsetting app/* md5=b'))).same).toBe(false)
    expect(compareSides(sides(roles('\nsetting app/* md5=a'))).same).toBe(true)
  })
})

describe('a failure said', () => {
  test('a size or a space the copy ran out of is named first; anything else as it was', () => {
    expect(moveFailure(new Error('read app on the old version: ERROR:  invalid memory alloc request size 1073741824'))).toStartWith('a size limit was reached: a value or a sort larger than a compute can hold (Postgres takes at most 1 GB in one value): Error: read app')
    expect(moveFailure(new Error('load app: pg_restore: error: could not write to file "base/pgsql_tmp/x": No space left on device'))).toStartWith("a size limit was reached: the compute's disk for temporary files is full")
    expect(moveFailure(new Error('the copy is not the same: app differs'))).toBe('Error: the copy is not the same: app differs')
  })
})

describe('the exec a move is granted', () => {
  const pod = (name: string, compute: string, more: Record<string, string> = {}, deleting = false) => ({ name, labels: { app: 'peat-compute', compute, ...more }, deleting })
  const pods = [pod('src-1', 'orders'), pod('tgt-1', 'mv-0123456789ab', { 'peat-move': 'target' }), pod('old-1', 'orders-pg18'), pod('other-1', 'shop'), pod('gone-1', 'orders', {}, true), pod('fake-tgt', 'mv-0123456789ab')]
  const db = (move: Record<string, unknown>, phase = 'Moving') => ({ metadata: { name: 'orders' }, status: { phase, move: { from: 18, to: 19, target: 'mv-0123456789ab', oldDatabase: 'orders-pg18', ...move } } })
  test('the database\'s own compute and its move\'s target, while the move execs', () => {
    expect(moveExecPods(db({ state: 'copying', pods: ['tgt-1', 'src-1'] }), pods)).toEqual(['src-1', 'tgt-1'])
    expect(moveExecPods(db({ state: 'switching', pods: ['src-1'] }), pods)).toEqual(['src-1'])
    // a rehearsal keeps the door open: its state is what asks
    expect(moveExecPods(db({ state: 'comparing', rehearsal: true, pods: ['src-1', 'tgt-1'] }, 'Ready'), pods)).toEqual(['src-1', 'tgt-1'])
    // a way back reads nothing: a done move's ask, with the door shut, grants nothing, its old copy neither
    expect(moveExecPods(db({ state: 'done', pods: ['src-1', 'old-1'] }), pods)).toEqual([])
  })
  test('a pod of another database, a pod on its way out, one not there, a target without its label: never granted', () => {
    expect(moveExecPods(db({ state: 'copying', pods: ['src-1', 'other-1', 'gone-1', 'nowhere', 'fake-tgt'] }), pods)).toEqual(['src-1'])
    // a target that is not a move's name (it could name another database's compute) grants nothing for it
    expect(moveExecPods(db({ state: 'copying', target: 'shop', pods: ['other-1'] }), pods)).toEqual([])
    // the old copy is never the move's to exec into
    expect(moveExecPods(db({ state: 'copying', pods: ['old-1'] }), pods)).toEqual([])
  })
  test('nothing outside a step that execs, for a database on its way out, or with nothing asked', () => {
    expect(moveExecPods(db({ state: 'failed', pods: ['src-1'] }, 'Ready'), pods)).toEqual([])
    expect(moveExecPods(db({ state: 'done', pods: ['src-1'] }, 'Ready'), pods)).toEqual([])
    expect(moveExecPods({ ...db({ state: 'copying', pods: ['src-1'] }), metadata: { name: 'orders', deletionTimestamp: '2026-11-27T00:00:00Z' } }, pods)).toEqual([])
    expect(moveExecPods(db({ state: 'copying', pods: null }), pods)).toEqual([])
  })
})

describe('a way back that a restart cuts short', () => {
  // what each boundary leaves done: the door shut (nothing else), the newer copy kept, the name repointed, the old copy's object gone
  const boundaries = {
    'after the door shut': { newerObject: false, newerRecord: false, repointed: false, oldCopy: true },
    'after the newer copy\'s object': { newerObject: true, newerRecord: false, repointed: false, oldCopy: true },
    'after the newer copy\'s record': { newerObject: true, newerRecord: true, repointed: false, oldCopy: true },
    'after the repoint': { newerObject: true, newerRecord: true, repointed: true, oldCopy: true },
    'after the old copy\'s object went': { newerObject: true, newerRecord: true, repointed: true, oldCopy: false },
  }
  test('goes on from each boundary with the steps left, in order, and ends back with the newer copy kept', () => {
    expect(backSteps(boundaries['after the door shut'])).toEqual(['stop', 'keep-newer', 'repoint', 'drop-old', 'finish'])
    expect(backSteps(boundaries['after the newer copy\'s object'])).toEqual(['stop', 'keep-newer', 'repoint', 'drop-old', 'finish'])
    expect(backSteps(boundaries['after the newer copy\'s record'])).toEqual(['stop', 'repoint', 'drop-old', 'finish'])
    expect(backSteps(boundaries['after the repoint'])).toEqual(['stop', 'drop-old', 'finish'])
    expect(backSteps(boundaries['after the old copy\'s object went'])).toEqual(['stop', 'finish'])
    // run to the end from each, step by step: it ends with the newer copy kept, the name on the old timeline, the old copy's object gone
    for (const [at, start] of Object.entries(boundaries)) {
      const f = { ...start }
      for (const step of backSteps(f)) {
        if (step === 'keep-newer') { f.newerObject = true; f.newerRecord = true }
        if (step === 'repoint') f.repointed = true
        if (step === 'drop-old') f.oldCopy = false
        // at every boundary the newer timeline is some record's (the database's until the newer copy's is written), and the old one too
        expect(f.newerRecord || !f.repointed, at).toBe(true)
        expect(f.oldCopy || f.repointed, at).toBe(true)
      }
      expect(f, at).toEqual({ newerObject: true, newerRecord: true, repointed: true, oldCopy: false })
      // asked again at the end: only the stop (a no-op on stopped computes) and the status
      expect(backSteps(f), at).toEqual(['stop', 'finish'])
    }
  })
})

describe('names', () => {
  test('the target and the old copy', () => {
    expect(targetNameOf('0123456789abcdef')).toBe('mv-0123456789ab')
    expect(oldNameOf('orders', 18)).toBe('orders-pg18')
    expect(oldNameOf('a'.repeat(31), 18)).toBe(`${'a'.repeat(26)}-pg18`)
    // a way back's copy: the first name, then -2 to -9, each cut to fit 31 characters and every one a valid database name
    expect(newerNamesOf('orders', 19).slice(0, 3)).toEqual(['orders-pg19', 'orders-pg19-2', 'orders-pg19-3'])
    const long = newerNamesOf('a'.repeat(31), 19)
    expect(long[0]).toBe(`${'a'.repeat(26)}-pg19`)
    expect(long[1]).toBe(`${'a'.repeat(24)}-pg19-2`)
    expect(long.length).toBe(9)
    for (const n of long) expect(n).toMatch(/^[a-z][a-z0-9-]{0,30}$/)
    expect(newerNamesOf('ab-', 19)[1]).toBe('ab-pg19-2')
  })
  test('a copy\'s name is free only where no Database object holds it, made or not; only this database\'s own copy is taken up on a resume', () => {
    const obj = (name: string) => ({ metadata: { name } })
    const names = newerNamesOf('orders', 19)
    // the first way back's copy (recorded), and a person's Database of the next name, unmade (no record): both hold their names
    expect(freeCopyName(names, [obj('orders-pg19'), obj('orders-pg19-2')], new Set(['orders-pg19']))).toBe('orders-pg19-3')
    expect(freeCopyName(['orders-pg18'], [], new Map([['orders-pg18', {}]]))).toBeUndefined()
    expect(freeCopyName(['orders-pg18'], [], new Set())).toBe('orders-pg18')
    const marks = ['peat.zabaca.com/copying', 'peat.zabaca.com/delete-after']
    expect(isCopyOf({ metadata: { annotations: { 'peat.zabaca.com/copying': 'true' } }, spec: { parent: 'orders' } }, 'orders', marks)).toBe(true)
    expect(isCopyOf({ metadata: { annotations: { 'peat.zabaca.com/delete-after': '2026-12-31T00:00:00Z' } }, spec: { parent: 'orders' } }, 'orders', marks)).toBe(true)
    // a person's: unmarked, or made from another database
    expect(isCopyOf({ metadata: {}, spec: { parent: 'orders' } }, 'orders', marks)).toBe(false)
    expect(isCopyOf({ metadata: { annotations: { 'peat.zabaca.com/copying': 'true' } }, spec: { parent: 'items' } }, 'orders', marks)).toBe(false)
    expect(isCopyOf(null, 'orders', marks)).toBe(false)
    expect(oldNameOf(`${'a'.repeat(25)}-bbbbb`, 18).length).toBeLessThanOrEqual(31)
  })
})

describe('the comparison', () => {
  const same = { databases: ['app\nlake\npostgres', 'app\nlake\npostgres'] as [string, string], roles: ['role lake_reader verifier=1', 'role lake_reader verifier=1'] as [string, string], fingerprints: { app: ['table public.t owner=app acl=- rows=3 md5=x', 'table public.t owner=app acl=- rows=3 md5=x'] as [string, string], lake: ['', ''] as [string, string], postgres: ['', ''] as [string, string] } }
  test('equal: the same databases, roles and fingerprints', () => {
    expect(compareSides(same)).toMatchObject({ same: true, tables: 1, rows: 3, databases: 3, roles: 1 })
  })
  test('a database or a role on one side only, a verifier changed, a row changed, a foreign table: never equal, said in a line', () => {
    expect(compareSides({ ...same, databases: ['app\nlake\npostgres', 'app\npostgres'] }).why).toBe('the databases differ: only on the old side lake; only on the new -')
    expect(compareSides({ ...same, roles: ['role lake_reader verifier=1\nrole lake_writer verifier=2', 'role lake_reader verifier=1'] }).why).toContain('role lake_writer')
    expect(compareSides({ ...same, roles: ['role lake_reader verifier=1', 'role lake_reader verifier=9'] }).same).toBe(false)
    expect(compareSides({ ...same, fingerprints: { ...same.fingerprints, app: ['table public.t owner=app acl=- rows=3 md5=x', 'table public.t owner=app acl=- rows=3 md5=y'] } }).why).toBe('app differs: only on the old side table public.t owner=app acl=- rows=3; only on the new table public.t owner=app acl=- rows=3')
    expect(compareSides({ ...same, fingerprints: { ...same.fingerprints, lake: ['unsupported public.remote kind=f', 'unsupported public.remote kind=f'] } }).why).toBe('lake holds what the move cannot copy and compare: public.remote (a foreign table)')
    const { lake: _, ...missing } = same.fingerprints
    expect(compareSides({ ...same, fingerprints: missing as any }).why).toBe('lake was not compared')
  })
  test('a real move\'s check is every table\'s row count; a full one adds a hash of every row, order-independent and of no size limit', () => {
    const counts = fingerprintSql('app', 'counts'), full = fingerprintSql('app', 'full')
    expect(counts).toContain("'' rows='' || count(*) from %s%I.%I t")
    expect(counts).toContain("case when c.relkind = 'r' then 'only ' else '' end")
    expect(counts).not.toMatch(/'' hash=''|string_agg\(t::text|lo_get/)
    // what a dump carries beside tables is compared too: a sequence's parameters, row-level security, column privileges, rules, event
    // triggers, publications, subscriptions and large objects (their content only under full)
    for (const kind of ['sequence', 'row-security', 'policy', 'column-acl', 'rule', 'publication', 'subscription', 'event-trigger', 'large-objects']) expect(counts).toContain(`select '${kind} '`)
    expect(counts).toContain("' start=' || start_value")
    expect(full).toContain("|| ':' || md5(lo_get(oid))")
    // each row's md5, its two halves summed as 64-bit numbers: nothing held but two sums (the old hash of every row joined stopped at 1 GB)
    expect(full).toContain("sum((''x'' || substr(md5(t::text), 1, 16))::bit(64)::bigint::numeric)")
    expect(full).toContain("sum((''x'' || substr(md5(t::text), 17, 16))::bit(64)::bigint::numeric)")
    expect(full).not.toContain('string_agg(t::text')
    expect(fingerprintSql('app')).toBe(full)
    // read from a Postgres 17 (2026-11-27): the same rows in another order give the same line; a changed, missing or doubled row does not
    const line = (rows: number, hash: string) => `table public.t owner=app acl=- rows=${rows} hash=${hash}`
    const same = line(3, '15824462171170473472/-15499744221373098623')
    const sides = (a: string, b: string) => ({ databases: ['app', 'app'] as [string, string], roles: ['', ''] as [string, string], fingerprints: { app: [a, b] as [string, string] } })
    expect(compareSides(sides(same, same))).toMatchObject({ same: true, tables: 1, rows: 3 })
    for (const other of [line(3, '18633034878675430594/-18494230842328794849'), line(2, '9416011521456614484/-12053845330010379241'), line(4, '22232912820884332460/-18945643112735818005')]) expect(compareSides(sides(same, other)).same).toBe(false)
    // the difference is said with its row counts, never its hash
    expect(compareSides(sides(same, line(2, '9416011521456614484/-12053845330010379241'))).why).toBe('app differs: only on the old side table public.t owner=app acl=- rows=3; only on the new table public.t owner=app acl=- rows=2')
    expect(compareSides(sides('table public.t owner=app acl=- rows=5', 'table public.t owner=app acl=- rows=5'))).toMatchObject({ same: true, rows: 5 })
  })
  test('the fingerprint reads every user schema and leaves the platform\'s own out', () => {
    const sql = fingerprintSql('postgres')
    expect(sql).toContain("not in ('pg_catalog', 'information_schema', 'pg_toast', 'neon', 'neon_migration')")
    expect(sql).toContain("not in ('public.health_check')")
    expect(fingerprintSql('app')).not.toContain('health_check')
    for (const k of ["'view '", "'partitioned '", "'type '", "'function '", "'trigger '", "'sequence '", "'unsupported '", '\\gexec']) expect(sql).toContain(k)
  })
})

describe('what the database loop does about a move', () => {
  const o = (spec: any, status: any) => ({ spec, status: { pgVersion: 18, ...status } })
  test('the version raised starts a move; one under way is resumed; a failed one waits for retryMove', () => {
    expect(moveAction(o({ pgVersion: 19 }, {}), [18, 19])).toEqual({ do: 'start', to: 19, rehearsal: false, request: '19' })
    expect(moveAction(o({ pgVersion: 19 }, { move: { state: 'copying' } }), [18, 19])).toEqual({ do: 'resume' })
    expect(moveAction(o({ pgVersion: 19 }, { move: { state: 'failed', to: 19 } }), [18, 19])).toEqual({ do: 'none' })
    expect(moveAction(o({ pgVersion: 19, requests: { retryMove: 'r1' } }, { move: { state: 'failed', to: 19 } }), [18, 19])).toEqual({ do: 'start', to: 19, rehearsal: false, request: 'r1' })
    expect(moveAction(o({ pgVersion: 19, requests: { retryMove: 'r1' } }, { move: { state: 'failed', to: 19 }, answered: { retryMove: 'r1' } }), [18, 19])).toEqual({ do: 'none' })
    expect(moveAction(o({ pgVersion: 20 }, {}), [18, 19])).toMatchObject({ do: 'refuse' })
  })
  test('a rehearsal names its version, and is answered once', () => {
    expect(rehearsalVersion('19@2026-12-01T00:00:00Z')).toBe(19)
    expect(rehearsalVersion('soon')).toBeNull()
    expect(moveAction(o({ requests: { rehearseMove: '19@a' } }, {}), [18, 19])).toEqual({ do: 'start', to: 19, rehearsal: true, request: '19@a' })
    expect(moveAction(o({ requests: { rehearseMove: '19@a' } }, { answered: { rehearseMove: '19@a' } }), [18, 19])).toEqual({ do: 'none' })
    expect(moveAction(o({ requests: { rehearseMove: '18@a' } }, {}), [18, 19])).toMatchObject({ do: 'refuse' })
  })
})

describe('the exec', () => {
  test('a frame is its stream\'s byte and the data; the path names the container and each word of the command', () => {
    expect([...frame(0, new Uint8Array([7, 8]))]).toEqual([0, 7, 8])
    expect(execPath('peat-compute', 'compute-x', 'compute', ['bash', '/move/copy.sh', 'globals'], true)).toBe('/api/v1/namespaces/peat-compute/pods/compute-x/exec?container=compute&command=bash&command=%2Fmove%2Fcopy.sh&command=globals&stdout=true&stderr=true&stdin=true')
  })
  test('the exit code of a status', () => {
    expect(exitCodeOf({ status: 'Success' })).toBe(0)
    expect(exitCodeOf({ status: 'Failure', details: { causes: [{ reason: 'ExitCode', message: '3' }] } })).toBe(3)
    expect(exitCodeOf({ status: 'Failure', message: 'x' })).toBe(-1)
  })
})
