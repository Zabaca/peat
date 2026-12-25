// Part of the control layer's program (src/control.ts says what the program is): the SQL of the lookup the pooler calls in each database (`peat_pool.lookup`), and reading and writing it over a
// connection logged in as the database's own login. It reads no setting of the platform, so that the tests run it on a real Postgres. control/pooling.ts decides when it is run.
import { createHash, createHmac, pbkdf2Sync } from 'node:crypto'
import { POOLER_LOOKUP, POOLER_SCHEMA } from '../pooling'

/** A connection to a database, as far as the lookup needs one. */
export interface Sql { unsafe(query: string): PromiseLike<any> }

/** Whether a stored verifier (`SCRAM-SHA-256$iterations:salt$stored:server`) is the one of this password. */
export function scramMatches(password: string, verifier: string): boolean {
  const m = /^SCRAM-SHA-256\$(\d+):([^$]+)\$([^:]+):(.+)$/.exec(verifier)
  if (!m) return false
  const salted = pbkdf2Sync(password, Buffer.from(m[2]!, 'base64'), Number(m[1]), 32, 'sha256')
  const stored = createHash('sha256').update(createHmac('sha256', salted).update('Client Key').digest()).digest()
  return stored.toString('base64') === m[3]
}
/**
 * What the lookup gives in place of the stored secret for a login that may not get in: one past its `valid until`, or with no password. It reads as a SCRAM verifier, so a pooler takes it for one and
 * never for a password, and nothing matches it: its stored key is all zero bytes, and a client passes only with a key whose SHA-256 is that, which no password gives and nobody knows how to make.
 */
export const NO_VERIFIER = `SCRAM-SHA-256$4096:${Buffer.alloc(16).toString('base64')}$${Buffer.alloc(32).toString('base64')}:${Buffer.alloc(32).toString('base64')}`
/** The function's body, as Postgres keeps it (`pg_proc.prosrc`): a database whose function has another body is written again. No expiry, and `infinity`, are never past. */
export const LOOKUP_BODY = ` select s.usename, case when s.passwd is null or s.valuntil operator(pg_catalog.<) pg_catalog.now() then '${NO_VERIFIER}' else s.passwd end from pg_catalog.pg_shadow s where s.usename operator(pg_catalog.=) u `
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
    `create or replace function ${POOLER_LOOKUP}(u text) returns table (usename name, passwd text) language sql security definer set search_path = pg_catalog as $$${LOOKUP_BODY}$$`,
    `revoke all on function ${POOLER_LOOKUP}(text) from public`,
    `grant usage on schema ${POOLER_SCHEMA} to ${role}`,
    `grant execute on function ${POOLER_LOOKUP}(text) to ${role}`,
  ]
}
// every name and operator here is qualified: the session runs as the database's own login, whose owner can put a schema of its own first in a role's search path and define an operator of its own in it (an `=` that sleeps)
export const checkSql = (role: string) => `select pg_catalog.count(*)::pg_catalog.int4 as functions, pg_catalog.count(*) filter (where p.prosrc operator(pg_catalog.=) $body$${LOOKUP_BODY}$body$)::pg_catalog.int4 as current, (select passwd from pg_catalog.pg_shadow where usename operator(pg_catalog.=) '${role}') as verifier from pg_catalog.pg_proc p join pg_catalog.pg_namespace n on n.oid operator(pg_catalog.=) p.pronamespace where n.nspname operator(pg_catalog.=) '${POOLER_SCHEMA}' and p.proname operator(pg_catalog.=) 'lookup'`

export interface LookupState {
  /** How many functions are named `peat_pool.lookup`. */
  functions: number
  /** The pooler can log in and ask: one function, and the pooler's role with the password this platform derives. */
  usable: boolean
  /** Usable, and the function is the one this release writes. */
  current: boolean
}
/** What is in the database: a read only. */
export async function lookupState(sql: Sql, role: string, password: string): Promise<LookupState> {
  const [row] = await sql.unsafe(checkSql(role))
  const functions = Number(row?.functions ?? 0)
  const usable = functions === 1 && typeof row.verifier === 'string' && scramMatches(password, row.verifier)
  return { functions, usable, current: usable && Number(row.current) === 1 }
}
// why `create or replace function` leaves the function there as it is, by SQLSTATE, and what to drop so that it can be made. The remedy comes first: the log cuts a long line
const CANNOT_REPLACE: Record<string, string> = {
  // another return type or parameter name
  '42P13': `${POOLER_LOOKUP}(text) was changed and cannot be replaced: drop it`,
  // the function (or its schema) is another role's
  '42501': `${POOLER_LOOKUP}(text) belongs to another role: drop schema ${POOLER_SCHEMA} cascade, as the schema's owner or a superuser`,
}
/** Make the lookup when it is not there as this release writes it. `verifier` makes the SCRAM verifier of `password`. Fails, saying what to drop, when the owner's change cannot be undone here. */
export async function writeLookup(sql: Sql, role: string, password: string, verifier: () => string): Promise<void> {
  const before = await lookupState(sql, role, password)
  if (before.current) return
  for (const stmt of lookupSql(role, verifier())) {
    try {
      await sql.unsafe(stmt)
    } catch (e) {
      const why = stmt.startsWith('create or replace function') ? CANNOT_REPLACE[(e as any)?.errno as string] : undefined
      if (!why) throw e
      throw new Error(`${why}, and it is made again (${(e as Error).message})`)
    }
  }
  if (before.functions > 1) throw new Error(`more than one function is named ${POOLER_LOOKUP}: drop all but ${POOLER_LOOKUP}(text)`)
}
