// The pooled address: a second name per database at the same front door, `<database>-pooled` (pooling.ts), whose connections end their encryption at the front door and go
// through the pooler (pgbouncer.ts) instead of straight to the compute. This file holds the startup message the front door reads and the one change it makes to it (the pooler is
// told which of Peat's databases a client means).

import { isPoolerUser } from '../pooling'

/** The codes a client may open with, by the 4 bytes after the length. */
export const CODE = { startup3: 196608, cancel: 80877102, ssl: 80877103, gss: 80877104 } as const

export interface Startup { protocol: number; params: [string, string][] }

/** The length of the message that begins `head` (at least 4 bytes), or null while fewer are there. A length that cannot be a startup message is refused. */
export function messageLength(head: Buffer): number | null {
  if (head.length < 4) return null
  const n = head.readUInt32BE(0)
  if (n < 8 || n > 10_000) throw new Error(`a startup message of ${n} bytes`)
  return n
}

/** A startup message (its whole bytes) read into its parameters. */
export function parseStartup(msg: Buffer): Startup {
  if (msg.length < 9 || msg.readUInt32BE(0) !== msg.length) throw new Error('a startup message that is not whole')
  const protocol = msg.readUInt32BE(4)
  const params: [string, string][] = []
  let p = 8
  const text = (): string => {
    const end = msg.indexOf(0, p)
    if (end < 0) throw new Error('a startup message with an unfinished name')
    const s = msg.subarray(p, end).toString('utf8')
    p = end + 1
    return s
  }
  while (p < msg.length && msg[p] !== 0) {
    const key = text()
    params.push([key, text()])
  }
  return { protocol, params }
}

/** The bytes of a startup message. */
export function buildStartup(s: Startup): Buffer {
  const body = Buffer.concat([...s.params.flatMap(([k, v]) => [Buffer.from(k), Buffer.from([0]), Buffer.from(v), Buffer.from([0])]), Buffer.from([0])])
  const head = Buffer.alloc(8)
  head.writeUInt32BE(body.length + 8, 0)
  head.writeUInt32BE(s.protocol, 4)
  return Buffer.concat([head, body])
}

/** The one Postgres database a pooled connection reaches: the compute's `app`, the one every login names. */
export const POOLED_DBNAME = 'app'

/**
 * A client's startup message, changed for the pooler: `database` becomes the name of Peat's database (the pooler's own name for it), and nothing else changes (the user, and
 * every setting the client sends, go on). A client that asks for a Postgres database other than `app` is refused: the pooler reaches `app` only. `ok: false` carries what to tell it.
 */
export function pooledStartup(msg: Buffer, peatDatabase: string): { ok: true; msg: Buffer } | { ok: false; error: string; code?: string } {
  const s = parseStartup(msg)
  if (s.protocol >> 16 !== 3) return { ok: false, error: `unsupported frontend protocol ${s.protocol >> 16}.${s.protocol & 0xffff}` }
  const get = (k: string) => s.params.find(([name]) => name === k)?.[1]
  const user = get('user')
  if (!user) return { ok: false, error: 'no user name was given' }
  // the pooler's own users are not for a client (they are in the pooler's own list of users, with passwords no client has)
  if (isPoolerUser(user)) return { ok: false, code: '28P01', error: `password authentication failed for user "${user}"` }
  const asked = get('database') ?? user
  if (asked !== POOLED_DBNAME) return { ok: false, error: `database "${asked}" does not exist: the pooled address reaches the database ${POOLED_DBNAME} (use the direct address for another)` }
  return { ok: true, msg: buildStartup({ protocol: s.protocol, params: [...s.params.filter(([k]) => k !== 'database'), ['database', peatDatabase]] }) }
}

/** A Postgres ErrorResponse (FATAL) for a client already in TLS. */
export function fatal(code: string, message: string): Buffer {
  const field = (c: string, text: string) => Buffer.concat([Buffer.from(c), Buffer.from(text), Buffer.from([0])])
  const body = Buffer.concat([field('S', 'FATAL'), field('V', 'FATAL'), field('C', code), field('M', message), Buffer.from([0])])
  const head = Buffer.alloc(5)
  head[0] = 0x45
  head.writeUInt32BE(body.length + 4, 1)
  return Buffer.concat([head, body])
}
