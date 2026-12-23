// The one front door. One Service leads to every gateway pod; this program, run by each gateway pod beside the gateway program (gateway.ts), listens on 5432 and sends each
// connection to the database named by the TLS server name, with no Service per database.
//
// What a client sends: an SSLRequest, then (after the answer `S`) a TLS ClientHello that carries the server name (libpq sends it by default: sslsni=1, for a host name that is not an address).
// A client in direct TLS (Postgres 17's sslnegotiation=direct) sends the ClientHello first, with the ALPN `postgresql`, and no SSLRequest; its first byte, 0x16, tells it from a startup message.
// This program
//   1. answers the SSLRequest with `S` itself (the databases' Postgres takes TLS, and the name has not arrived yet); a direct client is told nothing, its ClientHello is already here,
//   2. reads the first TLS record (the ClientHello) WITHOUT decrypting anything and takes the server name out of it: "<database>.<anything>", the database being the first label,
//   3. hands the connection to the gateway program in this process, at that database's own route (the program listens on one local port per database and does the waking, holding and counting of
//      sessions). It sends the compute the SSLRequest the client sent (waking it if it sleeps), reads the compute's answer, and
//   4. replays the ClientHello to it and passes the bytes both ways untouched. TLS therefore ends at the compute. A direct client's ClientHello is replayed after the SSLRequest too (the compute's
//      Postgres takes a ClientHello that carries ALPN `postgresql` after an SSLRequest as it takes one sent first), so the gateway program is the same for both and the client is never told `S`.
// The hand-over is a call, not a loopback connection: a second socket pair here cost every message a second read and write in the one thread that serves every database, and was
// the limit of a database's throughput (about 35k statements per second on a quiet machine, against about 63k for one hop).
// A client in direct TLS that does not offer the ALPN `postgresql` gets the TLS alert `no_application_protocol`, as from Postgres itself (a ClientHello of another protocol sent to this port is
// not passed on). After an SSLRequest the ALPN is not asked for: clients older than direct TLS send none.
// A client that sends no server name, or a name that is no database, gets a TLS alert `unrecognized_name` (the client reports "tlsv1 unrecognized name"); a client that does not use TLS gets a Postgres error saying
// what is needed. A cancel request cannot be routed (it carries no name) and is closed.
//
// A pooled name, `<database>-pooled.<anything>` (pooled.ts), is the one exception to step 4: its TLS ends here, with a certificate the control layer makes for the name (signed by the platform's authority). The ClientHello
// that was read is given to a TLS server of this program's own (on the pod's loopback), which finishes the handshake; the plain connection that comes out of it is read for its startup message, which is changed (pooled.ts: the
// database is the one name the pooler knows it by) and handed to the pooler (pgbouncer.ts), with every byte after it. A cancel request that arrives through TLS goes to the pooler as it is.
import { type Socket, connect, createServer } from 'node:net'
import { type TlsOptions, createServer as createTlsServer } from 'node:tls'
import type { Hello } from './gateway'
import { pooledDatabase } from '../pooling'
import { CODE, fatal, pooledStartup } from './pooled'

const SSL_REQUEST = Buffer.from([0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f])
const ALERT_UNRECOGNIZED_NAME = Buffer.from([0x15, 0x03, 0x03, 0x00, 0x02, 0x02, 0x70])
/** A fatal `no_application_protocol` alert: a client in direct TLS that does not offer the ALPN `postgresql`. */
const ALERT_NO_APPLICATION_PROTOCOL = Buffer.from([0x15, 0x03, 0x03, 0x00, 0x02, 0x02, 0x78])
/** A fatal `internal_error` alert: what a client of the pooled address is answered with when this door already holds as many pooled connections as the pooler takes. */
const ALERT_INTERNAL_ERROR = Buffer.from([0x15, 0x03, 0x03, 0x00, 0x02, 0x02, 0x50])
const NAME = /^[a-z][a-z0-9-]{0,30}$/

/**
 * What the door reads of a TLS ClientHello (the record's body, after its 5-byte header): the server name (or null), and whether the ALPN protocol `postgresql` is offered. Reads lengths
 * only; nothing is decrypted (a ClientHello is not encrypted).
 */
export function readClientHello(body: Buffer): { name: string | null; postgresql: boolean } {
  const found: { name: string | null; postgresql: boolean } = { name: null, postgresql: false }
  try {
    if (body[0] !== 1) return found // handshake type client_hello
    let p = 4 + 2 + 32 // handshake header, version, random
    p += 1 + body[p]! // session id
    p += 2 + body.readUInt16BE(p) // cipher suites
    p += 1 + body[p]! // compression methods
    const end = p + 2 + body.readUInt16BE(p)
    p += 2
    while (p + 4 <= end) {
      const type = body.readUInt16BE(p)
      const len = body.readUInt16BE(p + 2)
      p += 4
      if (type === 0 && found.name === null) {
        // server_name: list length, then (name type 0, length, name)
        let q = p + 2
        while (q + 3 <= p + len) {
          const nameType = body[q]!
          const nameLen = body.readUInt16BE(q + 1)
          if (nameType === 0) {
            found.name = body.subarray(q + 3, q + 3 + nameLen).toString('ascii').toLowerCase()
            break
          }
          q += 3 + nameLen
        }
      } else if (type === 16) {
        // application_layer_protocol_negotiation: list length, then (length, protocol)
        for (let q = p + 2; q < p + len; q += 1 + body[q]!) {
          if (body.subarray(q + 1, q + 1 + body[q]!).toString('latin1') === 'postgresql') found.postgresql = true
        }
      }
      p += len
    }
  } catch { /* a malformed hello gives what was read of it before the fault */ }
  return found
}

/** A Postgres ErrorResponse (FATAL) for a client that is not in TLS yet. */
const pgError = (message: string): Buffer => {
  const field = (code: string, text: string) => Buffer.concat([Buffer.from(code), Buffer.from(text), Buffer.from([0])])
  const body = Buffer.concat([field('S', 'FATAL'), field('V', 'FATAL'), field('C', '08004'), field('M', message), Buffer.from([0])])
  const head = Buffer.alloc(5)
  head[0] = 0x45
  head.writeUInt32BE(body.length + 4, 1)
  return Buffer.concat([head, body])
}

/** Reads exact byte counts from a socket, in order. */
class Reader {
  private chunks: Buffer[] = []
  private have = 0
  private waiting: { n: number; resolve: (b: Buffer) => void; reject: (e: Error) => void; timer: ReturnType<typeof setTimeout> } | undefined
  private ended = false
  private readonly onData: (d: Buffer) => void
  constructor(private readonly s: Socket) {
    this.onData = (d: Buffer) => { this.chunks.push(d); this.have += d.length; this.pump() }
    s.on('data', this.onData)
    const end = () => { this.ended = true; this.pump() }
    s.on('end', end); s.on('close', end); s.on('error', end)
  }
  private pump() {
    const w = this.waiting
    if (!w) return
    if (this.have >= w.n) {
      clearTimeout(w.timer)
      this.waiting = undefined
      const all = Buffer.concat(this.chunks)
      const out = all.subarray(0, w.n)
      this.chunks = all.length > w.n ? [all.subarray(w.n)] : []
      this.have = all.length - w.n
      w.resolve(out)
    } else if (this.ended) {
      clearTimeout(w.timer)
      this.waiting = undefined
      w.reject(new Error('closed'))
    }
  }
  take(n: number, ms: number): Promise<Buffer> {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => { this.waiting = undefined; reject(new Error('timeout')) }, ms)
      this.waiting = { n, resolve, reject, timer }
      this.pump()
    })
  }
  /** Stop reading: whatever arrives next is the caller's. */
  stop() { this.s.off('data', this.onData) }
  /** What has arrived beyond what was taken. */
  rest(): Buffer { return Buffer.concat(this.chunks) }
}

export interface FrontOptions {
  port: number
  /** The local port of a database's own route (the gateway program's), or null when there is no such database; `fresh` asks past any cache. */
  routePort: (database: string, fresh?: boolean) => Promise<number | null>
  /** Hands a caller to the gateway program's route on that port (its `adopt`): false when the route is not there yet. */
  handoff: (port: number, client: Socket, hello: Hello) => boolean
  /** Reads the routes again now (the gateway program's refresh): a database made a moment ago has its route only from the gateway's next
   * read of the routes (every few seconds), so a hand-over that finds no route asks for that read and tries again, for up to dialWaitMs. */
  refresh?: () => Promise<void>
  dialWaitMs?: number
  /** How long a connection has to send its header: the eight bytes of an SSLRequest (with the GSSENCRequest some clients send before it), or the record header of a ClientHello sent first (default 10 s). One limit for the whole of it. */
  headerMs?: number
  log?: (line: string) => void
  /** The pooled address (absent: no pooled name is served). */
  pooled?: {
    /** Readies the database for a pooled client (wakes it, makes its lookup, lists it in the pooler); `error` is what the client is told. */
    ensure: (database: string) => Promise<{ ok: true } | { ok: false; error: string }>
    /** The certificate and key of the pooled name, or null when the database is none. */
    cert: (database: string) => Promise<{ cert: string; key: string } | null>
    /** The pooler's address on the pod's loopback. */
    upstream: { host: string; port: number }
    /** The most pooled connections the door holds at once (what the pooler takes): one more is refused before any TLS is made for it, so that a flood of them costs the gateway no more memory than the full number does. */
    maxClients?: number
    /** How long a pooled connection has to finish its TLS handshake and send its startup message (default 15 s): a client that starts one and stops is not held for the runtime's own limit (120 s), which would let unfinished handshakes fill `maxClients`. */
    handshakeMs?: number
  }
}

export function startFront(o: FrontOptions) {
  const log = o.log ?? ((l: string) => console.log(l))
  let pooledOpen = 0
  const handshaking = new Map<number, ReturnType<typeof setTimeout>>() // the loopback port of a pooled connection's inner leg -> its handshake's timer
  const counts = { accepted: 0, routed: 0, pooled: 0, refusedFull: 0, refusedNoName: 0, refusedNoAlpn: 0, refusedUnknown: 0, refusedPlain: 0, directTls: 0, failed: 0 }
  // ---- the pooled names: TLS ends in a server of this program's own, on the loopback, one for each database (its certificate is the database's: Bun's TLS server takes no per-name certificate callback)
  const servers = new Map<string, { at: number; port: Promise<number>; server: ReturnType<typeof createTlsServer> | undefined }>()
  const poolTlsPort = (database: string): Promise<number> => {
    const hit = servers.get(database)
    if (hit && Date.now() - hit.at < 3_600_000) return hit.port
    const entry: { at: number; port: Promise<number>; server: ReturnType<typeof createTlsServer> | undefined } = { at: Date.now(), server: undefined, port: undefined as unknown as Promise<number> }
    entry.port = (async () => {
      const c = await o.pooled!.cert(database)
      if (!c) throw new Error('no such database')
      const server = createTlsServer({ cert: c.cert, key: c.key, minVersion: 'TLSv1.2', ALPNProtocols: ['postgresql'] } as TlsOptions, (sock) => void servePooled(sock as unknown as Socket & { servername?: string }, database))
      entry.server = server
      await new Promise<void>((resolve, reject) => { server.once('error', reject); server.listen(0, '127.0.0.1', () => resolve()) })
      // the server of the certificate before this one takes no new connection; those it has go on
      if (hit?.server) setTimeout(() => hit.server!.close(), 1000)
      return (server.address() as { port: number }).port
    })()
    // a certificate that could not be had is asked again at the next connection
    entry.port.catch(() => { if (servers.get(database) === entry) servers.delete(database) })
    servers.set(database, entry)
    return entry.port
  }
  // whether a label that ends in -pooled is a database's own name (asked of the control layer at most every 30 s for each: a pooled client is not to cost it a call)
  const own = new Map<string, { at: number; own: boolean }>()
  const isOwnName = async (label: string): Promise<boolean> => {
    const hit = own.get(label)
    if (hit && Date.now() - hit.at < 30_000) return hit.own
    const found = (await o.routePort(label).catch(() => null)) !== null
    own.set(label, { at: Date.now(), own: found })
    if (own.size > 5000) for (const [k, v] of own) if (Date.now() - v.at > 30_000) own.delete(k)
    return found
  }
  const servePooled = async (sock: Socket & { servername?: string }, database: string) => {
    sock.setNoDelay(true)
    sock.on('error', () => {})
    // the timer of this connection's handshake and startup message (started where it was handed to this server): it ends when the startup message has been read (TLS 1.3 calls a handshake done at the server before the client's last message arrives)
    const leg = sock.remotePort ?? -1
    const started = () => { const hs = handshaking.get(leg); if (hs) { clearTimeout(hs); handshaking.delete(leg) } }
    const rd = new Reader(sock)
    try {
      if (!o.pooled) { sock.destroy(); return }
      let head = await rd.take(8, 10_000)
      // a client already in TLS does not ask again (and, for a cancel, the rest of its message follows)
      for (let i = 0; i < 2 && (head.readUInt32BE(4) === CODE.ssl || head.readUInt32BE(4) === CODE.gss); i++) { sock.write('N'); head = await rd.take(8, 10_000) }
      const code = head.readUInt32BE(4)
      const length = head.readUInt32BE(0)
      if (length < 8 || length > 10_000) { sock.destroy(); return }
      const msg = Buffer.concat([head, length > 8 ? await rd.take(length - 8, 10_000) : Buffer.alloc(0)])
      started()
      let out: Buffer = msg
      if (code !== CODE.cancel) {
        const r = pooledStartup(msg, database)
        if (!r.ok) { counts.refusedPlain++; sock.end(fatal(r.code ?? '3D000', r.error)); return }
        const ready = await o.pooled.ensure(database)
        if (!ready.ok) { counts.failed++; sock.end(fatal('57P03', `the pooled address of ${database} is not ready: ${ready.error}`)); return }
        out = r.msg
      }
      const up = await new Promise<Socket>((resolve, reject) => { const s = connect(o.pooled!.upstream); s.once('connect', () => resolve(s)); s.once('error', reject) })
      up.setNoDelay(true)
      up.on('error', () => {})
      rd.stop()
      up.write(out)
      const more = rd.rest()
      if (more.length) up.write(more)
      counts.pooled++
      sock.on('data', (d) => { if (!up.destroyed) up.write(d) })
      up.on('data', (d) => sock.write(d))
      // as for the client (above): the pooler's end is passed on as an end (a TLS close_notify and a FIN), and the client's close ends the pooler's
      let grace: ReturnType<typeof setTimeout> | undefined
      up.on('close', () => { if (sock.destroyed) return; sock.end(); grace = setTimeout(() => sock.destroy(), 3000) })
      sock.on('close', () => { clearTimeout(grace); up.destroy() })
    } catch {
      counts.failed++
      sock.destroy()
    }
  }
  const serve = async (c: Socket) => {
    c.setNoDelay(true)
    c.on('error', () => {})
    counts.accepted++
    const rd = new Reader(c)
    try {
      // The first byte tells the two ways in apart. A startup message begins with its length, which is never as large as 0x16000000 (Postgres itself refuses such a length), so a first byte
      // of 0x16 (a TLS handshake record) is the ClientHello of a client in direct TLS (Postgres 17's sslnegotiation=direct): it sends no SSLRequest and waits for no `S`.
      // The header is read in parts and has one limit for all of them.
      const headerBy = Date.now() + (o.headerMs ?? 10_000)
      const header = (n: number) => rd.take(n, Math.max(0, headerBy - Date.now()))
      const first = await header(1)
      const direct = first[0] === 0x16
      let rec: Buffer
      if (direct) {
        counts.directTls++
        rec = Buffer.concat([first, await header(4)])
      } else {
        let head: Buffer = Buffer.concat([first, await header(7)])
        for (let i = 0; i < 2 && head.readUInt32BE(4) === 80877104; i++) { c.write('N'); head = await header(8) } // GSSENCRequest: no
        const code = head.readUInt32BE(4)
        if (code === 80877102) { c.destroy(); return } // CancelRequest: carries no name
        if (code !== 80877103 || head.readUInt32BE(0) !== 8) {
          counts.refusedPlain++
          c.end(pgError('this front door needs TLS: connect with sslmode=require (or verify-full) and a host name of the form <database>.<domain>, which is sent as the TLS server name'))
          return
        }
        c.write('S')
        rec = await rd.take(5, 10_000)
        if (rec[0] !== 0x16) { c.destroy(); return }
      }
      const body = await rd.take(rec.readUInt16BE(3), 10_000)
      const { name, postgresql } = readClientHello(body)
      // Postgres refuses a direct client that does not offer its ALPN; it is refused here, before any database is named, woken or given a byte of it.
      if (direct && !postgresql) { counts.refusedNoAlpn++; c.end(ALERT_NO_APPLICATION_PROTOCOL); return }
      const database = name?.split('.')[0] ?? ''
      if (!name || !NAME.test(database)) { counts.refusedNoName++; c.end(ALERT_UNRECOGNIZED_NAME); return }
      // a pooled name: its TLS ends in this program's own server, which is given what was read
      // (a database made before names ending in -pooled were refused keeps its own name: a label that a database has as its own is that database's direct address)
      const pooledOf = pooledDatabase(database)
      if (pooledOf && o.pooled && !(await isOwnName(database))) {
        if (o.pooled.maxClients && pooledOpen >= o.pooled.maxClients) { counts.refusedFull++; c.end(ALERT_INTERNAL_ERROR); return }
        pooledOpen++
        c.once('close', () => { pooledOpen-- })
        const port = await poolTlsPort(pooledOf).catch(() => 0)
        if (!port) { counts.refusedUnknown++; c.end(ALERT_UNRECOGNIZED_NAME); return }
        const inner = connect({ host: '127.0.0.1', port })
        inner.setNoDelay(true)
        inner.on('error', () => {})
        await new Promise<void>((resolve, reject) => { inner.once('connect', () => resolve()); inner.once('error', reject) })
        const leg = inner.localPort
        if (leg !== undefined) {
          handshaking.set(leg, setTimeout(() => { handshaking.delete(leg); c.destroy() }, o.pooled.handshakeMs ?? 15_000))
          inner.once('close', () => { clearTimeout(handshaking.get(leg)); handshaking.delete(leg) })
        }
        rd.stop()
        inner.write(Buffer.concat([rec, body, rd.rest()]))
        c.on('data', (d) => { if (!inner.destroyed) inner.write(d) })
        inner.on('data', (d) => c.write(d))
        // The pooler ends a connection the moment its client says Terminate, while the TLS closing that follows is still on its way from the client: the client is ended the way it ends, with a FIN and
        // what it sends meanwhile read and dropped, and the connection is cut only if the client has not gone in a few seconds. Cut at once, the close is a reset, which ends a tunnel the client may be
        // behind (kubectl port-forward) with every connection it carries.
        let grace: ReturnType<typeof setTimeout> | undefined
        inner.on('close', () => { if (c.destroyed) return; c.end(); grace = setTimeout(() => c.destroy(), 3000) })
        c.on('close', () => { clearTimeout(grace); inner.destroy() })
        return
      }
      let port = await o.routePort(database)
      if (port === null) { counts.refusedUnknown++; c.end(ALERT_UNRECOGNIZED_NAME); return }
      // The gateway tells the door if the compute's answer never comes as `S` (a refusal, a compute that goes, no answer in its limit): that caller is counted as failed, not as routed.
      const refused = () => { counts.routed--; counts.failed++ }
      // What the caller has sent beyond its ClientHello is read here at the moment of the hand-over, and the door stops reading in the same turn, so no byte falls between.
      const hello = (): Hello => ({ request: SSL_REQUEST, after: Buffer.concat([rec, body, rd.rest()]), refused })
      // A caller that left while the door waited (the retry below is up to 8 s) is not handed over.
      const open = () => c.readable && !c.destroyed
      const t0 = Date.now()
      for (;;) {
        if (!open()) throw new Error('the caller left')
        if (o.handoff(port, c, hello())) break
        if (!o.refresh || Date.now() - t0 >= (o.dialWaitMs ?? 8000)) throw new Error('the database has no route here')
        await o.refresh().catch(() => {})
        // a database that has just gone (closed, deleted) has no route now: it is refused at once, not waited for
        port = await o.routePort(database, true)
        if (port === null) { counts.refusedUnknown++; c.end(ALERT_UNRECOGNIZED_NAME); return }
        await new Promise((res) => setTimeout(res, 250))
      }
      rd.stop()
      counts.routed++
    } catch (e) {
      counts.failed++
      c.destroy()
    }
  }
  const server = createServer((c) => void serve(c))
  server.listen(o.port, '0.0.0.0', () => log(`front door: listening on ${o.port}`))
  return { counts, server, close: () => { server.close(); for (const e of servers.values()) e.server?.close() } }
}
