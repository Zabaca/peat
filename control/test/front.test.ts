import { afterEach, describe, expect, test } from 'bun:test'
import { type Server, type Socket, connect, createServer } from 'node:net'
import { connect as tlsConnect } from 'node:tls'
import { startFront } from '../src/gateway/front'
import type { Hello } from '../src/gateway/gateway'

// The front door against a database made a moment ago: its route in the gateway program comes only at the gateway's next read of the
// routes, so a hand-over that finds no route asks for that read and tries again.

const closers: (() => void)[] = []
afterEach(() => { for (const c of closers.splice(0)) c() })
const freePort = () => new Promise<number>((resolve) => { const s = createServer(); s.listen(0, '127.0.0.1', () => { const p = (s.address() as any).port; s.close(() => resolve(p)) }) })
const SSL_REQUEST = Buffer.from([0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f])

test('a database whose route is not there yet: the door reads the routes again and hands the caller over once it is', async () => {
  const [frontPort, dbPort] = [await freePort(), await freePort()]
  let refreshes = 0
  const handed: { port: number; hello: Hello }[] = []
  const front = startFront({
    port: frontPort, routePort: async (db) => (db === 'orders' ? dbPort : null), log: () => {},
    // the gateway's read of the routes: the second one finds the database, and its route takes the caller
    refresh: async () => { refreshes++ },
    handoff: (port, _client, hello) => { if (refreshes < 2) return false; handed.push({ port, hello }); return true },
  })
  closers.push(() => front.server.close())
  await new Promise((res) => setTimeout(res, 50))
  const raw = connect({ host: '127.0.0.1', port: frontPort })
  closers.push(() => raw.destroy())
  await new Promise<void>((resolve) => raw.once('connect', () => resolve()))
  raw.write(SSL_REQUEST)
  await new Promise<void>((resolve) => raw.once('data', () => resolve()))
  const tls = tlsConnect({ socket: raw, servername: 'orders.db.example.com', rejectUnauthorized: false })
  tls.on('error', () => {})
  closers.push(() => tls.destroy())
  const t0 = Date.now()
  while (handed.length === 0 && Date.now() - t0 < 5000) await new Promise((res) => setTimeout(res, 20))
  // the route got the SSLRequest the caller sent and, after it, the ClientHello, after the door asked for the routes twice
  expect(handed.length).toBe(1)
  expect(handed[0]!.port).toBe(dbPort)
  expect(handed[0]!.hello.request.equals(SSL_REQUEST)).toBe(true)
  expect(handed[0]!.hello.after[0]).toBe(0x16)
  expect(refreshes).toBe(2)
  expect(front.counts.routed).toBe(1)
})

test('with no read of the routes to ask for, a hand-over that finds no route fails the caller at once, as before', async () => {
  const [frontPort, dbPort] = [await freePort(), await freePort()]
  const front = startFront({ port: frontPort, routePort: async () => dbPort, handoff: () => false, log: () => {} })
  closers.push(() => front.server.close())
  await new Promise((res) => setTimeout(res, 50))
  const raw = connect({ host: '127.0.0.1', port: frontPort })
  closers.push(() => raw.destroy())
  await new Promise<void>((resolve) => raw.once('connect', () => resolve()))
  raw.write(SSL_REQUEST)
  await new Promise<void>((resolve) => raw.once('data', () => resolve()))
  const tls = tlsConnect({ socket: raw, servername: 'orders.db.example.com', rejectUnauthorized: false })
  tls.on('error', () => {})
  closers.push(() => tls.destroy())
  const t0 = Date.now()
  while (front.counts.failed === 0 && Date.now() - t0 < 3000) await new Promise((res) => setTimeout(res, 20))
  expect(front.counts.failed).toBe(1)
})

test('a database that has just gone: the door asks its route again past the cache and refuses at once, not after the whole wait', async () => {
  const [frontPort, dbPort] = [await freePort(), await freePort()]
  const asked: (boolean | undefined)[] = []
  // the cache still has the port; asked fresh, the database is gone
  const front = startFront({ port: frontPort, routePort: async (_db, fresh) => { asked.push(fresh); return fresh ? null : dbPort }, refresh: async () => {}, handoff: () => false, dialWaitMs: 8000, log: () => {} })
  closers.push(() => front.server.close())
  await new Promise((res) => setTimeout(res, 50))
  const raw = connect({ host: '127.0.0.1', port: frontPort })
  closers.push(() => raw.destroy())
  await new Promise<void>((resolve) => raw.once('connect', () => resolve()))
  raw.write(SSL_REQUEST)
  await new Promise<void>((resolve) => raw.once('data', () => resolve()))
  const tls = tlsConnect({ socket: raw, servername: 'orders.db.example.com', rejectUnauthorized: false })
  tls.on('error', () => {})
  closers.push(() => tls.destroy())
  const t0 = Date.now()
  while (front.counts.refusedUnknown === 0 && Date.now() - t0 < 3000) await new Promise((res) => setTimeout(res, 20))
  expect(front.counts.refusedUnknown).toBe(1)
  expect(Date.now() - t0).toBeLessThan(2000)
  expect(asked).toEqual([undefined, true])
})

// A raw client through the door to the point where it has sent its ClientHello: what the front tests below share.
async function hello(frontPort: number) {
  const raw = connect({ host: '127.0.0.1', port: frontPort })
  raw.on('error', () => {})
  closers.push(() => raw.destroy())
  await new Promise<void>((resolve) => raw.once('connect', () => resolve()))
  raw.write(SSL_REQUEST)
  await new Promise<void>((resolve) => raw.once('data', () => resolve()))
  const tls = tlsConnect({ socket: raw, servername: 'orders.db.example.com', rejectUnauthorized: false })
  tls.on('error', () => {})
  closers.push(() => tls.destroy())
  return raw
}

test('a caller that leaves while the door waits for a route is not handed over', async () => {
  const [frontPort, dbPort] = [await freePort(), await freePort()]
  let tries = 0
  let handed = 0
  let raw: Socket | undefined
  const front = startFront({
    port: frontPort, routePort: async () => dbPort, log: () => {}, dialWaitMs: 2000,
    // the route is never there; the caller goes during the second read of the routes
    refresh: async () => { if (++tries === 2) raw!.destroy() },
    handoff: () => (handed++, false),
  })
  closers.push(() => front.server.close())
  await new Promise((res) => setTimeout(res, 50))
  raw = await hello(frontPort)
  const t0 = Date.now()
  while (front.counts.failed === 0 && Date.now() - t0 < 5000) await new Promise((res) => setTimeout(res, 20))
  // it stopped at once (a few tries), and did not try for the whole 2 s
  expect(front.counts.failed).toBe(1)
  expect(Date.now() - t0).toBeLessThan(1500)
  expect(handed).toBeLessThanOrEqual(3)
  expect(front.counts.routed).toBe(0)
})

test('a caller whose compute does not answer `S` counts as failed, not routed', async () => {
  const [frontPort, dbPort] = [await freePort(), await freePort()]
  const front = startFront({
    port: frontPort, routePort: async () => dbPort, log: () => {},
    // the gateway took the caller, and later says the compute refused it
    handoff: (_port, _client, h) => (setTimeout(() => h.refused?.(), 50), true),
  })
  closers.push(() => front.server.close())
  await new Promise((res) => setTimeout(res, 50))
  await hello(frontPort)
  const t0 = Date.now()
  while (front.counts.failed === 0 && Date.now() - t0 < 3000) await new Promise((res) => setTimeout(res, 20))
  expect(front.counts.failed).toBe(1)
  expect(front.counts.routed).toBe(0)
})

// Direct TLS (Postgres 17's sslnegotiation=direct): the ClientHello is the first thing sent, with ALPN `postgresql`, and no SSLRequest comes before it. The door takes it as it takes
// the SSLRequest path from the ClientHello on, and answers nothing before the ClientHello's own server name is read (an `S` would be bytes the client's TLS cannot read).
describe('direct TLS', () => {
  const tlsDirect = (port: number, servername?: string) => {
    const tls = tlsConnect({ host: '127.0.0.1', port, ...(servername ? { servername } : {}), ALPNProtocols: ['postgresql'], rejectUnauthorized: false })
    tls.on('error', () => {})
    closers.push(() => tls.destroy())
    return tls
  }
  const wait = async (ok: () => boolean, ms = 3000) => { const t0 = Date.now(); while (!ok() && Date.now() - t0 < ms) await new Promise((res) => setTimeout(res, 20)) }

  test('a ClientHello sent first is handed to the database\'s route like the SSLRequest path: the compute is sent the SSLRequest, then the ClientHello, and the caller was told nothing in between', async () => {
    const [frontPort, dbPort] = [await freePort(), await freePort()]
    const handed: { port: number; hello: Hello; written: number }[] = []
    const front = startFront({ port: frontPort, routePort: async (db) => (db === 'orders' ? dbPort : null), log: () => {}, handoff: (port, client, hello) => { handed.push({ port, hello, written: client.bytesWritten }); return true } })
    closers.push(() => front.server.close())
    await new Promise((res) => setTimeout(res, 50))
    tlsDirect(frontPort, 'orders.db.example.com')
    await wait(() => handed.length > 0)
    expect(handed.length).toBe(1)
    expect(handed[0]!.port).toBe(dbPort)
    // what the compute is sent first is the SSLRequest (its Postgres answers it `S`, then takes the ClientHello, ALPN `postgresql` and all)
    expect(handed[0]!.hello.request.equals(SSL_REQUEST)).toBe(true)
    // the ClientHello is whole, from its record header on, and carries the ALPN the compute needs
    expect(handed[0]!.hello.after[0]).toBe(0x16)
    expect(handed[0]!.hello.after.readUInt16BE(3)).toBe(handed[0]!.hello.after.length - 5)
    expect(handed[0]!.hello.after.includes(Buffer.from('postgresql'))).toBe(true)
    // the door wrote nothing to the caller: an `S` would be read by its TLS as a bad record ("wrong version number")
    expect(handed[0]!.written).toBe(0)
    expect(front.counts.routed).toBe(1)
    expect(front.counts.refusedPlain).toBe(0)
    expect(front.counts.directTls).toBe(1)
  })

  /** A real client's ClientHello (a TLS client's first flight, ALPN `postgresql`, a server name if one is given), as bytes: what a client in direct TLS sends the door first. */
  const clientHello = async (servername?: string, protocols: string[] | null = ['postgresql']) => {
    const sink = createServer((s) => { s.on('error', () => {}); s.once('data', (d) => { got(Buffer.from(d)); s.destroy() }) })
    let got!: (b: Buffer) => void
    const hello = new Promise<Buffer>((resolve) => { got = resolve })
    await new Promise<void>((resolve) => sink.listen(0, '127.0.0.1', () => resolve()))
    closers.push(() => sink.close())
    const tls = tlsConnect({ host: '127.0.0.1', port: (sink.address() as { port: number }).port, ...(servername ? { servername } : {}), ...(protocols ? { ALPNProtocols: protocols } : {}), rejectUnauthorized: false })
    tls.on('error', () => {})
    closers.push(() => tls.destroy())
    return hello
  }
  /** What the door answers a ClientHello sent first (raw), and whether it then closes the connection. */
  const askRaw = async (frontPort: number, bytes: Buffer) => {
    const raw = connect({ host: '127.0.0.1', port: frontPort })
    raw.on('error', () => {})
    closers.push(() => raw.destroy())
    await new Promise<void>((resolve) => raw.once('connect', () => resolve()))
    const heard: Buffer[] = []
    const closed = new Promise<void>((resolve) => raw.once('close', () => resolve()))
    raw.on('data', (d) => heard.push(Buffer.from(d)))
    raw.write(bytes)
    await closed
    return Buffer.concat(heard)
  }
  const ALERT_UNRECOGNIZED_NAME = Buffer.from([0x15, 0x03, 0x03, 0x00, 0x02, 0x02, 0x70])

  test('a ClientHello sent first with no server name gets the unrecognized_name alert (and nothing before it)', async () => {
    const frontPort = await freePort()
    const front = startFront({ port: frontPort, routePort: async () => 1, log: () => {}, handoff: () => true })
    closers.push(() => front.server.close())
    await new Promise((res) => setTimeout(res, 50))
    const heard = await askRaw(frontPort, await clientHello())
    expect(heard.equals(ALERT_UNRECOGNIZED_NAME)).toBe(true)
    expect(front.counts.refusedNoName).toBe(1)
    expect(front.counts.routed).toBe(0)
  })

  test('a ClientHello sent first for a database that does not exist gets the unrecognized_name alert too, and is not handed over', async () => {
    const frontPort = await freePort()
    let handed = 0
    const front = startFront({ port: frontPort, routePort: async () => null, log: () => {}, handoff: () => (handed++, true) })
    closers.push(() => front.server.close())
    await new Promise((res) => setTimeout(res, 50))
    const heard = await askRaw(frontPort, await clientHello('nobody.db.example.com'))
    expect(heard.equals(ALERT_UNRECOGNIZED_NAME)).toBe(true)
    expect(front.counts.refusedUnknown).toBe(1)
    expect(handed).toBe(0)
  })

  // Postgres refuses a direct client that does not offer its ALPN (backend_startup.c), against a ClientHello of another protocol being passed to it.
  const ALERT_NO_APPLICATION_PROTOCOL = Buffer.from([0x15, 0x03, 0x03, 0x00, 0x02, 0x02, 0x78])
  for (const [what, protocols] of [['no ALPN', null], ['another protocol', ['h2', 'http/1.1']]] as const) {
    for (const name of ['orders.db.example.com', 'orders-pooled.db.example.com']) {
      test(`a ClientHello sent first with ${what}, at ${name}, gets the no_application_protocol alert: no database is asked for, woken or given a byte`, async () => {
        const frontPort = await freePort()
        const asked: string[] = []
        const front = startFront({
          port: frontPort, log: () => {}, handoff: () => (asked.push('handoff'), true), routePort: async (db) => (asked.push(db), 1),
          pooled: { ensure: async (db) => (asked.push(db), { ok: true }), cert: async (db) => (asked.push(db), null), upstream: { host: '127.0.0.1', port: 1 } },
        })
        closers.push(() => front.close())
        await new Promise((res) => setTimeout(res, 50))
        const heard = await askRaw(frontPort, await clientHello(name, protocols && [...protocols]))
        expect(heard.equals(ALERT_NO_APPLICATION_PROTOCOL)).toBe(true)
        expect(front.counts.refusedNoAlpn).toBe(1)
        expect(front.counts.routed).toBe(0)
        expect(asked).toEqual([])
      })
    }
  }

  test('`postgresql` among other protocols is offered, and the connection is handed over', async () => {
    const frontPort = await freePort()
    let handed = 0
    const front = startFront({ port: frontPort, routePort: async () => 1, log: () => {}, handoff: () => (handed++, true) })
    closers.push(() => front.server.close())
    await new Promise((res) => setTimeout(res, 50))
    const tls = tlsConnect({ host: '127.0.0.1', port: frontPort, servername: 'orders.db.example.com', ALPNProtocols: ['h2', 'postgresql'], rejectUnauthorized: false })
    tls.on('error', () => {})
    closers.push(() => tls.destroy())
    await wait(() => handed === 1)
    expect(handed).toBe(1)
    expect(front.counts.refusedNoAlpn).toBe(0)
  })

  test('after an SSLRequest a ClientHello with no ALPN is passed on as before: clients older than direct TLS send none', async () => {
    const frontPort = await freePort()
    const handed: Hello[] = []
    const front = startFront({ port: frontPort, routePort: async () => 1, log: () => {}, handoff: (_p, _c, h) => (handed.push(h), true) })
    closers.push(() => front.server.close())
    await new Promise((res) => setTimeout(res, 50))
    const hello = await clientHello('orders.db.example.com', null)
    expect(hello.includes(Buffer.from('postgresql'))).toBe(false)
    const raw = connect({ host: '127.0.0.1', port: frontPort })
    raw.on('error', () => {})
    closers.push(() => raw.destroy())
    await new Promise<void>((resolve) => raw.once('connect', () => resolve()))
    raw.write(SSL_REQUEST)
    await new Promise<void>((resolve) => raw.once('data', () => resolve()))
    raw.write(hello)
    await wait(() => handed.length === 1)
    expect(handed.length).toBe(1)
    expect(front.counts.refusedNoAlpn).toBe(0)
  })

  // The header comes in two reads (the first byte, then the rest), under one limit.
  for (const [path, header] of [['an SSLRequest', SSL_REQUEST], ['a ClientHello sent first', Buffer.from([0x16, 0x03, 0x01, 0x01, 0x00])]] as const) {
    test(`a caller slow to send ${path}: the limit is for the whole header, not for each part of it`, async () => {
      const frontPort = await freePort()
      const front = startFront({ port: frontPort, routePort: async () => 1, log: () => {}, handoff: () => true, headerMs: 1000 })
      closers.push(() => front.server.close())
      await new Promise((res) => setTimeout(res, 50))
      const raw = connect({ host: '127.0.0.1', port: frontPort })
      raw.on('error', () => {})
      closers.push(() => raw.destroy())
      await new Promise<void>((resolve) => raw.once('connect', () => resolve()))
      let closedAt: number | undefined
      raw.on('close', () => (closedAt = Date.now()))
      const t0 = Date.now()
      // the first byte late, and never the last one
      await new Promise((res) => setTimeout(res, 700))
      raw.write(header.subarray(0, 1))
      raw.write(header.subarray(1, -1))
      await wait(() => closedAt !== undefined)
      expect(closedAt! - t0).toBeGreaterThanOrEqual(900)
      expect(closedAt! - t0).toBeLessThan(1500)
    })
  }

  test('a GSSENCRequest does not start the limit again: the header after it has what is left', async () => {
    const frontPort = await freePort()
    const front = startFront({ port: frontPort, routePort: async () => 1, log: () => {}, handoff: () => true, headerMs: 1000 })
    closers.push(() => front.server.close())
    await new Promise((res) => setTimeout(res, 50))
    const raw = connect({ host: '127.0.0.1', port: frontPort })
    raw.on('error', () => {})
    closers.push(() => raw.destroy())
    await new Promise<void>((resolve) => raw.once('connect', () => resolve()))
    let closedAt: number | undefined
    let heard = ''
    raw.on('data', (d) => (heard += d.toString('latin1')))
    raw.on('close', () => (closedAt = Date.now()))
    const t0 = Date.now()
    await new Promise((res) => setTimeout(res, 700))
    raw.write(Buffer.from([0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x30]))
    raw.write(SSL_REQUEST.subarray(0, 4))
    await wait(() => closedAt !== undefined)
    expect(heard).toBe('N')
    expect(closedAt! - t0).toBeGreaterThanOrEqual(900)
    expect(closedAt! - t0).toBeLessThan(1500)
  })

  test('the headers that are not a ClientHello are handled as before: GSSENCRequest then SSLRequest, an SSLRequest sent a byte at a time, and a CancelRequest (whole or in two parts)', async () => {
    const frontPort = await freePort()
    const front = startFront({ port: frontPort, routePort: async () => 1, log: () => {}, handoff: () => true })
    closers.push(() => front.server.close())
    await new Promise((res) => setTimeout(res, 50))
    const GSSENC = Buffer.from([0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x30])
    const CANCEL = Buffer.from([0, 0, 0, 16, 0x04, 0xd2, 0x16, 0x2e, 0, 0, 4, 210, 0, 0, 0, 99])
    const session = async (parts: Buffer[]) => {
      const raw = connect({ host: '127.0.0.1', port: frontPort })
      raw.on('error', () => {})
      closers.push(() => raw.destroy())
      await new Promise<void>((resolve) => raw.once('connect', () => resolve()))
      const heard: Buffer[] = []
      raw.on('data', (d) => heard.push(Buffer.from(d)))
      for (const p of parts) { raw.write(p); await new Promise((res) => setTimeout(res, 30)) }
      await new Promise((res) => setTimeout(res, 100))
      return { heard: Buffer.concat(heard).toString('latin1'), closed: raw.destroyed || raw.readableEnded }
    }
    expect((await session([GSSENC, SSL_REQUEST])).heard).toBe('NS')
    expect((await session([GSSENC.subarray(0, 3), GSSENC.subarray(3), SSL_REQUEST])).heard).toBe('NS')
    expect((await session([...SSL_REQUEST].map((b) => Buffer.from([b])))).heard).toBe('S')
    expect(await session([CANCEL])).toEqual({ heard: '', closed: true })
    expect(await session([CANCEL.subarray(0, 1), CANCEL.subarray(1)])).toEqual({ heard: '', closed: true })
  })

  test('a caller that sent a cut-short record is closed, and the next caller is served', async () => {
    const [frontPort, dbPort] = [await freePort(), await freePort()]
    const handed: number[] = []
    const front = startFront({ port: frontPort, routePort: async () => dbPort, log: () => {}, handoff: (port) => (handed.push(port), true) })
    closers.push(() => front.server.close())
    await new Promise((res) => setTimeout(res, 50))
    const raw = connect({ host: '127.0.0.1', port: frontPort })
    raw.on('error', () => {})
    closers.push(() => raw.destroy())
    await new Promise<void>((resolve) => raw.once('connect', () => resolve()))
    raw.end(Buffer.from([0x16, 0x03, 0x01, 0x00, 200, 1, 2, 3]))
    await wait(() => front.counts.failed === 1)
    tlsDirect(frontPort, 'orders.db.example.com')
    await wait(() => handed.length === 1)
    expect(front.counts.failed).toBe(1)
    expect(handed).toEqual([dbPort])
  })

  test('a plain startup message (no TLS at all) is still told what is needed, and an SSLRequest is still answered `S`', async () => {
    const frontPort = await freePort()
    const front = startFront({ port: frontPort, routePort: async () => 1, log: () => {}, handoff: () => true })
    closers.push(() => front.server.close())
    await new Promise((res) => setTimeout(res, 50))
    const ask = async (bytes: Buffer) => {
      const raw = connect({ host: '127.0.0.1', port: frontPort })
      raw.on('error', () => {})
      closers.push(() => raw.destroy())
      await new Promise<void>((resolve) => raw.once('connect', () => resolve()))
      raw.write(bytes)
      return new Promise<Buffer>((resolve) => raw.once('data', (d) => resolve(Buffer.from(d))))
    }
    const startup = Buffer.concat([Buffer.from([0, 0, 0, 21, 0, 3, 0, 0]), Buffer.from('user\0app\0\0')])
    const plain = await ask(startup)
    expect(plain[0]).toBe(0x45)
    expect(plain.toString()).toContain('needs TLS')
    expect((await ask(SSL_REQUEST)).toString('latin1')).toBe('S')
    expect(front.counts.refusedPlain).toBe(1)
  })
})
