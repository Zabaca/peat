import { afterEach, expect, test } from 'bun:test'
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
