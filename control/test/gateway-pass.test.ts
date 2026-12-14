import { afterEach, describe, expect, test } from 'bun:test'
import { createHash, randomBytes } from 'node:crypto'
import { createServer } from 'node:net'
import { type ClusterRow } from '../src/gateway/gateway'
import { cleanup, DB, names, sleep, until, freePort, route, awake, asleep, Client, cleanups, setup, sample, wakes, seconds, holds, MiB } from './gateway-harness'

// The Postgres gateway's tests, what passes through: a database awake, asleep, refused, and the routes. The stand-ins they share, and what the tests are of, are in gateway-harness.ts.

afterEach(cleanup)

describe('an awake database: the bytes pass both ways, untouched', () => {
  test('what a client sends arrives, and what the database answers comes back, with nothing asked of the cluster but its Services', async () => {
    const { api, db, client } = await setup()
    await db.listen()
    const c = client()
    c.write('SSLRequest then the startup message')
    expect((await c.hears(35)).toString()).toBe('SSLRequest then the startup message')
    expect(api.calls.filter((call) => call !== 'listServices')).toEqual([])
    expect(db.connections).toBe(1)
  })

  test('a large stream passes unchanged, both ways (32 MiB out and back, by checksum)', async () => {
    const { db, client } = await setup()
    await db.listen()
    const payload = randomBytes(32 * 1024 * 1024)
    const c = client()
    c.write(payload)
    const got = await c.hears(payload.length, 30_000)
    expect(got.length).toBe(payload.length)
    expect(createHash('sha256').update(got).digest('hex')).toBe(createHash('sha256').update(payload).digest('hex'))
  }, 60_000)

  test('a database that streams on its own passes a 64 MiB read to a client that sends one line', async () => {
    const { db, client } = await setup()
    const payload = randomBytes(64 * 1024 * 1024)
    await db.listen((socket) => socket.once('data', () => socket.end(payload)))
    const c = client()
    c.write('read it all')
    await c.isClosed(30_000)
    expect(createHash('sha256').update(c.received).digest('hex')).toBe(createHash('sha256').update(payload).digest('hex'))
  }, 60_000)

  test('a client that sends a great deal at once, before any database has the connection, is held back and loses nothing (8 MiB while the database wakes)', async () => {
    const { api, db, client } = await setup()
    api.clusters.set(DB, asleep(true))
    api.onWake = () => void sleep(300).then(() => db.listen())
    const payload = randomBytes(8 * 1024 * 1024)
    const c = client()
    c.write(payload)
    const got = await c.hears(payload.length, 20_000)
    expect(createHash('sha256').update(got).digest('hex')).toBe(createHash('sha256').update(payload).digest('hex'))
  }, 30_000)

  test('a session is counted while it is open and not after, and each connection is counted', async () => {
    const { db, gateway, client } = await setup()
    await db.listen()
    const a = client()
    const b = client()
    a.write('x')
    b.write('y')
    await a.hears(1)
    await b.hears(1)
    expect(sample(gateway, 'pg_gateway_sessions_open')).toBe(2)
    expect(gateway.open()).toHaveLength(1)
    expect(sample(gateway, 'pg_gateway_connections_total')).toBe(2)
    a.destroy()
    b.destroy()
    await sleep(100)
    expect(sample(gateway, 'pg_gateway_sessions_open')).toBe(0)
    expect(gateway.open()).toEqual([])
    expect(sample(gateway, 'pg_gateway_connections_total')).toBe(2)
  })

  test('the database ending the session ends the client`s', async () => {
    const { db, client } = await setup()
    await db.listen((socket) => socket.end('bye'))
    const c = client()
    c.write('hi')
    await c.isClosed()
    expect(c.received.toString()).toBe('bye')
  })
})

describe('a database asleep and declared to sleep: held, woken, passed through', () => {
  test('turns only the mark off, holds the client, and passes it through, with what it sent while it waited, once the database listens', async () => {
    const { api, db, client } = await setup()
    api.clusters.set(DB, asleep(true))
    api.onWake = () => void sleep(250).then(() => db.listen())
    const c = client()
    c.write('hello while asleep')
    await sleep(120)
    // held: nothing came back and it is not closed
    expect(c.length).toBe(0)
    expect(c.closed).toBe(false)
    expect(api.count('wake')).toBe(1)
    await c.hears(18)
    expect(c.received.toString()).toBe('hello while asleep')
    // the whole of what it asked of the cluster: the Services, one read of the Cluster, one wake
    expect(api.calls.filter((call) => call !== 'listServices')).toEqual([`get ${DB}`, `wake ${DB}`])
    expect(db.connections).toBe(1)
  })

  test('counts the wake, and how long it took (the number the faster wake starts from)', async () => {
    const { api, db, gateway, client } = await setup()
    api.clusters.set(DB, asleep(true))
    api.onWake = () => void sleep(300).then(() => db.listen())
    const c = client()
    c.write('x')
    await c.hears(1)
    expect(wakes(gateway, 'woken')).toBe(1)
    expect(wakes(gateway, 'timed_out')).toBe(0)
    expect(wakes(gateway, 'refused')).toBe(0)
    expect(seconds(gateway, 'count')).toBe(1)
    const took = seconds(gateway, 'sum')
    expect(took).toBeGreaterThanOrEqual(0.28)
    expect(took).toBeLessThan(2)
    expect(seconds(gateway, 'bucket,1')).toBe(1)
    expect(seconds(gateway, 'bucket,0.25')).toBe(0)
    expect(seconds(gateway, 'bucket,+Inf')).toBe(1)
    // the light stage's histogram is its own, and empty here
    expect(seconds(gateway, 'count', 'light')).toBe(0)
  })

  test('ten callers share one wake: one read of the Cluster, one turning of the mark, ten connections through', async () => {
    const { api, db, gateway, client } = await setup()
    api.clusters.set(DB, asleep(true))
    api.onWake = () => void sleep(300).then(() => db.listen())
    const clients = Array.from({ length: 10 }, (_, i) => {
      const c = client()
      c.write(`caller-${i}`)
      return c
    })
    await Promise.all(clients.map((c, i) => c.hears(`caller-${i}`.length)))
    clients.forEach((c, i) => expect(c.received.toString()).toBe(`caller-${i}`))
    expect(api.count('wake')).toBe(1)
    expect(api.count('get')).toBe(1)
    expect(db.connections).toBe(10)
    expect(wakes(gateway, 'woken')).toBe(1)
    expect(sample(gateway, 'pg_gateway_connections_total')).toBe(10)
    expect(seconds(gateway, 'count')).toBe(1)
  })

  test('a caller that arrives while the wake is under way joins it: no second read, no second wake', async () => {
    const { api, db, client } = await setup()
    api.clusters.set(DB, asleep(true))
    api.onWake = () => void sleep(400).then(() => db.listen())
    const first = client()
    first.write('one')
    await sleep(150)
    const second = client()
    second.write('two')
    await first.hears(3)
    await second.hears(3)
    expect(api.count('wake')).toBe(1)
    expect(api.count('get')).toBe(1)
  })

  test('a caller that leaves while the Cluster is read and the mark turned does not drop the wake under the others: one read, one wake, a caller arriving after it is on it too', async () => {
    const { api, db, gateway, client } = await setup()
    api.clusters.set(DB, asleep(true))
    api.getDelayMs = 150
    api.wakeDelayMs = 100
    api.onWake = () => void sleep(500).then(() => db.listen())
    const first = client()
    first.write('one')
    await sleep(40)
    const second = client()
    second.write('two')
    await sleep(40)
    first.destroy()
    // the wake is made at about 250 ms; the first caller notices it has gone then, with the second still waiting on it
    await sleep(300)
    const third = client()
    third.write('three')
    await second.hears(3)
    await third.hears(5)
    expect(api.count('get')).toBe(1)
    expect(api.count('wake')).toBe(1)
    expect(wakes(gateway, 'woken')).toBe(1)
    expect(db.connections).toBe(2)
  })

  test('the hold limit closes the client and counts one failed wake', async () => {
    const { api, gateway, client } = await setup({ holdLimitMs: 400 })
    api.clusters.set(DB, asleep(true))
    // the database never answers
    const started = Date.now()
    const a = client()
    const b = client()
    a.write('x')
    b.write('y')
    await a.isClosed()
    await b.isClosed()
    const waited = Date.now() - started
    expect(waited).toBeGreaterThanOrEqual(380)
    expect(waited).toBeLessThan(2500)
    expect(a.length).toBe(0)
    expect(api.count('wake')).toBe(1)
    expect(wakes(gateway, 'timed_out')).toBe(1)
    expect(wakes(gateway, 'woken')).toBe(0)
    expect(sample(gateway, 'pg_gateway_sessions_open')).toBe(0)
  })

  test('a wake it cannot make (the mark refuses) closes the caller and counts the wake as given up on', async () => {
    const { api, gateway, client } = await setup()
    api.clusters.set(DB, asleep(true))
    api.failWake = true
    const c = client()
    c.write('x')
    await c.isClosed()
    expect(wakes(gateway, 'timed_out')).toBe(1)
    expect(sample(gateway, 'pg_gateway_api_errors_total', '')).toBe(1)
  })

  test('a database that answers after the first wake is dialed afresh by the next caller, with no second wake', async () => {
    const { api, db, client } = await setup()
    api.clusters.set(DB, asleep(true))
    api.onWake = () => void sleep(100).then(() => db.listen())
    const first = client()
    first.write('a')
    await first.hears(1)
    const second = client()
    second.write('b')
    await second.hears(1)
    expect(api.count('wake')).toBe(1)
    expect(db.connections).toBe(2)
  })
})

describe('a database asleep by hand is refused, and nothing is woken', () => {
  test('a Cluster whose mark is on and that is not declared to sleep: the client is closed at once, the mark is not touched, the refusal is counted', async () => {
    const { api, db, gateway, client } = await setup()
    api.clusters.set(DB, asleep(false))
    const started = Date.now()
    const c = client()
    c.write('x')
    await c.isClosed()
    expect(Date.now() - started).toBeLessThan(1000)
    expect(api.count('wake')).toBe(0)
    expect(wakes(gateway, 'refused')).toBe(1)
    expect(wakes(gateway, 'woken')).toBe(0)
    // and a server that comes up afterwards is not reached by that client
    await db.listen()
    expect(db.connections).toBe(0)
  })

  test('ten callers are each refused and none wakes it', async () => {
    const { api, gateway, client } = await setup()
    api.clusters.set(DB, asleep(false))
    const clients = Array.from({ length: 10 }, () => client())
    await Promise.all(clients.map((c) => c.isClosed()))
    expect(api.count('wake')).toBe(0)
    expect(wakes(gateway, 'refused')).toBe(10)
  })

  test('asleep by the condition alone (the mark absent) is asleep too, and declared or not decides the same way', async () => {
    const { api, gateway, client } = await setup()
    api.clusters.set(DB, { metadata: { annotations: {} }, status: { conditions: [{ type: 'cnpg.io/hibernation', status: 'True' }] } })
    const c = client()
    await c.isClosed()
    expect(api.count('wake')).toBe(0)
    expect(wakes(gateway, 'refused')).toBe(1)
  })

  test('the phase alone never says asleep: a Cluster that reads healthy with no mark and no condition is not woken', async () => {
    const { api, client } = await setup({ awakeHoldMs: 200 })
    api.clusters.set(DB, { metadata: { annotations: {} }, status: { phase: 'Cluster in healthy state' } } as ClusterRow)
    const c = client()
    await c.isClosed()
    expect(api.count('wake')).toBe(0)
  })
})

describe('a database that is not asleep and refuses: held for a short limit of its own, then closed', () => {
  test('a server that starts within the limit is reached: the caller is held, nothing is woken, and it is a hold, not a wake', async () => {
    const { api, db, gateway, client } = await setup()
    api.clusters.set(DB, awake())
    setTimeout(() => void db.listen(), 250)
    const c = client()
    c.write('hello')
    await sleep(100)
    expect(c.closed).toBe(false)
    await c.hears(5)
    expect(api.count('wake')).toBe(0)
    expect(holds(gateway, 'reached')).toBe(1)
    expect(holds(gateway, 'gave_up')).toBe(0)
    expect(wakes(gateway, 'woken') + wakes(gateway, 'timed_out') + wakes(gateway, 'refused')).toBe(0)
    expect(seconds(gateway, 'count')).toBe(0)
    expect(seconds(gateway, 'sum')).toBe(0)
  })

  test('a server that never answers closes the caller at the awake limit, not the wake limit, and counts a hold that gave up, no wake', async () => {
    const { api, gateway, client } = await setup({ awakeHoldMs: 300, holdLimitMs: 5000 })
    api.clusters.set(DB, awake())
    const started = Date.now()
    const c = client()
    c.write('x')
    await c.isClosed()
    const waited = Date.now() - started
    expect(waited).toBeGreaterThanOrEqual(280)
    expect(waited).toBeLessThan(2000)
    expect(api.count('wake')).toBe(0)
    expect(holds(gateway, 'gave_up')).toBe(1)
    expect(holds(gateway, 'reached')).toBe(0)
    expect(wakes(gateway, 'timed_out')).toBe(0)
  })

  test('the limit is each caller`s own: one that arrives later is held its whole limit, and each is counted', async () => {
    const { api, gateway, client } = await setup({ awakeHoldMs: 400 })
    api.clusters.set(DB, awake())
    const first = client()
    first.write('a')
    await sleep(250)
    const second = client()
    second.write('b')
    await first.isClosed()
    await sleep(100)
    // the first is gone at its limit; the second has had 150 ms of its own and is still held
    expect(second.closed).toBe(false)
    await second.isClosed()
    expect(holds(gateway, 'gave_up')).toBe(2)
    expect(api.count('wake')).toBe(0)
  })

  test('a route whose Cluster does not exist closes the client', async () => {
    const { client } = await setup()
    const c = client()
    await c.isClosed()
  })

  test('a Cluster that cannot be read wakes nothing and is counted as an API failure; the caller is held as for a database that is not asleep, and closed at that limit when nothing answers', async () => {
    const { api, gateway, client } = await setup({ awakeHoldMs: 300 })
    api.clusters.set(DB, 'throw')
    const c = client()
    await c.isClosed()
    expect(api.count('wake')).toBe(0)
    expect(sample(gateway, 'pg_gateway_api_errors_total', '')).toBe(1)
    expect(holds(gateway, 'gave_up')).toBe(1)
  })

  test('a caller of an awake database whose first dial was slow and whose Cluster cannot be read is served by the hold, not closed (the API is down and the database takes longer than the short first dial)', async () => {
    const { api, db, gateway, client } = await setup({ firstDialMs: 80 })
    api.clusters.set(DB, 'throw')
    setTimeout(() => void db.listen(), 200)
    const c = client()
    c.write('still served')
    expect((await c.hears(12)).toString()).toBe('still served')
    expect(api.count('wake')).toBe(0)
    expect(holds(gateway, 'reached')).toBe(1)
    expect(sample(gateway, 'pg_gateway_api_errors_total', '')).toBe(1)
  })

  test('a wake the gateway began keeps the wake limit however short the awake limit is, and is counted as a wake and not as a hold', async () => {
    const { api, db, gateway, client } = await setup({ awakeHoldMs: 100 })
    api.clusters.set(DB, asleep(true))
    api.onWake = () => void sleep(500).then(() => db.listen())
    const c = client()
    c.write('slept')
    await c.hears(5)
    expect(wakes(gateway, 'woken')).toBe(1)
    expect(holds(gateway, 'reached') + holds(gateway, 'gave_up')).toBe(0)
  })
})

describe('the routes are the Services, read while it runs', () => {
  test('a Service added is served without a restart, and one removed stops being listened on while its open sessions run on', async () => {
    const { api, db, gateway, port, client } = await setup({}, false)
    await db.listen()
    expect(gateway.ports()).toEqual([])
    const before = new Client(port)
    cleanups.push(() => before.destroy())
    await before.until(() => before.errored || before.closed)
    api.services = [route('orders', port)]
    await gateway.refresh()
    expect(gateway.ports()).toEqual([port])
    const c = client()
    c.write('served')
    await c.hears(6)
    // removed: the next connection is refused, the open one still works
    api.services = []
    await gateway.refresh()
    expect(gateway.ports()).toEqual([])
    const late = new Client(port)
    cleanups.push(() => late.destroy())
    await late.until(() => late.errored || late.closed)
    expect(late.length).toBe(0)
    c.write('still')
    await c.hears(11)
    expect(c.received.toString()).toBe('servedstill')
  })

  test('a route that is removed closes the callers still waiting on it at once, not at their deadline', async () => {
    const { api, gateway, client } = await setup({ holdLimitMs: 30_000 })
    api.clusters.set(DB, asleep(true))
    const waiting = client()
    waiting.write('x')
    await sleep(100)
    expect(waiting.closed).toBe(false)
    api.services = []
    await gateway.refresh()
    const removed = Date.now()
    await waiting.isClosed(2000)
    expect(Date.now() - removed).toBeLessThan(1500)
  })

  test('a fault that goes on is said once, and again only when it changes or has come back; the count still counts every time', async () => {
    const lines: string[] = []
    const { api, db, gateway, port } = await setup({ log: (line) => lines.push(line) })
    await db.listen()
    api.failServices = true
    for (let i = 0; i < 4; i++) await gateway.refresh()
    expect(lines.filter((l) => l.includes('listing the Services failed'))).toHaveLength(1)
    expect(sample(gateway, 'pg_gateway_api_errors_total', '')).toBe(4)
    api.failServices = false
    await gateway.refresh()
    await gateway.refresh()
    expect(lines.filter((l) => l.includes('works again'))).toHaveLength(1)
    api.failServices = true
    await gateway.refresh()
    expect(lines.filter((l) => l.includes('listing the Services failed'))).toHaveLength(2)
    api.failServices = false
    // a port someone else holds: said once however often the Services are read, and the route is made when the port is free
    const other = await freePort()
    const blocker = createServer()
    await new Promise<void>((resolve) => blocker.listen(other, '127.0.0.1', resolve))
    cleanups.push(() => void blocker.close())
    api.services = [route('orders', port), route('held', other, 'apps/held')]
    for (let i = 0; i < 4; i++) await gateway.refresh()
    expect(lines.filter((l) => l.includes(`cannot listen on ${other}`))).toHaveLength(1)
    expect(gateway.ports()).toEqual([port])
    await new Promise<void>((resolve) => blocker.close(() => resolve()))
    await gateway.refresh()
    expect(gateway.ports().sort((a, b) => a - b)).toEqual([port, other].sort((a, b) => a - b))
  })

  test('start reads the Services at once and again every refresh interval', async () => {
    const { api, db, gateway, port, client } = await setup({ refreshMs: 20 }, false)
    await db.listen()
    gateway.start()
    await sleep(60)
    api.services = [route('orders', port)]
    await sleep(120)
    expect(gateway.ports()).toEqual([port])
    const c = client()
    c.write('hi')
    await c.hears(2)
    expect(api.count('listServices')).toBeGreaterThan(3)
  })

  test('a Service that is not a route, one with a malformed route, one with a port outside the ranges and a second on a taken port are not listened on', async () => {
    const port = await freePort()
    const other = await freePort()
    const { api, gateway } = await setup({ names: { ...names, portRanges: [{ from: port, to: port }] } }, false)
    api.services = [
      { metadata: { name: 'metrics' }, spec: { ports: [{ port: 9090, targetPort: 9090 }] } },
      route('a-bad-route', other, 'no-slash'),
      route('b-outside', other),
      route('c-first', port, 'apps/first'),
      route('d-second', port, 'apps/second'),
    ]
    await gateway.refresh()
    expect(gateway.ports()).toEqual([port])
    expect(gateway.metrics()).toContain('database="apps/first"')
    expect(gateway.metrics()).not.toContain('database="apps/second"')
  })

  test('a failed read of the Services keeps the routes it has, and says so in the count', async () => {
    const { api, db, gateway, port, client } = await setup()
    await db.listen()
    api.failServices = true
    await gateway.refresh()
    expect(gateway.ports()).toEqual([port])
    expect(sample(gateway, 'pg_gateway_api_errors_total', '')).toBe(1)
    const c = client()
    c.write('ok')
    await c.hears(2)
  })

  test('a route that moves to another database sends its next connection there', async () => {
    const { api, db, gateway, port, client, seen } = await setup({}, false)
    await db.listen()
    api.services = [route('orders', port, 'apps/one')]
    await gateway.refresh()
    const a = client()
    a.write('1')
    await a.hears(1)
    api.services = [route('orders', port, 'apps/two')]
    await gateway.refresh()
    const b = client()
    b.write('2')
    await b.hears(1)
    expect(seen).toEqual(['apps/one', 'apps/two'])
  })

  test('a database whose route is gone and whose sessions have ended leaves the metrics; every series of a live route is there at zero from the start', async () => {
    const { api, gateway } = await setup()
    expect(sample(gateway, 'pg_gateway_connections_total')).toBe(0)
    expect(sample(gateway, 'pg_gateway_sessions_open')).toBe(0)
    for (const r of ['woken', 'timed_out', 'refused']) expect(wakes(gateway, r)).toBe(0)
    expect(seconds(gateway, 'count')).toBe(0)
    api.services = []
    await gateway.refresh()
    expect(gateway.metrics()).not.toContain('database="')
  })
})

describe('a caller handed over by the front door, inside the process', () => {
  const SSL_REQUEST = Buffer.from([0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f])
  // The door's own side: a listener whose accepted sockets it hands to the gateway, as the door does after it has answered `S` and read the ClientHello.
  const door = async (adopt: (socket: import('node:net').Socket) => boolean, after: Buffer) => {
    const server = createServer((socket) => {
      socket.on('error', () => {})
      if (!adopt(socket)) socket.destroy()
    })
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
    cleanups.push(() => void server.close())
    return { port: (server.address() as { port: number }).port, after }
  }

  test('the database is sent the SSLRequest, its `S` is not passed on, the ClientHello follows it, and then the bytes pass both ways', async () => {
    const { db, gateway, port } = await setup()
    const heard: Buffer[] = []
    // a database that takes TLS: it answers the SSLRequest with S, and only then reads on; what follows it is echoed back
    await db.listen((socket) => {
      socket.once('data', (d) => {
        heard.push(Buffer.from(d))
        socket.write('S')
        socket.on('data', (more) => {
          heard.push(Buffer.from(more))
          socket.write(more)
        })
      })
    })
    const hello = Buffer.from('CLIENTHELLO')
    const d = await door((socket) => gateway.adopt(port, socket, { request: SSL_REQUEST, after: hello }), hello)
    const c = new Client(d.port)
    cleanups.push(() => c.destroy())
    await c.connected()
    // the door has told the caller `S` itself, so the first thing it hears is the database's echo of its ClientHello, and nothing before it
    expect((await c.hears(hello.length)).toString()).toBe('CLIENTHELLO')
    c.write('more bytes')
    expect((await c.hears(hello.length + 10)).toString()).toBe('CLIENTHELLOmore bytes')
    expect(heard[0]!.equals(SSL_REQUEST)).toBe(true)
    expect(Buffer.concat(heard.slice(1)).toString()).toBe('CLIENTHELLOmore bytes')
    expect(sample(gateway, 'pg_gateway_sessions_open')).toBe(1)
  })

  test('a database that does not take TLS ends the caller, as the door did when it read the answer itself', async () => {
    const { db, gateway, port } = await setup()
    await db.listen((socket) => socket.once('data', () => socket.write('N')))
    const d = await door((socket) => gateway.adopt(port, socket, { request: SSL_REQUEST, after: Buffer.from('CLIENTHELLO') }), Buffer.alloc(0))
    const c = new Client(d.port)
    cleanups.push(() => c.destroy())
    await c.isClosed()
    expect(c.length).toBe(0)
  })

  test('a port with no route is not taken: the caller stays the door\'s', async () => {
    const { gateway, client } = await setup()
    const c = client()
    await c.connected()
    const fake = {} as import('node:net').Socket
    expect(gateway.adopt(1, fake, { request: SSL_REQUEST, after: Buffer.alloc(0) })).toBe(false)
  })

  test('a database asleep is woken for a handed-over caller, which is then passed as any other', async () => {
    const { api, db, gateway, port } = await setup()
    api.clusters.set(DB, asleep(true))
    api.onWake = () => void sleep(200).then(() => db.listen((socket) => socket.once('data', () => (socket.write('S'), socket.pipe(socket)))))
    const hello = Buffer.from('CLIENTHELLO')
    const d = await door((socket) => gateway.adopt(port, socket, { request: SSL_REQUEST, after: hello }), hello)
    const c = new Client(d.port)
    cleanups.push(() => c.destroy())
    expect((await c.hears(hello.length, 10_000)).toString()).toBe('CLIENTHELLO')
    expect(wakes(gateway, 'woken')).toBe(1)
  })

  // A handed-over caller waits for the database's answer to the SSLRequest with the pair already counted: whatever ends before the answer must return the count to 0 and close the
  // database's socket. The database here takes the SSLRequest and does not answer.
  const silent = async (db: Awaited<ReturnType<typeof setup>>['db'], sockets: import('node:net').Socket[]) => {
    await db.listen((socket) => {
      sockets.push(socket)
      socket.on('data', () => {})
    })
  }
  const handed = async (gateway: Awaited<ReturnType<typeof setup>>['gateway'], port: number) => {
    const d = await door((socket) => gateway.adopt(port, socket, { request: SSL_REQUEST, after: Buffer.from('CLIENTHELLO') }), Buffer.alloc(0))
    const c = new Client(d.port)
    cleanups.push(() => c.destroy())
    await c.connected()
    c.write('x')
    return c
  }

  test('a caller that resets before the database has answered ends the pair: no session stays open and the database\'s socket is closed', async () => {
    const { db, gateway, port } = await setup({ closeGraceMs: 300 })
    const upstream: import('node:net').Socket[] = []
    await silent(db, upstream)
    const c = await handed(gateway, port)
    await until(() => upstream.length === 1 && sample(gateway, 'pg_gateway_sessions_open') === 1)
    c.socket.resetAndDestroy()
    await until(() => sample(gateway, 'pg_gateway_sessions_open') === 0 && upstream.every((s) => s.destroyed), 4000)
    expect(sample(gateway, 'pg_gateway_sessions_open')).toBe(0)
    expect(gateway.open()).toEqual([])
    expect(upstream.every((s) => s.destroyed)).toBe(true)
  })

  test('a caller that half-closes before the database has answered ends the pair as well', async () => {
    const { db, gateway, port } = await setup({ closeGraceMs: 300 })
    const upstream: import('node:net').Socket[] = []
    await silent(db, upstream)
    const c = await handed(gateway, port)
    await until(() => upstream.length === 1 && sample(gateway, 'pg_gateway_sessions_open') === 1)
    c.socket.end()
    await until(() => sample(gateway, 'pg_gateway_sessions_open') === 0 && upstream.every((s) => s.destroyed), 4000)
    expect(sample(gateway, 'pg_gateway_sessions_open')).toBe(0)
    expect(gateway.open()).toEqual([])
    expect(upstream.every((s) => s.destroyed)).toBe(true)
  })

  test('a database that dies before it has answered ends the caller, tells the door, and leaves no session open', async () => {
    const { db, gateway, port } = await setup({ closeGraceMs: 300 })
    const upstream: import('node:net').Socket[] = []
    await silent(db, upstream)
    let refused = 0
    const d = await door((socket) => gateway.adopt(port, socket, { request: SSL_REQUEST, after: Buffer.from('CLIENTHELLO'), refused: () => void refused++ }), Buffer.alloc(0))
    const c = new Client(d.port)
    cleanups.push(() => c.destroy())
    await c.connected()
    c.write('x')
    await until(() => upstream.length === 1 && sample(gateway, 'pg_gateway_sessions_open') === 1)
    upstream[0]!.destroy()
    await until(() => sample(gateway, 'pg_gateway_sessions_open') === 0 && c.over, 4000)
    expect(sample(gateway, 'pg_gateway_sessions_open')).toBe(0)
    expect(gateway.open()).toEqual([])
    expect(c.over).toBe(true)
    expect(refused).toBe(1)
  })

  test('a database that never answers the SSLRequest is given up on at the limit: both sides closed, no session left, the door told once', async () => {
    const { db, gateway, port } = await setup({ answerMs: 200, closeGraceMs: 300 })
    const upstream: import('node:net').Socket[] = []
    await silent(db, upstream)
    let refused = 0
    const d = await door((socket) => gateway.adopt(port, socket, { request: SSL_REQUEST, after: Buffer.from('CLIENTHELLO'), refused: () => void refused++ }), Buffer.alloc(0))
    const c = new Client(d.port)
    cleanups.push(() => c.destroy())
    await c.connected()
    c.write('x')
    await until(() => upstream.length === 1 && sample(gateway, 'pg_gateway_sessions_open') === 1)
    await sleep(100)
    expect(sample(gateway, 'pg_gateway_sessions_open')).toBe(1)
    await until(() => sample(gateway, 'pg_gateway_sessions_open') === 0 && upstream.every((s) => s.destroyed) && c.over, 3000)
    expect(sample(gateway, 'pg_gateway_sessions_open')).toBe(0)
    expect(upstream.every((s) => s.destroyed)).toBe(true)
    expect(c.over).toBe(true)
    expect(refused).toBe(1)
  })

  test('a database that answers in time is not cut at the limit, and the door is not told', async () => {
    const { db, gateway, port } = await setup({ answerMs: 300 })
    await db.listen((socket) => socket.once('data', () => (socket.write('S'), socket.pipe(socket))))
    let refused = 0
    const d = await door((socket) => gateway.adopt(port, socket, { request: SSL_REQUEST, after: Buffer.from('HI'), refused: () => void refused++ }), Buffer.alloc(0))
    const c = new Client(d.port)
    cleanups.push(() => c.destroy())
    expect((await c.hears(2)).toString()).toBe('HI')
    await sleep(500)
    expect(sample(gateway, 'pg_gateway_sessions_open')).toBe(1)
    expect(refused).toBe(0)
  })

  test('a database that does not take TLS tells the door', async () => {
    const { db, gateway, port } = await setup()
    await db.listen((socket) => socket.once('data', () => socket.write('N')))
    let refused = 0
    const d = await door((socket) => gateway.adopt(port, socket, { request: SSL_REQUEST, after: Buffer.from('CLIENTHELLO'), refused: () => void refused++ }), Buffer.alloc(0))
    const c = new Client(d.port)
    cleanups.push(() => c.destroy())
    await c.isClosed()
    expect(refused).toBe(1)
  })

  test('a caller that leaves before the database has answered is not told to the door as refused', async () => {
    const { db, gateway, port } = await setup({ closeGraceMs: 300 })
    const upstream: import('node:net').Socket[] = []
    await silent(db, upstream)
    let refused = 0
    const d = await door((socket) => gateway.adopt(port, socket, { request: SSL_REQUEST, after: Buffer.from('CLIENTHELLO'), refused: () => void refused++ }), Buffer.alloc(0))
    const c = new Client(d.port)
    cleanups.push(() => c.destroy())
    await c.connected()
    c.write('x')
    await until(() => upstream.length === 1 && sample(gateway, 'pg_gateway_sessions_open') === 1)
    c.destroy()
    await until(() => sample(gateway, 'pg_gateway_sessions_open') === 0 && upstream.every((s) => s.destroyed), 4000)
    expect(refused).toBe(0)
  })

  test('a caller closed because the wake ran out its limit is told to the door as refused, once', async () => {
    const { api, gateway, port } = await setup({ holdLimitMs: 300 })
    api.clusters.set(DB, asleep(true))
    let refused = 0
    const d = await door((socket) => gateway.adopt(port, socket, { request: SSL_REQUEST, after: Buffer.from('CLIENTHELLO'), refused: () => void refused++ }), Buffer.alloc(0))
    const c = new Client(d.port)
    cleanups.push(() => c.destroy())
    await c.connected()
    c.write('x')
    await c.isClosed()
    expect(wakes(gateway, 'timed_out')).toBe(1)
    expect(refused).toBe(1)
  })

  test('a caller already gone when it is handed over is not taken up: no connection to the database, none counted', async () => {
    const { db, gateway, port } = await setup()
    await db.listen()
    const gone = new Promise<import('node:net').Socket>((resolve) => {
      const server = createServer((socket) => {
        socket.on('error', () => {})
        socket.destroy()
        setTimeout(() => resolve(socket), 20)
      })
      server.listen(0, '127.0.0.1', () => {
        const c = new Client((server.address() as { port: number }).port)
        cleanups.push(() => c.destroy(), () => void server.close())
      })
    })
    const socket = await gone
    expect(socket.destroyed).toBe(true)
    expect(gateway.adopt(port, socket, { request: SSL_REQUEST, after: Buffer.alloc(0) })).toBe(true)
    await sleep(100)
    expect(db.connections).toBe(0)
    expect(sample(gateway, 'pg_gateway_connections_total')).toBe(0)
    expect(sample(gateway, 'pg_gateway_sessions_open')).toBe(0)
  })

  test('what a caller sends while the database has not yet answered the SSLRequest is kept and goes after the ClientHello', async () => {
    const { db, gateway, port } = await setup()
    const heard: Buffer[] = []
    await db.listen((socket) => {
      socket.once('data', () => {
        // the answer comes late: the caller sends again in the meantime
        setTimeout(() => {
          socket.write('S')
          socket.on('data', (more) => heard.push(Buffer.from(more)))
        }, 200)
      })
    })
    const d = await door((socket) => gateway.adopt(port, socket, { request: SSL_REQUEST, after: Buffer.from('CLIENTHELLO') }), Buffer.alloc(0))
    const c = new Client(d.port)
    cleanups.push(() => c.destroy())
    await c.connected()
    c.write('A')
    await sleep(100)
    c.write('B')
    await until(() => Buffer.concat(heard).length >= 13, 3000)
    expect(Buffer.concat(heard).toString()).toBe('CLIENTHELLOAB')
  })
})
