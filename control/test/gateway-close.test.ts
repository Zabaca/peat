import { afterEach, describe, expect, test } from 'bun:test'
import { execFileSync } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { readFileSync } from 'node:fs'
import { type Server, type Socket, connect, createServer } from 'node:net'
import type { Options } from '../src/gateway/gateway'
import { Client, MiB, cleanup, cleanups, sample, setup, sha, sleep, until } from './gateway-harness'

afterEach(cleanup)

// Which end closes first. The end of a TCP connection that sends the first FIN keeps it in TIME_WAIT, and on the gateway's side that holds one of its local ports toward the database for a
// minute: a few hundred new connections a second to one compute ran them out. So a database whose caller has gone is given time to close first. The stand-in database here closes as Postgres
// does, by itself, when it is told the session is over (`BYE` stands for the Terminate message, which the gateway cannot read: it is inside the caller's TLS).

const sessions = (gateway: { metrics(): string }) => sample(gateway, 'pg_gateway_sessions_open')
/** The gateway has closed every connection it dialled. */
const gone = (dialled: Socket[]) => dialled.every((s) => s.destroyed)

/** A database on its own port that, unlike `StandIn`, does not close its side just because the gateway closed (`allowHalfOpen`): what it closes, it closes itself. */
async function database(serve: (socket: Socket) => void, over: Partial<Options> = {}) {
  const accepted: Socket[] = []
  const server: Server = createServer({ allowHalfOpen: true }, (socket) => {
    accepted.push(socket)
    socket.on('error', () => {})
    serve(socket)
  })
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  const port = (server.address() as { port: number }).port
  const dialled: Socket[] = []
  const made = await setup({
    target: () => ({ host: '127.0.0.1', port }),
    connect: (target) => {
      const socket = connect(target)
      dialled.push(socket)
      return socket
    },
    ...over,
  })
  cleanups.push(() => {
    for (const s of accepted) s.destroy()
    server.close()
  })
  return { ...made, dbPort: port, accepted, dialled }
}

/** Echoes, and on `BYE` says two last words and closes a moment later, as a backend may (an error, its TLS close, and the FIN only when the process exits). `toldFirst` is whether the gateway's FIN had arrived by then. */
const polite = (toldFirst: boolean[]) => (socket: Socket) => {
  socket.on('data', (chunk: Buffer) => {
    if (!chunk.includes('BYE')) return void socket.write(chunk)
    setTimeout(() => socket.write('good'), 30)
    setTimeout(() => socket.write('bye'), 60)
    setTimeout(() => {
      toldFirst.push(socket.readableEnded)
      socket.end()
    }, 90)
  })
}

/**
 * The sockets of this machine in TIME_WAIT whose own end (`local`) or other end (`remote`) is `port`: the kernel's table. It holds them for a minute, so a port the system gives a test may
 * have some already, from a test before it: a count is taken before the first caller and taken from the one at the end.
 */
function timeWaits(port: number): { local: number; remote: number } {
  const found = { local: 0, remote: 0 }
  if (process.platform === 'linux') {
    const hex = port.toString(16).toUpperCase().padStart(4, '0')
    for (const file of ['/proc/net/tcp', '/proc/net/tcp6']) {
      for (const line of readFileSync(file, 'utf8').split('\n').slice(1)) {
        const [, local, remote, state] = line.trim().split(/\s+/)
        if (state !== '06') continue
        if (local?.endsWith(`:${hex}`)) found.local++
        if (remote?.endsWith(`:${hex}`)) found.remote++
      }
    }
  } else {
    for (const line of execFileSync('netstat', ['-an', '-p', 'tcp']).toString().split('\n')) {
      const [, , , local, remote, state] = line.trim().split(/\s+/)
      if (state !== 'TIME_WAIT') continue
      if (local?.endsWith(`.${port}`)) found.local++
      if (remote?.endsWith(`.${port}`)) found.remote++
    }
  }
  return found
}

describe('a caller that goes leaves the database to close first', () => {
  const leaves: [string, (c: Client) => void][] = [
    ['ends its side', (c) => c.socket.end()],
    ['closes', (c) => c.destroy()],
    ['resets', (c) => c.socket.resetAndDestroy()],
  ]
  for (const [how, leave] of leaves) {
    test(`a caller that says it is done and ${how}: the database closes before the gateway's FIN reaches it, and the connection to it is gone as soon as it has`, async () => {
      const toldFirst: boolean[] = []
      const { gateway, client, dialled } = await database(polite(toldFirst), { computeCloseMs: 3000, closeGraceMs: 5000 })
      const c = client()
      c.write('q')
      await c.hears(1)
      c.write('BYE')
      await sleep(20)
      leave(c)
      await until(() => toldFirst.length === 1 && gone(dialled), 1500)
      expect(toldFirst).toEqual([false])
      expect(gone(dialled)).toBe(true)
      expect(sessions(gateway)).toBe(0)
    })
  }

  test.skipIf(process.platform !== 'linux' && process.platform !== 'darwin')('after many callers have come and gone, the TIME_WAIT sockets are the database\'s: the gateway holds no local port toward it', async () => {
    const CALLERS = 40
    const toldFirst: boolean[] = []
    // the stand-in takes 90 ms to close, so the wait is given room for a loaded machine, and all forty leave at once, so each is given a place
    const { client, dbPort, dialled } = await database(polite(toldFirst), { computeCloseMs: 2000, computeCloseLimit: CALLERS })
    const before = timeWaits(dbPort)
    await Promise.all(
      Array.from({ length: CALLERS }, async () => {
        const c = client()
        c.write('q')
        await c.hears(1)
        c.write('BYE')
        c.socket.end()
      }),
    )
    await until(() => toldFirst.length === CALLERS && gone(dialled), 5000)
    await sleep(100)
    const found = timeWaits(dbPort)
    // `remote` is the database's port: the gateway's end. `local`: the database's end.
    expect(found.remote - before.remote).toBeLessThanOrEqual(0)
    expect(found.local).toBeGreaterThanOrEqual(CALLERS)
  })

  test('a caller that goes without saying so: its session is not counted from then on, and the database is told after `computeCloseMs`, not before', async () => {
    let told: number | undefined
    const { gateway, client, dialled } = await database(
      (socket) => {
        socket.on('data', (d) => socket.write(d))
        socket.on('end', () => {
          told = Date.now()
          socket.end()
        })
      },
      { computeCloseMs: 400, closeGraceMs: 3000 },
    )
    const c = client()
    c.write('q')
    await c.hears(1)
    const left = Date.now()
    c.destroy()
    await until(() => sessions(gateway) === 0, 300)
    expect(sessions(gateway)).toBe(0)
    expect(told).toBeUndefined()
    await until(() => told !== undefined && gone(dialled), 2000)
    expect(told! - left).toBeGreaterThanOrEqual(350)
    expect(told! - left).toBeLessThan(1500)
  })

  test('the wait is short unless set: a dead caller\'s backend holds a connection slot until the database is told', async () => {
    let told: number | undefined
    const { client } = await database((socket) => {
      socket.on('data', (d) => socket.write(d))
      socket.on('end', () => (told = Date.now()))
    })
    const c = client()
    c.write('q')
    await c.hears(1)
    const left = Date.now()
    c.destroy()
    await until(() => told !== undefined, 3000)
    expect(told! - left).toBeGreaterThanOrEqual(80)
    expect(told! - left).toBeLessThan(500)
  })

  test('a database that never closes: told after `computeCloseMs`, and no socket is left within the grace limit', async () => {
    let told: number | undefined
    const { gateway, client, dialled } = await database(
      (socket) => {
        socket.on('data', (d) => socket.write(d))
        socket.on('end', () => (told = Date.now()))
      },
      { computeCloseMs: 300, closeGraceMs: 900 },
    )
    const c = client()
    c.write('q')
    await c.hears(1)
    const left = Date.now()
    c.socket.end()
    await sleep(150)
    // not told yet
    expect(told).toBeUndefined()
    expect(gone(dialled)).toBe(false)
    await until(() => told !== undefined && gone(dialled), 2000)
    expect(told! - left).toBeGreaterThanOrEqual(250)
    expect(sessions(gateway)).toBe(0)
    expect(Date.now() - left).toBeLessThan(2000)
    expect(dialled.map((s) => s.destroyed)).toEqual([true])
  })

  test('a caller that sends a great deal and goes: every byte reaches a database that is slow to read, and then the end', async () => {
    const sent = randomBytes(16 * MiB)
    const got: Buffer[] = []
    let done = false
    const { client } = await database(
      (socket) => {
        // listened to before it is paused: under Bun what arrives while nothing listens is lost
        socket.on('data', (d: Buffer) => got.push(d))
        socket.on('end', () => {
          done = true
          socket.end()
        })
        socket.pause()
        setTimeout(() => socket.resume(), 600)
      },
      { computeCloseMs: 200, closeGraceMs: 5000 },
    )
    const c = client()
    c.socket.end(sent)
    await until(() => done, 8000)
    const all = Buffer.concat(got)
    expect(all.length).toBe(sent.length)
    expect(sha(all)).toBe(sha(sent))
  }, 15_000)

  test('a database\'s close is seen although its side was not being read when the caller went', async () => {
    const toldFirst: boolean[] = []
    const { client, dialled } = await database(polite(toldFirst), { computeCloseMs: 3000, closeGraceMs: 5000 })
    const c = client()
    c.write('q')
    await c.hears(1)
    // as when the caller was slow to take what it was sent: the gateway has stopped reading the database
    dialled[0]!.pause()
    c.write('BYE')
    await sleep(20)
    c.socket.end()
    await until(() => toldFirst.length === 1 && gone(dialled), 1500)
    expect(toldFirst).toEqual([false])
    expect(gone(dialled)).toBe(true)
  })

  test('a database that has not answered the SSLRequest has nothing to close over: it is ended at once when its caller goes', async () => {
    let told = false
    const { gateway, port, accepted } = await database(
      (socket) => {
        socket.on('data', () => {})
        socket.on('end', () => (told = true))
      },
      { computeCloseMs: 3000, closeGraceMs: 5000 },
    )
    // the front door's side of a hand-over: it has answered `S` and read the ClientHello
    const door = createServer((socket) => {
      socket.on('error', () => {})
      gateway.adopt(port, socket, { request: Buffer.from([0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f]), after: Buffer.from('CLIENTHELLO') })
    })
    await new Promise<void>((resolve) => door.listen(0, '127.0.0.1', resolve))
    cleanups.push(() => void door.close())
    const c = new Client((door.address() as { port: number }).port)
    cleanups.push(() => c.destroy())
    await c.connected()
    await until(() => accepted.length === 1 && sessions(gateway) === 1)
    c.destroy()
    await until(() => told, 1000)
    expect(told).toBe(true)
    expect(sessions(gateway)).toBe(0)
  })

  test('a database in the middle of a result is not read without limit for a caller that has gone', async () => {
    const chunk = Buffer.alloc(64 * 1024, 'x')
    const { gateway, client, dialled } = await database(
      (socket) => {
        const pump = () => {
          while (!socket.destroyed && !socket.writableEnded) if (!socket.write(chunk)) return void socket.once('drain', pump)
        }
        socket.once('data', pump)
      },
      { computeCloseMs: 200, closeGraceMs: 800 },
    )
    const c = client()
    await c.connected()
    c.write('read it all')
    await c.hears(1)
    c.socket.pause()
    await sleep(200)
    const before = dialled[0]!.bytesRead
    c.socket.resetAndDestroy()
    await until(() => gone(dialled), 3000)
    expect(gone(dialled)).toBe(true)
    expect(sessions(gateway)).toBe(0)
    expect(dialled[0]!.bytesRead - before).toBeLessThan(32 * MiB)
  })
})

// Each connection that is given time to close keeps its backend, and so one of its compute's connection slots, until it has closed or the time is up. Callers that vanish with no Terminate
// are never closed over, so only so many of a compute's connections are given the time at once.
describe('only so many of a compute\'s connections are given the time at once', () => {
  /** A database that never closes by itself, and notes when the gateway's FIN reached it. */
  const deaf = (told: number[]) => (socket: Socket) => {
    socket.on('data', (d) => socket.write(d))
    socket.on('end', () => told.push(Date.now()))
  }
  /** `n` callers, each through to the database. */
  const through = async (make: () => Client, n: number) =>
    Promise.all(
      Array.from({ length: n }, async () => {
        const c = make()
        c.write('q')
        await c.hears(1)
        return c
      }),
    )

  test('callers that all vanish at once: ten wait, the database is told of the rest at once', async () => {
    const told: number[] = []
    const { gateway, client, dialled } = await database(deaf(told), { computeCloseMs: 900, closeGraceMs: 3000 })
    const callers = await through(client, 30)
    const left = Date.now()
    for (const c of callers) c.destroy()
    await sleep(350)
    expect(told.length).toBe(20)
    expect(sessions(gateway)).toBe(0)
    await until(() => told.length === 30 && gone(dialled), 2000)
    expect(told.length).toBe(30)
    expect(told.filter((at) => at - left >= 800).length).toBe(10)
  })

  test('a place is free as soon as the database has closed: callers one after another are all closed over', async () => {
    const toldFirst: boolean[] = []
    const { client, dialled } = await database(polite(toldFirst), { computeCloseMs: 3000, computeCloseLimit: 2, closeGraceMs: 5000 })
    for (let i = 1; i <= 8; i++) {
      const c = client()
      c.write('q')
      await c.hears(1)
      c.write('BYE')
      c.socket.end()
      await until(() => toldFirst.length === i && gone(dialled), 1500)
    }
    expect(toldFirst).toEqual(Array(8).fill(false))
  })

  test('a place is free when its time is up, for a database that never closes', async () => {
    const told: number[] = []
    const { client } = await database(deaf(told), { computeCloseMs: 100, computeCloseLimit: 1 })
    for (let i = 1; i <= 4; i++) {
      const c = client()
      c.write('q')
      await c.hears(1)
      const left = Date.now()
      c.destroy()
      await until(() => told.length === i, 1000)
      expect(told[i - 1]! - left).toBeGreaterThanOrEqual(80)
    }
  })

  test('a place is free when its time is up, though the connection to the database has not closed', async () => {
    const endedAt: number[] = []
    // a connection the gateway ends and that then does not close, as one with bytes still to send would not
    const { client } = await database(deaf([]), {
      computeCloseMs: 100,
      computeCloseLimit: 1,
      closeGraceMs: 3000,
      connect: (target) => {
        const socket = connect(target)
        socket.end = () => (endedAt.push(Date.now()), socket)
        cleanups.push(() => void socket.destroy())
        return socket
      },
    })
    for (let i = 1; i <= 3; i++) {
      const c = client()
      c.write('q')
      await c.hears(1)
      const left = Date.now()
      c.destroy()
      await until(() => endedAt.length === i, 1000)
      // it got a place: it was not ended at once
      expect(endedAt[i - 1]! - left).toBeGreaterThanOrEqual(80)
    }
  })

  test('the limit can change while the gateway runs', async () => {
    const told: number[] = []
    let limit = 1
    const { client, dialled } = await database(deaf(told), { computeCloseMs: 700, computeCloseLimit: () => limit, closeGraceMs: 3000 })
    const toldAtOnce = async () => {
      const before = told.length
      const callers = await through(client, 4)
      for (const c of callers) c.destroy()
      await sleep(250)
      const atOnce = told.length - before
      await until(() => told.length === before + 4 && gone(dialled), 2000)
      return atOnce
    }
    expect(await toldAtOnce()).toBe(3)
    limit = 4
    expect(await toldAtOnce()).toBe(0)
  })

  test('the callers of the front door and of the route\'s listener (the pooler\'s way in) share the places', async () => {
    const told: number[] = []
    const { gateway, port, client, dialled } = await database(deaf(told), { computeCloseMs: 900, computeCloseLimit: 2, closeGraceMs: 3000 })
    const door = createServer((socket) => {
      socket.on('error', () => {})
      gateway.adopt(port, socket, { request: Buffer.from([0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f]), after: Buffer.from('CLIENTHELLO') })
    })
    await new Promise<void>((resolve) => door.listen(0, '127.0.0.1', resolve))
    cleanups.push(() => void door.close())
    // the stand-in echoes the SSLRequest; its first byte is not `S`, so the handed-over ones have their answer written for them
    const handed = await Promise.all(
      Array.from({ length: 2 }, async () => {
        const c = new Client((door.address() as { port: number }).port)
        cleanups.push(() => c.destroy())
        await c.connected()
        return c
      }),
    )
    await until(() => dialled.length === 2)
    for (const s of dialled) s.emit('data', Buffer.from('S'))
    const direct = await through(client, 2)
    for (const c of [...handed, ...direct]) c.destroy()
    await sleep(350)
    expect(told.length).toBe(2)
    await until(() => told.length === 4, 2000)
    expect(told.length).toBe(4)
  })

  test('each compute has places of its own: the one a rollover made is not held back by the one before it', async () => {
    const told: number[] = []
    const second = createServer({ allowHalfOpen: true }, (socket) => {
      socket.on('error', () => {})
      socket.on('data', (d) => socket.write(d))
      socket.on('end', () => toldSecond.push(Date.now()))
    })
    const toldSecond: number[] = []
    await new Promise<void>((resolve) => second.listen(0, '127.0.0.1', resolve))
    cleanups.push(() => void second.close())
    let at: number | undefined
    let first = 0
    const made = await database(deaf(told), { computeCloseMs: 900, computeCloseLimit: 2, closeGraceMs: 3000, target: () => ({ host: '127.0.0.1', port: at ?? first }) })
    first = made.dbPort
    const before = await through(made.client, 2)
    for (const c of before) c.destroy()
    await sleep(50)
    at = (second.address() as { port: number }).port
    const after = await through(made.client, 2)
    const left = Date.now()
    for (const c of after) c.destroy()
    await until(() => toldSecond.length === 2, 2000)
    expect(toldSecond.length).toBe(2)
    for (const when of toldSecond) expect(when - left).toBeGreaterThanOrEqual(800)
  })

  test.skipIf(process.platform !== 'linux' && process.platform !== 'darwin')('with nothing set, as shipped: callers that come and go leave no TIME_WAIT on the gateway\'s side', async () => {
    const BATCHES = 25
    const AT_ONCE = 8
    let closed = 0
    // closes as Postgres does, a few milliseconds after it is told
    const { client, dbPort, dialled } = await database((socket) => {
      socket.on('data', (chunk: Buffer) => {
        if (!chunk.includes('BYE')) return void socket.write(chunk)
        setTimeout(() => {
          closed++
          socket.end()
        }, 10)
      })
    })
    const before = timeWaits(dbPort)
    for (let batch = 1; batch <= BATCHES; batch++) {
      for (const c of await through(client, AT_ONCE)) {
        c.write('BYE')
        c.socket.end()
      }
      await until(() => closed === batch * AT_ONCE && gone(dialled), 3000)
    }
    await sleep(100)
    const found = timeWaits(dbPort)
    // not none: a close that the machine delays past the 100 ms leaves one, which is expected of the gateway too. Two batches of the 25 are allowed for; with no wait, or no places, nearly all do.
    expect(found.remote - before.remote).toBeLessThanOrEqual(2 * AT_ONCE)
    // that the table is read, and it is the database's end that holds them
    expect(found.local).toBeGreaterThanOrEqual((BATCHES * AT_ONCE) / 2)
  }, 20_000)
})

describe('the TIME_WAIT sockets of the pod are on the metrics page', () => {
  const sockstat = 'sockets: used 300\nTCP: inuse 12 orphan 0 tw 4321 alloc 40 mem 3\nUDP: inuse 2 mem 0\n'

  test('the kernel\'s count, read as the page is made', async () => {
    let text = sockstat
    const { gateway } = await setup({ readSockstat: () => text })
    expect(gateway.metrics()).toContain('# TYPE pg_gateway_tcp_time_wait gauge\npg_gateway_tcp_time_wait 4321\n')
    text = sockstat.replace('tw 4321', 'tw 7')
    expect(gateway.metrics()).toContain('pg_gateway_tcp_time_wait 7\n')
  })

  test('left out where it cannot be read', async () => {
    const { gateway } = await setup({
      readSockstat: () => {
        throw new Error('no such file')
      },
    })
    expect(gateway.metrics()).not.toContain('pg_gateway_tcp_time_wait')
    expect(gateway.metrics()).toContain('pg_gateway_api_errors_total 0')
  })

  test.skipIf(process.platform !== 'linux')('by default from /proc/net/sockstat', async () => {
    const { gateway } = await setup()
    expect(gateway.metrics()).toMatch(/\npg_gateway_tcp_time_wait \d+\n/)
  })
})
