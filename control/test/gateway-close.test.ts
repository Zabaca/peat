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

/** The sockets of this machine in TIME_WAIT whose own end (`local`) or other end (`remote`) is `port`: the kernel's table. */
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
    // the stand-in takes 90 ms to close, so the wait is given room for a loaded machine
    const { client, dbPort, dialled } = await database(polite(toldFirst), { computeCloseMs: 2000 })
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
    expect(found.remote).toBe(0)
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
