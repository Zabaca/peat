import { afterEach, describe, expect, test } from 'bun:test'
import { FFIType, dlopen, ptr } from 'bun:ffi'
import { createHash, randomBytes } from 'node:crypto'
import { Socket, connect } from 'node:net'
import { type Options } from '../src/gateway/gateway'
import { cleanup, DB, sleep, until, freePort, StandIn, awake, asleep, Client, cleanups, setup, sample, wakes, seconds, holds, sha, MiB } from './gateway-harness'

// The Postgres gateway's tests, how the bytes flow: slow readers, resets, peers that vanish, limits. The stand-ins they share, and what the tests are of, are in gateway-harness.ts.

afterEach(cleanup)

describe('a side that reads slowly holds the other back: nothing is piled up in the gateway, and nothing is lost', () => {
  // What shows it from outside: a writer that has not been able to hand over what it has to write (its `drain` has not come, its write has not finished) while the reader sits still.
  // Take the pause out of the gateway and the writer finishes at once, because the gateway reads it all into its own memory.
  test('a client that does not read: the database`s 48 MiB write is not taken in, and arrives whole when the client reads', async () => {
    const { db, client } = await setup()
    const payload = randomBytes(48 * MiB)
    let written = false
    await db.listen((socket) => socket.once('data', () => socket.write(payload, () => (written = true))))
    const c = client()
    await c.connected()
    c.socket.pause()
    c.write('send it')
    await sleep(800)
    expect(written).toBe(false)
    c.socket.resume()
    await c.hears(payload.length, 30_000)
    expect(sha(c.received)).toBe(sha(payload))
    expect(written).toBe(true)
  }, 60_000)

  test('a database that does not read: the client`s 48 MiB write is not taken in, and arrives whole when the database reads', async () => {
    const { db, client } = await setup()
    const payload = randomBytes(48 * MiB)
    const hash = createHash('sha256')
    let got = 0
    let slow = true
    const held: Socket[] = []
    // paused from its first chunk (under Bun a server-side socket is reading from the moment it is accepted, and a pause made before that is dropped)
    await db.listen((socket) => {
      held.push(socket)
      socket.on('data', (chunk: Buffer) => {
        hash.update(chunk)
        got += chunk.length
        if (slow) socket.pause()
      })
    })
    const c = client()
    let drained = false
    c.socket.once('drain', () => (drained = true))
    c.socket.write(payload)
    await sleep(800)
    expect(drained).toBe(false)
    expect(c.socket.writableLength).toBeGreaterThan(16 * MiB)
    expect(got).toBeLessThan(16 * MiB)
    slow = false
    held[0]!.resume()
    for (let i = 0; i < 600 && got < payload.length; i++) await sleep(50)
    expect(got).toBe(payload.length)
    expect(hash.digest('hex')).toBe(sha(payload))
  }, 60_000)

  test('a client that sends a great deal before any database has the connection is paused at about 1 MiB, and what it sent arrives whole once the database is up', async () => {
    const { api, db, gateway, client } = await setup()
    api.clusters.set(DB, asleep(true))
    // nothing answers yet
    const payload = randomBytes(48 * MiB)
    const c = client()
    let drained = false
    c.socket.once('drain', () => (drained = true))
    c.socket.write(payload)
    await sleep(800)
    expect(drained).toBe(false)
    expect(c.socket.writableLength).toBeGreaterThan(16 * MiB)
    expect(sample(gateway, 'pg_gateway_sessions_open')).toBe(0)
    const hash = createHash('sha256')
    let got = 0
    await db.listen((socket) =>
      socket.on('data', (chunk: Buffer) => {
        hash.update(chunk)
        got += chunk.length
      }),
    )
    for (let i = 0; i < 600 && got < payload.length; i++) await sleep(50)
    expect(got).toBe(payload.length)
    expect(hash.digest('hex')).toBe(sha(payload))
  }, 60_000)
})

describe('a reset, and a client that closes while held', () => {
  test('a database that resets the connection mid-stream ends the client`s, the session is not left counted, and the next caller is served', async () => {
    const { db, gateway, client } = await setup()
    await db.listen((socket) =>
      socket.once('data', () => {
        socket.write(randomBytes(64 * 1024))
        setTimeout(() => socket.resetAndDestroy(), 50)
      }),
    )
    const a = client()
    a.write('go')
    await a.isClosed()
    expect(a.length).toBeLessThanOrEqual(64 * 1024)
    await sleep(100)
    expect(sample(gateway, 'pg_gateway_sessions_open')).toBe(0)
    const b = client()
    b.write('again')
    await b.isClosed()
    expect(sample(gateway, 'pg_gateway_sessions_open')).toBe(0)
  })

  test('a client that resets the connection mid-stream ends the database`s, and the session is not left counted', async () => {
    const { db, gateway, client } = await setup()
    const ended: Promise<void>[] = []
    await db.listen((socket) => {
      ended.push(new Promise((resolve) => socket.once('close', () => resolve())))
      socket.pipe(socket)
    })
    const c = client()
    c.write(randomBytes(256 * 1024))
    await c.hears(1)
    c.socket.resetAndDestroy()
    await ended[0]
    await sleep(100)
    expect(sample(gateway, 'pg_gateway_sessions_open')).toBe(0)
  })

  test('a client that closes while it is held for a database that is not asleep: no session, no count either way, no dialing after, and the others are served', async () => {
    const { api, db, gateway, client } = await setup({ awakeHoldMs: 2000 })
    api.clusters.set(DB, awake())
    const leaving = client()
    leaving.write('x')
    const staying = client()
    staying.write('y')
    await sleep(150)
    leaving.destroy()
    await sleep(100)
    await db.listen()
    await staying.hears(1)
    await sleep(200)
    // only the one that stayed reached the database
    expect(db.connections).toBe(1)
    expect(holds(gateway, 'reached')).toBe(1)
    expect(holds(gateway, 'gave_up')).toBe(0)
    expect(sample(gateway, 'pg_gateway_sessions_open')).toBe(1)
    staying.destroy()
    await sleep(100)
    expect(sample(gateway, 'pg_gateway_sessions_open')).toBe(0)
  })

  test('a client that closes while it is held for a wake leaves the wake to the others and the sessions at zero', async () => {
    const { api, db, gateway, client } = await setup()
    api.clusters.set(DB, asleep(true))
    api.onWake = () => void sleep(400).then(() => db.listen())
    const leaving = client()
    leaving.write('x')
    const staying = client()
    staying.write('yy')
    await sleep(100)
    leaving.destroy()
    await staying.hears(2)
    expect(api.count('wake')).toBe(1)
    expect(db.connections).toBe(1)
    expect(wakes(gateway, 'woken')).toBe(1)
    expect(wakes(gateway, 'timed_out')).toBe(0)
  })
})

/**
 * A side that goes away while the other is paused (read live 2026-11-15, Bun 1.3.14 on Linux, a client killed mid-way through a 100 MB read: the session stayed open for minutes, the
 * database's backend stayed `active` on `ClientWrite`, and a database that counts open sessions as use never slept). Reproduced on macOS, same Bun: a socket whose buffered writes cannot
 * be sent reports `end` and never `close`, so a pair that waited for `close` was never ended. These pin every way out of a pair, from each side, with the other side paused.
 */
describe('a side that goes while the other is paused ends the pair', () => {
  const GRACE_MS = 400
  const leaves: [string, (c: Client) => void][] = [
    ['resets the connection', (c) => c.socket.resetAndDestroy()],
    ['closes it', (c) => c.destroy()],
    ['half-closes it', (c) => c.socket.end()],
  ]
  /** The end of a stand-in database's connection as it can tell: the gateway's FIN or reset (`end`, `error`), or a `close` (which Bun does not report on a socket with bytes it could not send). */
  const goes = (socket: Socket) =>
    new Promise<void>((resolve) => {
      for (const event of ['end', 'error', 'close']) socket.once(event, () => resolve())
    })
  /** A database that streams 64 MiB at the first byte, and the promise of the end of its connection. */
  const streaming = async (db: StandIn) => {
    const ended: Promise<void>[] = []
    await db.listen((socket) => {
      ended.push(goes(socket))
      socket.once('data', () => socket.write(Buffer.alloc(64 * MiB, 'x')))
    })
    return ended
  }
  const sessions = (gateway: { metrics(): string }) => sample(gateway, 'pg_gateway_sessions_open')
  const within = async (what: string, condition: () => boolean, ms = 4000) => {
    const end = Date.now() + ms
    while (!condition()) {
      if (Date.now() > end) throw new Error(`timed out waiting: ${what}`)
      await sleep(10)
    }
  }

  for (const [how, leave] of leaves) {
    test(`a client that stops reading and then ${how}: the database's connection is ended and the session is not left counted`, async () => {
      const { db, gateway, client } = await setup({ closeGraceMs: GRACE_MS })
      const ended = await streaming(db)
      const c = client()
      await c.connected()
      c.write('read it all')
      await c.hears(1)
      c.socket.pause()
      // the client's side is full: the gateway has paused the database's
      await sleep(500)
      expect(sessions(gateway)).toBe(1)
      leave(c)
      let over = false
      void ended[0]!.then(() => (over = true))
      await within('the database`s connection ended', () => over)
      await within('the session not counted', () => sessions(gateway) === 0)
    })

    test(`a database that stops reading while the client sends a great deal, and then the client ${how}: the database's connection is ended and the session is not left counted`, async () => {
      const { db, gateway, client } = await setup({ closeGraceMs: GRACE_MS })
      const ended: Promise<void>[] = []
      const held: Socket[] = []
      await db.listen((socket) => {
        held.push(socket)
        ended.push(goes(socket))
        socket.once('data', () => socket.pause())
      })
      const c = client()
      c.socket.write(Buffer.alloc(48 * MiB, 'y'))
      await sleep(500)
      expect(sessions(gateway)).toBe(1)
      leave(c)
      // a paused socket does not see the other end go: the database reads again, as a backend does when it has a moment, and finds it
      await sleep(GRACE_MS * 3)
      held[0]!.resume()
      let over = false
      void ended[0]!.then(() => (over = true))
      await within('the database`s connection ended', () => over)
      await within('the session not counted', () => sessions(gateway) === 0)
    })
  }

  const databaseGoes: [string, (socket: Socket) => void][] = [
    ['resets the connection', (socket) => socket.resetAndDestroy()],
    ['closes it', (socket) => socket.destroy()],
    ['half-closes it', (socket) => socket.end()],
  ]
  for (const [how, leave] of databaseGoes) {
    test(`a database that stops reading while the client sends a great deal, and then ${how}: the client's connection is ended and the session is not left counted`, async () => {
      const { db, gateway, client } = await setup({ closeGraceMs: GRACE_MS })
      const held: Socket[] = []
      await db.listen((socket) => {
        held.push(socket)
        socket.once('data', () => socket.pause())
      })
      const c = client()
      c.socket.write(Buffer.alloc(48 * MiB, 'y'))
      await sleep(500)
      expect(sessions(gateway)).toBe(1)
      leave(held[0]!)
      await within('the client`s connection ended', () => c.over)
      await within('the session not counted', () => sessions(gateway) === 0)
    })

    test(`a database that streams to a client that stopped reading, and then ${how}: once the client reads again the session is not left counted and the client's connection is ended`, async () => {
      const { db, gateway, client } = await setup({ closeGraceMs: GRACE_MS })
      const held: Socket[] = []
      await db.listen((socket) => {
        held.push(socket)
        socket.once('data', () => socket.write(Buffer.alloc(64 * MiB, 'x')))
      })
      const c = client()
      await c.connected()
      c.write('read it all')
      await c.hears(1)
      c.socket.pause()
      await sleep(500)
      expect(sessions(gateway)).toBe(1)
      leave(held[0]!)
      // The gateway's read of the database is paused while the client's side is full, and a FIN or a reset behind unread bytes is not seen until they are read: so the end is seen when
      // the client reads again (what the database had already sent goes on to it first), and then the pair is ended, not left open for good.
      c.socket.resume()
      await within('the session not counted', () => sessions(gateway) === 0, 8000)
      await within('the client`s connection ended', () => c.over)
    })
  }

  test('the pair ended is not counted twice, and a session opened afterwards is counted from zero', async () => {
    const { db, gateway, client } = await setup({ closeGraceMs: GRACE_MS })
    const ended = await streaming(db)
    const a = client()
    await a.connected()
    a.write('read it all')
    await a.hears(1)
    a.socket.pause()
    await sleep(300)
    a.socket.resetAndDestroy()
    await ended[0]
    await within('the session not counted', () => sessions(gateway) === 0)
    await sleep(GRACE_MS + 200)
    expect(sessions(gateway)).toBe(0)
    const b = client()
    b.write('hello')
    await b.hears(1)
    expect(sessions(gateway)).toBe(1)
  })

  // Before any database has the connection the caller is on its own: nothing of it is passed, so a caller that went is closed at once and nothing dials for it.
  for (const [how, leave] of leaves) {
    for (const [what, state] of [
      ['a wake', () => asleep(true)],
      ['a database that is not asleep', () => awake()],
    ] as const) {
      test(`a client held for ${what} that ${how}: it is closed at once, nothing dials for it after, and no session is made when the database comes`, async () => {
        const { api, db, gateway, client, seen } = await setup({ closeGraceMs: GRACE_MS, awakeHoldMs: 5000 })
        api.clusters.set(DB, state())
        const c = client()
        c.write('startup message')
        await sleep(200)
        leave(c)
        await sleep(200)
        const dials = seen.length
        await sleep(300)
        expect(seen.length).toBe(dials)
        await db.listen()
        await sleep(300)
        expect(db.connections).toBe(0)
        expect(sessions(gateway)).toBe(0)
      })
    }
  }

  // A socket that is paused is not read, and a FIN behind unread bytes is not seen until they are read: a caller that sent more than the gateway keeps (about 1 MiB) and went is found out
  // when its bytes are read, which is when a database has the connection (`splice` resumes it) or its hold ends. What must hold is that the pair is then ended, and that nothing is left counted.
  // A reset is the one that differs by kernel: macOS keeps it behind the unread bytes, so the same holds; Linux drops the unread bytes and tells even a paused socket at once, so the gateway
  // closes the caller as it does for one that leaves before it has sent much, and nothing dials for it. Either is right, and each is pinned: what is not right is a database's connection
  // that is made and left open, or a session counted.
  // The caller writes far more than the kernel can hold between the two sockets (Linux takes about 10 MiB into its send and receive buffers on loopback, so 8 MiB was sometimes all taken, and
  // nothing was left unread to hide the departure; the tests above write 48 MiB for the same reason).
  for (const [how, leave] of leaves) {
    test(`a client held for a wake that sent more than the gateway keeps, and then ${how}: when the database comes, its connection is ended (or never made, for a reset the kernel reports at once) and no session is left counted`, async () => {
      const { api, db, gateway, client } = await setup({ closeGraceMs: GRACE_MS })
      api.clusters.set(DB, asleep(true))
      const ended: Promise<void>[] = []
      const c = client()
      c.socket.write(Buffer.alloc(48 * MiB, 'z'))
      await sleep(500)
      expect(c.socket.writableLength).toBeGreaterThan(MiB)
      leave(c)
      await sleep(200)
      await db.listen((socket) => {
        ended.push(goes(socket))
        socket.resume()
      })
      const made = await within('the database`s connection made', () => ended.length === 1, 3000).then(
        () => true,
        () => false,
      )
      if (made) {
        let over = false
        void ended[0]!.then(() => (over = true))
        await within('the database`s connection ended', () => over)
      } else {
        // Only a reset may be found out before a database has the connection; then nothing dials for the caller after, and none is made while the database listens.
        expect(how).toBe('resets the connection')
        await sleep(300)
        expect(db.connections).toBe(0)
      }
      await within('the session not counted', () => sessions(gateway) === 0)
    }, 10_000)
  }
})

/**
 * A peer that vanishes without a word (read live 2026-11-15: the database's pod was deleted, which sends no FIN and no reset, and the gateway's socket to it, which nobody read or wrote,
 * stayed ESTABLISHED and counted as a session) is found by the kernel's keepalive probes. What is pinned is what the kernel holds for each socket of a pair, read back with
 * getsockopt from the socket's descriptor: probing on, after 30 s idle. (Bun passes the idle time on, and sets the probe interval to 1 s and the count to 10.) That a probe unanswered ends
 * the pair is the kernel's and Bun's, and is the live run's to show; `over` is what the other tests pin once an error or an end comes.
 */
describe('a peer that vanishes without a word is probed for', () => {
  const posix = process.platform === 'darwin' || process.platform === 'linux'
  const mac = process.platform === 'darwin'
  const getsockopt = posix
    ? dlopen(mac ? '/usr/lib/libSystem.B.dylib' : 'libc.so.6', {
        getsockopt: { args: [FFIType.i32, FFIType.i32, FFIType.i32, FFIType.ptr, FFIType.ptr], returns: FFIType.i32 },
      }).symbols.getsockopt
    : undefined
  const option = (fd: number, level: number, name: number): number => {
    const value = new Int32Array(1)
    const length = new Int32Array([4])
    if (getsockopt!(fd, level, name, ptr(value), ptr(length)) !== 0) throw new Error(`getsockopt ${level}/${name} failed`)
    return value[0]!
  }
  const SOL_SOCKET = mac ? 0xffff : 1
  const SO_KEEPALIVE = mac ? 0x8 : 9
  const IPPROTO_TCP = 6
  const TCP_KEEPIDLE = mac ? 0x10 : 4

  test.skipIf(!posix)('both sockets of a pair are set to be probed after 30 s idle, by what the kernel holds for each', async () => {
    const probed: { socket: Socket; enable: boolean; delay: number }[] = []
    const original = Socket.prototype.setKeepAlive
    Socket.prototype.setKeepAlive = function (this: Socket, enable?: boolean, delay?: number) {
      probed.push({ socket: this, enable: enable ?? false, delay: delay ?? 0 })
      return original.call(this, enable, delay)
    } as typeof original
    cleanups.push(() => void (Socket.prototype.setKeepAlive = original))
    const { db, client } = await setup()
    await db.listen()
    const c = client()
    c.write('x')
    await c.hears(1)
    // the one the gateway accepted and the one it dialed (the test's own client and the stand-in's accepted socket are not set, so these are the gateway's)
    expect(probed.length).toBe(2)
    for (const { socket, enable, delay } of probed) {
      expect(enable).toBe(true)
      expect(delay).toBe(30_000)
      const fd = (socket as unknown as { _handle: { fd: number } })._handle.fd
      expect(option(fd, SOL_SOCKET, SO_KEEPALIVE)).not.toBe(0)
      expect(option(fd, IPPROTO_TCP, TCP_KEEPIDLE)).toBe(30)
    }
  })

  test('a session idle for longer than the probe time is not cut: no idle timeout is built', async () => {
    const { db, gateway, client } = await setup({ keepAliveMs: 100 })
    await db.listen()
    const c = client()
    c.write('x')
    await c.hears(1)
    await sleep(1500)
    expect(sample(gateway, 'pg_gateway_sessions_open')).toBe(1)
    c.write('y')
    expect((await c.hears(2)).toString()).toBe('xy')
  })
})

describe('it never opens a session by itself', () => {
  test('with routes, sleeping and awake, and no caller, the database sees no connection and the cluster is asked for nothing but the Services', async () => {
    for (const cluster of [asleep(true), awake()]) {
      const { api, db, gateway } = await setup({ refreshMs: 15 })
      api.clusters.set(DB, cluster)
      await db.listen()
      gateway.start()
      await sleep(250)
      expect(db.connections).toBe(0)
      expect(api.calls.filter((c) => c !== 'listServices')).toEqual([])
      await gateway.stop()
    }
  })

  test('a caller that leaves while the database is asleep ends the dialing: the database, when it comes up, sees no connection', async () => {
    const { api, db, client } = await setup()
    api.clusters.set(DB, asleep(true))
    const c = client()
    c.write('x')
    await sleep(80)
    expect(api.count('wake')).toBe(1)
    c.destroy()
    await sleep(80)
    await db.listen()
    await sleep(200)
    expect(db.connections).toBe(0)
  })

  test('a wake nobody is waiting on at its deadline is not counted as a failed wake: nothing dialed, so nothing is known', async () => {
    const { api, gateway, client } = await setup({ holdLimitMs: 250 })
    api.clusters.set(DB, asleep(true))
    const c = client()
    c.write('x')
    await sleep(60)
    c.destroy()
    await sleep(400)
    expect(wakes(gateway, 'timed_out')).toBe(0)
    expect(wakes(gateway, 'woken')).toBe(0)
  })
})

/**
 * A write that makes no progress (found as a fault: there was no limit on a write that makes no progress). A peer that drops off the network in the middle of a large read leaves bytes waiting that
 * nothing will accept, and keepalive does not probe a socket with data queued, so only TCP's retransmission limit (about 15 minutes) found it and the database was held awake that long. The
 * limit is each side's: bytes waiting to be written and none accepted for it. A session with nothing waiting is never cut, and a reader that is slow but moving is not.
 */
describe('a write that makes no progress for the limit ends the pair', () => {
  const STALL_MS = 600
  const GRACE_MS = 300
  const goes = (socket: Socket) =>
    new Promise<void>((resolve) => {
      for (const event of ['end', 'error', 'close']) socket.once(event, () => resolve())
    })
  const sessions = (gateway: { metrics(): string }) => sample(gateway, 'pg_gateway_sessions_open')
  const within = async (what: string, condition: () => boolean, ms = 6000) => {
    const end = Date.now() + ms
    while (!condition()) {
      if (Date.now() > end) throw new Error(`timed out waiting: ${what}`)
      await sleep(10)
    }
  }
  /** A database that streams 64 MiB at the first byte, and the promise of the end of each connection made to it. */
  const streaming = async (db: StandIn) => {
    const ended: Promise<void>[] = []
    await db.listen((socket) => {
      ended.push(goes(socket))
      socket.once('data', () => socket.write(Buffer.alloc(64 * MiB, 'x')))
    })
    return ended
  }

  test('a client that stops reading in the middle of a large read and does not leave: the pair is ended at the limit and the database`s connection with it, with no one closing anything', async () => {
    const { db, gateway, client } = await setup({ stallMs: STALL_MS, closeGraceMs: GRACE_MS })
    const ended = await streaming(db)
    const c = client()
    await c.connected()
    c.write('read it all')
    await c.hears(1)
    c.socket.pause()
    await sleep(200)
    // the client's side is full, and has been for less than the limit: the session is still there
    expect(sessions(gateway)).toBe(1)
    let over = false
    void ended[0]!.then(() => (over = true))
    await within('the database`s connection ended', () => over)
    await within('the session not counted', () => sessions(gateway) === 0)
  })

  test('a database that stops reading while the client sends a great deal is never cut, whatever the limit: bytes waiting toward the database wait as on a direct connection (a COPY FROM STDIN whose statement waits on a lock)', async () => {
    const { db, gateway, client } = await setup({ stallMs: STALL_MS, closeGraceMs: GRACE_MS })
    const held: Socket[] = []
    await db.listen((socket) => {
      held.push(socket)
      socket.once('data', () => socket.pause())
    })
    const c = client()
    c.socket.write(Buffer.alloc(48 * MiB, 'y'))
    await sleep(200)
    expect(sessions(gateway)).toBe(1)
    // the client's bytes wait for the database for four times the limit and the grace after it
    await sleep(STALL_MS * 4 + GRACE_MS)
    expect(sessions(gateway)).toBe(1)
    expect(c.over).toBe(false)
    expect(held[0]!.destroyed).toBe(false)
    expect(c.socket.writableLength).toBeGreaterThan(16 * MiB)
  }, 15_000)

  test('a session whose database has another server for `replacedMs` is ended, though the old one took bytes and never answers or closes; with no server known, or the same one, it is not', async () => {
    let current: string | undefined = '127.0.0.1'
    const REPLACED_MS = 200
    const { db, gateway, client } = await setup({ current: () => current, replacedMs: REPLACED_MS, closeGraceMs: GRACE_MS })
    const held: Socket[] = []
    await db.listen((socket) => {
      held.push(socket)
      socket.once('data', () => socket.pause())
    })
    const c = client()
    c.socket.write(Buffer.alloc(48 * MiB, 'y'))
    await sleep(REPLACED_MS * 3)
    expect(sessions(gateway)).toBe(1)
    current = undefined
    await sleep(REPLACED_MS * 3)
    expect(sessions(gateway)).toBe(1)
    // another address for a moment is an address read too early: the time starts again
    current = '127.0.0.2'
    await sleep(REPLACED_MS / 2)
    current = '127.0.0.1'
    await sleep(REPLACED_MS * 2)
    expect(sessions(gateway)).toBe(1)
    expect(c.over).toBe(false)
    current = '127.0.0.2'
    await within('the caller ended', () => c.over)
    await within('the session not counted', () => sessions(gateway) === 0)
  }, 15_000)

  test('the same stalled client is not cut within a few seconds at the default limit (300 s): the limit is what ends it', async () => {
    const { db, gateway, client } = await setup({ closeGraceMs: GRACE_MS })
    const ended = await streaming(db)
    const c = client()
    await c.connected()
    c.write('read it all')
    await c.hears(1)
    c.socket.pause()
    await sleep(STALL_MS * 4)
    expect(sessions(gateway)).toBe(1)
    let over = false
    void ended[0]!.then(() => (over = true))
    await sleep(100)
    expect(over).toBe(false)
  })

  test('a session with nothing waiting is never cut, however long it is idle: a healthy session that says nothing for four times the limit still works', async () => {
    const { db, gateway, client } = await setup({ stallMs: STALL_MS, closeGraceMs: GRACE_MS })
    await db.listen()
    const c = client()
    c.write('x')
    await c.hears(1)
    await sleep(STALL_MS * 4)
    expect(sessions(gateway)).toBe(1)
    c.write('y')
    expect((await c.hears(2)).toString()).toBe('xy')
    expect(c.over).toBe(false)
  })

  test('a reader that is slow but moving is never cut: bytes wait the whole time, some are accepted every so often, and the pair is still there after several times the limit', async () => {
    const { db, gateway, client } = await setup({ stallMs: STALL_MS, closeGraceMs: GRACE_MS })
    // a database with no end to what it sends (a stream the reader can never finish), so that bytes wait however much is read
    const ended: Promise<void>[] = []
    await db.listen((socket) => {
      ended.push(goes(socket))
      const chunk = Buffer.alloc(64 * 1024, 'x')
      const pump = () => {
        while (!socket.destroyed) if (!socket.write(chunk)) return void socket.once('drain', pump)
      }
      socket.once('data', pump)
    })
    const c = client()
    await c.connected()
    c.write('read it all')
    await c.hears(1)
    c.socket.pause()
    let over = false
    void ended[0]!.then(() => (over = true))
    const before = c.length
    // takes 8 MiB and then stops reading for 340 ms, over and over, for five times the limit (a loopback socket reads at gigabytes a second, so a slow reader is made by counting what it
    // takes; the kernel makes room for the gateway's writes in bursts of about a third of the socket's buffer, so what a reader takes has to be of that order to be seen): bytes wait for
    // the gateway to hand over the whole time, and the gap between two takings (about 400 ms) is less than the limit (600 ms), so it is the bytes accepted that keep the pair, not an empty buffer
    const take = (bytes: number) =>
      new Promise<void>((resolve) => {
        let got = 0
        const on = (chunk: Buffer) => {
          got += chunk.length
          if (got < bytes) return
          c.socket.pause()
          c.socket.off('data', on)
          resolve()
        }
        c.socket.on('data', on)
        c.socket.resume()
      })
    for (let i = 0; i < (STALL_MS * 5) / 400; i++) {
      await take(8 * MiB)
      await sleep(340)
    }
    expect(over).toBe(false)
    expect(sessions(gateway)).toBe(1)
    expect(c.length).toBeGreaterThan(before)
    expect(c.over).toBe(false)
  }, 20_000)
})

/**
 * The count of a wake that timed out (a fault found: a dial still in flight at the wake limit could pass its caller through while the wake was counted `timed_out`): an alert
 * reads it, so a caller that was served must never be in it.
 */
describe('the count of a wake at its limit is what the callers saw', () => {
  /** The first dial is refused (the database is asleep); every later one takes `ms` to end, and then reaches the stand-in database (its port is set once `setup` has made it) or is refused. */
  async function slowDials(ms: number, reachable: boolean) {
    const refused = await freePort()
    const state = { port: 0, dials: 0 }
    const options: Partial<Options> = {
      holdLimitMs: 300,
      wakeDialMs: 3000,
      connect: (t) => {
        state.dials += 1
        if (state.dials === 1) return connect({ host: t.host, port: refused })
        const socket = new Socket()
        setTimeout(() => socket.connect(reachable ? state.port : refused, t.host), ms)
        return socket
      },
    }
    return { options, state }
  }

  test('a dial that is in flight at the limit and is answered: the caller is served, the wake is counted woken, and nothing is counted timed out', async () => {
    const slow = await slowDials(450, true)
    const { api, db, gateway, client } = await setup(slow.options)
    slow.state.port = db.port
    api.clusters.set(DB, asleep(true))
    await db.listen()
    const c = client()
    c.write('hello')
    expect((await c.hears(5, 4000)).toString()).toBe('hello')
    expect(wakes(gateway, 'woken')).toBe(1)
    expect(wakes(gateway, 'timed_out')).toBe(0)
    expect(slow.state.dials).toBe(2)
  })

  test('a dial that is in flight at the limit and is refused: the caller is closed and the wake is counted timed out, once', async () => {
    const slow = await slowDials(450, false)
    const { api, gateway, client } = await setup(slow.options)
    api.clusters.set(DB, asleep(true))
    const c = client()
    c.write('hello')
    await c.isClosed()
    expect(wakes(gateway, 'timed_out')).toBe(1)
    expect(wakes(gateway, 'woken')).toBe(0)
  })

  test('ten callers on one wake whose dials are in flight at the limit: one count, whichever way it falls', async () => {
    const slow = await slowDials(450, false)
    const { api, gateway, client } = await setup(slow.options)
    api.clusters.set(DB, asleep(true))
    const clients = Array.from({ length: 10 }, () => client())
    for (const c of clients) c.write('x')
    for (const c of clients) await c.isClosed()
    expect(wakes(gateway, 'timed_out')).toBe(1)
  })
})

/**
 * On this cluster a dial to a Service with no ready server does not come back refused: it hangs (measured 2026-11-15, 14.7 s for a wake of which 3 s were the first dial). A hanging dial
 * is a socket that never connects, made here by the `connect` seam; the limits are shortened so that what is asserted is which limit applies, by how long the caller waits.
 */
describe('a dial that hangs is abandoned at a short limit, and the limit that applies is the one for where the caller is', () => {
  /** A socket that is never connected: its dial neither answers nor is refused. */
  const hanging = (made: Socket[]) => {
    const socket = new Socket()
    made.push(socket)
    return socket
  }

  test('a first dial that hangs leads to the read of the Cluster after the short limit, not after the dial limit of the hold', async () => {
    const made: Socket[] = []
    const state = { port: 0, dials: 0 }
    const { api, db, client } = await setup({
      firstDialMs: 100,
      dialTimeoutMs: 3000,
      holdLimitMs: 5000,
      connect: (t) => {
        state.dials += 1
        return state.dials === 1 ? hanging(made) : connect({ host: t.host, port: state.port })
      },
    })
    state.port = db.port
    api.clusters.set(DB, asleep(true))
    api.onWake = () => void sleep(50).then(() => db.listen())
    const started = Date.now()
    const c = client()
    c.write('hello')
    expect((await c.hears(5, 4000)).toString()).toBe('hello')
    // 100 ms of the first dial, the read, the mark and the server: nowhere near the 3 s that a dial of the hold would have been given
    expect(Date.now() - started).toBeLessThan(1500)
    expect(api.calls.filter((call) => call !== 'listServices')).toEqual([`get ${DB}`, `wake ${DB}`])
    expect(made[0]!.destroyed).toBe(true)
  })

  test('while a wake is under way a dial that hangs is abandoned at the short limit, and the next one is through once the server answers', async () => {
    const made: Socket[] = []
    const refused = await freePort()
    const state = { port: 0, dials: 0, up: false }
    const { api, db, gateway, client } = await setup({
      wakeDialMs: 100,
      // the limit of the hold is long: a dial that waited for it would be 3 s late
      dialTimeoutMs: 3000,
      holdLimitMs: 5000,
      connect: (t) => {
        state.dials += 1
        if (state.dials === 1) return connect({ host: t.host, port: refused })
        return state.up ? connect({ host: t.host, port: state.port }) : hanging(made)
      },
    })
    state.port = db.port
    api.clusters.set(DB, asleep(true))
    const c = client()
    c.write('hello')
    // 350 ms of dials that hang: each is abandoned at 100 ms and the next made, so there are several and none is still waiting
    await sleep(350)
    expect(made.length).toBeGreaterThanOrEqual(3)
    expect(made.slice(0, -1).every((socket) => socket.destroyed)).toBe(true)
    expect(c.closed).toBe(false)
    await db.listen()
    state.up = true
    const up = Date.now()
    expect((await c.hears(5, 4000)).toString()).toBe('hello')
    // the dial in flight when the server came up is abandoned within 100 ms and the next one is through (one retry gap of 15 ms between)
    expect(Date.now() - up).toBeLessThan(600)
    expect(wakes(gateway, 'woken')).toBe(1)
    expect(wakes(gateway, 'timed_out')).toBe(0)
    expect(api.count('wake')).toBe(1)
  })

  test('an awake database whose first dial is slower than the short limit is still served: the read finds it awake and the hold dials with the longer limit', async () => {
    const made: Socket[] = []
    const state = { port: 0, dials: 0 }
    const { api, db, gateway, client } = await setup({
      firstDialMs: 100,
      dialTimeoutMs: 1000,
      connect: (t) => {
        state.dials += 1
        if (state.dials === 1) return hanging(made)
        // slower than the first dial's limit, well inside the hold's: it is answered, late
        const socket = new Socket()
        setTimeout(() => socket.connect(state.port, t.host), 250)
        return socket
      },
    })
    state.port = db.port
    api.clusters.set(DB, awake())
    await db.listen()
    const c = client()
    c.write('slow but there')
    expect((await c.hears(14, 4000)).toString()).toBe('slow but there')
    expect(made[0]!.destroyed).toBe(true)
    expect(api.count('get')).toBe(1)
    expect(api.count('wake')).toBe(0)
    expect(holds(gateway, 'reached')).toBe(1)
    expect(holds(gateway, 'gave_up')).toBe(0)
    expect(wakes(gateway, 'woken') + wakes(gateway, 'timed_out') + wakes(gateway, 'refused')).toBe(0)
  })
})
