import { afterEach, describe, expect, test } from 'bun:test'
import { connect } from 'node:net'
import { join } from 'node:path'
import { type ClusterRow, type Options, type PodRow, readAnswer } from '../src/gateway/gateway'
import { cleanup, DB, names, sleep, until, freePort, StandIn, FakeApi, awake, asleep, cleanups, setup, sample, wakes, seconds, holds, errorResponse, authRequest, Postgres, WAKING, wholeSecond, podRow, POD_KEY } from './gateway-harness'

// The Postgres gateway's tests, a wake: the woken server dialled by its own address. The stand-ins they share, and what the tests are of, are in gateway-harness.ts.

afterEach(cleanup)

describe('a wake dials the woken server by its own address once it takes logins', () => {
  /** A gateway whose Service leads nowhere and whose pods are at `ips` (an address to the port of a stand-in database). */
  async function direct(over: Partial<Options> = {}, startingFor = 0) {
    const dead = await freePort()
    const lines: string[] = []
    const ips = new Map<string, number>()
    /** Where the Service leads: nowhere until a test says it leads to the server (`service.port = ...`). */
    const service = { port: dead }
    const made = await setup({
      target: () => ({ host: '127.0.0.1', port: service.port }),
      podTarget: (ip) => ({ host: '127.0.0.1', port: ips.get(ip) ?? dead }),
      askRetryMs: 10,
      locateRetryMs: 30,
      log: (line) => lines.push(line),
      ...over,
    })
    const pg = new Postgres(made.db, startingFor)
    ips.set('192.0.2.7', made.db.port)
    made.api.clusters.set(DB, WAKING())
    return { ...made, pg, lines, ips, dead, service }
  }
  /**
   * What the operator does after the mark goes off: the pod is made `podAfterMs` later and Postgres listens `listenAfterMs` after the wake. The row is stamped then, never earlier: a pod created
   * before the second the wake began in is not this wake's, and is never asked (a row made at the call, before the caller was sent, was refused whenever a second turned between the two).
   */
  const comes = (made: { api: FakeApi; pg: Postgres }, podAfterMs: number, listenAfterMs: number) => {
    made.api.onWake = () => {
      setTimeout(() => made.api.pods.set(POD_KEY, podRow()), podAfterMs)
      setTimeout(() => void made.pg.listen(), listenAfterMs)
    }
  }

  test('the caller is passed to the pod`s own address, with what it sent while it waited, though the Service leads nowhere; the wake is counted and its log line says how it came', async () => {
    const made = await direct()
    const { api, gateway, client, pg, lines } = made
    comes(made, 40, 100)
    const c = client()
    c.write('hello while asleep')
    expect((await c.hears(18)).toString()).toBe('hello while asleep')
    expect(wakes(gateway, 'woken')).toBe(1)
    expect(wakes(gateway, 'timed_out')).toBe(0)
    expect(pg.callers).toBe(1)
    // one read of the Cluster (the wake's own), one turning of the mark, and the pod read by the name the Cluster gave
    expect(api.calls.filter((call) => call !== 'listServices' && !call.startsWith('getPod'))).toEqual([`get ${DB}`, `wake ${DB}`])
    expect(api.calls.filter((call) => call.startsWith('getPod')).every((call) => call === `getPod ${POD_KEY}`)).toBe(true)
    expect(lines.some((l) => /answered [\d.]+ s after the full wake began, by the server's own address \(orders-1 at 192\.0\.2\.7;/.test(l))).toBe(true)
  })

  test('a server that listens before it takes logins is asked until it does: the caller is passed only then, and the "starting up" answers are counted and never answered', async () => {
    const made = await direct({}, 4)
    const { gateway, client, pg, lines } = made
    comes(made, 20, 40)
    const c = client()
    c.write('x')
    // while it answers "starting up" the caller is held with nothing back, and nothing has been passed through
    await sleep(25)
    await c.hears(1)
    expect(pg.answeredStarting).toBe(4)
    expect(pg.asked).toBe(5)
    expect(pg.callers).toBe(1)
    expect(wakes(gateway, 'woken')).toBe(1)
    expect(lines.some((l) => l.includes('4 "starting up"'))).toBe(true)
  })

  test('the question is one startup message of a role that is never a login, and nothing after it: no password, no database, no session, and it is not counted as one', async () => {
    const made = await direct({}, 3)
    const { gateway, client, pg } = made
    comes(made, 20, 40)
    const c = client()
    c.write('x')
    await c.hears(1)
    expect(pg.asked).toBe(4)
    expect(pg.sentAfterStartup).toBe(0)
    for (const startup of pg.startups) {
      expect(startup.readInt32BE(0)).toBe(startup.length)
      expect(startup.readInt32BE(4)).toBe(196608)
      expect(startup.subarray(8).toString()).toBe('user\0pg_gateway_probe\0\0')
    }
    // the asks are no session: the one session is the caller's, and the connections counted are the callers'
    expect(sample(gateway, 'pg_gateway_sessions_open')).toBe(1)
    expect(sample(gateway, 'pg_gateway_connections_total')).toBe(1)
    expect(pg.callers).toBe(1)
  })

  test('the caller is not passed while the pod has no address, whatever the Service would say: the pod is read until it has one', async () => {
    const made = await direct()
    const { api, client, pg } = made
    api.onWake = () => {
      void pg.listen()
      // an address-less pod first (Pending), then the same pod with its address
      api.pods.set(POD_KEY, { ...podRow(), status: { conditions: [] } })
      setTimeout(() => api.pods.set(POD_KEY, podRow()), 150)
    }
    const c = client()
    c.write('x')
    await sleep(100)
    expect(pg.asked).toBe(0)
    expect(c.length).toBe(0)
    await c.hears(1)
    expect(pg.callers).toBe(1)
    expect(api.count(`getPod ${POD_KEY}`)).toBeGreaterThanOrEqual(3)
  })

  test('ten callers share one wake and one asking: one read of the Cluster, one patch, every caller passed to the pod`s address', async () => {
    const made = await direct({}, 2)
    const { api, gateway, client, pg } = made
    // The server comes only once all ten callers are on the wake, not on a timer: a caller the gateway accepted after a wake had settled would make a second one (seen once in CI on
    // 2026-11-27, a loaded runner accepting the tenth caller after the 60 ms the server took). The first caller makes the wake; the other nine join it as they are accepted.
    const call = (i: number) => {
      const c = client()
      c.write(`caller-${i}`)
      return c
    }
    const clients = [call(0)]
    await until(() => api.count('wake') === 1)
    for (let i = 1; i < 10; i++) clients.push(call(i))
    await until(() => sample(gateway, 'pg_gateway_connections_total') === 10)
    expect(sample(gateway, 'pg_gateway_connections_total')).toBe(10)
    api.pods.set(POD_KEY, podRow())
    void pg.listen()
    await Promise.all(clients.map((c, i) => c.hears(`caller-${i}`.length)))
    expect(api.count('wake')).toBe(1)
    expect(api.count('get ')).toBe(1)
    expect(pg.callers).toBe(10)
    expect(wakes(gateway, 'woken')).toBe(1)
    // one asking for all ten: three asks (two "starting up" and the yes), never ten at a time
    expect(pg.asked).toBeLessThanOrEqual(4)
  })

  test('the asking is for a caller that waits: when the last caller leaves it stops, and the server sees no further question', async () => {
    const made = await direct({}, 1_000_000)
    const { client, pg } = made
    comes(made, 20, 20)
    const c = client()
    c.write('x')
    // the asking runs on a 20 ms timer: it has asked more than twice by 150 ms on an idle machine, and later on a loaded one (seen once in
    // ten full runs, 2026-11-26), so the test waits for the third question instead of a fixed time
    await until(() => pg.asked > 2)
    expect(pg.asked).toBeGreaterThan(2)
    c.destroy()
    await sleep(60)
    const asked = pg.asked
    await sleep(200)
    expect(pg.asked).toBe(asked)
    expect(pg.callers).toBe(0)
  })

  test('a caller that arrives after the wake`s callers have all left joins the wake that is still going: no second read of the Cluster, no second patch, and it is passed as soon as the server takes logins', async () => {
    const made = await direct()
    const { api, gateway, client, pg } = made
    // the pod is made after the wake begins, as the operator makes it; nothing listens yet: the first caller leaves, the wake stays
    api.onWake = () => void api.pods.set(POD_KEY, podRow())
    const first = client()
    first.write('one')
    await sleep(120)
    first.destroy()
    await sleep(120)
    expect(api.count('wake')).toBe(1)
    await pg.listen()
    const second = client()
    second.write('two')
    expect((await second.hears(3)).toString()).toBe('two')
    expect(api.count('wake')).toBe(1)
    expect(api.count('get ')).toBe(1)
    expect(wakes(gateway, 'woken')).toBe(1)
    expect(pg.callers).toBe(1)
  })

  test('an address found while the last caller was leaving is not used by a caller that joins later: it reads the pod and asks for itself, and is never passed to another database that took the address', async () => {
    const made = await direct()
    const { api, client, pg, ips, gateway } = made
    // the read that follows the server's yes is slow, and the only caller leaves during it: the address is found with nobody waiting
    const read = api.getPod.bind(api)
    let slowed = false
    api.getPod = async (namespace: string, name: string) => {
      if (pg.asked >= 1 && !slowed) {
        slowed = true
        await sleep(200)
      }
      return read(namespace, name)
    }
    api.onWake = () => {
      api.pods.set(POD_KEY, podRow())
      void pg.listen()
    }
    const first = client()
    first.write('one')
    await first.until(() => pg.asked >= 1)
    first.destroy()
    await sleep(500)
    expect(pg.callers).toBe(0)
    // the pod is replaced and its address, 192.0.2.7, is now another database's pod's
    api.pods.delete(POD_KEY)
    const other = await StandIn.make()
    cleanups.push(() => other.close())
    const otherPg = new Postgres(other)
    await otherPg.listen()
    ips.set('192.0.2.7', other.port)
    const readsBefore = api.count('getPod')
    const second = client()
    second.write('two')
    await sleep(250)
    // not passed anywhere, and not asked at the old address: the pod it reads is gone
    expect(otherPg.callers).toBe(0)
    expect(otherPg.asked).toBe(0)
    expect(second.length).toBe(0)
    expect(second.closed).toBe(false)
    expect(api.count('getPod')).toBeGreaterThan(readsBefore)
    // the replacement, at an address of its own, is the one it is passed to
    ips.set('192.0.2.9', made.db.port)
    api.pods.set(POD_KEY, podRow({ uid: 'uid-2', ip: '192.0.2.9' }))
    expect((await second.hears(3)).toString()).toBe('two')
    expect(otherPg.callers).toBe(0)
    expect(pg.callers).toBe(1)
    expect(wakes(gateway, 'woken')).toBe(1)
  })

  test('a caller that joins a wake nobody was waiting on is no wake time: it is counted woken and gives no sample to the histogram', async () => {
    const made = await direct()
    const { api, client, pg, gateway } = made
    api.onWake = () => void api.pods.set(POD_KEY, podRow())
    const first = client()
    first.write('one')
    await sleep(80)
    first.destroy()
    await sleep(200)
    await pg.listen()
    const second = client()
    second.write('two')
    await second.hears(3)
    expect(wakes(gateway, 'woken')).toBe(1)
    expect(seconds(gateway, 'count')).toBe(0)
    expect(seconds(gateway, 'sum')).toBe(0)
    expect(seconds(gateway, 'bucket,+Inf')).toBe(0)
  })

  test('a caller that joins such a wake near its deadline is given at least the awake hold, as main would give it: served after the wake`s deadline, and the wake that never answered in its limit is counted failed once, not woken as well', async () => {
    const made = await direct({ holdLimitMs: 300, awakeHoldMs: 1000 })
    const { api, client, pg, gateway } = made
    api.onWake = () => {
      setTimeout(() => api.pods.set(POD_KEY, podRow()), 450)
      setTimeout(() => void pg.listen(), 450)
    }
    const first = client()
    first.write('one')
    await sleep(60)
    first.destroy()
    await sleep(190)
    // 250 ms in, 50 ms from the wake's deadline; the server takes logins at 450 ms, after the deadline
    const second = client()
    second.write('two')
    expect((await second.hears(3)).toString()).toBe('two')
    expect(wakes(gateway, 'timed_out')).toBe(1)
    expect(wakes(gateway, 'woken')).toBe(0)
    expect(seconds(gateway, 'count')).toBe(0)
  })

  test('a wake nothing ever answered, with a late joiner waiting at its deadline, is counted timed out once (so PostgresWakeFailed can fire); the joiner is closed at its own limit as a hold that gave up', async () => {
    const made = await direct({ holdLimitMs: 200, awakeHoldMs: 300 })
    const { client, gateway } = made
    const first = client()
    first.write('one')
    await sleep(60)
    first.destroy()
    await sleep(60)
    const started = Date.now()
    const second = client()
    second.write('two')
    await second.isClosed()
    expect(Date.now() - started).toBeGreaterThanOrEqual(280)
    expect(holds(gateway, 'gave_up')).toBe(1)
    expect(wakes(gateway, 'timed_out')).toBe(1)
  })

  test('a wake whose server answered the question (it took logins) is never counted failed at its deadline, though no caller was passed (the dials of the pod were refused)', async () => {
    let asks = 0
    const ports = { live: 0, dead: 0 }
    const made = await direct({ holdLimitMs: 300, awakeHoldMs: 600, podTarget: (ip) => ({ host: '127.0.0.1', port: ip === '192.0.2.7' && ++asks === 1 ? ports.live : ports.dead }) })
    const { api, client, pg, gateway } = made
    ports.live = made.db.port
    ports.dead = made.dead
    api.onWake = () => {
      api.pods.set(POD_KEY, podRow())
      void pg.listen()
    }
    const first = client()
    first.write('one')
    await sleep(100)
    first.destroy()
    await sleep(60)
    expect(pg.asked).toBe(1)
    const second = client()
    second.write('two')
    await second.isClosed()
    expect(wakes(gateway, 'timed_out')).toBe(0)
    expect(holds(gateway, 'gave_up')).toBe(1)
  })

  test('a wake kept for late joiners past its deadline is still the database`s one wake until the last of them leaves: a new caller joins it, no second read of the Cluster and no second patch; the wake then goes with the last joiner', async () => {
    const made = await direct({ holdLimitMs: 200, awakeHoldMs: 700 })
    const { api, client, pg } = made
    api.onWake = () => void api.pods.set(POD_KEY, podRow())
    const first = client()
    first.write('one')
    await sleep(40)
    first.destroy()
    await sleep(40)
    const late = client()
    late.write('late')
    // past the wake's 200 ms deadline, with the late joiner still waiting
    await sleep(300)
    const readsBefore = api.count('get ')
    const another = client()
    another.write('another')
    await pg.listen()
    expect((await another.hears(7)).toString()).toBe('another')
    expect((await late.hears(4)).toString()).toBe('late')
    expect(api.count('get ')).toBe(readsBefore)
    expect(api.count('wake')).toBe(1)
  })

  test('a failed read of the pod that goes right again says so once: the fault and its recovery are one place, for the wake and for the hold', async () => {
    const made = await direct()
    const { api, client, pg, lines } = made
    api.pods.set(POD_KEY, 'throw')
    api.onWake = () => {
      setTimeout(() => api.pods.set(POD_KEY, podRow()), 120)
      void pg.listen()
    }
    const c = client()
    c.write('x')
    await c.hears(1)
    expect(lines.filter((l) => l.includes('reading the server of') && l.includes('forbidden'))).toHaveLength(1)
    expect(lines.filter((l) => l.includes('reading the server of') && l.includes('works again'))).toHaveLength(1)
  })

  test('an unsettled wake nobody joins is dropped at its deadline uncounted, and the next caller after it reads the Cluster and wakes again', async () => {
    const made = await direct({ holdLimitMs: 300 })
    const { api, gateway, client } = made
    const first = client()
    first.write('one')
    await sleep(60)
    first.destroy()
    await sleep(500)
    expect(wakes(gateway, 'timed_out')).toBe(0)
    const second = client()
    second.write('two')
    await sleep(100)
    expect(api.count('wake')).toBe(2)
    expect(api.count('get ')).toBe(2)
  })

  test('the Service is the way in when the pod cannot be read (the Role lacks get on pods, or the API is down): the wake goes on as it did, the failure is counted and said once, and no address is asked', async () => {
    const made = await direct()
    const { api, db, gateway, client, lines, pg, service } = made
    service.port = db.port
    api.pods.set(POD_KEY, 'throw')
    api.onWake = () => void sleep(150).then(() => pg.listen())
    const c = client()
    c.write('x')
    await c.hears(1)
    expect(pg.callers).toBe(1)
    expect(pg.asked).toBe(0)
    expect(wakes(gateway, 'woken')).toBe(1)
    expect(lines.filter((l) => l.includes('reading the server of') && l.includes('forbidden'))).toHaveLength(1)
    expect(sample(gateway, 'pg_gateway_api_errors_total', '')).toBeGreaterThanOrEqual(2)
    expect(lines.some((l) => /after the full wake began, through the Service/.test(l))).toBe(true)
  })

  test('a Cluster that names no primary is a wake through the Service: no pod is read', async () => {
    const made = await direct()
    const { api, db, gateway, client, pg, service } = made
    service.port = db.port
    api.clusters.set(DB, WAKING(null))
    api.pods.set(POD_KEY, podRow())
    api.onWake = () => void sleep(100).then(() => pg.listen())
    const c = client()
    c.write('x')
    await c.hears(1)
    expect(api.calls.some((call) => call.startsWith('getPod'))).toBe(false)
    expect(pg.asked).toBe(0)
    expect(wakes(gateway, 'woken')).toBe(1)
  })

  // each pod is made when the wake begins (as the operator makes one), so that what refuses it is its own fault and not that it was made at file load, before the wake, when its creation time is older than the wake's
  const notThisWakes: [string, () => PodRow][] = [
    ['older than the wake (a server that was already there is not the one this wake made)', () => podRow({ created: wholeSecond(Date.now() - 3_600_000) })],
    ['on its way out', () => podRow({ deleting: true })],
    ['that is Failed (it can keep an address the network has freed)', () => podRow({ phase: 'Failed' })],
    ['that is Pending', () => podRow({ phase: 'Pending' })],
    ['of another Cluster (branches of one parent share its login)', () => podRow({ cluster: 'other' })],
    ['one with no creation time', () => ({ ...podRow(), metadata: { ...podRow().metadata, creationTimestamp: undefined } })],
  ]
  for (const [what, make] of notThisWakes) {
    test(`a pod ${what} is never asked or dialed: the wake is through the Service`, async () => {
      const made = await direct()
      const { api, db, gateway, client, pg, service } = made
      service.port = db.port
      api.onWake = () => {
        api.pods.set(POD_KEY, make())
        void sleep(150).then(() => pg.listen())
      }
      const c = client()
      c.write('x')
      await c.hears(1)
      // the Service's server was the stand-in itself: what matters is that the question was never asked
      expect(pg.asked).toBe(0)
      expect(api.count(`getPod ${POD_KEY}`)).toBeGreaterThan(0)
      expect(wakes(gateway, 'woken')).toBe(1)
    })
  }

  test('an address is never reused from an earlier wake: the second wake reads the pod afresh, passes over the old pod that is on its way out and dials the new one, and the old address sees nothing', async () => {
    const made = await direct()
    const { api, client, pg, ips, gateway } = made
    comes(made, 20, 40)
    const first = client()
    first.write('one')
    await first.hears(3)
    expect(pg.callers).toBe(1)
    first.destroy()
    await sleep(60)
    // asleep again; the old pod is still there on its way out when the next wake begins, and a new pod takes its place a moment later
    const next = await StandIn.make()
    cleanups.push(() => next.close())
    const fresh = new Postgres(next)
    ips.set('192.0.2.8', next.port)
    api.pods.set(POD_KEY, podRow({ deleting: true }))
    api.clusters.set(DB, WAKING())
    const askedBefore = pg.asked
    const callersBefore = pg.callers
    api.onWake = () => {
      void fresh.listen()
      setTimeout(() => api.pods.set(POD_KEY, podRow({ uid: 'uid-2', ip: '192.0.2.8' })), 120)
    }
    const second = client()
    second.write('two')
    expect((await second.hears(3)).toString()).toBe('two')
    expect(fresh.callers).toBe(1)
    expect(pg.asked).toBe(askedBefore)
    expect(pg.callers).toBe(callersBefore)
    expect(wakes(gateway, 'woken')).toBe(2)
  })

  test('a pod that is replaced while it is asked starts the finding again from the read: the address asked next is the new pod`s', async () => {
    const made = await direct({}, 1_000_000)
    const { api, client, ips, pg } = made
    const next = await StandIn.make()
    cleanups.push(() => next.close())
    const fresh = new Postgres(next)
    ips.set('192.0.2.8', next.port)
    api.onWake = () => {
      api.pods.set(POD_KEY, podRow())
      void pg.listen()
      void fresh.listen()
      // the first pod only ever says "starting up" (it is the one that goes), the replacement takes logins
      setTimeout(() => api.pods.set(POD_KEY, podRow({ uid: 'uid-2', ip: '192.0.2.8' })), 120)
    }
    const c = client()
    c.write('x')
    await c.hears(1)
    expect(pg.asked).toBeGreaterThan(2)
    expect(pg.callers).toBe(0)
    expect(fresh.callers).toBe(1)
  })

  test('a server that took logins a moment ago and refuses the dial (the pod went) is found again: the address is cleared and read afresh, and the caller is served by the next pod', async () => {
    const next = await StandIn.make()
    cleanups.push(() => next.close())
    // the first pod's address answers the question once and then refuses every dial; the replacement takes its place a moment later
    let asks = 0
    const ports = { live: 0, next: next.port, dead: 0 }
    const made = await direct({ podTarget: (ip) => ({ host: '127.0.0.1', port: ip === '192.0.2.7' ? (++asks === 1 ? ports.live : ports.dead) : ports.next }) })
    const { api, client, pg, gateway } = made
    ports.live = made.db.port
    ports.dead = made.dead
    const fresh = new Postgres(next)
    api.onWake = () => {
      api.pods.set(POD_KEY, podRow())
      void pg.listen()
      void fresh.listen()
      setTimeout(() => api.pods.set(POD_KEY, podRow({ uid: 'uid-2', ip: '192.0.2.8' })), 80)
    }
    const c = client()
    c.write('x')
    await c.hears(1)
    expect(pg.asked).toBe(1)
    expect(pg.callers).toBe(0)
    expect(fresh.callers).toBe(1)
    expect(wakes(gateway, 'woken')).toBe(1)
  })

  describe('a caller that arrives after the wake settled and before the same pod is Ready', () => {
    const awakeWithPrimary = (): ClusterRow => ({ metadata: { annotations: {} }, status: { currentPrimary: 'orders-1', conditions: [{ type: 'cnpg.io/hibernation', status: 'False' }] } })
    /** A wake that has settled through the pod's address, with the pod still not Ready. */
    async function settled(over: Partial<Options> = {}) {
      const made = await direct({ awakeHoldMs: 600, ...over })
      comes(made, 20, 40)
      const c = made.client()
      c.write('one')
      await c.hears(3)
      c.destroy()
      await sleep(40)
      made.api.clusters.set(DB, awakeWithPrimary())
      return made
    }

    test('it is asked and dialed at the pod`s own address (the Service does not lead there yet), counted as a hold that reached', async () => {
      const { client, pg, gateway } = await settled()
      const c = client()
      c.write('two')
      expect((await c.hears(3)).toString()).toBe('two')
      expect(pg.callers).toBe(2)
      expect(holds(gateway, 'reached')).toBe(1)
      expect(wakes(gateway, 'woken')).toBe(1)
    })

    test('once the pod is Ready the Service is the way in, and the address is not used again', async () => {
      const made = await settled()
      made.api.pods.set(POD_KEY, podRow({ ready: true }))
      const c = made.client()
      c.write('two')
      await c.isClosed()
      expect(made.pg.callers).toBe(1)
      expect(holds(made.gateway, 'gave_up')).toBe(1)
    })

    test('a pod that is another one (its UID differs) is not used: the address of an earlier reading is never dialed', async () => {
      const made = await settled()
      made.api.pods.set(POD_KEY, podRow({ uid: 'uid-other' }))
      const c = made.client()
      c.write('two')
      await c.isClosed()
      expect(made.pg.callers).toBe(1)
    })

    test('a pod that cannot be read is no address: the hold goes on through the Service', async () => {
      const made = await settled()
      made.api.pods.set(POD_KEY, 'throw')
      const c = made.client()
      c.write('two')
      await c.isClosed()
      expect(made.pg.callers).toBe(1)
    })
  })

  test('with the wake`s mark patch refused nothing is asked: no pod is read for a wake that was not made', async () => {
    const made = await direct()
    const { api, client } = made
    api.failWake = true
    const c = client()
    c.write('x')
    await c.isClosed()
    expect(api.calls.some((call) => call.startsWith('getPod'))).toBe(false)
  })
})

describe('what a server says to the question', () => {
  const error = (state: string) => errorResponse(state, 'x')
  test('an authentication request of any kind, or any error but "cannot connect now", is a server that takes logins; 57P03 is one that is starting or stopping', () => {
    expect(readAnswer(authRequest())).toBe('open')
    expect(readAnswer(Buffer.from([0x52, 0, 0, 0, 8, 0, 0, 0, 0]))).toBe('open')
    expect(readAnswer(error('57P03'))).toBe('starting')
    expect(readAnswer(error('28000'))).toBe('open')
    expect(readAnswer(error('28P01'))).toBe('open')
    expect(readAnswer(error('53300'))).toBe('open')
  })
  test('it waits for the whole of an error before it reads its state, and gives no answer to what is not a Postgres', () => {
    const whole = error('57P03')
    expect(readAnswer(whole.subarray(0, 3))).toBeUndefined()
    expect(readAnswer(whole.subarray(0, whole.length - 3))).toBeUndefined()
    expect(readAnswer(Buffer.from('HTTP/1.1 400 Bad Request\r\n'))).toBe('unreachable')
    expect(readAnswer(Buffer.from([0x45, 0, 0, 0, 2]))).toBe('unreachable')
    expect(readAnswer(Buffer.from([0x45, 0, 0, 0, 6, 0, 0]))).toBe('unreachable')
  })
})
