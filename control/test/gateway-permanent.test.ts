import { afterEach, describe, expect, test } from 'bun:test'
import { connect } from 'node:net'
import { type ClusterRow, type Options, type ScheduleRow, createGateway } from '../src/gateway/gateway'
import { cleanup, HIBERNATION_ANNOTATION, SUSPENDED_BY_ANNOTATION, DB, names, sleep, freePort, StandIn, FakeApi, route, awake, asleep, Client, cleanups, setup, sample, wakes } from './gateway-harness'

// The Postgres gateway's tests, a permanent database: passed through, its schedules kept. The stand-ins they share, and what the tests are of, are in gateway-harness.ts.

afterEach(cleanup)

/**
 * A permanent route whose Cluster declares no sleep at all (a database that must never sleep, behind the same gateway). The gateway must carry its traffic at the
 * address every route's default is (`<cluster>-rw.<namespace>.svc:5432`) and never act on the Cluster, however long it idles and however many sessions come and go: no fence, no hibernation, no wake, and no schedule suspended or resumed (the
 * Backups and the schedules are listed, which its Role must allow, and nothing is patched).
 */
describe('a permanent route whose Cluster declares no sleep: passed through at its own Service, never acted on', () => {
  const LEDGER = 'ledger/ledger'
  const ledgerSample = (gateway: { metrics(): string }, name: string, labels = '') => sample(gateway, name, labels === '' ? `database="${LEDGER}"` : `database="${LEDGER}",${labels}`)
  /** The ledger as the operator leaves it: no annotation of ours, one ready instance, its primary named. */
  const ledgerRow = (): ClusterRow => ({ metadata: { annotations: {} }, status: { readyInstances: 1, currentPrimary: 'ledger-1', conditions: [{ type: 'cnpg.io/hibernation', status: 'False' }] } })
  const schedule = (name: string): ScheduleRow => ({ metadata: { name, annotations: {} }, spec: { cluster: { name: 'ledger' } } })

  async function ledgerWorld() {
    let skew = 0
    const api = new FakeApi()
    const db = await StandIn.make()
    const port = await freePort()
    const dialed: { host: string; port: number }[] = []
    // no `target`: the gateway's own default decides where it dials, and the stand-in only stands where that address leads
    const gateway = createGateway({
      api,
      names: { ...names, permanentPorts: { from: 1024, to: 65535 } },
      connect: (to) => (dialed.push(to), connect({ host: '127.0.0.1', port: db.port })),
      now: () => Date.now() + skew,
      holdLimitMs: 3000,
      awakeHoldMs: 1000,
      listenHost: '127.0.0.1',
      log: () => {},
    })
    cleanups.push(() => gateway.stop(), () => db.close())
    api.services = [route('ledger', port, LEDGER)]
    api.clusters.set(LEDGER, ledgerRow())
    api.schedules.set(LEDGER, [schedule('ledger-daily'), schedule('ledger-hourly')])
    await db.listen()
    await gateway.refresh()
    const client = () => {
      const c = new Client(port)
      cleanups.push(() => c.destroy())
      return c
    }
    return { api, db, gateway, client, dialed, advance: (minutes: number) => void (skew += minutes * 60_000) }
  }
  const acted = (api: FakeApi) => api.calls.filter((c) => /^(fence|hibernate|unfence|wake|suspend|resume) /.test(c))

  test('a caller is dialed at the Cluster`s read-write Service, `ledger-rw.ledger.svc` on 5432, and its bytes pass untouched; the Cluster is not even read for an awake database', async () => {
    const { api, gateway, client, dialed } = await ledgerWorld()
    const c = client()
    c.write('the startup message')
    expect((await c.hears(19)).toString()).toBe('the startup message')
    expect(dialed).toEqual([{ host: 'ledger-rw.ledger.svc', port: 5432 }])
    expect(api.count('get')).toBe(0)
    expect(ledgerSample(gateway, 'pg_gateway_sessions_open')).toBe(1)
    expect(ledgerSample(gateway, 'pg_gateway_connections_total')).toBe(1)
  })

  test('over three days idle and sessions coming and going, nothing is fenced, hibernated, woken, suspended or resumed, and the schedules and the Backups are listed and never patched', async () => {
    const { api, gateway, client, advance } = await ledgerWorld()
    for (let day = 0; day < 3; day++) {
      const c = client()
      c.write('x')
      await c.hears(1)
      await gateway.tick()
      c.destroy()
      await sleep(80)
      advance(24 * 60)
      await gateway.tick()
      await gateway.tick()
    }
    expect(acted(api)).toEqual([])
    expect(api.lists.filter((l) => l.startsWith('list clusters'))).toContain('list clusters ledger')
    expect(api.calls).toContain('list schedules ledger/ledger')
    expect(api.lists.filter((l) => l.startsWith('list backups'))).toEqual([])
    for (const stage of ['light', 'full']) {
      expect(ledgerSample(gateway, 'pg_gateway_sleeps_total', `stage="${stage}"`)).toBe(0)
      for (const result of ['woken', 'timed_out', 'refused']) expect(ledgerSample(gateway, 'pg_gateway_wakes_total', `stage="${stage}",result="${result}"`)).toBe(0)
    }
    // the Cluster is as the operator left it: no annotation of ours was ever written
    expect((api.clusters.get(LEDGER) as ClusterRow).metadata?.annotations).toEqual({})
    expect(api.schedules.get(LEDGER)!.map((s) => s.spec?.suspend)).toEqual([undefined, undefined])
  })

  test('stopped by hand (hibernated, and not declared to sleep): the caller is closed at once and nothing is woken; the schedules are suspended and marked by the gateway, and resumed only once the Cluster is awake with a ready instance', async () => {
    const { api, db, gateway, client } = await ledgerWorld()
    // nothing answers the dial, so the caller is read against the Cluster
    await db.close()
    api.clusters.set(LEDGER, { metadata: { annotations: { [HIBERNATION_ANNOTATION]: 'on' } }, status: { readyInstances: 0, conditions: [{ type: 'cnpg.io/hibernation', status: 'True' }] } })
    await gateway.tick()
    const c = client()
    c.write('x')
    await c.isClosed()
    expect(api.count('wake')).toBe(0)
    expect(['light', 'full'].reduce((n, stage) => n + ledgerSample(gateway, 'pg_gateway_wakes_total', `stage="${stage}",result="refused"`), 0)).toBe(1)
    expect(acted(api)).toEqual(['suspend ledger/ledger-daily', 'suspend ledger/ledger-hourly'])
    for (const s of api.schedules.get(LEDGER)!) {
      expect(s.spec?.suspend).toBe(true)
      expect(s.metadata.annotations![SUSPENDED_BY_ANNOTATION]).toBe('pg-gateway')
    }
    // the stop is lifted by hand, and the server is not ready yet: the schedules stay suspended
    api.clusters.set(LEDGER, { metadata: { annotations: {} }, status: { readyInstances: 0, conditions: [{ type: 'cnpg.io/hibernation', status: 'False' }] } })
    await gateway.tick()
    await gateway.tick()
    expect(acted(api)).toEqual(['suspend ledger/ledger-daily', 'suspend ledger/ledger-hourly'])
    // ready: the two it marked are resumed, and nothing else is written
    api.clusters.set(LEDGER, ledgerRow())
    await gateway.tick()
    expect(acted(api)).toEqual(['suspend ledger/ledger-daily', 'suspend ledger/ledger-hourly', 'resume ledger/ledger-daily', 'resume ledger/ledger-hourly'])
    expect(api.schedules.get(LEDGER)!.map((s) => s.spec?.suspend)).toEqual([false, false])
    expect(api.count('fence') + api.count('hibernate') + api.count('unfence')).toBe(0)
  })

  test('a schedule somebody suspended by hand is left as it is, and the gateway resumes only what it marked itself (nothing, here)', async () => {
    const { api, gateway } = await ledgerWorld()
    api.schedules.set(LEDGER, [schedule('ledger-daily'), { ...schedule('ledger-hourly'), spec: { cluster: { name: 'ledger' }, suspend: true } }])
    await gateway.tick()
    await gateway.tick()
    expect(acted(api)).toEqual([])
    expect(api.schedules.get(LEDGER)![1]!.spec?.suspend).toBe(true)
  })
})

/**
 * A sleeping permanent database's backup schedules. A permanent database is a route whose port is in the permanent range; here every test route is made
 * one. The gateway reads the Cluster and its schedules and never dials the database for this.
 */
describe('the schedules of a sleeping permanent database are kept', () => {
  const PERMANENT = { ...names, permanentPorts: { from: 1024, to: 65535 } }
  const schedule = (name: string, over: Partial<{ suspend: boolean; marked: boolean; cluster: string }> = {}): ScheduleRow => ({
    metadata: { name, annotations: over.marked ? { [SUSPENDED_BY_ANNOTATION]: 'pg-gateway' } : {} },
    spec: { cluster: { name: over.cluster ?? 'orders' }, ...(over.suspend === undefined ? {} : { suspend: over.suspend }) },
  })
  const withServer = (cluster: ClusterRow, readyInstances = 1): ClusterRow => ({ ...cluster, status: { ...cluster.status, readyInstances } })
  const rowsOf = (api: FakeApi) => api.schedules.get(DB)!
  const find = (api: FakeApi, name: string) => rowsOf(api).find((r) => r.metadata.name === name)!
  const writes = (api: FakeApi) => api.calls.filter((c) => c.startsWith('suspend ') || c.startsWith('resume '))

  async function permanent(over: Partial<Options> = {}) {
    const made = await setup({ names: PERMANENT, ...over })
    made.api.schedules.set(DB, [schedule('orders-daily'), schedule('orders-hourly')])
    return made
  }

  test('asleep: each schedule that is not suspended is suspended and marked as the gateway`s; one somebody suspended by hand is left as it is, unmarked', async () => {
    const { api, gateway } = await permanent()
    api.clusters.set(DB, asleep(true))
    api.schedules.set(DB, [schedule('orders-daily'), schedule('orders-hourly', { suspend: true })])
    await gateway.tick()
    expect(writes(api)).toEqual(['suspend apps/orders-daily'])
    expect(find(api, 'orders-daily').spec!.suspend).toBe(true)
    expect(find(api, 'orders-daily').metadata.annotations![SUSPENDED_BY_ANNOTATION]).toBe('pg-gateway')
    expect(find(api, 'orders-hourly').metadata.annotations).toEqual({})
  })

  test('asleep by hand (not declared to sleep) is asleep too: a backup of a hibernated Cluster fails either way', async () => {
    const { api, gateway } = await permanent()
    api.clusters.set(DB, asleep(false))
    await gateway.tick()
    expect(writes(api).sort()).toEqual(['suspend apps/orders-daily', 'suspend apps/orders-hourly'])
  })

  test('a second look at a database that is still asleep writes nothing: the schedules are suspended already', async () => {
    const { api, gateway } = await permanent()
    api.clusters.set(DB, asleep(true))
    await gateway.tick()
    api.calls.length = 0
    await gateway.tick()
    await gateway.tick()
    expect(writes(api)).toEqual([])
  })

  test('once the database is awake and has a server that is ready, only the schedules the gateway marked are resumed: the one suspended by hand stays suspended', async () => {
    const { api, gateway } = await permanent()
    api.clusters.set(DB, asleep(true))
    api.schedules.set(DB, [schedule('orders-daily'), schedule('orders-hourly', { suspend: true })])
    await gateway.tick()
    api.calls.length = 0
    api.clusters.set(DB, withServer(awake()))
    await gateway.tick()
    expect(writes(api)).toEqual(['resume apps/orders-daily'])
    expect(find(api, 'orders-daily').spec!.suspend).toBe(false)
    expect(find(api, 'orders-daily').metadata.annotations).toEqual({})
    expect(find(api, 'orders-hourly').spec!.suspend).toBe(true)
    api.calls.length = 0
    await gateway.tick()
    expect(writes(api)).toEqual([])
  })

  test('the mark off is not the database answering: while the server is not ready the schedules stay suspended, and are resumed at the first look after it is', async () => {
    const { api, gateway } = await permanent()
    api.clusters.set(DB, asleep(true))
    await gateway.tick()
    // the mark turned off by a wake: awake by the mark, no server yet
    api.clusters.set(DB, withServer(awake(), 0))
    await gateway.tick()
    expect(writes(api)).toEqual(['suspend apps/orders-daily', 'suspend apps/orders-hourly'])
    api.clusters.set(DB, withServer(awake(), 1))
    await gateway.tick()
    expect(writes(api).slice(2).sort()).toEqual(['resume apps/orders-daily', 'resume apps/orders-hourly'])
  })

  test('a database that never slept has its schedules read at most and none written, even one that is suspended by hand', async () => {
    const { api, gateway } = await permanent()
    api.clusters.set(DB, withServer(awake()))
    api.schedules.set(DB, [schedule('orders-daily', { suspend: true }), schedule('orders-hourly')])
    await gateway.tick()
    expect(writes(api)).toEqual([])
    expect(find(api, 'orders-daily').spec!.suspend).toBe(true)
  })

  test('a branch has no schedules: a route outside the permanent range is not looked at, and the Cluster is not even read', async () => {
    const { api, gateway } = await setup({ names: { ...names, permanentPorts: { from: 15000, to: 15999 } } })
    api.clusters.set(DB, asleep(true))
    api.schedules.set(DB, [schedule('orders-daily')])
    await gateway.tick()
    expect(api.calls.filter((c) => c !== 'listServices')).toEqual([])
  })

  test('only the schedules of the database are touched: another Cluster`s are never listed into the change', async () => {
    const { api, gateway } = await permanent()
    api.clusters.set(DB, asleep(true))
    api.schedules.set(DB, [schedule('orders-daily')])
    api.schedules.set('apps/other', [schedule('other-daily', { cluster: 'other' })])
    await gateway.tick()
    expect(writes(api)).toEqual(['suspend apps/orders-daily'])
    expect(api.calls.some((c) => c.includes('other'))).toBe(false)
  })

  test('a Cluster that is not there, or whose namespace cannot be listed, or whose schedules cannot be listed or changed: nothing is written, the failure is counted and said once, and the next look tries again', async () => {
    const lines: string[] = []
    const { api, gateway } = await permanent({ log: (line) => void lines.push(line) })
    api.clusters.delete(DB)
    await gateway.tick()
    expect(writes(api)).toEqual([])
    api.failList = true
    await gateway.tick()
    await gateway.tick()
    expect(lines.filter((l) => l.includes('listing the Clusters of apps failed') || l.includes('listing the Clusters of apps:'))).toHaveLength(1)
    api.failList = false
    api.clusters.set(DB, asleep(true))
    api.failSchedules = true
    await gateway.tick()
    await gateway.tick()
    expect(writes(api)).toEqual([])
    // two failed lists and two failed schedule reads
    expect(sample(gateway, 'pg_gateway_api_errors_total', '')).toBe(4)
    expect(lines.filter((l) => l.includes('keeping the schedules'))).toHaveLength(1)
    api.failSchedules = false
    await gateway.tick()
    expect(writes(api).sort()).toEqual(['suspend apps/orders-daily', 'suspend apps/orders-hourly'])
    expect(lines.some((l) => l.includes('works again'))).toBe(true)
  })

  test('start keeps them every look, with the routes: a database that goes to sleep is suspended within a refresh', async () => {
    const { api, gateway } = await permanent({ refreshMs: 15 })
    api.clusters.set(DB, withServer(awake()))
    gateway.start()
    await sleep(100)
    expect(writes(api)).toEqual([])
    api.clusters.set(DB, asleep(true))
    await sleep(150)
    expect(writes(api).sort()).toEqual(['suspend apps/orders-daily', 'suspend apps/orders-hourly'])
  })

  test('it opens no session by keeping them: the database sees no connection', async () => {
    const { api, db, gateway } = await permanent()
    await db.listen()
    for (const cluster of [asleep(true), withServer(awake())]) {
      api.clusters.set(DB, cluster)
      await gateway.tick()
    }
    expect(db.connections).toBe(0)
  })

  test('a wake and the schedules together: a caller wakes the database while its schedules are kept, and they are resumed once its server is ready', async () => {
    const { api, db, gateway, client } = await permanent()
    api.clusters.set(DB, asleep(true))
    await gateway.tick()
    api.onWake = () => {
      // what the operator does: the mark goes off, the server starts and is ready
      setTimeout(() => api.clusters.set(DB, withServer(awake())), 60)
      setTimeout(() => void db.listen(), 60)
    }
    const c = client()
    c.write('hi')
    expect((await c.hears(2)).toString()).toBe('hi')
    await gateway.tick()
    expect(writes(api).filter((w) => w.startsWith('resume')).sort()).toEqual(['resume apps/orders-daily', 'resume apps/orders-hourly'])
  })
})
