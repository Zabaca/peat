import { afterEach, describe, expect, test } from 'bun:test'
import { connect } from 'node:net'
import { type ClusterRow, type Options, type ScheduleRow, type Stage, MAX_LOGINS, classify } from '../src/gateway/gateway'
import { MIN, cleanup, SLEEP_ENABLED_ANNOTATION, HIBERNATION_ANNOTATION, FENCED_INSTANCES_ANNOTATION, FENCE_ALL, GATEWAY_IDLE_SINCE_ANNOTATION, SUSPENDED_BY_ANNOTATION, DB, names, sleep, until, freePort, StandIn, FakeApi, route, awake, asleep, cleanups, setup, sample, wakes, sleeps, seconds, holds, Postgres, wholeSecond, podRow, POD_KEY, clockOf, isoMinutesAgo, sleeper, lightSleeper } from './gateway-harness'

// The Postgres gateway's tests, the two stages of sleep. The stand-ins they share, and what the tests are of, are in gateway-harness.ts.

afterEach(cleanup)

describe('the two stages of sleep, decided by the gateway', () => {
  /** A gateway of a permanent database (so it has Backups) whose Service leads nowhere and whose pod's address is `192.0.2.7`; the Cluster changes as the operator would change it. */
  async function world(over: Partial<Options> = {}, forBranch = false) {
    const dead = await freePort()
    const lines: string[] = []
    const ips = new Map<string, number>()
    /** Where the Service leads: the stand-in database (as the Service of an awake database does) unless a test says otherwise. */
    const service = { port: dead }
    const clock = clockOf()
    const made = await setup({
      names: forBranch ? names : { ...names, permanentPorts: { from: 1024, to: 65535 } },
      now: clock.now,
      target: () => ({ host: '127.0.0.1', port: service.port }),
      podTarget: (ip) => ({ host: '127.0.0.1', port: ips.get(ip) ?? dead }),
      askRetryMs: 10,
      locateRetryMs: 30,
      log: (line) => lines.push(line),
      ...over,
    })
    const pg = new Postgres(made.db)
    ips.set('192.0.2.7', made.db.port)
    service.port = made.db.port
    made.api.realistic = true
    /** A server the Service can be made to lead to: its connections are the dials of the Service that got through. */
    const svc = await StandIn.make()
    cleanups.push(() => svc.close())
    return { ...made, pg, lines, ips, service, clock, dead, svc }
  }
  const changes = (api: FakeApi) => api.calls.filter((c) => /^(fence|hibernate|unfence|wake) /.test(c))
  const annotationsOf = (api: FakeApi) => (api.clusters.get(DB) as ClusterRow).metadata!.annotations!
  const aMinute = { light: 1 }

  describe('into light sleep', () => {
    test('after the light time with no session: one patch sets the fence on every instance and the gateway`s mark, the moment the last session ended (here, when it first met the database); not a minute before', async () => {
      const { api, clock, gateway } = await world()
      const met = clock.now()
      api.clusters.set(DB, sleeper())
      await gateway.tick()
      clock.advance(29)
      await gateway.tick()
      expect(changes(api)).toEqual([])
      clock.advance(2)
      await gateway.tick()
      expect(changes(api)).toEqual([`fence ${DB}`])
      const annotations = annotationsOf(api)
      expect(annotations[FENCED_INSTANCES_ANNOTATION]).toBe(FENCE_ALL)
      expect(Math.abs(Date.parse(annotations[GATEWAY_IDLE_SINCE_ANNOTATION]!) - met)).toBeLessThan(5000)
      // the mark is an RFC 3339 time that Go's parser takes (kube-state-metrics reads it as a number, and a mark that does not parse pages): UTC with the Z, as `toISOString` writes it
      expect(annotations[GATEWAY_IDLE_SINCE_ANNOTATION]).toMatch(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$/)
      // nothing else of the Cluster is touched, and it is not fenced twice
      expect(annotations[HIBERNATION_ANNOTATION]).toBeUndefined()
      clock.advance(5)
      await gateway.tick()
      expect(changes(api)).toEqual([`fence ${DB}`])
      expect(sleeps(gateway, 'light')).toBe(1)
      expect(sleeps(gateway, 'full')).toBe(0)
    })

    test('the idle time runs from the moment the last session ended, not from when the gateway met the database: a session of 40 minutes is not idle time', async () => {
      const { api, db, clock, gateway, client } = await world()
      api.clusters.set(DB, sleeper())
      await db.listen()
      await gateway.tick()
      const c = client()
      c.write('x')
      await c.hears(1)
      clock.advance(40)
      await gateway.tick()
      // a session is open: idle time does not run
      expect(changes(api)).toEqual([])
      c.destroy()
      await sleep(80)
      clock.advance(29)
      await gateway.tick()
      expect(changes(api)).toEqual([])
      clock.advance(2)
      await gateway.tick()
      expect(changes(api)).toEqual([`fence ${DB}`])
    })

    test('not while a caller waits on the database, however long: a caller on its way in is use', async () => {
      const { api, clock, gateway, client } = await world({ awakeHoldMs: 2_000_000_000, holdLimitMs: 2_000_000_000 })
      api.clusters.set(DB, sleeper())
      await gateway.tick()
      const c = client()
      c.write('x')
      await sleep(150)
      clock.advance(31)
      await gateway.tick()
      expect(changes(api)).toEqual([])
      // it goes: the idle time starts again from there
      c.destroy()
      await sleep(900)
      await gateway.tick()
      expect(changes(api)).toEqual([])
      clock.advance(31)
      await gateway.tick()
      expect(changes(api)).toEqual([`fence ${DB}`])
    })

    test('not while a wake is under way or unsettled, and a woken server stays up its whole light time (the idle time starts at the wake)', async () => {
      const { api, clock, gateway, client } = await world({ holdLimitMs: 2_000_000_000, awakeHoldMs: 2_000_000_000 })
      api.clusters.set(DB, sleeper({ hibernated: true, condition: true }))
      await gateway.tick()
      const c = client()
      c.write('x')
      await sleep(150)
      expect(api.count('wake')).toBe(1)
      c.destroy()
      await sleep(900)
      // the server never came: the wake is unsettled and kept
      clock.advance(31)
      await gateway.tick()
      expect(changes(api)).toEqual([`wake ${DB}`])
    })

    test('a database that was asleep and is awake now, whoever woke it, starts its idle time at the look that sees it awake', async () => {
      const { api, clock, gateway } = await world()
      api.clusters.set(DB, sleeper({ hibernated: true, condition: true }))
      await gateway.tick()
      clock.advance(100)
      api.clusters.set(DB, sleeper())
      await gateway.tick()
      clock.advance(29)
      await gateway.tick()
      expect(changes(api)).toEqual([])
      clock.advance(2)
      await gateway.tick()
      expect(changes(api)).toEqual([`fence ${DB}`])
    })

    test('not while a Backup of its Cluster is unfinished, and a Backup of another Cluster or a finished one does not hold it', async () => {
      const { api, clock, gateway, lines } = await world()
      api.clusters.set(DB, sleeper())
      await gateway.tick()
      clock.advance(31)
      api.backups.set('apps/b', [{ spec: { cluster: { name: 'orders' } }, status: { phase: 'running' } }])
      await gateway.tick()
      expect(changes(api)).toEqual([])
      api.backups.set('apps/b', [{ spec: { cluster: { name: 'orders' } } }])
      await gateway.tick()
      expect(changes(api)).toEqual([])
      api.backups.set('apps/b', [
        { spec: { cluster: { name: 'other' } }, status: { phase: 'running' } },
        { spec: { cluster: { name: 'orders' } }, status: { phase: 'completed' } },
        { spec: { cluster: { name: 'orders' } }, status: { phase: 'failed' } },
      ])
      await gateway.tick()
      expect(changes(api)).toEqual([`fence ${DB}`])
      expect(lines.length).toBeGreaterThan(0)
    })

    test('a list of Backups that cannot be read is an unfinished Backup: nothing sleeps on a guess, and the fault is counted and said once', async () => {
      const { api, clock, gateway, lines } = await world()
      api.clusters.set(DB, sleeper())
      await gateway.tick()
      clock.advance(31)
      api.failBackups = true
      await gateway.tick()
      await gateway.tick()
      expect(changes(api)).toEqual([])
      expect(lines.filter((l) => l.includes('listing the Backups of apps'))).toHaveLength(1)
      api.failBackups = false
      await gateway.tick()
      expect(changes(api)).toEqual([`fence ${DB}`])
    })

    test('a branch has no Backups, so none is listed for it', async () => {
      const { api, clock, gateway } = await world({}, true)
      api.clusters.set(DB, sleeper())
      await gateway.tick()
      clock.advance(31)
      await gateway.tick()
      expect(changes(api)).toEqual([`fence ${DB}`])
      expect(api.lists.filter((l) => l.startsWith('list backups'))).toEqual([])
    })

    test('only a database declared to sleep with a light time is put to sleep; one stopped by hand is left as it is', async () => {
      const { api, clock, gateway } = await world()
      for (const row of [
        sleeper({ declared: false }),
        { ...sleeper(), metadata: { annotations: { [SLEEP_ENABLED_ANNOTATION]: 'true' } } } as ClusterRow,
        sleeper({ fence: '["orders-1"]' }),
        sleeper({ fence: FENCE_ALL }),
        sleeper({ hibernated: true, condition: true, declared: false }),
      ]) {
        api.clusters.set(DB, row)
        await gateway.tick()
        clock.advance(1000)
        await gateway.tick()
      }
      expect(changes(api)).toEqual([])
    })

    test('a database with no route is never touched, whatever its Cluster says', async () => {
      const { api, clock, gateway } = await world()
      api.clusters.set('ledger/ledger', sleeper())
      api.clusters.set(DB, sleeper())
      await gateway.tick()
      clock.advance(1000)
      await gateway.tick()
      expect(changes(api)).toEqual([`fence ${DB}`])
      expect(api.calls.some((c) => c.includes('ledger/'))).toBe(false)
      expect(api.lists).not.toContain('list clusters ledger')
    })

    test('a failed list of Clusters changes nothing, is said once and counted each time; the next look goes on', async () => {
      const { api, clock, gateway, lines } = await world()
      api.clusters.set(DB, sleeper())
      await gateway.tick()
      clock.advance(31)
      api.failList = true
      await gateway.tick()
      await gateway.tick()
      expect(changes(api)).toEqual([])
      expect(lines.filter((l) => l.includes('listing the Clusters of apps'))).toHaveLength(1)
      expect(sample(gateway, 'pg_gateway_api_errors_total', '')).toBe(2)
      api.failList = false
      await gateway.tick()
      expect(changes(api)).toEqual([`fence ${DB}`])
      expect(lines.some((l) => l.includes('listing the Clusters of apps works again'))).toBe(true)
    })

    test('the Clusters of a namespace are listed once per look, not once per database', async () => {
      const { api, gateway, port } = await world()
      const other = await freePort()
      api.services = [route('orders', port), route('second', other, 'apps/second')]
      await gateway.refresh()
      api.clusters.set(DB, sleeper())
      api.clusters.set('apps/second', sleeper())
      await gateway.tick()
      expect(api.lists.filter((l) => l === 'list clusters apps')).toHaveLength(1)
    })
  })

  describe('into full sleep', () => {
    test('from light sleep, once the full time has passed counted from the gateway`s mark: the hibernation mark is set and the fence and the mark are kept; they come off only once the pod is gone (the condition is true)', async () => {
      const { api, clock, gateway } = await world()
      api.clusters.set(DB, lightSleeper(clock, 359))
      await gateway.tick()
      expect(changes(api)).toEqual([])
      clock.advance(2)
      await gateway.tick()
      expect(changes(api)).toEqual([`hibernate ${DB}`])
      expect(api.hibernateIdleMs).toEqual([360 * MIN]) // the full time, which is what another gateway`s session is held against
      expect(annotationsOf(api)[HIBERNATION_ANNOTATION]).toBe('on')
      expect(annotationsOf(api)[FENCED_INSTANCES_ANNOTATION]).toBe(FENCE_ALL)
      expect(sleeps(gateway, 'full')).toBe(1)
      // the pod is still there: the fence stays (lifted now it would start Postgres for a moment)
      await gateway.tick()
      await gateway.tick()
      expect(changes(api)).toEqual([`hibernate ${DB}`])
      // the pod is gone
      const row = api.clusters.get(DB) as ClusterRow
      api.clusters.set(DB, { ...row, status: { ...row.status, conditions: [{ type: 'cnpg.io/hibernation', status: 'True' }] } })
      await gateway.tick()
      expect(changes(api)).toEqual([`hibernate ${DB}`, `unfence ${DB}`])
      expect(annotationsOf(api)[FENCED_INSTANCES_ANNOTATION]).toBeUndefined()
      expect(annotationsOf(api)[GATEWAY_IDLE_SINCE_ANNOTATION]).toBeUndefined()
      expect(annotationsOf(api)[HIBERNATION_ANNOTATION]).toBe('on')
      await gateway.tick()
      expect(changes(api)).toEqual([`hibernate ${DB}`, `unfence ${DB}`])
    })

    test('the fence and the gateway`s mark are never apart: through light sleep, the way on to full sleep, the full sleep itself and both wakes, every state the Cluster is left in has both or neither (a fence without its mark reads as stopped by hand and pages)', async () => {
      const { api, clock, gateway, client, pg } = await world({ holdLimitMs: 2_000_000_000, awakeHoldMs: 2_000_000_000 })
      const together = () => {
        const a = annotationsOf(api)
        expect(a[FENCED_INSTANCES_ANNOTATION] === undefined, JSON.stringify(a)).toBe(a[GATEWAY_IDLE_SINCE_ANNOTATION] === undefined)
      }
      api.clusters.set(DB, sleeper())
      await gateway.tick()
      together()
      clock.advance(31)
      await gateway.tick()
      together()
      expect(annotationsOf(api)[FENCED_INSTANCES_ANNOTATION]).toBe(FENCE_ALL)
      clock.advance(360)
      await gateway.tick()
      together()
      expect(annotationsOf(api)[HIBERNATION_ANNOTATION]).toBe('on')
      const row = api.clusters.get(DB) as ClusterRow
      api.clusters.set(DB, { ...row, status: { ...row.status, conditions: [{ type: 'cnpg.io/hibernation', status: 'True' }] } })
      await gateway.tick()
      together()
      expect(annotationsOf(api)[FENCED_INSTANCES_ANNOTATION]).toBeUndefined()
      // a full wake, then a light sleep and a light wake
      let listening = false
      api.onWake = () => {
        // the operator makes the pod and clears the hibernation condition
        const woken = api.clusters.get(DB) as ClusterRow
        api.clusters.set(DB, { ...woken, status: { ...woken.status, conditions: [{ type: 'cnpg.io/hibernation', status: 'False' }] } })
        setTimeout(() => api.pods.set(POD_KEY, podRow()), 20)
        if (!listening) {
          listening = true
          setTimeout(() => void pg.listen(), 40)
        }
      }
      const c = client()
      c.write('x')
      await c.hears(1)
      together()
      c.destroy()
      await sleep(100)
      clock.advance(31)
      await gateway.tick()
      together()
      expect(annotationsOf(api)[FENCED_INSTANCES_ANNOTATION]).toBe(FENCE_ALL)
      const d = client()
      d.write('y')
      await d.hears(1)
      together()
      expect(annotationsOf(api)[FENCED_INSTANCES_ANNOTATION]).toBeUndefined()
    })

    test('a restart of the gateway starts every idle time again but keeps the full time from the mark: a database in light sleep for 359 minutes is hibernated 2 minutes later, and an awake one is not fenced for its whole light time', async () => {
      const first = await world()
      first.api.clusters.set(DB, lightSleeper(first.clock, 359))
      await first.gateway.tick()
      expect(changes(first.api)).toEqual([])
      const awake = await world()
      awake.api.clusters.set(DB, sleeper())
      // it may have been idle for hours as far as the Cluster can say, but this gateway has only just met it: its idle time runs from here
      await awake.gateway.tick()
      expect(changes(awake.api)).toEqual([])
      awake.clock.advance(29)
      await awake.gateway.tick()
      expect(changes(awake.api)).toEqual([])
      awake.clock.advance(2)
      await awake.gateway.tick()
      expect(changes(awake.api)).toEqual([`fence ${DB}`])
    })

    test('from awake, when the light time is not shorter than the full time, or none is declared (the Cluster before the two stages): the hibernation alone, at the light time, no fence', async () => {
      for (const row of [sleeper({ light: 30, full: 30 }), sleeper({ light: 30, full: 10 }), sleeper({ light: 30, full: null })]) {
        const { api, clock, gateway } = await world()
        api.clusters.set(DB, row)
        await gateway.tick()
        clock.advance(29)
        await gateway.tick()
        expect(changes(api)).toEqual([])
        clock.advance(2)
        await gateway.tick()
        expect(changes(api)).toEqual([`hibernate ${DB}`])
        expect(annotationsOf(api)[FENCED_INSTANCES_ANNOTATION]).toBeUndefined()
        expect(annotationsOf(api)[GATEWAY_IDLE_SINCE_ANNOTATION]).toBeUndefined()
      }
    })

    test('a full time of `never` keeps a database in light sleep for good; and it is fenced, not hibernated, at its light time', async () => {
      const kept = await world()
      kept.api.clusters.set(DB, lightSleeper(kept.clock, 10, { full: 'never' }))
      await kept.gateway.tick()
      kept.clock.advance(100_000)
      await kept.gateway.tick()
      expect(changes(kept.api)).toEqual([])
      const fresh = await world()
      fresh.api.clusters.set(DB, sleeper({ full: 'never' }))
      await fresh.gateway.tick()
      fresh.clock.advance(31)
      await fresh.gateway.tick()
      expect(changes(fresh.api)).toEqual([`fence ${DB}`])
    })

    test('not while a caller waits, a wake is under way or a Backup is unfinished; a full time that is no number is no full time', async () => {
      const { api, clock, gateway } = await world()
      api.clusters.set(DB, lightSleeper(clock, 400))
      api.backups.set('apps/b', [{ spec: { cluster: { name: 'orders' } }, status: { phase: 'started' } }])
      await gateway.tick()
      expect(changes(api)).toEqual([])
      api.backups.set('apps/b', [])
      const bad = await world()
      bad.api.clusters.set(DB, lightSleeper(bad.clock, 4000, { full: 'soon' as unknown as number }))
      await bad.gateway.tick()
      expect(changes(bad.api)).toEqual([])
      await gateway.tick()
      expect(changes(api)).toEqual([`hibernate ${DB}`])
    })
  })

  describe('the state callers meet, and the wakes', () => {
    /** A light sleeper whose pod is there, Postgres restarting after the fence is lifted: "starting up" `startingFor` times, then it takes logins, 50 ms after the patch. */
    async function lightWorld(startingFor = 3, over: Partial<Options> = {}) {
      const made = await world({ holdLimitMs: 2_000_000_000, awakeHoldMs: 2_000_000_000, ...over })
      // the Service leads nowhere: what a light wake does is read from the pod's own address
      made.service.port = made.dead
      made.pg.startingFor = startingFor
      made.api.clusters.set(DB, lightSleeper(made.clock, 40))
      made.api.pods.set(POD_KEY, podRow({ created: wholeSecond(Date.now() - 3_600_000) }))
      made.api.onWake = () => setTimeout(() => void made.pg.listen(), 50)
      return made
    }

    test('a caller of a database in light sleep is woken at once: the fence and the gateway`s mark come off in one patch, and the caller is passed to the pod`s own address only once the server takes logins, with "starting up" answered by asking again and never by a login', async () => {
      const { api, client, gateway, pg, lines } = await lightWorld(3)
      await gateway.tick()
      const c = client()
      c.write('hello')
      expect((await c.hears(5)).toString()).toBe('hello')
      expect(api.wakeStages).toEqual(['light'])
      expect(changes(api)).toEqual([`wake ${DB}`])
      expect(annotationsOf(api)[FENCED_INSTANCES_ANNOTATION]).toBeUndefined()
      expect(annotationsOf(api)[GATEWAY_IDLE_SINCE_ANNOTATION]).toBeUndefined()
      // "starting up" three times, never answered, then the yes; the caller is the only connection that was not a question
      expect(pg.answeredStarting).toBe(3)
      expect(pg.sentAfterStartup).toBe(0)
      expect(pg.callers).toBe(1)
      expect(wakes(gateway, 'woken', 'light')).toBe(1)
      expect(wakes(gateway, 'woken', 'full')).toBe(0)
      expect(seconds(gateway, 'count', 'light')).toBe(1)
      expect(seconds(gateway, 'sum', 'light')).toBeLessThan(1)
      expect(lines.some((l) => l.includes("light wake began, by the server's own address"))).toBe(true)
    })

    test('the Service is not dialed for a database last read as asleep (the first dial is skipped: the Cluster is known), nor by a light wake while it looks for the pod`s address: the fenced pod is still an endpoint, and a dial would connect before Postgres takes logins', async () => {
      const made = await lightWorld(2)
      const { api, client, gateway, svc } = made
      await svc.listen()
      made.service.port = svc.port
      await gateway.tick()
      const c = client()
      c.write('x')
      await c.hears(1)
      expect(svc.connections).toBe(0)
      expect(api.count('wake')).toBe(1)
      expect(wakes(gateway, 'woken', 'light')).toBe(1)
    })

    test('a light wake whose pod cannot be read goes through the Service after the grace: slower, never stuck', async () => {
      const made = await lightWorld(0, { lightDirectGraceMs: 150 })
      const { api, client, gateway, svc } = made
      svc.listen()
      await sleep(10)
      made.service.port = svc.port
      api.pods.set(POD_KEY, 'throw')
      await gateway.tick()
      const started = Date.now()
      const c = client()
      c.write('x')
      await c.hears(1)
      expect(Date.now() - started).toBeGreaterThanOrEqual(140)
      expect(svc.connections).toBe(1)
      expect(wakes(gateway, 'woken', 'light')).toBe(1)
    })

    test('an awake database is dialed first, as before, and a database last read as asleep is not: the Service answers the one and never sees the other', async () => {
      const made = await world({ awakeHoldMs: 800 })
      const { api, client, gateway, svc } = made
      await svc.listen()
      made.service.port = svc.port
      api.clusters.set(DB, sleeper())
      await gateway.tick()
      const a = client()
      a.write('x')
      await a.hears(1)
      expect(svc.connections).toBe(1)
      expect(api.count('wake')).toBe(0)
      a.destroy()
      api.clusters.set(DB, sleeper({ hibernated: true, condition: true }))
      await gateway.tick()
      let atWake = -1
      api.onWake = () => (atWake = svc.connections)
      const b = client()
      b.write('y')
      await sleep(150)
      expect(atWake).toBe(1)
      expect(api.count('wake')).toBe(1)
    })

    test('a database in full sleep carries its stage: a full wake removes any fence and mark left from the way down in the same patch as it turns the hibernation off, and is counted and timed as full', async () => {
      const { api, clock, client, gateway, pg } = await world({ holdLimitMs: 2_000_000_000 })
      api.clusters.set(DB, sleeper({ hibernated: true, condition: true, fence: FENCE_ALL, idleSince: isoMinutesAgo(clock, 400) }))
      pg.startingFor = 1
      api.onWake = () => {
        setTimeout(() => api.pods.set(POD_KEY, podRow()), 30)
        setTimeout(() => void pg.listen(), 60)
      }
      await gateway.tick()
      const c = client()
      c.write('x')
      await c.hears(1)
      expect(api.wakeStages).toEqual(['full'])
      expect(annotationsOf(api)[HIBERNATION_ANNOTATION]).toBe('off')
      expect(annotationsOf(api)[FENCED_INSTANCES_ANNOTATION]).toBeUndefined()
      expect(annotationsOf(api)[GATEWAY_IDLE_SINCE_ANNOTATION]).toBeUndefined()
      expect(wakes(gateway, 'woken', 'full')).toBe(1)
      expect(wakes(gateway, 'woken', 'light')).toBe(0)
      expect(seconds(gateway, 'count', 'full')).toBe(1)
      expect(seconds(gateway, 'count', 'light')).toBe(0)
    })

    test('a fence that is not the gateway`s (no mark, or not the whole-Cluster fence) is a stop by hand even on a database declared to sleep: the caller is refused at once, nothing is woken and the fence is not lifted; counted refused, in the light stage', async () => {
      for (const row of [sleeper({ fence: FENCE_ALL }), sleeper({ fence: '["orders-1"]', idleSince: new Date().toISOString() })]) {
        const { api, client, gateway } = await world()
        api.clusters.set(DB, row)
        await gateway.tick()
        const started = Date.now()
        const c = client()
        c.write('x')
        await c.isClosed()
        expect(Date.now() - started).toBeLessThan(1000)
        expect(api.count('wake')).toBe(0)
        expect(annotationsOf(api)[FENCED_INSTANCES_ANNOTATION]).toBe(row.metadata!.annotations![FENCED_INSTANCES_ANNOTATION])
        expect(wakes(gateway, 'refused', 'light')).toBe(1)
        expect(wakes(gateway, 'refused', 'full')).toBe(0)
      }
    })

    test('a hibernation by hand on a database not declared to sleep is still refused, in the full stage', async () => {
      const { api, client, gateway } = await world()
      api.clusters.set(DB, sleeper({ declared: false, hibernated: true, condition: true }))
      await gateway.tick()
      const c = client()
      await c.isClosed()
      expect(api.count('wake')).toBe(0)
      expect(wakes(gateway, 'refused', 'full')).toBe(1)
    })

    test('an empty fence is awake: the caller is passed through and nothing is woken', async () => {
      const { api, db, client, gateway } = await world()
      api.clusters.set(DB, sleeper({ fence: '[]' }))
      await db.listen()
      await gateway.tick()
      const c = client()
      c.write('x')
      await c.hears(1)
      expect(api.count('wake')).toBe(0)
    })
  })

  describe('one change at a time, and only on the Cluster that was read (review fix round)', () => {
    /** A gate every sleep patch waits at, until `release()`: the window in which the patch is in flight. */
    const gated = (api: FakeApi) => {
      let release!: () => void
      api.patchGate = new Promise<void>((resolve) => (release = resolve))
      return release
    }
    const inFlight = async (api: FakeApi) => {
      while (api.patchStarted === 0) await sleep(2)
    }
    const oldPod = () => podRow({ created: wholeSecond(Date.now() - 3_600_000) })

    test('a caller that arrives while the fence is in flight is held, not dialed: no session is opened for the fence to end, and it is served by a light wake once the fence has landed', async () => {
      const { api, db, clock, gateway, client, pg } = await world({ stoppedWaitMs: 150, holdLimitMs: 2_000_000_000, awakeHoldMs: 2_000_000_000 })
      api.clusters.set(DB, sleeper())
      api.pods.set(POD_KEY, oldPod())
      await db.listen()
      await gateway.tick()
      clock.advance(31)
      const release = gated(api)
      const tick = gateway.tick()
      await inFlight(api)
      const c = client()
      c.write('hello')
      await sleep(150)
      // the Service would have answered (the stand-in listens) and Postgres is still up: nothing was passed
      expect(pg.callers).toBe(0)
      expect(sample(gateway, 'pg_gateway_sessions_open')).toBe(0)
      expect(c.closed).toBe(false)
      release()
      await tick
      expect(changes(api)).toContain(`fence ${DB}`)
      expect((await c.hears(5)).toString()).toBe('hello')
      expect(api.wakeStages).toEqual(['light'])
      expect(wakes(gateway, 'woken', 'light')).toBe(1)
    })

    test('the same for the hibernation from awake (the light time not shorter than the full time): the caller is held, and woken after it as a full wake', async () => {
      const { api, clock, gateway, client, pg } = await world({ holdLimitMs: 2_000_000_000, awakeHoldMs: 2_000_000_000 })
      api.clusters.set(DB, sleeper({ full: 30 }))
      pg.startingFor = 0
      api.onWake = () => {
        setTimeout(() => api.pods.set(POD_KEY, podRow()), 20)
        setTimeout(() => void pg.listen(), 40)
      }
      await gateway.tick()
      clock.advance(31)
      const release = gated(api)
      const tick = gateway.tick()
      await inFlight(api)
      const c = client()
      c.write('hello')
      await sleep(100)
      expect(pg.callers).toBe(0)
      release()
      await tick
      expect((await c.hears(5)).toString()).toBe('hello')
      expect(api.wakeStages).toEqual(['full'])
      expect(annotationsOf(api)[HIBERNATION_ANNOTATION]).toBe('off')
    })

    test('a caller that arrives while the hibernation from light sleep is in flight is woken as the full wake it has become: the wake reads the Cluster after the patch settled, so the Cluster does not end hibernated while the caller waits on a light wake that can never find its pod, and no light wake is counted timed out', async () => {
      const { api, clock, gateway, client, pg } = await world({ holdLimitMs: 2_000_000_000, awakeHoldMs: 2_000_000_000 })
      api.clusters.set(DB, lightSleeper(clock, 359))
      api.pods.set(POD_KEY, oldPod())
      api.onWake = () => {
        setTimeout(() => api.pods.set(POD_KEY, podRow()), 20)
        setTimeout(() => void pg.listen(), 40)
      }
      await gateway.tick()
      clock.advance(2)
      const release = gated(api)
      const tick = gateway.tick()
      await inFlight(api)
      const c = client()
      c.write('x')
      await sleep(100)
      // the wake has not read the Cluster yet: nothing is decided until the patch has settled
      expect(api.wakeStages).toEqual([])
      release()
      await tick
      expect((await c.hears(1)).toString()).toBe('x')
      expect(api.wakeStages).toEqual(['full'])
      expect(annotationsOf(api)[HIBERNATION_ANNOTATION]).toBe('off')
      expect(annotationsOf(api)[FENCED_INSTANCES_ANNOTATION]).toBeUndefined()
      expect(wakes(gateway, 'timed_out', 'light')).toBe(0)
      expect(wakes(gateway, 'woken', 'full')).toBe(1)
    })

    test('a patch the API refuses (409) or that fails leaves the database as it was and its callers as they were: it is decided again at the next look', async () => {
      const { api, db, clock, gateway, client, lines } = await world()
      api.clusters.set(DB, sleeper())
      await db.listen()
      await gateway.tick()
      clock.advance(31)
      const release = gated(api)
      const tick = gateway.tick()
      await inFlight(api)
      // the Cluster changes under the patch (the operator, the declaration's writer): the patch names a version that is gone
      api.clusters.set(DB, { ...sleeper(), metadata: { annotations: { ...sleeper().metadata!.annotations, 'a-label': 'x' } } })
      const c = client()
      c.write('x')
      release()
      await tick
      expect(annotationsOf(api)[FENCED_INSTANCES_ANNOTATION]).toBeUndefined()
      expect(lines.some((l) => l.includes('not put to sleep now'))).toBe(true)
      // the caller was held for the sleep, found the database awake, and was served by the hold
      expect((await c.hears(1)).toString()).toBe('x')
      expect(sample(gateway, 'pg_gateway_api_errors_total', '')).toBe(0)
    })

    test('the writer of the declaration takes the sleep declaration off while the look lists the Backups: the fence names the version the decision was made on, is refused, and a Cluster that is not declared to sleep is never fenced', async () => {
      const { api, clock, gateway } = await world()
      api.clusters.set(DB, sleeper())
      await gateway.tick()
      clock.advance(31)
      let release!: () => void
      const gate = new Promise<void>((resolve) => (release = resolve))
      let started = false
      api.listBackups = async () => {
        started = true
        await gate
        return []
      }
      const tick = gateway.tick()
      while (!started) await sleep(2)
      // a declaration of `sleep: never`: the three annotations off
      api.clusters.set(DB, { ...sleeper(), metadata: { annotations: {} } })
      release()
      await tick
      expect(annotationsOf(api)[FENCED_INSTANCES_ANNOTATION]).toBeUndefined()
      expect(classify(api.clusters.get(DB) as ClusterRow, names)).toBe('awake')
      // and at the next look, with the declaration gone, nothing is done either
      clock.advance(31)
      await gateway.tick()
      expect(annotationsOf(api)[FENCED_INSTANCES_ANNOTATION]).toBeUndefined()
    })

    test('a row listed before a light wake is not taken in after it: the old mark is not taken back, the database that was used moments ago is not hibernated, and its state is not set back to light sleep', async () => {
      const { api, db, clock, gateway, client } = await world({ holdLimitMs: 20_000, awakeHoldMs: 20_000 })
      const pg = new Postgres(db)
      api.clusters.set(DB, lightSleeper(clock, 400))
      api.pods.set(POD_KEY, oldPod())
      api.onWake = () => setTimeout(() => void pg.listen(), 20)
      let release!: () => void
      const gate = new Promise<void>((resolve) => (release = resolve))
      const list = api.listClusters.bind(api)
      let listed = false
      api.listClusters = async (namespace: string) => {
        const rows = await list(namespace)
        listed = true
        await gate
        return rows
      }
      const tick = gateway.tick()
      while (!listed) await sleep(2)
      const c = client()
      c.write('x')
      await c.hears(1)
      c.destroy()
      await sleep(150)
      release()
      await tick
      expect(api.calls.filter((call) => call.startsWith('hibernate '))).toEqual([])
      expect(annotationsOf(api)[HIBERNATION_ANNOTATION]).toBeUndefined()
      // and the next look, on a fresh list, leaves a database used a moment ago alone
      api.listClusters = list
      await gateway.tick()
      expect(api.calls.filter((call) => call.startsWith('hibernate '))).toEqual([])
    })

    test('a gateway never patches a Cluster whose row carries no version: a decision is not applied to a Cluster that may no longer be the one it was made about', async () => {
      const { api, clock, gateway } = await world()
      api.clusters.set(DB, sleeper())
      const list = api.listClusters.bind(api)
      api.listClusters = async (namespace: string) => (await list(namespace)).map((r) => ({ ...r, metadata: { ...r.metadata, resourceVersion: undefined } }))
      await gateway.tick()
      clock.advance(31)
      await gateway.tick()
      expect(changes(api)).toEqual([])
    })

    test('a light wake begun right after the gateway`s own fence takes a yes only after an ask has seen the server stopped: the Postgres that has not begun to stop is not passed a caller', async () => {
      const { api, clock, gateway, client, pg } = await world({ holdLimitMs: 2_000_000_000, awakeHoldMs: 2_000_000_000, stoppedWaitMs: 2_000 })
      api.clusters.set(DB, sleeper())
      api.pods.set(POD_KEY, oldPod())
      // up for two more questions, then stopped, then up again
      pg.script = ['open', 'open', 'starting', 'starting']
      await pg.listen()
      await gateway.tick()
      clock.advance(31)
      await gateway.tick()
      expect(changes(api)).toEqual([`fence ${DB}`])
      const c = client()
      c.write('x')
      expect((await c.hears(1)).toString()).toBe('x')
      expect(pg.asked).toBeGreaterThanOrEqual(5)
      // no question was answered with a caller already passed, and the caller came after the server had been seen stopped
      expect(pg.answeredStarting).toBe(2)
      expect(pg.callersAtAsk.every((n) => n === 0)).toBe(true)
      expect(pg.callers).toBe(1)
    })

    test('and when the server is never stopped (the fence was lifted before the instance manager acted) the caller is passed after the bound, not held for good', async () => {
      const { api, clock, gateway, client, pg } = await world({ holdLimitMs: 2_000_000_000, awakeHoldMs: 2_000_000_000, stoppedWaitMs: 400 })
      api.clusters.set(DB, sleeper())
      api.pods.set(POD_KEY, oldPod())
      await pg.listen()
      await gateway.tick()
      clock.advance(31)
      await gateway.tick()
      const started = Date.now()
      const c = client()
      c.write('x')
      await c.hears(1)
      expect(Date.now() - started).toBeGreaterThanOrEqual(350)
      expect(Date.now() - started).toBeLessThan(2_000)
    })

    test('a light wake long after the fence is not held to see the server stopped', async () => {
      const made = await world({ holdLimitMs: 2_000_000_000, awakeHoldMs: 2_000_000_000, stoppedWaitMs: 2_000 })
      const { api, clock, gateway, client, pg } = made
      made.service.port = made.dead
      api.clusters.set(DB, lightSleeper(clock, 40))
      api.pods.set(POD_KEY, oldPod())
      await pg.listen()
      await gateway.tick()
      const started = Date.now()
      const c = client()
      c.write('x')
      await c.hears(1)
      expect(Date.now() - started).toBeLessThan(500)
    })

    test('the schedules are suspended first, then the Backups looked at again, then the Cluster fenced: no Backup can be made between the look and the fence; a running Backup is seen first, so the schedules are not suspended at every look for as long as it runs', async () => {
      const { api, clock, gateway } = await world()
      const order: string[] = []
      const backups = api.listBackups.bind(api)
      api.listBackups = async (ns: string) => (order.push('backups'), backups(ns))
      const suspend = api.suspendSchedule.bind(api)
      api.suspendSchedule = async (ns: string, name: string) => (order.push(`suspend ${name}`), suspend(ns, name))
      const fence = api.fence.bind(api)
      api.fence = async (ns: string, name: string, since: string, version: string) => (order.push('fence'), fence(ns, name, since, version))
      api.schedules.set(DB, [{ metadata: { name: 'orders-daily', annotations: {} }, spec: { cluster: { name: 'orders' } } }])
      api.clusters.set(DB, sleeper())
      await gateway.tick()
      clock.advance(31)
      api.backups.set('apps/b', [{ spec: { cluster: { name: 'orders' } }, status: { phase: 'running' } }])
      await gateway.tick()
      await gateway.tick()
      expect(order.filter((o) => o.startsWith('suspend'))).toEqual([])
      order.length = 0
      api.backups.set('apps/b', [])
      await gateway.tick()
      expect(order).toEqual(['backups', 'suspend orders-daily', 'backups', 'fence'])
    })

    test('a Cluster that disappears under a route and is made again has its whole idle time: it is not fenced at the first look after it reappears', async () => {
      const { api, clock, gateway } = await world()
      api.clusters.set(DB, sleeper())
      await gateway.tick()
      clock.advance(31)
      api.clusters.delete(DB)
      await gateway.tick()
      api.clusters.set(DB, sleeper())
      await gateway.tick()
      expect(changes(api)).toEqual([])
      clock.advance(31)
      await gateway.tick()
      expect(changes(api)).toEqual([`fence ${DB}`])
    })

    test('the move from light to full sleep waits for a session that is open and for a caller that waits', async () => {
      const open = await world()
      open.api.clusters.set(DB, sleeper())
      await open.db.listen()
      await open.gateway.tick()
      const c = open.client()
      c.write('x')
      await c.hears(1)
      // the Cluster reads light sleep for 400 minutes while a session is open through the gateway
      open.api.clusters.set(DB, lightSleeper(open.clock, 400))
      open.clock.advance(5)
      await open.gateway.tick()
      expect(open.api.calls.filter((call) => call.startsWith('hibernate '))).toEqual([])
      // the session ends: nothing holds the move any longer, and the mark says how long it has been light
      c.destroy()
      await sleep(80)
      await open.gateway.tick()
      expect(open.api.calls.filter((call) => call.startsWith('hibernate '))).toHaveLength(1)

      const waiting = await world({ holdLimitMs: 2_000_000_000, awakeHoldMs: 2_000_000_000 })
      waiting.api.realistic = false
      waiting.api.clusters.set(DB, lightSleeper(waiting.clock, 300))
      waiting.api.pods.set(POD_KEY, oldPod())
      await waiting.gateway.tick()
      const d = waiting.client()
      d.write('y')
      await sleep(150)
      expect(waiting.api.count('wake')).toBe(1)
      // 400 minutes of light sleep by the mark, with a caller waiting on its wake
      waiting.clock.advance(100)
      await waiting.gateway.tick()
      expect(waiting.api.calls.filter((call) => call.startsWith('hibernate '))).toEqual([])
    })
  })

  describe('the schedules, in either stage', () => {
    const schedule = (name: string) => ({ metadata: { name, annotations: {} }, spec: { cluster: { name: 'orders' } } }) as ScheduleRow
    const suspends = (api: FakeApi) => api.calls.filter((c) => c.startsWith('suspend ') || c.startsWith('resume '))

    test('suspended while the database is in light sleep or full sleep, and resumed only once a server is ready after the wake', async () => {
      const { api, clock, gateway } = await world()
      api.schedules.set(DB, [schedule('orders-daily'), schedule('orders-hourly')])
      api.clusters.set(DB, lightSleeper(clock, 40, { ready: 0 }))
      await gateway.tick()
      expect(suspends(api).sort()).toEqual(['suspend apps/orders-daily', 'suspend apps/orders-hourly'])
      // hibernated (the way on from light): they stay suspended
      api.clusters.set(DB, sleeper({ hibernated: true, condition: true, ready: 0 }))
      await gateway.tick()
      expect(suspends(api)).toHaveLength(2)
      // awake, the server not ready yet: still suspended; ready: resumed
      api.clusters.set(DB, sleeper({ ready: 0 }))
      await gateway.tick()
      expect(suspends(api)).toHaveLength(2)
      api.clusters.set(DB, sleeper({ ready: 1 }))
      await gateway.tick()
      expect(suspends(api).slice(2).sort()).toEqual(['resume apps/orders-daily', 'resume apps/orders-hourly'])
    })

    test('the ledger, a permanent database in a namespace of its own and declared to sleep: `ledger-daily` and `ledger-hourly` are suspended in the look that fences it, stay suspended through full sleep and a wake that is not ready, and are resumed only once a server is ready; the throwaway`s namespace is not read for it', async () => {
      const { api, clock, gateway, port } = await world()
      const LEDGER = 'ledger/ledger'
      const ledgerSchedule = (name: string) => ({ metadata: { name, annotations: {} }, spec: { cluster: { name: 'ledger' } } }) as ScheduleRow
      api.services = [route('ledger', port, LEDGER)]
      await gateway.refresh()
      api.schedules.set(LEDGER, [ledgerSchedule('ledger-daily'), ledgerSchedule('ledger-hourly')])
      // the three sleep annotations and nothing else of a sleeper's: 30 minutes, 360 minutes, one ready instance
      api.clusters.set(LEDGER, sleeper({ light: 30, full: 360 }))
      await gateway.tick()
      expect(suspends(api)).toEqual([])
      clock.advance(31)
      await gateway.tick()
      expect(changes(api)).toEqual([`fence ${LEDGER}`])
      expect(suspends(api).sort()).toEqual(['suspend ledger/ledger-daily', 'suspend ledger/ledger-hourly'])
      expect(api.lists).toContain('list clusters ledger')
      expect(api.lists).not.toContain('list clusters apps')
      for (const s of api.schedules.get(LEDGER)!) expect(s.metadata.annotations![SUSPENDED_BY_ANNOTATION]).toBe('pg-gateway')
      // full sleep: they stay suspended
      api.clusters.set(LEDGER, sleeper({ hibernated: true, condition: true, ready: 0 }))
      await gateway.tick()
      expect(suspends(api)).toHaveLength(2)
      // woken, the server not ready yet: still suspended; ready: the two it marked are resumed
      api.clusters.set(LEDGER, sleeper({ ready: 0 }))
      await gateway.tick()
      expect(suspends(api)).toHaveLength(2)
      api.clusters.set(LEDGER, sleeper({ ready: 1 }))
      await gateway.tick()
      expect(suspends(api).slice(2).sort()).toEqual(['resume ledger/ledger-daily', 'resume ledger/ledger-hourly'])
      expect(api.schedules.get(LEDGER)!.map((s) => s.spec?.suspend)).toEqual([false, false])
    })

    test('the schedules are suspended in the same look that fences the database: a fenced Cluster is not left to the next one', async () => {
      const { api, clock, gateway } = await world()
      api.schedules.set(DB, [schedule('orders-daily')])
      api.clusters.set(DB, sleeper())
      await gateway.tick()
      clock.advance(31)
      await gateway.tick()
      expect(changes(api)).toEqual([`fence ${DB}`])
      expect(suspends(api)).toEqual(['suspend apps/orders-daily'])
    })
  })

  describe('real data: a refused sleep is counted, no sleep for a server that is not ready, and who woke it', () => {
    const refusedOf = (gateway: { metrics(): string }, stage: Stage) => sample(gateway, 'pg_gateway_sleeps_refused_total', `database="${DB}",stage="${stage}"`)
    const gated = (api: FakeApi) => {
      let release!: () => void
      api.patchGate = new Promise<void>((resolve) => (release = resolve))
      return release
    }
    const inFlight = async (api: FakeApi) => {
      while (api.patchStarted === 0) await sleep(2)
    }
    /** The Cluster changes under the patch that is in flight, as the declaration's writer or the operator would change it. */
    const changeUnder = (api: FakeApi) => {
      const row = api.clusters.get(DB) as ClusterRow
      api.clusters.set(DB, { ...row, metadata: { ...row.metadata, annotations: { ...row.metadata!.annotations, 'a-label': 'x' } } })
    }

    test('both series are there at zero from the start, for both stages', async () => {
      const { gateway } = await world()
      for (const stage of ['light', 'full'] as const) expect(refusedOf(gateway, stage)).toBe(0)
    })

    test('a sleep refused at look after look for the same reason is counted each time and logged once', async () => {
      const { api, clock, gateway, lines } = await world()
      api.clusters.set(DB, sleeper())
      await gateway.tick()
      clock.advance(31)
      for (let i = 0; i < 3; i++) {
        const started = api.patchStarted
        const release = gated(api)
        const tick = gateway.tick()
        while (api.patchStarted === started) await sleep(2)
        const row = api.clusters.get(DB) as ClusterRow
        api.clusters.set(DB, { ...row, metadata: { ...row.metadata, annotations: { ...row.metadata!.annotations, 'a-label': `x${i}` } } })
        release()
        await tick
      }
      expect(refusedOf(gateway, 'light')).toBe(3)
      expect(lines.filter((l) => l.includes('not put to sleep now')).length).toBe(1)
      // a sleep that is made ends the silence: the next refusal is said again
      await gateway.tick()
      expect(sleeps(gateway, 'light')).toBe(1)
    })

    test('a light sleep the API server refused (the Cluster changed since it was read) is counted in the light stage, is not counted as a sleep, and is decided again at the next look, which makes it', async () => {
      const { api, clock, gateway, lines } = await world()
      api.clusters.set(DB, sleeper())
      await gateway.tick()
      clock.advance(31)
      const release = gated(api)
      const tick = gateway.tick()
      await inFlight(api)
      changeUnder(api)
      release()
      await tick
      expect(refusedOf(gateway, 'light')).toBe(1)
      expect(refusedOf(gateway, 'full')).toBe(0)
      expect(sleeps(gateway, 'light')).toBe(0)
      expect(lines.some((l) => l.includes('not put to sleep now'))).toBe(true)
      expect(annotationsOf(api)[FENCED_INSTANCES_ANNOTATION]).toBeUndefined()
      await gateway.tick()
      expect(annotationsOf(api)[FENCED_INSTANCES_ANNOTATION]).toBe(FENCE_ALL)
      expect(sleeps(gateway, 'light')).toBe(1)
      // the count stays: it is what happened, not what is true now
      expect(refusedOf(gateway, 'light')).toBe(1)
    })

    test('a hibernation refused is counted in the full stage, whether it is from awake (the light time not shorter) or from light sleep', async () => {
      const straight = await world()
      straight.api.clusters.set(DB, sleeper({ full: 30 }))
      await straight.gateway.tick()
      straight.clock.advance(31)
      const first = gated(straight.api)
      const tick = straight.gateway.tick()
      await inFlight(straight.api)
      changeUnder(straight.api)
      first()
      await tick
      expect(refusedOf(straight.gateway, 'full')).toBe(1)
      expect(refusedOf(straight.gateway, 'light')).toBe(0)
      expect(sleeps(straight.gateway, 'full')).toBe(0)

      const fromLight = await world()
      fromLight.api.clusters.set(DB, lightSleeper(fromLight.clock, 359))
      await fromLight.gateway.tick()
      fromLight.clock.advance(2)
      const second = gated(fromLight.api)
      const again = fromLight.gateway.tick()
      await inFlight(fromLight.api)
      changeUnder(fromLight.api)
      second()
      await again
      expect(refusedOf(fromLight.gateway, 'full')).toBe(1)
      expect(refusedOf(fromLight.gateway, 'light')).toBe(0)
    })

    test('the removal of the fence and mark at the end of a full sleep is no sleep: a refusal of it is not counted', async () => {
      const { api, gateway } = await world()
      api.clusters.set(DB, sleeper({ hibernated: true, condition: true, fence: FENCE_ALL, idleSince: new Date().toISOString() }))
      const release = gated(api)
      const tick = gateway.tick()
      await inFlight(api)
      changeUnder(api)
      release()
      await tick
      expect(api.calls.filter((c) => c.startsWith('unfence '))).toEqual([`unfence ${DB}`])
      expect(refusedOf(gateway, 'light')).toBe(0)
      expect(refusedOf(gateway, 'full')).toBe(0)
    })

    test('an awake database whose Cluster reports no ready instance is not put to sleep, nor are its schedules suspended; at the first look that reports one it is, at once and not after another light time', async () => {
      const { api, clock, gateway, lines } = await world()
      api.schedules.set(DB, [{ metadata: { name: 'orders-daily', annotations: {} }, spec: { cluster: { name: 'orders' } } } as ScheduleRow])
      api.clusters.set(DB, sleeper({ ready: 0 }))
      await gateway.tick()
      clock.advance(31)
      await gateway.tick()
      clock.advance(300)
      await gateway.tick()
      await gateway.tick()
      expect(changes(api)).toEqual([])
      expect(api.calls.filter((c) => c.startsWith('suspend '))).toEqual([])
      expect(api.lists.filter((l) => l.startsWith('list backups'))).toEqual([])
      // said once, however many looks
      expect(lines.filter((l) => l.includes('no ready instance'))).toHaveLength(1)
      api.clusters.set(DB, sleeper({ ready: 1 }))
      await gateway.tick()
      expect(changes(api)).toEqual([`fence ${DB}`])
      expect(lines.some((l) => l.includes('reports a ready instance again'))).toBe(true)
    })

    test('the same for the hibernation from awake (the light time not shorter than the full time), and for a Cluster whose status says nothing of its instances', async () => {
      const { api, clock, gateway } = await world()
      api.clusters.set(DB, { ...sleeper({ full: 30 }), status: { conditions: [{ type: 'cnpg.io/hibernation', status: 'False' }] } })
      await gateway.tick()
      clock.advance(31)
      await gateway.tick()
      expect(changes(api)).toEqual([])
      api.clusters.set(DB, sleeper({ full: 30, ready: 1 }))
      await gateway.tick()
      expect(changes(api)).toEqual([`hibernate ${DB}`])
    })

    test('a database in light sleep goes on to full sleep though its Cluster reports no ready instance (a fenced server reports none): the rule is for an awake database', async () => {
      const { api, clock, gateway } = await world()
      api.clusters.set(DB, lightSleeper(clock, 361, { ready: 0 }))
      await gateway.tick()
      expect(changes(api)).toEqual([`hibernate ${DB}`])
    })

    // ── who woke it ──
    const startup = (user: string | undefined, database?: string, extra: Record<string, string> = {}) => {
      const params = [...(user !== undefined ? ['user', user] : []), ...(database !== undefined ? ['database', database] : []), ...Object.entries(extra).flat()]
      const body = Buffer.concat([Buffer.from([0, 3, 0, 0]), Buffer.from(params.length ? `${params.join('\0')}\0\0` : '\0')])
      const length = Buffer.alloc(4)
      length.writeInt32BE(body.length + 4)
      return Buffer.concat([length, body])
    }
    const sslRequest = () => {
      const b = Buffer.alloc(8)
      b.writeInt32BE(8, 0)
      b.writeInt32BE(80877103, 4)
      return b
    }
    const callerLines = (gateway: { metrics(): string }, stage = 'light') => gateway.metrics().split('\n').filter((l) => l.startsWith('pg_gateway_wake_callers_total{') && l.includes(`stage="${stage}"`))
    /** What the counter says of a login in a stage; 0 for a login with no series (which is what a counter that does not exist yet means). */
    const callersOf = (gateway: { metrics(): string }, login: string, stage: Stage = 'light') => {
      const line = callerLines(gateway, stage).find((l) => l.startsWith(`pg_gateway_wake_callers_total{database="${DB}",stage="${stage}",login="${login}"} `))
      return line === undefined ? 0 : Number(line.slice(line.lastIndexOf(' ') + 1))
    }
    const hasSeries = (gateway: { metrics(): string }, login: string, stage = 'light') => callerLines(gateway, stage).some((l) => l.includes(`login="${login}"`))
    /** A light sleeper whose server is up behind it, so that each caller that wakes it is passed through (and each wake is one wake). */
    async function sleeping(over: Partial<Options> = {}) {
      const made = await world({ holdLimitMs: 2_000_000_000, awakeHoldMs: 2_000_000_000, ...over })
      made.service.port = made.dead
      made.api.pods.set(POD_KEY, podRow({ created: wholeSecond(Date.now() - 3_600_000) }))
      await made.pg.listen()
      const sleepAgain = async () => {
        made.api.clusters.set(DB, lightSleeper(made.clock, 40))
        await made.gateway.tick()
      }
      await sleepAgain()
      /** One caller that sends `first`, is passed through and leaves: the wake it began is over when this returns. */
      const wakeBy = async (first: Buffer) => {
        const c = made.client()
        c.write(first)
        await c.hears(first.length)
        c.destroy()
        await sleep(40)
        await sleepAgain()
      }
      return { ...made, sleepAgain, wakeBy }
    }

    test('the caller that begins a wake is named by the login of its startup message: the wake`s log line, and a counter by database, stage and login; the caller is passed through with every byte it sent, the startup message included', async () => {
      const { api, gateway, client, lines } = await sleeping()
      // a read of the Cluster that takes a little, as it does against the real API server: the caller's first message is there when the wake begins
      api.getDelayMs = 40
      const message = startup('app_reader', 'app_reader', { application_name: 'a-secret-looking-name', options: '-c search_path=hidden' })
      const c = client()
      c.write(message)
      expect(Buffer.compare(await c.hears(message.length), message)).toBe(0)
      expect(callersOf(gateway, 'app_reader')).toBe(1)
      expect(callersOf(gateway, 'app_reader', 'full')).toBe(0)
      expect(lines.find((l) => l.startsWith(`pg-gateway: waking ${DB}`))!).toContain('(light sleep), begun by login app_reader on database app_reader')
      expect(lines.find((l) => l.includes('answered') && l.includes('wake began'))!).toContain('; begun by login app_reader on database app_reader')
      // nothing else of the message is logged or kept
      for (const text of [...lines, gateway.metrics()]) {
        expect(text).not.toContain('a-secret-looking-name')
        expect(text).not.toContain('search_path')
      }
    })

    test('a wake of the full stage is counted by the full stage', async () => {
      const { api, clock, client, gateway, pg } = await world({ holdLimitMs: 2_000_000_000 })
      api.clusters.set(DB, sleeper({ hibernated: true, condition: true, fence: FENCE_ALL, idleSince: isoMinutesAgo(clock, 400) }))
      api.getDelayMs = 40
      api.onWake = () => {
        setTimeout(() => api.pods.set(POD_KEY, podRow()), 30)
        setTimeout(() => void pg.listen(), 60)
      }
      await gateway.tick()
      const c = client()
      const message = startup('app_writer', 'app_writer')
      c.write(message)
      await c.hears(message.length)
      expect(callersOf(gateway, 'app_writer', 'full')).toBe(1)
      expect(hasSeries(gateway, 'app_writer', 'light')).toBe(false)
    })

    test('a first message that is not whole when the wake begins is waited for in the background and never holds the wake up: the login is counted once the message is whole, in a line of its own', async () => {
      const { gateway, client, lines, pg } = await sleeping()
      // the server answers "starting up" for a while, so the wake lasts long enough for the rest of the message to come
      pg.startingFor = 30
      const message = startup('app_batch', 'app_batch')
      const c = client()
      c.write(message.subarray(0, 6))
      await sleep(80)
      expect(callersOf(gateway, 'app_batch')).toBe(0)
      c.write(message.subarray(6))
      await c.hears(message.length)
      await sleep(60)
      expect(callersOf(gateway, 'app_batch')).toBe(1)
      expect(callersOf(gateway, 'other')).toBe(0)
      expect(lines.some((l) => l.includes('the light wake was begun by login app_batch on database app_batch'))).toBe(true)
    })

    test('a first message that never becomes whole counts as other after the wait, and the caller was passed through all the same', async () => {
      const { gateway, client } = await sleeping({ firstMessageMs: 150 })
      const c = client()
      c.write(Buffer.from([0, 0, 0, 80]))
      expect((await c.hears(4)).length).toBe(4)
      expect(callersOf(gateway, 'other')).toBe(0)
      await sleep(250)
      expect(callersOf(gateway, 'other')).toBe(1)
    })

    test('a caller that asks for encryption first reads as encrypted, and the bytes after the request are not read', async () => {
      const { wakeBy, gateway, lines } = await sleeping()
      await wakeBy(Buffer.concat([sslRequest(), Buffer.from('anything that follows is inside the handshake: user=hidden')]))
      await sleep(40)
      expect(callersOf(gateway, 'encrypted')).toBe(1)
      expect(lines.some((l) => l.includes('begun by login encrypted'))).toBe(true)
      expect(lines.join('\n')).not.toContain('hidden')
    })

    test('a name that is not a well-formed role name is never a label or a word of the log; a first message that is not a startup message, or has no login, reads as other; and the two labels that are not names cannot be taken as logins', async () => {
      const { wakeBy, gateway, lines } = await sleeping()
      const bad = ['quo"te', 'new\nline-feed', 'back\\slash', 'with space', '9starts-with-digit', 'x'.repeat(64), '', 'encrypted', 'other']
      for (const name of bad) await wakeBy(startup(name, 'db'))
      await wakeBy(startup(undefined, 'db'))
      await wakeBy(Buffer.from('GET / HTTP/1.1\r\nHost: x\r\n\r\n'))
      // a cancel request, which has no login
      const cancel = Buffer.alloc(16)
      cancel.writeInt32BE(16, 0)
      cancel.writeInt32BE(80877102, 4)
      await wakeBy(cancel)
      await sleep(60)
      expect(callersOf(gateway, 'other')).toBe(bad.length + 3)
      expect(callersOf(gateway, 'encrypted')).toBe(0)
      // only the two fixed labels exist
      expect(callerLines(gateway)).toHaveLength(2)
      const text = [...lines, gateway.metrics()].join('\n')
      for (const raw of ['quo"te', 'feed', 'back\\slash', 'with space', '9starts']) expect(text).not.toContain(raw)
    })

    test('a database name that is not well-formed is left out of the log line, and the login is still counted', async () => {
      const { api, gateway, client, lines } = await sleeping()
      api.getDelayMs = 40
      const c = client()
      const message = startup('app_reader', 'bad name\nforged log line')
      c.write(message)
      await c.hears(message.length)
      expect(callersOf(gateway, 'app_reader')).toBe(1)
      expect(lines.find((l) => l.startsWith(`pg-gateway: waking ${DB}`))!).toBe(`pg-gateway: waking ${DB} (light sleep), begun by login app_reader`)
      expect(lines.some((l) => l.includes('forged'))).toBe(false)
    })

    test('a login has a label of its own only up to sixteen per database: the seventeenth distinct one is other, and one that has a label is counted by it for good', async () => {
      const { wakeBy, gateway } = await sleeping()
      for (let i = 1; i <= MAX_LOGINS; i += 1) await wakeBy(startup(`role_${i}`, 'db'))
      await wakeBy(startup('role_17', 'db'))
      await wakeBy(startup('role_18', 'db'))
      await wakeBy(startup('role_1', 'db'))
      await sleep(60)
      expect(callersOf(gateway, 'other')).toBe(2)
      expect(callersOf(gateway, 'role_1')).toBe(2)
      expect(callersOf(gateway, 'role_16')).toBe(1)
      expect(hasSeries(gateway, 'role_17')).toBe(false)
      // sixteen names and the two fixed labels, in each stage
      expect(callerLines(gateway)).toHaveLength(MAX_LOGINS + 2)
    }, 30_000)
  })

  describe('the metrics', () => {
    test('every series of a route is there at zero from the start, for both stages: the wakes by result, the histogram with buckets under a second, and the sleeps', async () => {
      const { gateway } = await world()
      for (const stage of ['light', 'full'] as const) {
        for (const result of ['woken', 'timed_out', 'refused']) expect(wakes(gateway, result, stage)).toBe(0)
        expect(sleeps(gateway, stage)).toBe(0)
        expect(seconds(gateway, 'count', stage)).toBe(0)
        for (const le of ['0.05', '0.1', '0.25', '0.5', '1', '2', '3', '120', '+Inf']) expect(seconds(gateway, `bucket,${le}` as `bucket,${string}`, stage)).toBe(0)
      }
    })

    test('a light wake falls into the sub-second buckets of the light histogram, and the full histogram is untouched', async () => {
      const made = await world({ holdLimitMs: 2_000_000_000, awakeHoldMs: 2_000_000_000 })
      made.api.clusters.set(DB, lightSleeper(made.clock, 40))
      made.api.pods.set(POD_KEY, podRow({ created: wholeSecond(Date.now() - 3_600_000) }))
      made.api.onWake = () => setTimeout(() => void made.pg.listen(), 30)
      await made.gateway.tick()
      const c = made.client()
      c.write('x')
      await c.hears(1)
      expect(seconds(made.gateway, 'bucket,0.5', 'light')).toBe(1)
      expect(seconds(made.gateway, 'bucket,+Inf', 'light')).toBe(1)
      expect(seconds(made.gateway, 'bucket,+Inf', 'full')).toBe(0)
    })
  })
})
