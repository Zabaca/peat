import { afterEach, describe, expect, test } from 'bun:test'
import { mkdtempSync, readFileSync, writeFileSync } from 'node:fs'
import { connect, createServer, Server, type Socket } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { closeLimitIn, gatewaySettings } from '../src/gateway/settings'
import { ROUTE_PORTS } from '../src/route-ports'
import { type ClusterRow, classify, fenceOf, kubeApi, readStartup } from '../src/gateway/gateway'
import { cleanup, PG_ROUTE_ANNOTATION, SLEEP_ENABLED_ANNOTATION, SLEEP_IDLE_MINUTES_ANNOTATION, HIBERNATION_ANNOTATION, FENCED_INSTANCES_ANNOTATION, FENCE_ALL, GATEWAY_IDLE_SINCE_ANNOTATION, SUSPENDED_BY_ANNOTATION, names, sleep, freePort, route, awake, asleep, cleanups, setup, DB, until } from './gateway-harness'

// The Postgres gateway's tests, what it reads and calls, and the program on its own. The stand-ins they share, and what the tests are of, are in gateway-harness.ts.

afterEach(cleanup)

describe('what a caller`s first message tells (readStartup)', () => {
  const message = (...pairs: string[]) => {
    const body = Buffer.concat([Buffer.from([0, 3, 0, 0]), Buffer.from(`${pairs.join('\0')}\0\0`)])
    const length = Buffer.alloc(4)
    length.writeInt32BE(body.length + 4)
    return Buffer.concat([length, body])
  }
  const request = (code: number) => {
    const b = Buffer.alloc(8)
    b.writeInt32BE(8, 0)
    b.writeInt32BE(code, 4)
    return b
  }

  test('a plain startup message gives its login and database and nothing else', () => {
    expect(readStartup(message('user', 'app_reader', 'database', 'app_reader', 'application_name', 'duckdb'))).toEqual({ kind: 'startup', user: 'app_reader', database: 'app_reader' })
    expect(readStartup(message('database', 'x', 'user', 'u'))).toEqual({ kind: 'startup', user: 'u', database: 'x' })
    expect(readStartup(message('user', 'only'))).toEqual({ kind: 'startup', user: 'only' })
  })

  test('a request for encryption, SSL or GSS, is encrypted whatever follows it', () => {
    expect(readStartup(request(80877103))).toEqual({ kind: 'encrypted' })
    expect(readStartup(request(80877104))).toEqual({ kind: 'encrypted' })
    expect(readStartup(Buffer.concat([request(80877103), Buffer.from('user\0hidden\0\0')]))).toEqual({ kind: 'encrypted' })
  })

  test('fewer bytes than the message needs say "more", at any cut, and the whole message says what it is', () => {
    const whole = message('user', 'app_reader', 'database', 'app_reader')
    for (let cut = 0; cut < whole.length; cut += 1) {
      const got = readStartup(whole.subarray(0, cut))
      // an SSL request needs eight bytes, a startup message its whole length
      expect(got.kind, `cut at ${cut}`).toBe('more')
    }
    expect(readStartup(whole).kind).toBe('startup')
  })

  test('anything else is other: a cancel request, another protocol version, a length that is not one, a message that does not end in a zero, an HTTP request', () => {
    expect(readStartup(request(80877102))).toEqual({ kind: 'other' })
    const old = message('user', 'u')
    old.writeInt32BE(131072, 4)
    expect(readStartup(old)).toEqual({ kind: 'other' })
    const short = message('user', 'u')
    short.writeInt32BE(4, 0)
    expect(readStartup(short)).toEqual({ kind: 'other' })
    const huge = message('user', 'u')
    huge.writeInt32BE(2_000_000_000, 0)
    expect(readStartup(huge)).toEqual({ kind: 'other' })
    const unended = message('user', 'u')
    expect(readStartup(unended.subarray(0, unended.length - 1)).kind).toBe('more')
    const noZero = Buffer.concat([unended.subarray(0, unended.length - 1), Buffer.from('x')])
    expect(readStartup(noZero)).toEqual({ kind: 'other' })
    expect(readStartup(Buffer.from('GET / HTTP/1.1\r\n\r\n'))).toEqual({ kind: 'other' })
  })

  test('a message with no parameters has no login', () => {
    const empty = Buffer.concat([Buffer.from([0, 0, 0, 9, 0, 3, 0, 0]), Buffer.from([0])])
    expect(readStartup(empty)).toEqual({ kind: 'startup' })
  })
})


describe('what it reads of a Cluster', () => {
  const read = (cluster: ClusterRow) => classify(cluster, names)
  const withAnnotations = (annotations: Record<string, string>, status: ClusterRow['status'] = {}): ClusterRow => ({ metadata: { annotations }, status })
  const NOW = '2026-11-15T22:00:00Z'
  test('full sleep is the hibernation mark or the condition on a database declared to sleep (the annotation "true"); the same on one that is not is a stop by hand', () => {
    expect(read(asleep(true))).toBe('full-sleep')
    expect(read(asleep(false))).toBe('by-hand')
    expect(read({ metadata: { annotations: { [HIBERNATION_ANNOTATION]: 'on', [SLEEP_ENABLED_ANNOTATION]: 'false' } } })).toBe('by-hand')
    expect(read({ metadata: { annotations: { [SLEEP_ENABLED_ANNOTATION]: 'true' } }, status: { conditions: [{ type: 'cnpg.io/hibernation', status: 'True' }] } })).toBe('full-sleep')
  })
  test('light sleep is the whole-Cluster fence with the gateway`s mark on a database declared to sleep; a fence without the mark, another fence, an unreadable one, or the same on a database not declared to sleep is a stop by hand', () => {
    const declared = { [SLEEP_ENABLED_ANNOTATION]: 'true' }
    expect(read(withAnnotations({ ...declared, [FENCED_INSTANCES_ANNOTATION]: FENCE_ALL, [GATEWAY_IDLE_SINCE_ANNOTATION]: NOW }))).toBe('light-sleep')
    // the fence is the gateway's only with its mark, and the mark must be a time
    expect(read(withAnnotations({ ...declared, [FENCED_INSTANCES_ANNOTATION]: FENCE_ALL }))).toBe('by-hand')
    expect(read(withAnnotations({ ...declared, [FENCED_INSTANCES_ANNOTATION]: FENCE_ALL, [GATEWAY_IDLE_SINCE_ANNOTATION]: 'not a time' }))).toBe('by-hand')
    expect(read(withAnnotations({ ...declared, [FENCED_INSTANCES_ANNOTATION]: '["orders-1"]', [GATEWAY_IDLE_SINCE_ANNOTATION]: NOW }))).toBe('by-hand')
    expect(read(withAnnotations({ ...declared, [FENCED_INSTANCES_ANNOTATION]: 'not json', [GATEWAY_IDLE_SINCE_ANNOTATION]: NOW }))).toBe('by-hand')
    expect(read(withAnnotations({ [FENCED_INSTANCES_ANNOTATION]: FENCE_ALL, [GATEWAY_IDLE_SINCE_ANNOTATION]: NOW }))).toBe('by-hand')
    // a fence by hand wins over everything, even a hibernation on a database declared to sleep
    expect(read(withAnnotations({ ...declared, [HIBERNATION_ANNOTATION]: 'on', [FENCED_INSTANCES_ANNOTATION]: '["orders-1"]' }))).toBe('by-hand')
  })
  test('the way from light to full sleep (the hibernation on, the fence and the gateway`s mark kept) is full sleep; an empty fence is awake', () => {
    const declared = { [SLEEP_ENABLED_ANNOTATION]: 'true' }
    expect(read(withAnnotations({ ...declared, [HIBERNATION_ANNOTATION]: 'on', [FENCED_INSTANCES_ANNOTATION]: FENCE_ALL, [GATEWAY_IDLE_SINCE_ANNOTATION]: NOW }))).toBe('full-sleep')
    expect(read(withAnnotations({ ...declared, [FENCED_INSTANCES_ANNOTATION]: '[]' }))).toBe('awake')
    expect(read(withAnnotations({ ...declared, [FENCED_INSTANCES_ANNOTATION]: '' }))).toBe('awake')
    expect(fenceOf(withAnnotations({ [FENCED_INSTANCES_ANNOTATION]: '[]' }), names)).toBe('none')
    expect(fenceOf(withAnnotations({ [FENCED_INSTANCES_ANNOTATION]: FENCE_ALL, [GATEWAY_IDLE_SINCE_ANNOTATION]: NOW }), names)).toBe('ours')
  })
  test('awake: the mark off, or the condition false, or neither; the phase is of no account and nothing of the servers is read', () => {
    expect(read({ metadata: { annotations: { [HIBERNATION_ANNOTATION]: 'off' } }, status: { conditions: [{ type: 'cnpg.io/hibernation', status: 'False' }] } })).toBe('awake')
    expect(read(awake())).toBe('awake')
    expect(read({ status: { phase: 'Cluster in healthy state' } } as ClusterRow)).toBe('awake')
    expect(read({})).toBe('awake')
  })
})

describe('the cluster calls it makes', () => {
  const dir = mkdtempSync(join(tmpdir(), 'pg-gateway-api-'))
  const tokenFile = join(dir, 'token')
  writeFileSync(tokenFile, 'the-token\n')
  const calls: { url: string; init: RequestInit }[] = []
  const answer = (status: number, body: unknown) =>
    (async (url: string, init: RequestInit) => {
      calls.push({ url, init })
      return new Response(JSON.stringify(body), { status })
    }) as unknown as typeof fetch
  const api = (fetchFn: typeof fetch) => kubeApi({ namespace: 'peat-gateway', hibernationAnnotation: HIBERNATION_ANNOTATION, fencedInstancesAnnotation: FENCED_INSTANCES_ANNOTATION, fenceAll: FENCE_ALL, idleSinceAnnotation: GATEWAY_IDLE_SINCE_ANNOTATION, suspendedByAnnotation: SUSPENDED_BY_ANNOTATION, host: '192.0.2.1', port: '443', tokenFile, caFile: '', fetchFn })

  test('lists the Services of its own namespace with its own token', async () => {
    calls.length = 0
    const rows = await api(answer(200, { items: [route('a', 16000)] })).listServices()
    expect(rows).toHaveLength(1)
    expect(calls[0]!.url).toBe('https://192.0.2.1:443/api/v1/namespaces/peat-gateway/services')
    expect(calls[0]!.init.method).toBe('GET')
    expect((calls[0]!.init.headers as Record<string, string>).authorization).toBe('Bearer the-token')
  })

  test('reads a Cluster, and a missing one is null, not an error', async () => {
    calls.length = 0
    expect(await api(answer(200, { status: { phase: 'x' } })).getCluster('apps', 'orders')).toEqual({ status: { phase: 'x' } } as never)
    expect(calls[0]!.url).toBe('https://192.0.2.1:443/apis/postgresql.cnpg.io/v1/namespaces/apps/clusters/orders')
    expect(await api(answer(404, {})).getCluster('apps', 'gone')).toBeNull()
    await expect(api(answer(500, {})).getCluster('apps', 'x')).rejects.toThrow('500')
  })

  const CLUSTER_URL = 'https://192.0.2.1:443/apis/postgresql.cnpg.io/v1/namespaces/apps/clusters/orders'
  const sent = (n = 0) => {
    expect(calls[n]!.url).toBe(CLUSTER_URL)
    expect(calls[n]!.init.method).toBe('PATCH')
    expect((calls[n]!.init.headers as Record<string, string>)['content-type']).toBe('application/merge-patch+json')
    return JSON.parse(calls[n]!.init.body as string)
  }

  test('a full wake is one merge patch of annotations that turns the hibernation mark off and removes any fence and the gateway`s mark left from the way down, and nothing else', async () => {
    calls.length = 0
    await api(answer(200, {})).wake('apps', 'orders', 'full')
    expect(calls).toHaveLength(1)
    expect(sent()).toEqual({ metadata: { annotations: { [HIBERNATION_ANNOTATION]: 'off', [FENCED_INSTANCES_ANNOTATION]: null, [GATEWAY_IDLE_SINCE_ANNOTATION]: null } } })
    await expect(api(answer(403, {})).wake('apps', 'orders', 'full')).rejects.toThrow('403')
  })

  test('a light wake is one merge patch that removes the fence and the gateway`s mark, and does not touch the hibernation mark', async () => {
    calls.length = 0
    await api(answer(200, {})).wake('apps', 'orders', 'light')
    expect(calls).toHaveLength(1)
    expect(sent()).toEqual({ metadata: { annotations: { [FENCED_INSTANCES_ANNOTATION]: null, [GATEWAY_IDLE_SINCE_ANNOTATION]: null } } })
  })

  test('light sleep is one merge patch of the fence on every instance and the gateway`s mark; full sleep is the hibernation mark on and nothing else; the fence and mark come off in one patch', async () => {
    calls.length = 0
    await api(answer(200, {})).fence('apps', 'orders', '2026-11-15T22:00:00.000Z', '')
    await api(answer(200, {})).hibernate('apps', 'orders', '')
    await api(answer(200, {})).unfence('apps', 'orders', '')
    expect(calls).toHaveLength(3)
    expect(sent(0)).toEqual({ metadata: { annotations: { [FENCED_INSTANCES_ANNOTATION]: '["*"]', [GATEWAY_IDLE_SINCE_ANNOTATION]: '2026-11-15T22:00:00.000Z' } } })
    expect(sent(1)).toEqual({ metadata: { annotations: { [HIBERNATION_ANNOTATION]: 'on' } } })
    expect(sent(2)).toEqual({ metadata: { annotations: { [FENCED_INSTANCES_ANNOTATION]: null, [GATEWAY_IDLE_SINCE_ANNOTATION]: null } } })
    await expect(api(answer(403, {})).fence('apps', 'orders', 'x', '')).rejects.toThrow('403')
  })

  test('lists the Clusters and the Backups of a namespace, each in one call', async () => {
    calls.length = 0
    expect(await api(answer(200, { items: [{ metadata: { name: 'orders' } }] })).listClusters('apps')).toEqual([{ metadata: { name: 'orders' } }])
    expect(await api(answer(200, { items: [{ metadata: { name: 'b' }, status: { phase: 'completed' } }] })).listBackups('apps')).toHaveLength(1)
    expect(calls.map((c) => c.url)).toEqual(['https://192.0.2.1:443/apis/postgresql.cnpg.io/v1/namespaces/apps/clusters', 'https://192.0.2.1:443/apis/postgresql.cnpg.io/v1/namespaces/apps/backups'])
    expect(calls.every((c) => c.init.method === 'GET')).toBe(true)
    await expect(api(answer(403, {})).listBackups('ledger')).rejects.toThrow('403')
  })

  test('reads one pod by name in its namespace, and a missing one is null, not an error', async () => {
    calls.length = 0
    expect(await api(answer(200, { metadata: { name: 'orders-1' }, status: { podIP: '192.0.2.23' } })).getPod('apps', 'orders-1')).toEqual({ metadata: { name: 'orders-1' }, status: { podIP: '192.0.2.23' } })
    expect(calls[0]!.url).toBe('https://192.0.2.1:443/api/v1/namespaces/apps/pods/orders-1')
    expect(calls[0]!.init.method).toBe('GET')
    expect(await api(answer(404, {})).getPod('apps', 'gone')).toBeNull()
    await expect(api(answer(403, {})).getPod('apps', 'x')).rejects.toThrow('403')
  })

  test('lists the ScheduledBackups of a namespace and keeps those of the one Cluster', async () => {
    calls.length = 0
    const rows = await api(
      answer(200, {
        items: [
          { metadata: { name: 'orders-daily' }, spec: { cluster: { name: 'orders' } } },
          { metadata: { name: 'orders-hourly' }, spec: { cluster: { name: 'orders' } } },
          { metadata: { name: 'other-daily' }, spec: { cluster: { name: 'other' } } },
        ],
      }),
    ).listSchedules('apps', 'orders')
    expect(rows.map((r) => r.metadata.name)).toEqual(['orders-daily', 'orders-hourly'])
    expect(calls[0]!.url).toBe('https://192.0.2.1:443/apis/postgresql.cnpg.io/v1/namespaces/apps/scheduledbackups')
    expect(calls[0]!.init.method).toBe('GET')
    await expect(api(answer(403, {})).listSchedules('apps', 'orders')).rejects.toThrow('403')
  })

  test('suspends a schedule by a merge patch of spec.suspend and the one annotation, and resumes it by the same two fields back, the annotation removed by a null', async () => {
    calls.length = 0
    await api(answer(200, {})).suspendSchedule('apps', 'orders-daily')
    await api(answer(200, {})).resumeSchedule('apps', 'orders-daily')
    expect(calls.map((c) => c.url)).toEqual(Array(2).fill('https://192.0.2.1:443/apis/postgresql.cnpg.io/v1/namespaces/apps/scheduledbackups/orders-daily'))
    for (const c of calls) {
      expect(c.init.method).toBe('PATCH')
      expect((c.init.headers as Record<string, string>)['content-type']).toBe('application/merge-patch+json')
    }
    expect(JSON.parse(calls[0]!.init.body as string)).toEqual({ metadata: { annotations: { [SUSPENDED_BY_ANNOTATION]: 'pg-gateway' } }, spec: { suspend: true } })
    expect(JSON.parse(calls[1]!.init.body as string)).toEqual({ metadata: { annotations: { [SUSPENDED_BY_ANNOTATION]: null } }, spec: { suspend: false } })
    await expect(api(answer(403, {})).suspendSchedule('apps', 'x')).rejects.toThrow('403')
  })

  test('makes no other write: the only methods in the program are GET and PATCH, and the two PATCHes are the mark of a Cluster and the two fields of a ScheduledBackup', () => {
    const source = readFileSync(join(import.meta.dir, '../src/gateway/gateway.ts'), 'utf8')
    expect([...source.matchAll(/method: '([A-Z]+)'/g)].map((m) => m[1]).sort()).toEqual(['GET', 'GET', 'GET', 'GET', 'GET', 'GET', 'PATCH', 'PATCH'])
    expect([...source.matchAll(/cluster\(namespace, name\), \{\s+method: 'PATCH'/g)]).toHaveLength(1)
    expect([...source.matchAll(/schedules\(namespace\)\}\/\$\{encodeURIComponent\(name\)\}`, \{\s+method: 'PATCH'/g)]).toHaveLength(1)
  })
})

describe('the program on its own, and the platform pod that runs it', () => {
  const file = join(import.meta.dir, '../src/gateway/gateway.ts')

  test('the program imports nothing but Node`s and Bun`s own modules: what it shares comes from its caller', () => {
    const text = readFileSync(file, 'utf8')
    for (const m of text.matchAll(/(?:import|from)\s+(?:[^'"]*?from\s+)?["']([^"']+)["']/g)) expect(m[1]!.startsWith('node:') || m[1]!.startsWith('bun:'), m[1]).toBe(true)
  })

  test('a pod`s settings: the defaults under the platform`s group, the namespaces from the names, and a value that is set and wrong refused', () => {
    const d = gatewaySettings({})
    expect(d.names.namespace).toBe('peat-gateway')
    expect(d.names.routeAnnotation).toBe('peat.zabaca.com/route')
    expect([d.names.idleSinceAnnotation, d.names.sleepFullMinutesAnnotation, d.names.suspendedByAnnotation]).toEqual(['peat.zabaca.com/idle-since', 'peat.zabaca.com/full-sleep-minutes', 'peat.zabaca.com/suspended-by'])
    expect([d.names.sleepEnabledAnnotation, d.names.hibernationAnnotation]).toEqual(['xata.io/scale-to-zero-enabled', 'cnpg.io/hibernation'])
    expect([d.controlUrl, d.controlNamespace, d.frontPort, d.metricsPort, d.idleMs]).toEqual(['http://peat-control.peat.svc:8080', 'peat', 5432, 9090, 30 * 60_000])
    const set = gatewaySettings({ NAMESPACE: 'pg-store', GATEWAY_NAMESPACE: 'pg-doors', IDLE_MINUTES: '5', FRONT_PORT: '6432', METRICS_PORT: '9191', POD_NAME: 'gw-a' })
    expect([set.names.namespace, set.controlUrl, set.controlNamespace, set.frontPort, set.metricsPort, set.idleMs, set.pod]).toEqual(['pg-doors', 'http://peat-control.pg-store.svc:8080', 'pg-store', 6432, 9191, 5 * 60_000, 'gw-a'])
    expect(gatewaySettings({ CONTROL_URL: 'http://192.0.2.5:8080' }).controlUrl).toBe('http://192.0.2.5:8080')
    expect([d.computePort, d.closeLimitFile]).toEqual([5432, '/etc/peat-gateway/compute-close-limit'])
    expect(() => gatewaySettings({ FRONT_PORT: 'x' })).toThrow('FRONT_PORT')
    expect(() => gatewaySettings({ IDLE_MINUTES: '0' })).toThrow('IDLE_MINUTES')
  })

  test('the gateway listens on every port the control layer may hand out, none of them one the kernel gives an outbound dial', () => {
    const { portRanges } = gatewaySettings({}).names
    for (const port of [ROUTE_PORTS.first, ROUTE_PORTS.last]) expect(portRanges.some((r) => port >= r.from && port <= r.to), String(port)).toBe(true)
    // a pod's network namespace starts with ip_local_port_range 32768 60999
    expect(ROUTE_PORTS.last).toBeLessThan(32768)
  })

  test('the pod`s entry, started against a stand-in control layer, serves its route, answers /health and /activity, and its front door answers an SSLRequest with S', async () => {
    const control = Bun.serve({
      hostname: '127.0.0.1',
      port: 0,
      fetch: (req) => {
        const path = new URL(req.url).pathname
        if (path === '/compute-addrs') return Response.json({})
        if (path === '/services') return Response.json([{ metadata: { name: 'orders', annotations: { [PG_ROUTE_ANNOTATION]: 'peat/orders' } }, spec: { ports: [{ port: 5432, targetPort: 15010 }] } }])
        if (path === '/clusters' || path === '/cluster/orders') {
          const row = { metadata: { name: 'orders', resourceVersion: 'none:0:0', annotations: { [SLEEP_ENABLED_ANNOTATION]: 'true', [SLEEP_IDLE_MINUTES_ANNOTATION]: '30', [HIBERNATION_ANNOTATION]: 'on' } }, status: { readyInstances: 0 } }
          return Response.json(path === '/clusters' ? [row] : row)
        }
        if (path === '/route/orders') return Response.json({ port: 15010 })
        return Response.json({ error: 'not found' }, { status: 404 })
      },
    })
    cleanups.push(() => void control.stop(true))
    const [frontPort, metricsPort] = [await freePort(), await freePort()]
    const child = Bun.spawn(['bun', join(import.meta.dir, '../src/gateway/main.ts')], {
      env: { PATH: process.env['PATH']!, HOME: tmpdir(), CONTROL_URL: `http://127.0.0.1:${control.port}`, FRONT_PORT: String(frontPort), METRICS_PORT: String(metricsPort), POD_NAME: 'gw-test' },
      stdout: 'pipe',
      stderr: 'pipe',
    })
    cleanups.push(() => child.kill())
    let body = ''
    for (let i = 0; i < 100 && !body.includes('database="peat/orders"'); i++) {
      body = await fetch(`http://127.0.0.1:${metricsPort}/metrics`).then((r) => r.text()).catch(() => '')
      if (!body.includes('database="peat/orders"')) await sleep(50)
    }
    expect(body).toContain('database="peat/orders"')
    expect((await fetch(`http://127.0.0.1:${metricsPort}/health`)).status).toBe(200)
    expect((await fetch(`http://127.0.0.1:${metricsPort}/health?ready=1`)).status).toBe(200)
    expect(await (await fetch(`http://127.0.0.1:${metricsPort}/activity`)).json()).toEqual({})
    // the front door: an SSLRequest is answered with S by the door itself, before any server name has arrived
    const socket = connect({ host: '127.0.0.1', port: frontPort })
    const answer = await new Promise<string>((resolve, reject) => {
      socket.on('error', reject)
      socket.once('data', (d) => resolve(d.toString('latin1')))
      socket.on('connect', () => { const m = Buffer.alloc(8); m.writeUInt32BE(8, 0); m.writeUInt32BE(80877103, 4); socket.write(m) })
    })
    socket.destroy()
    expect(answer).toBe('S')
  }, 20_000)

  test('the pod`s entry gives the gateway its share from the file, and reads the file again while it runs', async () => {
    const file = join(mkdtempSync(join(tmpdir(), 'share-')), 'compute-close-limit')
    writeFileSync(file, '2')
    // a database that answers, notes when the gateway ends a connection, and never closes one itself
    const ended: number[] = []
    const held: Socket[] = []
    const database = createServer({ allowHalfOpen: true }, (socket) => {
      held.push(socket)
      socket.on('error', () => {})
      socket.on('data', (d) => socket.write(d))
      socket.on('end', () => ended.push(Date.now()))
    })
    await new Promise<void>((resolve) => database.listen(0, '127.0.0.1', resolve))
    cleanups.push(() => { for (const s of held) s.destroy(); database.close() })
    const control = Bun.serve({
      hostname: '127.0.0.1',
      port: 0,
      fetch: (req) => {
        const path = new URL(req.url).pathname
        if (path === '/compute-addrs') return Response.json({ orders: '127.0.0.1' })
        if (path === '/services') return Response.json([{ metadata: { name: 'orders', annotations: { [PG_ROUTE_ANNOTATION]: 'peat/orders' } }, spec: { ports: [{ port: 5432, targetPort: 15011 }] } }])
        const row = { metadata: { name: 'orders', resourceVersion: 'none:0:0', annotations: {} }, status: { readyInstances: 1 } }
        if (path === '/clusters' || path === '/cluster/orders') return Response.json(path === '/clusters' ? [row] : row)
        return Response.json({ error: 'not found' }, { status: 404 })
      },
    })
    cleanups.push(() => void control.stop(true))
    const [frontPort, metricsPort] = [await freePort(), await freePort()]
    const child = Bun.spawn(['bun', join(import.meta.dir, '../src/gateway/main.ts')], {
      env: { PATH: process.env['PATH']!, HOME: tmpdir(), CONTROL_URL: `http://127.0.0.1:${control.port}`, FRONT_PORT: String(frontPort), METRICS_PORT: String(metricsPort), POD_NAME: 'gw-test', POOLER_ENABLED: 'false', CLOSE_LIMIT_FILE: file, COMPUTE_PORT: String((database.address() as { port: number }).port) },
      stdout: 'pipe',
      stderr: 'pipe',
    })
    cleanups.push(() => child.kill())
    let ready = 0
    for (let i = 0; i < 100 && ready !== 200; i++) {
      ready = await fetch(`http://127.0.0.1:${metricsPort}/health?ready=1`).then((r) => r.status).catch(() => 0)
      if (ready !== 200) await sleep(50)
    }
    expect(ready).toBe(200)
    /** Five callers that vanish together; how many of their connections were left to the database for a while (100 ms) before being ended. */
    const waited = async () => {
      const callers = await Promise.all(Array.from({ length: 5 }, () => new Promise<Socket>((resolve, reject) => {
        const socket = connect({ host: '127.0.0.1', port: 15011 }, () => socket.write('q'))
        cleanups.push(() => void socket.destroy())
        socket.on('error', reject)
        socket.once('data', () => resolve(socket))
      })))
      const before = ended.length
      const left = Date.now()
      for (const c of callers) c.destroy()
      for (let i = 0; i < 200 && ended.length < before + 5; i++) await sleep(10)
      expect(ended.length).toBe(before + 5)
      return ended.slice(before).filter((at) => at - left >= 80).length
    }
    // counted again until it reads as it should: a close the machine delays on a loaded run would read as one that waited
    const reads = async (places: number) => {
      let now = await waited()
      for (const deadline = Date.now() + 15_000; now !== places && Date.now() < deadline; await sleep(500)) now = await waited()
      return now
    }
    expect(await reads(2)).toBe(2)
    writeFileSync(file, '4')
    expect(await reads(4)).toBe(4)
  }, 40_000)
})

describe('this gateway\'s share of the places for closing connections', () => {
  test('read from the operator\'s file; none where there is no file or no number in it, and the gateway keeps its own 10', () => {
    const file = join(mkdtempSync(join(tmpdir(), 'share-')), 'compute-close-limit')
    expect(closeLimitIn(file)).toBeUndefined()
    for (const [text, limit] of [['3', 3], ['2\n', 2], ['10', 10], ['11', 10], ['1000000', 10], ['', undefined], ['0', undefined], ['-1', undefined], ['2.5', undefined], ['many', undefined]] as const) {
      writeFileSync(file, text)
      expect(closeLimitIn(file)).toBe(limit)
    }
  })
})

describe('the metrics page and the probes', () => {
  const ask = (gateway: { handle(req: Request): Promise<Response> }, path: string) => gateway.handle(new Request(`http://gateway${path}`))

  test('the metrics page of many routes is made a piece at a time, and the pieces are the page', async () => {
    const { api, gateway } = await setup()
    const ports = await Promise.all(Array.from({ length: 300 }, () => freePort()))
    api.services = ports.map((port, i) => route(`db${i}`, port, `apps/db${i}`))
    await gateway.refresh()
    expect(gateway.routeCount()).toBe(300)
    const chunks: Uint8Array[] = []
    for await (const chunk of (await ask(gateway, '/metrics')).body!) chunks.push(chunk as Uint8Array)
    const page = Buffer.concat(chunks).toString()
    expect(page).toBe(gateway.metrics())
    expect(page).toContain('pg_gateway_sessions_open{database="apps/db299"} 0\n')
    expect(page.endsWith('pg_gateway_api_errors_total 0\n')).toBe(true)
    // about 1.5 MiB of it: in many pieces, none of them a large part of it
    expect(chunks.length).toBeGreaterThan(10)
    expect(Math.max(...chunks.map((c) => c.length))).toBeLessThan(256 * 1024)
  })

  test('ready only once every route of a list has been tried; /health alone answers all along', async () => {
    let release = () => {}
    const held = new Promise<void>((resolve) => { release = resolve })
    const { api, gateway } = await setup({}, false)
    // setup has read an empty list, which is a list: a second gateway is made that has read none yet
    const listServices = api.listServices.bind(api)
    api.listServices = async () => { await held; return listServices() }
    api.services = [route('orders', await freePort(), DB)]
    const { createGateway } = await import('../src/gateway/gateway')
    const fresh = createGateway({ api, names, listenHost: '127.0.0.1', log: () => {} })
    cleanups.push(() => fresh.stop(), () => gateway.stop())
    const reading = fresh.refresh()
    expect((await ask(fresh, '/health?ready=1')).status).toBe(503)
    expect((await ask(fresh, '/health')).status).toBe(200)
    release()
    await reading
    expect(fresh.routeCount()).toBe(1)
    expect((await ask(fresh, '/health?ready=1')).status).toBe(200)
  })

  test('not ready while a port of the list is still being listened on: a list read is not enough', async () => {
    const port = await freePort()
    const { api } = await setup({}, false)
    api.services = [route('orders', port)]
    const { createGateway } = await import('../src/gateway/gateway')
    const fresh = createGateway({ api, names, listenHost: '127.0.0.1', log: () => {} })
    cleanups.push(() => fresh.stop())
    // the listen of that port is held: the list has been read, and the route is not open yet
    const real = Server.prototype.listen
    let open: (() => void) | undefined
    Server.prototype.listen = function (this: Server, ...args: any[]) {
      if (args[0] !== port) return (real as any).apply(this, args)
      open = () => void (real as any).apply(this, args)
      return this
    } as any
    try {
      const reading = fresh.refresh()
      await until(() => open !== undefined)
      expect(fresh.routeCount()).toBe(0)
      expect((await ask(fresh, '/health?ready=1')).status).toBe(503)
      open!()
      await reading
      expect(fresh.routeCount()).toBe(1)
      expect((await ask(fresh, '/health?ready=1')).status).toBe(200)
    } finally {
      Server.prototype.listen = real
    }
  })

  test('a turn of the event loop between the pieces of the page, so that a scraper that leaves stops the making', async () => {
    const { api, gateway } = await setup()
    const ports = await Promise.all(Array.from({ length: 100 }, () => freePort()))
    api.services = ports.map((port, i) => route(`db${i}`, port, `apps/db${i}`))
    await gateway.refresh()
    let turns = 0, reading = true
    const count = () => { turns++; if (reading) setImmediate(count) }
    const body = (await ask(gateway, '/metrics')).body!
    setImmediate(count)
    let pieces = 0
    for await (const _ of body) pieces++
    reading = false
    expect(pieces).toBeGreaterThan(3)
    expect(turns).toBeGreaterThanOrEqual(pieces - 1)
  })

  test('a route that cannot be listened on does not hold a gateway unready', async () => {
    const taken = await freePort()
    const holder = createServer()
    await new Promise<void>((resolve) => holder.listen(taken, '127.0.0.1', resolve))
    cleanups.push(() => void holder.close())
    const { createGateway } = await import('../src/gateway/gateway')
    const { api } = await setup({}, false)
    api.services = [route('orders', taken)]
    const fresh = createGateway({ api, names, listenHost: '127.0.0.1', log: () => {} })
    cleanups.push(() => fresh.stop())
    await fresh.refresh()
    expect(fresh.routeCount()).toBe(0)
    expect((await ask(fresh, '/health?ready=1')).status).toBe(200)
  })

  test('with no list to read, ready after the grace and not before', async () => {
    const { createGateway } = await import('../src/gateway/gateway')
    const { api } = await setup({}, false)
    api.failServices = true
    let at = 1_000_000
    const fresh = createGateway({ api, names, listenHost: '127.0.0.1', log: () => {}, now: () => at, unreadGraceMs: 60_000 })
    cleanups.push(() => fresh.stop())
    await fresh.refresh()
    at += 59_999
    expect((await ask(fresh, '/health?ready=1')).status).toBe(503)
    at += 1
    expect((await ask(fresh, '/health?ready=1')).status).toBe(200)
  })
})

describe('the folder`s own text', () => {
  test('the gateway`s files have no em dash or en dash', () => {
    for (const f of ['gateway.ts', 'front.ts', 'neon-api.ts', 'main.ts', 'settings.ts']) {
      const text = readFileSync(join(import.meta.dir, '../src/gateway', f), 'utf8')
      expect([f, [0x2013, 0x2014].some((code) => text.includes(String.fromCharCode(code)))]).toEqual([f, false])
    }
  })
})
