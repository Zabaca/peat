import { afterEach, describe, expect, test } from 'bun:test'
import { createGateway, type ClusterRow } from '../src/gateway/gateway'
import { neonApi } from '../src/gateway/neon-api'
import { sleepCheck } from '../src/gateway/sleep-check'
import { MIN, cleanup, cleanups, clockOf, freePort, names, route, sleeper } from './gateway-harness'

// Two gateways and one database: the gateway that decides sleep, with the platform's API and its check of the other gateway as the pod runs them, over HTTP to a stand-in control
// layer and a stand-in peer. The row's idle minutes are what the control layer writes: the database's own `idleAfter`, else the platform's (30 here).

afterEach(cleanup)

const DATABASE = 'peat/orders'

/** `idle`: the minutes the database's row carries. `peerSaw`: how long ago the other gateway last had a session on it, in minutes, or `unreachable`. */
async function look(idle: number, peerSaw: number | 'unreachable') {
  const port = await freePort()
  const stops: string[] = []
  const lines: string[] = []
  const peer = Bun.serve({ hostname: '127.0.0.1', port: 0, fetch: () => Response.json(peerSaw === 'unreachable' ? {} : { [DATABASE]: peerSaw * MIN }) })
  const peerPort = peer.port!
  if (peerSaw === 'unreachable') await peer.stop(true)
  else cleanups.push(() => peer.stop(true))
  const row: ClusterRow = sleeper({ light: idle, full: null })
  row.metadata = { ...row.metadata, name: 'orders', resourceVersion: 'pod-1:1:1' }
  const control = Bun.serve({
    hostname: '127.0.0.1',
    port: 0,
    fetch: (req) => {
      const call = `${req.method} ${new URL(req.url).pathname}`
      if (call === 'GET /services') return Response.json([route('orders', port, DATABASE)])
      if (call === 'GET /clusters') return Response.json([row])
      if (call === 'GET /cluster/orders') return Response.json(row)
      if (call === 'POST /gateway/lease') return Response.json({ leader: true })
      if (call === 'GET /gateway/peers') return Response.json([{ name: 'gw-a', ip: '127.0.0.1' }, { name: 'gw-b', ip: '127.0.0.1' }])
      if (call === 'POST /db/orders/stop') return Response.json({ stopped: stops.push('orders') })
      return new Response('not found', { status: 404 })
    },
  })
  cleanups.push(() => control.stop(true))
  const url = `http://127.0.0.1:${control.port}`
  const clock = clockOf()
  const allow = sleepCheck({ control: url, pod: 'gw-a', metricsPort: peerPort, namespace: 'peat' })
  const gateway = createGateway({ api: neonApi(allow, url), names, target: () => ({ host: '127.0.0.1', port: 9 }), listenHost: '127.0.0.1', now: clock.now, log: (line) => void lines.push(line) })
  cleanups.push(() => gateway.stop())
  await gateway.refresh()
  await gateway.tick()
  clock.advance(idle + 1) // this gateway's own idle time has passed; what is left to decide it is the other gateway's answer
  await gateway.tick()
  return { slept: stops.length === 1, refused: lines.find((l) => l.includes('not put to sleep now')) ?? '' }
}

describe('the other gateway`s last session is held against the database`s own idle time', () => {
  test('shorter than the platform`s: it sleeps once the other gateway`s session is older than its own time, not the platform`s', async () => {
    expect((await look(5, 10)).slept).toBe(true)
  })

  test('shorter than the platform`s: a session of the other gateway`s within its own time keeps it awake', async () => {
    const { slept, refused } = await look(5, 3)
    expect(slept).toBe(false)
    expect(refused).toContain('gateway gw-b had a session within the idle time')
  })

  test('longer than the platform`s: a session of the other gateway`s older than the platform`s time and within its own keeps it awake', async () => {
    const { slept, refused } = await look(120, 40)
    expect(slept).toBe(false)
    expect(refused).toContain('gateway gw-b had a session within the idle time')
  })

  test('longer than the platform`s: it sleeps once the other gateway`s session is older than its own time', async () => {
    expect((await look(120, 121)).slept).toBe(true)
  })

  test('none of its own: the platform`s time, both ways', async () => {
    expect((await look(30, 29)).slept).toBe(false)
    expect((await look(30, 31)).slept).toBe(true)
  })

  test('the other gateway cannot be asked: it stays awake', async () => {
    const { slept, refused } = await look(5, 'unreachable')
    expect(slept).toBe(false)
    expect(refused).toContain('gateway gw-b cannot be asked')
  })
})
