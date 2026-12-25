// A platform gateway pod: the gateway program (gateway.ts) over the control layer (neon-api.ts), behind the one front door (front.ts).
// Its settings are settings.ts's. The limits: a wake is held 120 s, a first dial 0.3 s, a wake's dials 0.3 s every 0.25 s, keepalive
// 30 s. The one thing the program is given that its CloudNativePG default lacks is `target`: a database is dialed at its compute pod's
// own address, from the control layer's list of running computes.
import { readFileSync } from 'node:fs'
import { createGateway } from './gateway'
import { neonApi } from './neon-api'
import { startFront } from './front'
import { closeLimitIn, gatewaySettings } from './settings'
import { DEFAULT_POOLER, Pooler, clientsThatFit, podPoolerIo } from './pgbouncer'
import { POOL_KEY_HEADER } from '../pooling'

const s = gatewaySettings()
const CONTROL = s.controlUrl

// Two gateway pods. Each passes the connections that reach it and decides sleep from the sessions IT saw, so a sleep decided by one would
// cut the other's sessions. Hence (1) only the gateway that holds the sleep lease (arbitrated by the control layer, `POST /gateway/lease`,
// kept 15 s after its last ask) may put a database to sleep, and (2) it asks the other gateway (`/activity`, below) and refuses while that
// one has had a session on the database within the idle time, or cannot be asked.
const lastOpen = new Map<string, number>() // database -> the last time a session was open on it, as this gateway's own metrics show
const allowSleep = async (name: string): Promise<string | null> => {
  const lease = (await (await fetch(`${CONTROL}/gateway/lease`, { method: 'POST', body: JSON.stringify({ holder: s.pod }), signal: AbortSignal.timeout(5000) })).json()) as { leader: boolean }
  if (!lease.leader) return 'another gateway decides sleep'
  const peers = (await (await fetch(`${CONTROL}/gateway/peers`, { signal: AbortSignal.timeout(5000) })).json()) as { name: string; ip: string }[]
  for (const p of peers) {
    if (p.name === s.pod) continue
    try {
      const act = (await (await fetch(`http://${p.ip}:${s.metricsPort}/activity`, { signal: AbortSignal.timeout(2000) })).json()) as Record<string, number>
      const since = act[`${s.controlNamespace}/${name}`]
      if (since !== undefined && since < s.idleMs) return `gateway ${p.name} had a session within the idle time` // the same words at every look: the refusal is logged once while its reason stands
    } catch { return `gateway ${p.name} cannot be asked` }
  }
  return null
}

const computeAddrs = new Map<string, string>()
let addrsReadAt = 0
const readAddrs = async () => {
  try {
    const r = await fetch(`${CONTROL}/compute-addrs`, { signal: AbortSignal.timeout(3000) })
    if (r.ok) { computeAddrs.clear(); for (const [k, v] of Object.entries((await r.json()) as Record<string, string>)) computeAddrs.set(k, v); addrsReadAt = Date.now() }
  } catch { /* keep the last list */ }
}
await readAddrs()
setInterval(() => void readAddrs(), 1000)
// this gateway's share of the places for a compute's closing connections: the operator writes the file anew when gateways.count changes and the kubelet brings it here within a minute or two, with no restart
let closeLimit = closeLimitIn(s.closeLimitFile)
setInterval(() => { closeLimit = closeLimitIn(s.closeLimitFile) }, 10_000).unref()
const gateway = createGateway({
  api: neonApi(allowSleep, CONTROL),
  names: s.names,
  // A database is dialed at its compute's own address, from the control layer's list of running computes (there is no Service per compute);
  // a database with no known address is dialed at a port nothing listens on, so the dial is refused at once and the gateway's own look at the
  // database follows (asleep: wake it; awake: hold the caller), as for a Service with no ready server.
  target: (database) => { const ip = computeAddrs.get(database.split('/')[1]!); return ip ? { host: ip, port: s.computePort } : { host: '127.0.0.1', port: 9 } },
  listenHost: '127.0.0.1', // the per-database listeners are the front door's own business inside the pod, not the network's
  holdLimitMs: 120_000,
  awakeHoldMs: 120_000, // a compute being replaced is awake and not ready: its callers are held as long as a wake's
  // a list kept from before the control layer stopped answering says nothing of which compute is the database's now
  current: (database) => (Date.now() - addrsReadAt < 5000 ? computeAddrs.get(database.split('/')[1]!) : undefined),
  firstDialMs: 300,
  wakeDialMs: 300,
  wakeRetryMs: 250,
  keepAliveMs: 30_000,
  stallMs: 300_000,
  computeCloseLimit: () => closeLimit,
})
gateway.start()
// The pooler (pgbouncer.ts): one PgBouncer beside the front door, for the pooled names. It is off when POOLER_ENABLED is `false` (the Platform's `gateways.pooler.enabled`).
const poolerOn = process.env['POOLER_ENABLED'] !== 'false'
// the pod's memory limit (cgroup v2), when it has one: a gateway made before the pooler keeps the limit its Platform holds, which does not fit 10,000 clients, and a gateway killed for memory ends every connection it has, pooled or not
const memoryLimit = (): number | null => { try { const t = readFileSync('/sys/fs/cgroup/memory.max', 'utf8').trim(); return /^\d+$/.test(t) ? Number(t) : null } catch { return null } }
const wantedClients = Number(process.env['POOLER_MAX_CLIENTS']) || DEFAULT_POOLER.maxClients
const limit = memoryLimit()
// read each time it is asked: the routes, which take their own part of the limit, come after the start and change as databases are made
const poolerSettings = { ...DEFAULT_POOLER, poolSize: Number(process.env['POOLER_POOL_SIZE']) || DEFAULT_POOLER.poolSize, get maxClients() { return clientsThatFit(limit, wantedClients, gateway.routeCount()) } }
let saidClients = wantedClients
const sayClients = () => {
  const n = poolerSettings.maxClients
  if (n < wantedClients && Math.abs(saidClients - n) >= 100) console.log(`pooler: ${(saidClients = n)} client connections, not ${wantedClients}: that is what this pod's memory limit holds with ${gateway.routeCount()} routes (raise gateways.memory.limit to take more)`)
}
sayClients()
const controlJson = async (url: string, init?: RequestInit): Promise<any> => {
  const r = await fetch(url, { ...init, signal: AbortSignal.timeout(150_000) })
  const body = await r.json().catch(() => ({}))
  return r.ok ? body : { error: body?.error ?? `${r.status}` }
}
const pooler = new Pooler(podPoolerIo(poolerSettings, CONTROL, controlJson), poolerSettings)
if (poolerOn) void pooler.run().catch((e) => console.log(`pooler: ${e}`))
const ports = new Map<string, { port: number; at: number }>()
// one read of the routes at a time, shared by every caller that asks for one meanwhile
let reading: Promise<void> | undefined
startFront({
  port: s.frontPort,
  handoff: (port, client, hello) => gateway.adopt(port, client, hello),
  refresh: () => (reading ??= gateway.refresh().finally(() => { reading = undefined })),
  pooled: poolerOn ? {
    ensure: (database) => pooler.ensure(database),
    cert: async (database) => { const r = await controlJson(`${CONTROL}/pooled-cert/${encodeURIComponent(database)}`); return r?.cert && r?.key ? { cert: String(r.cert), key: String(r.key) } : null },
    upstream: { host: '127.0.0.1', port: poolerSettings.port },
    get maxClients() { return poolerSettings.maxClients },
    handshakeMs: (Number(process.env['POOLER_HANDSHAKE_S']) || 15) * 1000,
  } : undefined,
  routePort: async (database, fresh) => {
    const hit = ports.get(database)
    if (hit && !fresh && Date.now() - hit.at < 30_000) return hit.port
    if (fresh) ports.delete(database)
    const r = await fetch(`${CONTROL}/route/${encodeURIComponent(database)}`, { signal: AbortSignal.timeout(5000) }).catch(() => null)
    if (!r || !r.ok) return null
    const port = ((await r.json()) as { port: number }).port
    ports.set(database, { port, at: Date.now() })
    return port
  },
})
// Read from the gateway's own count once a second, not from its metrics page: that page is tens of kilobytes, and one made every second was rubbish the runtime let pile up
// until a gateway reached its memory limit and was killed (about 2 MB a minute from each start, to the limit in an hour and a half).
setInterval(() => { for (const database of gateway.open()) lastOpen.set(database, Date.now()) }, 1000)
// The runtime does not know the pod's memory limit and collects by its own measure, which can come after the limit: a full collection every half minute keeps what is
// thrown away (the looks at the databases, the pages a monitor reads) from adding up between its own.
setInterval(() => { Bun.gc(true); sayClients() }, 30_000).unref()
Bun.serve({
  hostname: '0.0.0.0',
  port: s.metricsPort,
  fetch: async (req) => {
    const path = new URL(req.url).pathname
    if (path === '/activity') return Response.json(Object.fromEntries([...lastOpen].map(([db, at]) => [db, Date.now() - at])))
    // the control layer's pause of a database's pooled transactions around a rollover's switch (control/pooling.ts)
    const pool = path.match(/^\/pool\/([a-z][a-z0-9-]{0,30})\/(pause|resume)$/)
    if (pool && req.method === 'POST') {
      // the metrics port is read by the scrapers' namespaces too: only a call that carries the control layer's key may hold or release a database
      if (!poolerOn) return Response.json({ paused: false, ended: 0, ms: 0, note: 'the pooler is off' })
      if (!pooler.authorized(req.headers.get(POOL_KEY_HEADER))) return Response.json({ error: 'not the control layer' }, { status: 403 })
      if (pool[2] === 'resume') return Response.json(await pooler.resume(pool[1]!))
      const maxMs = Math.min(Math.max(Number(new URL(req.url).searchParams.get('maxMs')) || 5000, 100), 60_000)
      return Response.json(await pooler.pause(pool[1]!, maxMs))
    }
    return gateway.handle(req)
  },
})
console.log(`peat gateway: routes read from the control layer at ${CONTROL}; front door on ${s.frontPort}, metrics on ${s.metricsPort}`)
