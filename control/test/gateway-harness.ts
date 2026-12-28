import { test } from 'bun:test'
import { createHash } from 'node:crypto'
import { type Server, Socket, connect, createServer } from 'node:net'
import { ANNOTATIONS } from '../src/gateway/settings'
import { type Api, type BackupRow, type ClusterRow, type Names, type Options, type PodRow, type ScheduleRow, type ServiceRow, type Stage, createGateway } from '../src/gateway/gateway'


/**
 * The Postgres gateway (src/gateway/gateway.ts), at the two seams its header names: a stand-in for the calls it makes of the cluster's API, and real sockets on this machine, with a
 * stand-in database that listens or refuses. What a client sees through it is what is asserted, never how it is built. The platform's own pods run it over the control layer
 * (main.ts, neon-api.ts); the last tests here start that entry.
 */

// The names the platform's gateway pods give the program (settings.ts), so the tests run it as a pod does.
export const PG_ROUTE_ANNOTATION = ANNOTATIONS.route
export const SLEEP_ENABLED_ANNOTATION = ANNOTATIONS.sleepEnabled
export const SLEEP_IDLE_MINUTES_ANNOTATION = ANNOTATIONS.sleepIdleMinutes
export const SLEEP_FULL_MINUTES_ANNOTATION = ANNOTATIONS.sleepFullMinutes
export const SLEEP_NEVER = 'never'
export const HIBERNATION_ANNOTATION = ANNOTATIONS.hibernation
export const FENCED_INSTANCES_ANNOTATION = ANNOTATIONS.fencedInstances
export const FENCE_ALL = '["*"]'
export const GATEWAY_IDLE_SINCE_ANNOTATION = ANNOTATIONS.idleSince
export const SUSPENDED_BY_ANNOTATION = ANNOTATIONS.suspendedBy

export const DB = 'apps/orders'
export const names: Names = {
  namespace: 'peat-gateway',
  routeAnnotation: PG_ROUTE_ANNOTATION,
  sleepEnabledAnnotation: SLEEP_ENABLED_ANNOTATION,
  sleepIdleMinutesAnnotation: SLEEP_IDLE_MINUTES_ANNOTATION,
  sleepFullMinutesAnnotation: SLEEP_FULL_MINUTES_ANNOTATION,
  sleepNever: SLEEP_NEVER,
  hibernationAnnotation: HIBERNATION_ANNOTATION,
  fencedInstancesAnnotation: FENCED_INSTANCES_ANNOTATION,
  fenceAll: FENCE_ALL,
  idleSinceAnnotation: GATEWAY_IDLE_SINCE_ANNOTATION,
  suspendedByAnnotation: SUSPENDED_BY_ANNOTATION,
  portRanges: [{ from: 1024, to: 65535 }],
  // the ports a test route gets are never in this range, so a test route is a branch's unless it says it is a permanent database's
  permanentPorts: { from: 15000, to: 15999 },
}

export const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms))
/** Waits until `ok()` holds, at most `ms`: a test of something that happens on a timer asserts the result, not how fast a loaded machine ran it. */
export const until = async (ok: () => boolean, ms = 2000) => { const end = Date.now() + ms; while (!ok() && Date.now() < end) await sleep(5) }

/** Ports handed out in this file: the operating system may give a port it has just been given back, and a route on the stand-in database's own port is a gateway dialing itself. */
export const handedOut = new Set<number>()
export async function freePort(): Promise<number> {
  for (;;) {
    const server = createServer()
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
    const port = (server.address() as { port: number }).port
    await new Promise<void>((resolve) => server.close(() => resolve()))
    if (handedOut.has(port)) continue
    handedOut.add(port)
    return port
  }
}

/** A database that is not there until it listens: it echoes what it is sent, and counts the connections made to it. */
export class StandIn {
  connections = 0
  private server?: Server
  private sockets = new Set<Socket>()
  constructor(readonly port: number) {}
  static async make() {
    return new StandIn(await freePort())
  }
  async listen(echo: (socket: Socket) => void = (socket) => void socket.pipe(socket)) {
    this.server = createServer((socket) => {
      this.connections += 1
      this.sockets.add(socket)
      socket.on('error', () => {})
      socket.on('close', () => this.sockets.delete(socket))
      echo(socket)
    })
    await new Promise<void>((resolve) => this.server!.listen(this.port, '127.0.0.1', resolve))
  }
  /** Goes away: nothing listens, so a dial is refused at once, and the connections it had are ended. */
  async close() {
    for (const s of this.sockets) s.destroy()
    await new Promise<void>((resolve) => (this.server ? this.server.close(() => resolve()) : resolve()))
    this.server = undefined
  }
}

/** A Map that numbers every `set`: the Cluster's `resourceVersion`, so that a change made by anyone (a test standing in for the writer of the Cluster's declaration, the operator or the gateway) is seen by a patch that names the version it was decided on. */
export class Versioned<V> extends Map<string, V> {
  versions = new Map<string, number>()
  private counter = 0
  override set(key: string, value: V) {
    this.versions.set(key, ++this.counter)
    return super.set(key, value)
  }
  override delete(key: string) {
    this.versions.delete(key)
    return super.delete(key)
  }
}

/** The cluster's API, in memory: the Services and Clusters it holds, and every call made of it, in order. */
export class FakeApi implements Api {
  services: ServiceRow[] = []
  clusters = new Versioned<ClusterRow | 'throw'>()
  calls: string[] = []
  /** The idle time each hibernate fell due at. */
  hibernateIdleMs: number[] = []
  failServices = false
  failWake = false
  /** How long a read of a Cluster and a turning of the mark take (the call goes out, and the answer is not at once). */
  getDelayMs = 0
  wakeDelayMs = 0
  onWake: () => void = () => {}
  /** The ScheduledBackups of each Cluster, by `<namespace>/<cluster>`, as the cluster holds them; a suspend or a resume changes them, as the patch would. */
  schedules = new Map<string, ScheduleRow[]>()
  failSchedules = false
  async listSchedules(namespace: string, cluster: string) {
    this.calls.push(`list schedules ${namespace}/${cluster}`)
    if (this.failSchedules) throw new Error('forbidden')
    return (this.schedules.get(`${namespace}/${cluster}`) ?? []).map((s) => structuredClone(s))
  }
  private schedule(namespace: string, name: string): ScheduleRow {
    for (const [key, rows] of this.schedules) if (key.startsWith(`${namespace}/`)) for (const row of rows) if (row.metadata.name === name) return row
    throw new Error(`no schedule ${name}`)
  }
  async suspendSchedule(namespace: string, name: string) {
    this.calls.push(`suspend ${namespace}/${name}`)
    if (this.failSchedules) throw new Error('forbidden')
    const row = this.schedule(namespace, name)
    row.spec = { ...row.spec, suspend: true }
    row.metadata.annotations = { ...row.metadata.annotations, [SUSPENDED_BY_ANNOTATION]: 'pg-gateway' }
  }
  async resumeSchedule(namespace: string, name: string) {
    this.calls.push(`resume ${namespace}/${name}`)
    if (this.failSchedules) throw new Error('forbidden')
    const row = this.schedule(namespace, name)
    row.spec = { ...row.spec, suspend: false }
    const { [SUSPENDED_BY_ANNOTATION]: _gone, ...rest } = row.metadata.annotations ?? {}
    row.metadata.annotations = rest
  }
  async listServices() {
    this.calls.push('listServices')
    if (this.failServices) throw new Error('the API is down')
    return this.services
  }
  /** The pods it holds by `<namespace>/<name>`: a missing one is a 404 (null), 'throw' is a read that fails (the Role lacks `get` on pods, or the API is down). */
  pods = new Map<string, PodRow | 'throw'>()
  async getPod(namespace: string, name: string) {
    this.calls.push(`getPod ${namespace}/${name}`)
    const pod = this.pods.get(`${namespace}/${name}`)
    if (pod === 'throw') throw new Error('forbidden')
    return pod ? structuredClone(pod) : null
  }
  async getCluster(namespace: string, name: string) {
    this.calls.push(`get ${namespace}/${name}`)
    if (this.getDelayMs) await sleep(this.getDelayMs)
    const cluster = this.clusters.get(`${namespace}/${name}`)
    if (cluster === 'throw') throw new Error('the API is down')
    return cluster ? this.versioned(`${namespace}/${name}`, cluster) : null
  }
  private versioned(key: string, cluster: ClusterRow): ClusterRow {
    return structuredClone({ ...cluster, metadata: { ...cluster.metadata, resourceVersion: String(this.clusters.versions.get(key)) } })
  }
  /** A patch that names the version it was decided on is refused (409) when the Cluster has changed since, as the API server does. */
  private precondition(namespace: string, name: string, version: string) {
    if (String(this.clusters.versions.get(`${namespace}/${name}`)) !== version) throw new Error('409 the object has been modified')
  }
  /** Held by a test: a gate every sleep patch waits at before it is made, to put a caller in the window while it is in flight. */
  patchGate?: Promise<void>
  patchStarted = 0
  /** The stage each wake patch carried, in order. */
  wakeStages: Stage[] = []
  /** The Clusters' own change as the operator would make it: the patches below change the stored Cluster, so the next read sees them. A wake does not unless `realistic` (the older tests keep the Cluster as it was). */
  realistic = false
  /** Every list call, in order (`list clusters <ns>`, `list backups <ns>`): kept apart from `calls`, which is the reads and writes of one database. */
  lists: string[] = []
  backups = new Map<string, BackupRow[]>()
  failBackups = false
  failList = false
  private change(namespace: string, name: string, changes: Record<string, string | null>) {
    const key = `${namespace}/${name}`
    const cluster = this.clusters.get(key)
    if (!cluster || cluster === 'throw') return
    const annotations = { ...(cluster.metadata?.annotations ?? {}) }
    for (const [k, v] of Object.entries(changes)) {
      if (v === null) delete annotations[k]
      else annotations[k] = v
    }
    this.clusters.set(key, { ...cluster, metadata: { ...cluster.metadata, annotations } })
  }
  async listClusters(namespace: string) {
    this.lists.push(`list clusters ${namespace}`)
    if (this.failList) throw new Error('the API is down')
    const rows: ClusterRow[] = []
    for (const [key, cluster] of this.clusters) {
      if (!key.startsWith(`${namespace}/`) || cluster === 'throw') continue
      rows.push(this.versioned(key, { ...cluster, metadata: { ...cluster.metadata, name: key.slice(namespace.length + 1) } }))
    }
    return rows
  }
  async listBackups(namespace: string) {
    this.lists.push(`list backups ${namespace}`)
    if (this.failBackups) throw new Error('forbidden')
    return [...this.backups].filter(([key]) => key.startsWith(`${namespace}/`)).flatMap(([, rows]) => structuredClone(rows))
  }
  async wake(namespace: string, name: string, stage: Stage = 'full') {
    this.calls.push(`wake ${namespace}/${name}`)
    this.wakeStages.push(stage)
    if (this.wakeDelayMs) await sleep(this.wakeDelayMs)
    if (this.failWake) throw new Error('forbidden')
    if (this.realistic) this.change(namespace, name, { ...(stage === 'full' ? { [HIBERNATION_ANNOTATION]: 'off' } : {}), [FENCED_INSTANCES_ANNOTATION]: null, [GATEWAY_IDLE_SINCE_ANNOTATION]: null })
    this.onWake()
  }
  async fence(namespace: string, name: string, idleSince: string, version: string) {
    this.calls.push(`fence ${namespace}/${name}`)
    this.patchStarted += 1
    await this.patchGate
    this.precondition(namespace, name, version)
    this.change(namespace, name, { [FENCED_INSTANCES_ANNOTATION]: FENCE_ALL, [GATEWAY_IDLE_SINCE_ANNOTATION]: idleSince })
  }
  async hibernate(namespace: string, name: string, version: string, idleMs: number) {
    this.calls.push(`hibernate ${namespace}/${name}`)
    this.hibernateIdleMs.push(idleMs)
    this.patchStarted += 1
    await this.patchGate
    this.precondition(namespace, name, version)
    this.change(namespace, name, { [HIBERNATION_ANNOTATION]: 'on' })
  }
  async unfence(namespace: string, name: string, version: string) {
    this.calls.push(`unfence ${namespace}/${name}`)
    this.patchStarted += 1
    await this.patchGate
    this.precondition(namespace, name, version)
    this.change(namespace, name, { [FENCED_INSTANCES_ANNOTATION]: null, [GATEWAY_IDLE_SINCE_ANNOTATION]: null })
  }
  count(prefix: string) {
    return this.calls.filter((c) => c.startsWith(prefix)).length
  }
}

export const route = (name: string, port: number, database: string = DB): ServiceRow => ({
  metadata: { name, annotations: { [PG_ROUTE_ANNOTATION]: database } },
  spec: { ports: [{ port: 5432, targetPort: port }] },
})

/** Awake: no mark and no condition. What the Cluster says of its servers is not read, so a fixture carries none of it. */
export const awake = (): ClusterRow => ({ metadata: { annotations: {} }, status: { conditions: [{ type: 'cnpg.io/hibernation', status: 'False' }] } })
/** Asleep as CloudNativePG leaves it: the mark on, the condition true, and the phase still reading healthy (measured 2026-11-14). */
export const asleep = (declared: boolean): ClusterRow => ({
  metadata: { annotations: { [HIBERNATION_ANNOTATION]: 'on', ...(declared ? { [SLEEP_ENABLED_ANNOTATION]: 'true' } : {}) } },
  status: { conditions: [{ type: 'cnpg.io/hibernation', status: 'True' }] },
})

/** A client of the gateway: what it was sent, whether it was closed, and a way to wait for either. */
export class Client {
  private chunks: Buffer[] = []
  length = 0
  closed = false
  errored = false
  ended = false
  readonly socket: Socket
  constructor(port: number) {
    this.socket = connect({ host: '127.0.0.1', port })
    this.socket.on('data', (chunk: Buffer) => {
      this.chunks.push(chunk)
      this.length += chunk.length
    })
    this.socket.on('close', () => (this.closed = true))
    this.socket.on('error', () => (this.errored = true))
    this.socket.on('end', () => (this.ended = true))
  }
  /** Under Bun a pause is dropped on a socket that has not connected yet: a test that holds a client back waits for this first. */
  connected() {
    return new Promise<void>((resolve) => (this.socket.connecting ? this.socket.once('connect', () => resolve()) : resolve()))
  }
  /** Everything received so far, as one buffer (joined when asked, not at each chunk). */
  get received(): Buffer {
    if (this.chunks.length > 1) this.chunks = [Buffer.concat(this.chunks)]
    return this.chunks[0] ?? Buffer.alloc(0)
  }
  write(data: string | Buffer) {
    this.socket.write(data)
  }
  async until(condition: () => boolean, ms = 4000) {
    const end = Date.now() + ms
    while (!condition()) {
      if (Date.now() > end) throw new Error('timed out waiting')
      await sleep(5)
    }
  }
  async hears(bytes: number, ms = 4000) {
    await this.until(() => this.length >= bytes, ms)
    return this.received
  }
  /** The connection is over as far as this end can tell: under Bun a socket with unsent bytes reports `end` and never `close`, so a test that asks whether the gateway let go reads either. */
  get over() {
    return this.closed || this.errored || this.ended
  }
  async isClosed(ms = 4000) {
    await this.until(() => this.closed, ms)
  }
  destroy() {
    this.socket.destroy()
  }
}

export const cleanups: (() => Promise<void> | void)[] = []
/** Every test file of the gateway runs this after each test: what a test opened is closed, last first. */
export const cleanup = async () => {
  for (const c of cleanups.splice(0).reverse()) await c()
}

export async function setup(over: Partial<Options> = {}, withRoute = true) {
  const api = new FakeApi()
  const db = await StandIn.make()
  const port = await freePort()
  if (withRoute) api.services = [route('orders', port)]
  const seen: string[] = []
  const gateway = createGateway({
    api,
    names,
    target: (database) => (seen.push(database), { host: '127.0.0.1', port: db.port }),
    holdLimitMs: 3000,
    awakeHoldMs: 1000,
    retryMs: 15,
    wakeRetryMs: 15,
    dialTimeoutMs: 500,
    listenHost: '127.0.0.1',
    log: () => {},
    ...over,
  })
  cleanups.push(() => gateway.stop(), () => db.close())
  await gateway.refresh()
  const client = () => {
    const c = new Client(port)
    cleanups.push(() => c.destroy())
    return c
  }
  return { api, db, port, gateway, client, seen }
}

/** One sample out of the exposition, as Prometheus reads it. */
export const sample = (gateway: { metrics(): string }, name: string, labels = `database="${DB}"`): number => {
  const prefix = labels === '' ? `${name} ` : `${name}{${labels}} `
  const line = gateway.metrics().split('\n').find((l) => l.startsWith(prefix))
  if (line === undefined) throw new Error(`no sample ${prefix}`)
  return Number(line.slice(prefix.length))
}
export const wakes = (gateway: { metrics(): string }, result: string, stage: Stage = 'full') => sample(gateway, 'pg_gateway_wakes_total', `database="${DB}",stage="${stage}",result="${result}"`)
export const sleeps = (gateway: { metrics(): string }, stage: Stage) => sample(gateway, 'pg_gateway_sleeps_total', `database="${DB}",stage="${stage}"`)
/** The wake time histogram of a stage (default the full one, which is what the older tests wake). */
export const seconds = (gateway: { metrics(): string }, name: 'count' | 'sum' | `bucket,${string}`, stage: Stage = 'full') =>
  name.startsWith('bucket,') ? sample(gateway, 'pg_gateway_wake_seconds_bucket', `database="${DB}",stage="${stage}",le="${name.slice(7)}"`) : sample(gateway, `pg_gateway_wake_seconds_${name}`, `database="${DB}",stage="${stage}"`)
export const holds = (gateway: { metrics(): string }, result: string) => sample(gateway, 'pg_gateway_holds_total', `database="${DB}",result="${result}"`)


export const sha = (data: Buffer) => createHash('sha256').update(data).digest('hex')
export const MiB = 1024 * 1024


/**
 * The direct dial: a wake reads the pod the Cluster names as its primary, asks the
 * server at that address whether it takes logins, and passes the callers there instead of waiting for the read-write Service to lead to it. The stand-in Service here is a port nothing listens
 * on (a dial of it is refused), so a caller that is served was served by the pod's own address; the stand-in database speaks as much of Postgres's startup as the question needs.
 */
export const errorResponse = (sqlstate: string, message: string) => {
  const fields = Buffer.from(`SFATAL\0VFATAL\0C${sqlstate}\0M${message}\0\0`)
  const head = Buffer.alloc(5)
  head.write('E')
  head.writeInt32BE(4 + fields.length, 1)
  return Buffer.concat([head, fields])
}
/** AuthenticationSASL, what a server that takes logins answers a startup message with under scram-sha-256. */
export const authRequest = () => {
  const mechanisms = Buffer.from('SCRAM-SHA-256\0\0')
  const head = Buffer.alloc(9)
  head.write('R')
  head.writeInt32BE(8 + mechanisms.length, 1)
  head.writeInt32BE(10, 5)
  return Buffer.concat([head, mechanisms])
}

/** A Postgres as far as the gateway meets it: a startup message for the probe role is answered "starting up" `startingFor` times and then with an authentication request; any other connection is an echo. */
export class Postgres {
  /** Questions asked, how many were answered "starting up", and bytes any of them sent after its one startup message (a password, or anything else: must stay 0). */
  asked = 0
  answeredStarting = 0
  sentAfterStartup = 0
  startups: Buffer[] = []
  /** Connections that were not the question: the callers that were passed through. */
  callers = 0
  /** The answers to the first questions, in order (`open` or `starting`), before `startingFor` and the default: a server that is still up for a moment and then stops and starts again. */
  script: ('open' | 'starting')[] = []
  /** How many callers had been passed when each question was asked. */
  callersAtAsk: number[] = []
  constructor(
    readonly db: StandIn,
    public startingFor = 0,
  ) {}
  listen() {
    return this.db.listen((socket) => {
      let first = true
      let asking = false
      socket.on('data', (chunk: Buffer) => {
        if (first) {
          first = false
          if (chunk.includes('pg_gateway_probe')) {
            asking = true
            this.asked += 1
            this.startups.push(Buffer.from(chunk))
            this.callersAtAsk.push(this.callers)
            const scripted = this.script.shift()
            if (scripted === 'open') {
              socket.write(authRequest())
            } else if (scripted === 'starting' || this.startingFor > 0) {
              if (scripted === undefined) this.startingFor -= 1
              this.answeredStarting += 1
              socket.end(errorResponse('57P03', 'the database system is starting up'))
            } else socket.write(authRequest())
            return
          }
          this.callers += 1
        }
        if (asking) {
          this.sentAfterStartup += chunk.length
          return
        }
        socket.write(chunk)
      })
    })
  }
}

export const WAKING = (primary: string | null = 'orders-1'): ClusterRow => {
  const cluster = asleep(true)
  return { ...cluster, status: { ...cluster.status, ...(primary ? { currentPrimary: primary } : {}) } }
}
/** Kubernetes stamps a pod's creation in whole seconds. */
export const wholeSecond = (ms: number) => new Date(Math.floor(ms / 1000) * 1000).toISOString()
export const podRow = (over: { name?: string; uid?: string; ip?: string; ready?: boolean; created?: string; cluster?: string; deleting?: boolean; phase?: string } = {}): PodRow => ({
  metadata: {
    name: over.name ?? 'orders-1',
    uid: over.uid ?? 'uid-1',
    creationTimestamp: over.created ?? wholeSecond(Date.now()),
    labels: { 'cnpg.io/cluster': over.cluster ?? 'orders' },
    ...(over.deleting ? { deletionTimestamp: new Date().toISOString() } : {}),
  },
  status: { phase: over.phase ?? 'Running', podIP: over.ip ?? '192.0.2.7', conditions: [{ type: 'Ready', status: over.ready ? 'True' : 'False' }] },
})
export const POD_KEY = 'apps/orders-1'



/**
 * The two stages of sleep. The clock is the real one plus a skew the test moves, so that minutes pass at once; a
 * test that holds a caller or a wake gives it limits so long that a skew cannot trip them. The Cluster is the in-memory one: the gateway's patches change it as the operator would.
 */
export const MIN = 60_000
export const clockOf = () => {
  let skew = 0
  return { now: () => Date.now() + skew, advance: (minutes: number) => void (skew += minutes * MIN) }
}
export const isoMinutesAgo = (clock: { now(): number }, minutes: number) => new Date(clock.now() - minutes * MIN).toISOString()

/** A Cluster declared to sleep: `light` minutes (the idle minutes annotation), `full` minutes, `'never'` or `null` for none declared. */
export const sleeper = (o: { light?: number; full?: number | 'never' | null; fence?: string; idleSince?: string; hibernated?: boolean; condition?: boolean; declared?: boolean; ready?: number } = {}): ClusterRow => {
  const annotations: Record<string, string> = {}
  if (o.declared !== false) annotations[SLEEP_ENABLED_ANNOTATION] = 'true'
  annotations[SLEEP_IDLE_MINUTES_ANNOTATION] = String(o.light ?? 30)
  if (o.full !== null) annotations[SLEEP_FULL_MINUTES_ANNOTATION] = String(o.full ?? 360)
  if (o.fence !== undefined) annotations[FENCED_INSTANCES_ANNOTATION] = o.fence
  if (o.idleSince !== undefined) annotations[GATEWAY_IDLE_SINCE_ANNOTATION] = o.idleSince
  if (o.hibernated) annotations[HIBERNATION_ANNOTATION] = 'on'
  return {
    metadata: { annotations },
    status: { readyInstances: o.ready ?? 1, currentPrimary: 'orders-1', conditions: [{ type: 'cnpg.io/hibernation', status: o.condition ? 'True' : 'False' }] },
  }
}
/** A sleeper in light sleep since `minutesAgo` (the fence and the gateway's mark). */
export const lightSleeper = (clock: { now(): number }, minutesAgo: number, o: Parameters<typeof sleeper>[0] = {}) => sleeper({ ...o, fence: FENCE_ALL, idleSince: isoMinutesAgo(clock, minutesAgo) })

