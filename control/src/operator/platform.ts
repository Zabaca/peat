// A Platform object made ready to act on: its defaults filled in, checked, its images named, its names (src/names.ts), and the machine of
// each pinned piece chosen. Pure: the operator reads the cluster (the labelled nodes, its own record of placements) and passes what it read.
import { check, withDefaults } from '../api/schema'
import { platformSpec, STORE_FIELDS, type Platform, type PlatformSpec, type Store } from '../api/v1alpha1'
import { DEFAULT_NAMES, type Names, type Taint } from '../names'
import { uploadLimitsProblem, type UploadLimits } from '../storage-spec'

/** A release and its images: what each piece is stamped with and runs. */
export interface Images { release: string; storage: string; control: string; compute: { 18: string; 19: string } }

/**
 * A release's images by digest, as the publish job writes them (images.json on the release, and in the release's install file, which
 * hands it to the operator): a tag can be moved on the registry, a digest names one image. The publish job writes all four; a map may
 * name fewer (the install test's names the images it pulls), and every image it names is a digest reference.
 */
export interface ReleaseImages { release: string; registry: string; storage?: string; control?: string; compute?: { '18'?: string; '19'?: string } }
/** The operator's setting that holds its release's image map, as JSON. */
export const RELEASE_IMAGES_ENV = 'PEAT_RELEASE_IMAGES'
const DIGEST_REF = /^[a-z0-9][a-z0-9._\-/:]*@sha256:[0-9a-f]{64}$/

/** An image map read and checked: what is not a map of digest references is refused, never read as no map. */
export function parseReleaseImages(text: string): ReleaseImages {
  let m: any
  try { m = JSON.parse(text) } catch (e) { throw new Error(`the image map is not JSON: ${String(e).slice(0, 120)}`) }
  if (!m || typeof m !== 'object' || Array.isArray(m)) throw new Error('the image map is not an object')
  for (const f of ['release', 'registry']) if (typeof m[f] !== 'string' || !m[f]) throw new Error(`the image map names no ${f}`)
  const known = new Set(['release', 'registry', 'storage', 'control', 'compute'])
  const unknown = Object.keys(m).filter((f) => !known.has(f))
  if (unknown.length) throw new Error(`the image map has fields it should not: ${unknown.join(', ')}`)
  if (m.compute !== undefined && (typeof m.compute !== 'object' || m.compute === null || Object.keys(m.compute).some((v) => v !== '18' && v !== '19'))) throw new Error('the image map\'s compute names versions other than 18 and 19')
  const named: [string, unknown][] = [['storage', m.storage], ['control', m.control], ['compute 18', m.compute?.['18']], ['compute 19', m.compute?.['19']]]
  for (const [what, ref] of named) if (ref !== undefined && (typeof ref !== 'string' || !DIGEST_REF.test(ref))) throw new Error(`the image map's ${what} image is not a reference by digest (name@sha256:...): ${String(ref).slice(0, 120)}`)
  return { release: m.release, registry: m.registry.replace(/\/$/, ''), ...(m.storage ? { storage: m.storage } : {}), ...(m.control ? { control: m.control } : {}), ...(m.compute ? { compute: { ...(m.compute['18'] ? { '18': m.compute['18'] } : {}), ...(m.compute['19'] ? { '19': m.compute['19'] } : {}) } } : {}) }
}

/**
 * The images of a release: the Platform's own where it names one, else the image map's digest where the map is of that release and that
 * registry, else the registry's tag.
 */
export function imagesOf(spec: PlatformSpec, release: string = spec.release, map?: ReleaseImages): Images {
  const r = spec.images.registry.replace(/\/$/, '')
  const own = release === spec.release
  const m = map && map.release === release && map.registry === r ? map : undefined
  return {
    release,
    storage: (own && spec.images.storage) || m?.storage || `${r}/storage:${release}`,
    control: (own && spec.images.control) || m?.control || `${r}/control:${release}`,
    compute: { 18: (own && spec.images.compute?.['18']) || m?.compute?.['18'] || `${r}/compute-pg18:${release}`, 19: (own && spec.images.compute?.['19']) || m?.compute?.['19'] || `${r}/compute-pg19:${release}` },
  }
}

/** Where a piece keeps data: the bucket, the Secret with its key, the folder. */
export interface StoreRef { bucket: string; credentialsSecret: string; prefix: string }

/** The machine each pinned piece runs on, kept by the operator once chosen (a pageserver's and a safekeeper's data is on its machine). */
export interface Placements {
  /**
   * `zone` is the availability zone the pageserver registers under with the storage controller, kept apart from its machine so that it
   * stays when the machine changes (the controller refuses a node id that registers again under another zone). A placement kept without
   * one (a platform made before it was recorded) registers under its machine's name, as it always did, and records its zone when it moves.
   */
  pageservers: { id: number; node: string; zone?: string }[]
  safekeepers: { id: number; node: string }[]
  controller: string
}

/** The pieces a stop holds at nothing (stop.ts says when). */
export interface Halted { gateways: boolean; control: boolean; controller: boolean; pageservers: boolean }
export const NOT_HALTED: Halted = { gateways: false, control: false, controller: false, pageservers: false }

/** The fields of objectStore that say which store the pieces run on, as the status records them (an absent one is null). */
export type StoreIdentity = Record<(typeof STORE_FIELDS)[number], unknown>
export const storeIdentity = (spec: PlatformSpec): StoreIdentity => Object.fromEntries(STORE_FIELDS.map((f) => [f, (spec.objectStore as Record<string, unknown>)[f] ?? null])) as StoreIdentity
const canonical = (v: unknown): unknown => (v && typeof v === 'object' && !Array.isArray(v) ? Object.fromEntries(Object.entries(v as Record<string, unknown>).filter(([, x]) => x !== null && x !== undefined).sort(([a], [b]) => (a < b ? -1 : 1)).map(([a, x]) => [a, canonical(x)])) : v)
/** Whether two records of the store (one may be read from a status, with nulls and gaps) name the same store. */
export const sameStore = (a: Partial<StoreIdentity>, b: Partial<StoreIdentity>): boolean => JSON.stringify(canonical(a)) === JSON.stringify(canonical(b))
/** The spec with its store as recorded, which is what a platform keeps running on until it is stopped. */
export const withRecordedStore = (spec: PlatformSpec, recorded: Partial<StoreIdentity>): PlatformSpec => {
  const objectStore: Record<string, unknown> = { ...spec.objectStore }
  for (const f of STORE_FIELDS) { const v = recorded[f]; if (v === null || v === undefined) delete objectStore[f]; else objectStore[f] = v }
  return { ...spec, objectStore: objectStore as PlatformSpec['objectStore'] }
}

export interface Resolved {
  name: string
  spec: PlatformSpec
  names: Names
  images: Images
  store: { endpoint: string; region: string; egressExcept: string[]; ca?: { configMap: string; key: string }; uploads: UploadLimits; pageservers: StoreRef; safekeepers: StoreRef; records: StoreRef; walTrim: string }
  /** The pieces held at nothing by a stop under way, or stopped. */
  halted: Halted
  /**
   * How the pieces reach the cluster itself: the API server's addresses and ports (the Platform's network.apiServer, else the cluster's own
   * endpoint for it; none known: any address on 443 and 6443), and the labelled machines' addresses, for the kubelet port (none known: any).
   */
  network: { apiServer: { addresses: string[]; ports: number[] }; apiServerFrom: 'platform' | 'endpoint' | 'any'; machines: string[] }
  placements: Placements
  /** What the platform survives, for the status. */
  survives: string
}

const toTaint = (t: { key: string; value?: string; effect: string } | undefined): Taint | null => (t ? { key: t.key, value: t.value ?? '', effect: t.effect as Taint['effect'] } : null)

/** The spec with its defaults, or every way it is wrong. */
export function specOf(p: Platform): { spec: PlatformSpec } | { errors: string[] } {
  const errors = check(platformSpec, p.spec)
  if (errors.length) return { errors }
  const spec = withDefaults(platformSpec, p.spec) as PlatformSpec
  // the pageservers' count is the operator's to default: two, or one with spread none, which allows no more (two pageservers on one machine
  // would share its directory, and the second's start refuses the first's identity)
  if (spec.pageservers.count === undefined) spec.pageservers.count = spec.spread === 'none' ? 1 : 2
  if (spec.spread === 'none' && spec.pageservers.count > 1) return { errors: [`pageservers.count: spread none runs one pageserver, not ${spec.pageservers.count} (two would share one machine and its directory)`] }
  // the patience for a machine lost from sight is the operator's to default: unlimited where a piece has no other machine to run on (spread none), short where it has
  if (spec.machines.unreachablePatience === undefined) spec.machines.unreachablePatience = spec.spread === 'none' ? 'unlimited' : 'short'
  const store = spec.objectStore
  const missing: string[] = []
  for (const piece of ['pageservers', 'safekeepers', 'records'] as const) if (!store[piece] && !(store.bucket && store.credentialsSecret)) missing.push(piece)
  if (missing.length) errors.push(`objectStore: no bucket and credentialsSecret for ${missing.join(', ')} (give the one bucket and its Secret, or one for each piece)`)
  const uploadsProblem = uploadLimitsProblem(store.uploads)
  if (uploadsProblem) errors.push(`objectStore.uploads: ${uploadsProblem}`)
  if (spec.controller.records === 'postgres' && !spec.controller.postgres) errors.push('controller.postgres: is required when records is postgres')
  if (spec.controller.machine && spec.controller.outside) errors.push('controller: name the controller\'s machine in machine or in outside, not both')
  // adoption is not in this release: its fields are refused, never ignored (a cluster that judges the kind's rules refuses them first)
  if (spec.adopt !== undefined) errors.push('adopt: not in this release: the operator takes over nothing it did not make (an existing object it did not make is refused and left alone)')
  if ((spec.requests as any)?.applyPending !== undefined) errors.push('requests.applyPending: not in this release (it belonged to adoption)')
  for (const [field, ns] of Object.entries(spec.namespaces)) if (ns === 'default' || ns.startsWith('kube-')) errors.push(`namespaces.${field}: ${ns} is the cluster's own; the platform needs namespaces of its own`)
  if (spec.safekeepers.machines && spec.safekeepers.machines.length !== spec.safekeepers.count) errors.push(`safekeepers.machines: names ${spec.safekeepers.machines.length} machines for ${spec.safekeepers.count} safekeepers`)
  if (spec.pageservers.machines && spec.pageservers.machines.length !== spec.pageservers.count) errors.push(`pageservers.machines: names ${spec.pageservers.machines.length} machines for ${spec.pageservers.count} pageservers`)
  if (spec.pageservers.zones && spec.pageservers.zones.length !== spec.pageservers.count) errors.push(`pageservers.zones: names ${spec.pageservers.zones.length} zones for ${spec.pageservers.count} pageservers`)
  if (spec.pageservers.zones && new Set(spec.pageservers.zones).size !== spec.pageservers.zones.length) errors.push('pageservers.zones: a zone is named twice')
  if (spec.pageservers.storage.storageClass || spec.safekeepers.storage.storageClass) errors.push('storage.storageClass: not supported yet; use hostPath')
  // the control layer's pods on named machines: one on each, so the count must fit the names (the kind's own rule says the same to a cluster that judges it; a machine named twice is the list's own rule, `x-kubernetes-list-type: set`)
  const control = spec.control.outside?.machines
  if (control) {
    if (spec.control.replicas > control.length) errors.push(`control.replicas: ${spec.control.replicas} pods do not fit the ${control.length} ${control.length === 1 ? 'machine' : 'machines'} control.outside.machines names (a pod goes on one machine, at most one on each): name ${spec.control.replicas - control.length === 1 ? 'one more' : `${spec.control.replicas - control.length} more`}, or lower control.replicas to ${control.length}`)
  }
  return errors.length ? { errors } : { spec }
}

export function namesOf(spec: PlatformSpec): Names {
  return {
    namespace: spec.namespaces.platform,
    computeNamespace: spec.namespaces.computes,
    gatewayNamespace: spec.namespaces.gateways,
    dbNamespace: spec.namespaces.databases,
    machineLabel: spec.machines.label,
    machineTaint: toTaint(spec.machines.taint),
    deadTaint: toTaint(spec.machines.deadTaint) ?? DEFAULT_NAMES.deadTaint,
    unreachablePatience: spec.machines.unreachablePatience ?? DEFAULT_NAMES.unreachablePatience,
  }
}

const storeRef = (spec: PlatformSpec, own: Store | undefined, prefix: string): StoreRef =>
  own ? { bucket: own.bucket, credentialsSecret: own.credentialsSecret, prefix: own.prefix ?? prefix } : { bucket: spec.objectStore.bucket!, credentialsSecret: spec.objectStore.credentialsSecret!, prefix }

/**
 * The machine of each pinned piece. What was chosen before is kept (the data is on it), except where its machine has left: a machine the
 * Platform names is used (the controller's, named in `controller.machine` or `controller.outside.machine`, wins over the one it ran on
 * before: it keeps nothing there); the rest are chosen from the labelled machines in name order. With spread `machines`: the pageservers
 * on distinct machines, the controller on a machine with no pageserver, the safekeepers' first members on distinct machines; a placement
 * that breaks a rule is refused with the rule. With spread `none`: every piece on the first machine.
 *
 * A kept machine that no longer carries the label (and is not an outside machine of that piece) is chosen again by the rules of a first
 * choice, for the controller and for a safekeeper's slot (the slot keeps its id; the outside keeper machine comes last, as the control
 * layer's seed group already puts a member there). Placements start, move and stop nothing: a safekeeper that runs is not touched by it.
 * A pageserver's kept machine that has left is refused while the machine still exists in the cluster (unlabelled: a pageserver may still
 * run there, and its data is there); it is chosen again, by the same rules, when the cluster no longer has the machine at all (`gone`: the
 * Node object is deleted, which is how a person or the cloud says the machine is lost for good). A machine that is only unreachable or
 * rebooting is still in the cluster, still labelled, and never moves a pageserver: two with one identity are the danger. The pageserver's
 * data in the store is what it comes back from; the zone it registers under (`zone`) is kept from before the move, so that the storage
 * controller takes it for the same node.
 *
 * The controller's outside machine (`controller.outside`) is no platform machine: it holds the controller and the broker and nothing else,
 * so it is never in `machines`, is never chosen for another piece, and must not carry the label. The control layer's (`control.outside`) are
 * the same: placed by their names alone, no pinned piece is ever chosen for them, and they must not carry the label.
 */
export function choosePlacements(spec: PlatformSpec, machines: string[], kept: Partial<Placements> = {}, zones: Record<string, string> = {}, gone: string[] = []): { placements: Placements } | { errors: string[] } {
  const errors: string[] = []
  // a machine's zone: the value of safekeepers.zoneLabel on it (its own name with the default kubernetes.io/hostname)
  const zoneOf = (m: string) => zones[m] ?? m
  const sorted = [...machines].sort()
  if (sorted.length === 0) return { errors: [`no machine carries the label ${spec.machines.label.key}=${spec.machines.label.value}: label the machines the platform may use, kubectl label node <node> ${spec.machines.label.key}=${spec.machines.label.value} (${spec.spread === 'none' ? 'one is enough with spread none' : 'three for the default spread, or one with spread none'})`] }
  // what was chosen is kept (the data is on that machine); a count raised adds members on machines not yet used; a count lowered is refused;
  // a member whose machine has left (`left`) is chosen again, keeping its id, from the free machines and then `elsewhere` (the outside machines)
  const pick = (what: string, count: number, named: string[] | undefined, keptList: { id: number; node: string; zone?: string }[] | undefined, o: { avoid?: string[]; elsewhere?: string[]; left?: (node: string) => boolean } = {}): { id: number; node: string; zone?: string }[] => {
    const { avoid = [], elsewhere = [], left = () => false } = o
    if (keptList?.length && keptList.length > count) { errors.push(`${what}.count: ${count} is fewer than the ${keptList.length} the platform has; a ${what.replace(/s$/, '')} holds data, so one is removed by hand (drained first), never by lowering the count`); return keptList }
    if (named) return named.map((node, i) => ({ ...keptList?.[i], id: keptList?.[i]?.id ?? i + 1, node: keptList?.[i] && !left(keptList[i]!.node) ? keptList[i]!.node : node }))
    const out = (keptList ?? []).map((x) => ({ ...x }))
    const used = new Set(out.filter((x) => !left(x.node)).map((x) => x.node))
    const free = spec.spread === 'none' ? [sorted[0]!] : [...sorted.filter((m) => !avoid.includes(m) && !used.has(m)), ...sorted.filter((m) => avoid.includes(m) && !used.has(m)), ...elsewhere.filter((m) => !used.has(m))]
    let f = 0
    for (const x of out) if (left(x.node)) x.node = spec.spread === 'none' ? sorted[0]! : (free[f++] ?? '')
    for (let i = out.length; i < count; i++) out.push({ id: Math.max(0, ...out.map((x) => x.id)) + 1, node: spec.spread === 'none' ? sorted[0]! : (free[f++] ?? '') })
    return out
  }
  const ctlOutside = spec.controller.outside?.machine
  const keptController = kept.controller && (machines.includes(kept.controller) || kept.controller === ctlOutside) ? kept.controller : undefined
  // a pageserver whose machine is gone from the cluster is chosen again, off the controller's machine (spread machines keeps them apart)
  const picked = pick('pageservers', spec.pageservers.count!, spec.pageservers.machines, kept.pageservers, { avoid: keptController ? [keptController] : [], left: (node) => gone.includes(node) })
  // the zone of each: kept where the placement has one; recorded from the machine it left when it moves (a placement that had none registered
  // under its machine's name); the Platform's own (`pageservers.zones`) or one of the pageserver's own for a pageserver not placed before
  const pageservers = picked.map((x, i) => {
    const before = kept.pageservers?.find((b) => b.id === x.id)
    const zone = before ? (before.node !== x.node ? (before.zone ?? before.node) : before.zone) : (spec.pageservers.zones?.[i] ?? `pageserver-${x.id}`)
    return { ...x, ...(zone !== undefined ? { zone } : {}) }
  })
  const psNodes = pageservers.map((p) => p.node)
  const controller = ctlOutside ?? spec.controller.machine ?? keptController ?? (spec.spread === 'none' ? sorted[0]! : (sorted.find((m) => !psNodes.includes(m)) ?? ''))
  // the safekeepers' first members on machines of distinct zones (the controller picks each timeline's members from distinct zones, so a set
  // needs as many zones as members): one machine of each zone first, in name order
  const byZone: string[] = []
  for (const m of sorted) if (!byZone.some((x) => zoneOf(x) === zoneOf(m))) byZone.push(m)
  const skOrder = spec.spread === 'none' ? sorted : [...byZone, ...sorted.filter((m) => !byZone.includes(m))]
  const keeperOutside = spec.safekeepers.outside?.machines ?? []
  const safekeepers = pick('safekeepers', spec.safekeepers.count, spec.safekeepers.machines, kept.safekeepers, { avoid: sorted.filter((m) => !skOrder.slice(0, spec.safekeepers.count).includes(m)), elsewhere: keeperOutside.filter((m) => !machines.includes(m)), left: (node) => !machines.includes(node) && !keeperOutside.includes(node) })
  if (spec.spread === 'machines') {
    if (pageservers.some((p) => !p.node)) errors.push(`spread machines: ${spec.pageservers.count} pageservers need ${spec.pageservers.count} machines, and ${sorted.length} carry the label`)
    if (new Set(psNodes).size !== psNodes.length) errors.push('spread machines: two pageservers on one machine')
    if (!controller) errors.push('spread machines: the controller needs a machine with no pageserver, and every labelled machine has one')
    else if (psNodes.includes(controller)) errors.push(`spread machines: the controller may not run beside a pageserver (${controller})`)
    const sk = safekeepers.map((s) => s.node)
    if (sk.some((n) => !n)) errors.push(`spread machines: ${spec.safekeepers.count} safekeepers need ${spec.safekeepers.count} machines, and ${sorted.length} carry the label`)
    else if (new Set(sk).size !== sk.length) errors.push('spread machines: two safekeepers on one machine (a machine lost would take two of a timeline\'s members)')
    else if (new Set(sk.map(zoneOf)).size !== sk.length) errors.push(`spread machines: ${spec.safekeepers.count} safekeepers need ${spec.safekeepers.count} zones of ${spec.safekeepers.zoneLabel}, and their machines are in ${new Set(sk.map(zoneOf)).size} (the controller picks a timeline's members from distinct zones)`)
  }
  // the control layer's machines outside the platform's: placed by name and outside the platform's, so none may carry the platform's label (the keeper's and the controller's outside machines may be among them)
  for (const m of spec.control.outside?.machines ?? []) if (machines.includes(m)) errors.push(`control.outside.machines: ${m} carries the label ${spec.machines.label.key}=${spec.machines.label.value}, so it is one of the platform's machines (the control layer runs on the platform's machines when control.outside is not set; give machines that do not carry the label)`)
  if (ctlOutside) {
    if (machines.includes(ctlOutside)) errors.push(`controller.outside.machine: ${ctlOutside} carries the label ${spec.machines.label.key}=${spec.machines.label.value}, so it is one of the platform's machines (name it in controller.machine, or give a machine that does not carry the label)`)
    if (psNodes.includes(ctlOutside)) errors.push(`controller.outside.machine: ${ctlOutside} is a pageserver's machine`)
  }
  for (const n of [...psNodes, ...safekeepers.map((s) => s.node)]) if (n && !machines.includes(n) && !keeperOutside.includes(n)) errors.push(`${n} does not carry the label ${spec.machines.label.key}=${spec.machines.label.value}${psNodes.includes(n) ? (gone.includes(n) ? ' (it is not in the cluster any more: name another machine for this pageserver, or label one the platform may use)' : " (a pageserver's data is on it, so it is not moved while the machine is in the cluster: label it again, or, if the machine is lost for good, delete its Node: kubectl delete node " + n + ')') : ''}`)
  if (controller && !machines.includes(controller) && controller !== ctlOutside) errors.push(`${controller} does not carry the label ${spec.machines.label.key}=${spec.machines.label.value}`)
  return errors.length ? { errors: [...new Set(errors)] } : { placements: { pageservers, safekeepers, controller } }
}

/** The Platform resolved: everything the renderer needs. `release` is the release the pieces are rendered at (an upgrade renders each piece at its own). */
/** The private and link-local ranges (RFC 1918, RFC 3927, RFC 6598): a home's or an office's devices, a cloud's metadata address. */
export const PRIVATE_RANGES = ['10.0.0.0/8', '172.16.0.0/12', '192.168.0.0/16', '169.254.0.0/16', '100.64.0.0/10']
const privateIp = (ip: string) => { const [a, b] = ip.split('.').map(Number) as [number, number]; return a === 10 || a === 127 || (a === 172 && b >= 16 && b <= 31) || (a === 192 && b === 168) || (a === 169 && b === 254) || (a === 100 && b >= 64 && b <= 127) }
/**
 * What the pieces' way out to the store leaves out: the Platform's objectStore.egressExcept when it is set; else the private ranges when
 * the endpoint is a public host (a name under a public domain, or a public address), and nothing when it is a cluster Service (`.svc`,
 * `.cluster.local`), a single-label or private name (`.local`, `.internal`, `.lan`, `.home.arpa`), a private address or an IPv6 one.
 */
export function storeEgressExcept(endpoint: string, set?: string[]): string[] {
  if (set) return set
  // one trailing dot (a fully qualified name, minio.store.svc.) is the same host
  const host = new URL(endpoint).hostname.toLowerCase().replace(/\.$/, '')
  if (host.includes(':') || host.startsWith('[')) return []
  if (/^\d{1,3}(\.\d{1,3}){3}$/.test(host)) return privateIp(host) ? [] : PRIVATE_RANGES
  if (!host.includes('.') || /\.(svc|cluster\.local|local|internal|lan|home\.arpa|localhost)$/.test(host) || host === 'localhost') return []
  return PRIVATE_RANGES
}

/** What the operator read of the cluster for the network rules: its API server's endpoint and the labelled machines' addresses. */
export interface ClusterRead { apiServer?: { addresses: string[]; ports: number[] }; machines?: string[] }
const ANY_API_SERVER = { addresses: ['0.0.0.0/0'], ports: [443, 6443] }

export function resolve(p: Platform, spec: PlatformSpec, placements: Placements, map?: ReleaseImages, cluster: ClusterRead = {}): Resolved {
  const read = cluster.apiServer?.addresses.length && cluster.apiServer.ports.length ? cluster.apiServer : undefined
  const apiServer = spec.network?.apiServer ?? read ?? ANY_API_SERVER
  const apiServerFrom = spec.network?.apiServer ? 'platform' : read ? 'endpoint' : 'any'
  return {
    name: p.metadata.name,
    spec,
    names: namesOf(spec),
    images: imagesOf(spec, spec.release, map),
    store: {
      endpoint: spec.objectStore.endpoint,
      region: spec.objectStore.region,
      egressExcept: storeEgressExcept(spec.objectStore.endpoint, spec.objectStore.egressExcept),
      ...(spec.objectStore.ca ? { ca: spec.objectStore.ca } : {}),
      uploads: { ...spec.objectStore.uploads, ...(spec.objectStore.concurrency ? { requests: spec.objectStore.concurrency } : {}) },
      pageservers: storeRef(spec, spec.objectStore.pageservers, 'pageserver'),
      safekeepers: storeRef(spec, spec.objectStore.safekeepers, 'safekeeper'),
      records: storeRef(spec, spec.objectStore.records, 'storage-controller'),
      walTrim: spec.objectStore.walTrim?.credentialsSecret ?? storeRef(spec, spec.objectStore.safekeepers, 'safekeeper').credentialsSecret,
    },
    halted: NOT_HALTED,
    network: { apiServer, apiServerFrom, machines: cluster.machines?.length ? [...cluster.machines].sort() : ['0.0.0.0/0'] },
    placements,
    survives: spec.spread === 'none' ? "no machine's loss: every piece is on one machine (spread none)" : "one machine's loss",
  }
}
