// The control layer's records, copied into the store (the safekeepers' bucket, a folder of its own), so that a platform whose Kubernetes objects are
// all lost can have them back. The records are the platform namespace's ConfigMaps `db-<name>` (a database's name, tenant, timeline, port),
// `port-<n>` (a claimed gateway port), `held-<name>-<timeline>` (a deleted database's data kept for its hold), `recovered-*` and `restored-*` (where a
// recovered or restored timeline begins: a restore to a moment before a recovery reads them), and the Secrets `db-<name>-login`.
//
// One JSON document, rewritten whole when a record changes (and at least every REFRESH_MS), written by the acting control layer alone. Three rules
// keep it from destroying what it protects:
//   1. Whose copy it is. The cluster has an origin (the ConfigMap `peat-records-origin`, a random id made by the first pass of a control layer on it),
//      and the copy names the origin that wrote it. A copy of another origin is never overwritten by the writer: a new, empty platform on an old bucket
//      finds one, writes nothing, and says so (state `foreign`). Only a restore (which makes the cluster the copy's origin, and refuses a cluster that
//      already holds records) or `takeOver` (a person's word, with the number of records the copy holds, which first keeps the old copy under
//      `replaced/`) hands the copy to this cluster.
//   2. Never records-less over records. A document with no record is not written over a copy that holds some until this pod has seen the cluster
//      hold records itself (a cluster whose objects were lost, with its origin kept, reads empty; so does a pod that starts before the objects of a restore are written).
//   3. A copy that cannot be read as one is never written over (state `unreadable`).
// Whatever goes wrong (the store down, a refusal, a key that cannot be read) is a state and a metric, never an error a database operation sees:
// the cycle is its own loop and catches everything.
//
// Logins are secrets. A password is sealed with AES-256-GCM under a key derived (HKDF-SHA256) from the platform's auth private key, the one the control
// layer signs with (`keys.authSecret` names a kept Secret that holds it; made anew otherwise), with the login's name and tenant as the authenticated
// data, so a copy read by whoever can read the bucket holds no password and no key. A restore on a platform with the same key opens them; with another
// key (the platform's keys were made anew), or none readable, the logins are left out of the restore and listed as the ones to supply. Without a key, no login is written.
import { createCipheriv, createDecipheriv, createHash, createPrivateKey, hkdfSync, randomBytes } from 'node:crypto'
import { RECORD_LABEL, HELD_LABEL, TENANT_ANNOTATION, ok, type Deps } from './records'
import { PORT_LABEL } from './route-ports'

export const COPY_FORMAT = 1
/** The labels of the ConfigMaps that are the control layer's records, and the one of the marks (`recovered-*`, `restored-*`). */
export const RECOVERED_LABEL = 'peat-recovered'
export const RECORD_LABELS = [RECORD_LABEL, PORT_LABEL, HELD_LABEL, RECOVERED_LABEL] as const
export const ORIGIN_NAME = 'peat-records-origin'
/** A copy that has not changed is written again this often, so that its time says the writer is alive. */
export const REFRESH_MS = 10 * 60_000
/**
 * The copy is a mirror, so a record deleted by mistake would leave the copy in seconds. A write that takes a record or a login out of it keeps the copy it replaces under `previous/<time>.json`; those
 * go after PREVIOUS_MAX_AGE_MS and at most PREVIOUS_KEEP stay (a database deleted on purpose does not leave its sealed password there for ever). A copy a take-over replaced goes to `replaced/`, kept longer.
 */
export const PREVIOUS_MAX_AGE_MS = 48 * 3_600_000
export const PREVIOUS_KEEP = 10
export const REPLACED_MAX_AGE_MS = 7 * 24 * 3_600_000
export const REPLACED_KEEP = 5
/** The names a kept copy may be restored from: `previous/<time>.json` or `replaced/<time>.json`, nothing else. */
export const KEPT_COPY = /^(previous|replaced)\/[0-9]{8}T[0-9]{9}Z\.json$/
const stamp = (d: Date) => d.toISOString().replace(/[-:.]/g, '')
const stampTime = (key: string): number | null => {
  const m = /([0-9]{4})([0-9]{2})([0-9]{2})T([0-9]{2})([0-9]{2})([0-9]{2})([0-9]{3})Z\.json$/.exec(key)
  return m ? Date.UTC(+m[1]!, +m[2]! - 1, +m[3]!, +m[4]!, +m[5]!, +m[6]!, +m[7]!) : null
}
const LOGIN = /^db-[a-z][a-z0-9-]{0,30}-login$/

/** The store's side: one object by key, whole. `objectStore` of control/store.ts is one. */
export interface BlobStore {
  get(key: string): Promise<Uint8Array | null>
  put(key: string, bytes: Uint8Array): Promise<void>
  delete(key: string): Promise<void>
  /** The keys that begin with `prefix`. */
  list(prefix: string): Promise<string[]>
}

export interface CopyDeps {
  kube: Deps['kube']
  /** The platform namespace. */
  ns: string
  store: BlobStore
  /** The folder of the copy in the store, without a trailing slash. */
  folder: string
  /** The key logins are sealed with (`sealingKey`), or null when the platform's auth key cannot be read: no login is then written, and none can be restored. */
  key: SealingKey | null
  now(): Date
  log?(line: string): void
}
export interface SealingKey { bytes: Buffer; id: string }

// ---- the document
export interface CopiedObject { name: string; labels: Record<string, string>; data: Record<string, string> }
export interface CopiedLogin { name: string; tenant: string; iv: string; sealed: string }
export interface CopyDocument {
  format: number
  /** The origin of the cluster that wrote it. */
  origin: string
  writtenAt: string
  /** The id of the key the logins are sealed with (see `sealingKey`); null when none were sealed. */
  keyId: string | null
  records: CopiedObject[]
  logins: CopiedLogin[]
  /** Logins the writer could not seal (no key): named, never written. */
  loginsLeftOut: string[]
}

/**
 * The key logins are sealed with: HKDF-SHA256 of the platform's auth private key as its PKCS8 DER bytes (not the PEM text, which a kept copy may carry with other line endings, wrapping or
 * whitespace), and a short id of it, so that a restore can tell "another key" from "a damaged copy". Throws for text that is not a private key.
 */
export function sealingKey(authPrivateKeyPem: string): SealingKey {
  const ikm = createPrivateKey(authPrivateKeyPem).export({ format: 'der', type: 'pkcs8' }) as Buffer
  const salt = Buffer.from('peat control records')
  return {
    bytes: Buffer.from(hkdfSync('sha256', ikm, salt, 'logins v1', 32)),
    id: Buffer.from(hkdfSync('sha256', ikm, salt, 'key id v1', 6)).toString('hex'),
  }
}
const aad = (name: string, tenant: string) => Buffer.from(`${name}\n${tenant}`)
export function sealPassword(key: SealingKey, name: string, tenant: string, password: string): { iv: string; sealed: string } {
  const iv = randomBytes(12)
  const c = createCipheriv('aes-256-gcm', key.bytes, iv)
  c.setAAD(aad(name, tenant))
  const sealed = Buffer.concat([c.update(password, 'utf8'), c.final(), c.getAuthTag()])
  return { iv: iv.toString('base64'), sealed: sealed.toString('base64') }
}
/** The password, or null when it does not open under this key (another key, or the copy was altered). */
export function openPassword(key: SealingKey, l: CopiedLogin): string | null {
  try {
    const all = Buffer.from(l.sealed, 'base64')
    const d = createDecipheriv('aes-256-gcm', key.bytes, Buffer.from(l.iv, 'base64'))
    d.setAAD(aad(l.name, l.tenant))
    d.setAuthTag(all.subarray(all.length - 16))
    return Buffer.concat([d.update(all.subarray(0, all.length - 16)), d.final()]).toString('utf8')
  } catch { return null }
}

// ---- what the cluster holds
export interface Held { objects: CopiedObject[]; logins: { name: string; tenant: string; password: string }[] }
const cms = (ns: string) => `/api/v1/namespaces/${ns}/configmaps`
const secrets = (ns: string) => `/api/v1/namespaces/${ns}/secrets`
const fromB64 = (v: unknown) => Buffer.from(String(v ?? ''), 'base64').toString()

/** Every record of the platform namespace: the ConfigMaps by their labels and the login Secrets, sorted by name. */
export async function readHeld(d: Pick<CopyDeps, 'kube' | 'ns'>): Promise<Held> {
  const objects = new Map<string, CopiedObject>()
  for (const label of RECORD_LABELS) {
    for (const cm of ok(await d.kube('GET', `${cms(d.ns)}?labelSelector=${label}%3Dtrue`), `list the ${label} records`).json.items as any[]) {
      const labels = Object.fromEntries(Object.entries((cm.metadata?.labels ?? {}) as Record<string, string>).filter(([k]) => (RECORD_LABELS as readonly string[]).includes(k) || k === 'peat-superseded'))
      objects.set(cm.metadata.name, { name: cm.metadata.name, labels, data: { ...(cm.data ?? {}) } })
    }
  }
  const logins: Held['logins'] = []
  for (const s of ok(await d.kube('GET', secrets(d.ns)), 'list the logins').json.items as any[]) {
    if (!LOGIN.test(s.metadata?.name ?? '')) continue
    logins.push({ name: s.metadata.name, tenant: String(s.metadata.annotations?.[TENANT_ANNOTATION] ?? ''), password: fromB64(s.data?.password) })
  }
  const byName = (a: { name: string }, b: { name: string }) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0)
  return { objects: [...objects.values()].sort(byName), logins: logins.sort(byName) }
}
export const isEmpty = (h: Held) => h.objects.length === 0 && h.logins.length === 0
/** What changes when a record changes: the held records in plain, as a hash (kept in memory, never written). */
export const digestOf = (h: Held): string => createHash('sha256').update(JSON.stringify(h)).digest('hex')

export function buildDocument(h: Held, origin: string, key: SealingKey | null, now: Date): CopyDocument {
  const logins: CopiedLogin[] = [], left: string[] = []
  for (const l of h.logins) {
    if (!key) { left.push(l.name); continue }
    logins.push({ name: l.name, tenant: l.tenant, ...sealPassword(key, l.name, l.tenant, l.password) })
  }
  return { format: COPY_FORMAT, origin, writtenAt: now.toISOString(), keyId: key && logins.length ? key.id : null, records: h.objects, logins, loginsLeftOut: left }
}
const sizeOf = (doc: CopyDocument) => doc.records.length + doc.logins.length + doc.loginsLeftOut.length

export type ParsedCopy = { state: 'none' } | { state: 'unreadable'; why: string } | { state: 'ok'; doc: CopyDocument }
export function parseCopy(bytes: Uint8Array | null): ParsedCopy {
  if (bytes === null) return { state: 'none' }
  try {
    const doc = JSON.parse(Buffer.from(bytes).toString('utf8')) as CopyDocument
    if (doc?.format !== COPY_FORMAT) return { state: 'unreadable', why: `its format is ${JSON.stringify(doc?.format)}, and this release reads ${COPY_FORMAT}` }
    if (typeof doc.origin !== 'string' || !doc.origin || !Array.isArray(doc.records) || !Array.isArray(doc.logins)) return { state: 'unreadable', why: 'it has no origin, records or logins' }
    return { state: 'ok', doc: { ...doc, loginsLeftOut: Array.isArray(doc.loginsLeftOut) ? doc.loginsLeftOut : [] } }
  } catch (e) { return { state: 'unreadable', why: `it is not JSON (${String(e).slice(0, 80)})` } }
}

// ---- the origin
interface Origin { id: string; /** Set by the writer when it saw the cluster hold no record after it held some: an empty cluster is then no sign of loss. */ emptied: boolean }
/** This cluster's origin: the id in `peat-records-origin`, made (with a random id) when the cluster has none. */
export async function readOrigin(d: Pick<CopyDeps, 'kube' | 'ns' | 'now'>): Promise<Origin> {
  const path = `${cms(d.ns)}/${ORIGIN_NAME}`
  const live = await d.kube('GET', path)
  if (live.status === 200 && live.json.data?.id) return { id: String(live.json.data.id), emptied: Boolean(live.json.data.emptied) }
  if (live.status !== 200 && live.status !== 404) ok(live, 'read the records origin')
  const id = randomBytes(12).toString('hex')
  const body = { apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: ORIGIN_NAME, namespace: d.ns }, data: { id, madeAt: d.now().toISOString() } }
  const made = await d.kube('POST', cms(d.ns), body)
  if (made.status === 409) return readOrigin(d) // another pod made it first
  ok(made, 'make the records origin')
  return { id, emptied: false }
}
export const ensureOrigin = async (d: Pick<CopyDeps, 'kube' | 'ns' | 'now'>): Promise<string> => (await readOrigin(d)).id
async function setEmptied(d: Pick<CopyDeps, 'kube' | 'ns'>, on: boolean): Promise<void> {
  ok(await d.kube('PATCH', `${cms(d.ns)}/${ORIGIN_NAME}`, { data: { emptied: on ? 'true' : null } }, 'application/merge-patch+json'), 'mark the records origin')
}
async function setOrigin(d: Pick<CopyDeps, 'kube' | 'ns' | 'now'>, id: string): Promise<void> {
  const path = `${cms(d.ns)}/${ORIGIN_NAME}`
  const body = { apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: ORIGIN_NAME, namespace: d.ns }, data: { id, madeAt: d.now().toISOString() } }
  const live = await d.kube('GET', path)
  if (live.status === 404) { ok(await d.kube('POST', cms(d.ns), body), 'make the records origin'); return }
  ok(live, 'read the records origin')
  ok(await d.kube('PUT', path, { ...body, metadata: { ...body.metadata, resourceVersion: live.json.metadata.resourceVersion } }), 'set the records origin')
}

/** The kept copies of a folder (`previous` or `replaced`) beyond their age or their count are deleted: best effort, the copy itself never waits for it. */
export async function pruneKept(d: Pick<CopyDeps, 'store' | 'folder' | 'now' | 'log'>, dir: 'previous' | 'replaced'): Promise<void> {
  const [maxAge, keep] = dir === 'previous' ? [PREVIOUS_MAX_AGE_MS, PREVIOUS_KEEP] : [REPLACED_MAX_AGE_MS, REPLACED_KEEP]
  try {
    const kept = (await d.store.list(`${d.folder}/${dir}/`)).map((key) => ({ key, at: stampTime(key) })).filter((x): x is { key: string; at: number } => x.at !== null).sort((a, b) => b.at - a.at)
    for (const [i, x] of kept.entries()) if (i >= keep || d.now().getTime() - x.at > maxAge) await d.store.delete(x.key)
  } catch (e) { d.log?.(`records copy: the kept copies in ${dir}/ were not pruned: ${String((e as any)?.message ?? e).slice(0, 160)}`) }
}
const namesOf = (doc: CopyDocument) => new Set([...doc.records.map((r) => r.name), ...doc.logins.map((l) => l.name), ...doc.loginsLeftOut])
/** Whether the new copy lacks something the copy it replaces holds. */
const takesOut = (was: CopyDocument, now: CopyDocument): boolean => { const n = namesOf(now); return [...namesOf(was)].some((x) => !n.has(x)) }

// ---- the writer
export type CopyState = 'starting' | 'ok' | 'failed' | 'foreign' | 'unreadable' | 'held-back'
export interface CopyStatus {
  state: CopyState
  /** Why, in words, when the state is not `ok`. */
  message: string
  /** When the copy was last written by this pod (ms since the epoch), and what it held then. */
  lastWrittenAt: number | null
  records: number
  logins: number
  loginsLeftOut: number
  /** For `foreign`, `held-back` and `unreadable`: what the copy in the store holds (its records and logins) and when it was written. */
  inStore: { records: number; logins: number; writtenAt: string; origin: string } | null
  failures: number
}

export class RecordsCopy {
  status: CopyStatus = { state: 'starting', message: 'no pass yet', lastWrittenAt: null, records: 0, logins: 0, loginsLeftOut: 0, inStore: null, failures: 0 }
  private lastDigest: string | null = null
  private seenRecords = false
  private queue: Promise<unknown> = Promise.resolve()
  constructor(private readonly d: CopyDeps) {}
  private get key() { return `${this.d.folder}/records.json` }
  /** One thing at a time: a pass, a restore and a take-over never interleave, so a pass never writes a copy of a cluster a restore is half way through. */
  private exclusive<T>(fn: () => Promise<T>): Promise<T> {
    const run = this.queue.then(fn, fn)
    this.queue = run.catch(() => {})
    return run
  }

  /** One pass, by the acting control layer: never throws. */
  cycle(): Promise<CopyStatus> {
    return this.exclusive(async () => {
      try { await this.pass() } catch (e) {
        this.status = { ...this.status, state: 'failed', message: String((e as any)?.message ?? e).slice(0, 300), failures: this.status.failures + 1 }
        this.d.log?.(`records copy: ${this.status.message}`)
      }
      return this.status
    })
  }
  private block(state: CopyState, message: string, doc: CopyDocument | null) {
    const changed = this.status.state !== state
    this.status = { ...this.status, state, message, inStore: doc ? { records: doc.records.length, logins: doc.logins.length + doc.loginsLeftOut.length, writtenAt: doc.writtenAt, origin: doc.origin } : null }
    if (changed) this.d.log?.(`records copy: ${message}`)
  }
  private async pass() {
    const { d } = this
    const held = await readHeld(d)
    const origin = await readOrigin(d)
    const raw = await d.store.get(this.key)
    const parsed = parseCopy(raw)
    if (parsed.state === 'unreadable') { this.block('unreadable', `the copy in the store cannot be read (${parsed.why}); it is left as it is and nothing is written`, null); return }
    const copy = parsed.state === 'ok' ? parsed.doc : null
    if (copy && copy.origin !== origin.id && sizeOf(copy) > 0) {
      this.block('foreign', `the store holds a copy of ${copy.records.length} records and ${copy.logins.length + copy.loginsLeftOut.length} logins, written at ${copy.writtenAt} by another cluster: nothing is written over it. Restore it here (POST /records-copy/restore) or, if it is meant to go, take it over (POST /records-copy/take-over?replace=${sizeOf(copy)})`, copy)
      return
    }
    if (!isEmpty(held)) this.seenRecords = true
    // a cluster that holds nothing while the copy holds something is a loss, unless this pod saw the records go or an earlier pass did (the mark on the origin)
    if (copy && sizeOf(copy) > 0 && isEmpty(held) && !this.seenRecords && !origin.emptied) {
      this.block('held-back', `the cluster holds no records and the copy holds ${copy.records.length} records and ${copy.logins.length + copy.loginsLeftOut.length} logins: nothing is written over it until this pod has seen records here (a restore, POST /records-copy/restore, brings them back)`, copy)
      return
    }
    if (isEmpty(held) && this.seenRecords && !origin.emptied) await setEmptied(d, true)
    else if (!isEmpty(held) && origin.emptied) await setEmptied(d, false)
    const digest = digestOf(held)
    const due = !copy || this.lastDigest !== digest || d.now().getTime() - (this.status.lastWrittenAt ?? 0) >= REFRESH_MS
    if (!due) { this.status = { ...this.status, state: 'ok', message: 'the copy is current', inStore: null }; return }
    const doc = buildDocument(held, origin.id, d.key, d.now())
    if (copy && copy.origin === origin.id && takesOut(copy, doc)) await d.store.put(`${d.folder}/previous/${stamp(d.now())}.json`, raw!)
    await d.store.put(this.key, Buffer.from(JSON.stringify(doc)))
    this.lastDigest = digest
    this.status = { state: 'ok', message: doc.loginsLeftOut.length ? `written; ${doc.loginsLeftOut.length} logins were left out: this layer cannot read the platform's auth key` : 'written', lastWrittenAt: d.now().getTime(), records: doc.records.length, logins: doc.logins.length, loginsLeftOut: doc.loginsLeftOut.length, inStore: null, failures: this.status.failures }
    await pruneKept(d, 'previous')
  }

  /** A person's word that the copy of another cluster is to go: it is kept under `replaced/` and this cluster's records are written in its place. `replace` is the number of records and logins the copy holds (what the status says), so a call made on a guess does nothing. */
  takeOver(replace: number): Promise<{ status: number; body: Record<string, unknown> }> {
    return this.exclusive(async () => {
      const { d } = this
      const raw = await d.store.get(this.key)
      const parsed = parseCopy(raw)
      if (parsed.state === 'none') return { status: 200, body: { took: false, why: 'the store holds no copy: the next pass writes one' } }
      const was = parsed.state === 'ok' ? sizeOf(parsed.doc) : null
      if (was !== null && replace !== was) return { status: 409, body: { error: `the copy holds ${was} records and logins, not ${replace}: nothing was changed` } }
      if (was === null && replace !== 0) return { status: 409, body: { error: `the copy cannot be read (${(parsed as any).why}): pass replace=0 to keep it under replaced/ and write over it; nothing was changed` } }
      const kept = `${d.folder}/replaced/${stamp(d.now())}.json`
      await d.store.put(kept, raw!)
      const doc = buildDocument(await readHeld(d), await ensureOrigin(d), d.key, d.now())
      await d.store.put(this.key, Buffer.from(JSON.stringify(doc)))
      this.lastDigest = null
      this.seenRecords = true
      this.status = { state: 'ok', message: `taken over; the earlier copy is kept at ${kept}`, lastWrittenAt: d.now().getTime(), records: doc.records.length, logins: doc.logins.length, loginsLeftOut: doc.loginsLeftOut.length, inStore: null, failures: this.status.failures }
      d.log?.(`records copy: ${this.status.message}`)
      await pruneKept(d, 'replaced')
      return { status: 200, body: { took: true, keptAt: kept, records: doc.records.length, logins: doc.logins.length } }
    })
  }

  /** A restore (restoreCopy), held apart from the passes: none writes the copy while it runs, and the one after it reads what it wrote. */
  restore(dry: boolean, o: RestoreOptions = {}) {
    return this.exclusive(async () => {
      const r = await restoreCopy(this.d, dry, o)
      if (!dry && r.status === 200) { this.lastDigest = null; this.seenRecords = true }
      return r
    })
  }
}

/** The routes' rule for `dry`: a restore has a preview, a take-over has none (it would skip the acting-pod check and then replace the copy from any pod). Null when the call may go on. */
export function dryRefusal(path: string, dryGiven: boolean): { status: number; error: string } | null {
  if (path === '/records-copy/take-over' && dryGiven) return { status: 400, error: 'take-over has no dry run: the state (GET /records-copy) shows the copy and the count to pass as replace' }
  return null
}

// ---- the restore
export interface RestoreOptions {
  /** A kept copy of the same folder (`previous/<time>.json`, `replaced/<time>.json`) instead of the current one. */
  from?: string
  /** For a cluster that holds records: write only the records and logins it lacks (never one that is there), from a copy this cluster wrote. */
  missing?: boolean
}
export interface RestoreResult {
  dry: boolean
  copyWrittenAt: string
  origin: string
  records: number
  restored: { records: number; logins: number }
  /** With `missing`: what the cluster already held and was left as it is. */
  left?: { records: number; logins: number }
  /** Logins whose password could not be opened (another key, or no key): the database is back with no login until a Secret `db-<name>-login` is made for it. */
  loginsToSupply: { name: string; tenant: string; why: string }[]
  /** Counts by kind of record (`db`, `port`, `held`, `recovered`) of what is written. */
  kinds: Record<string, number>
}
const kindOf = (name: string) => (name.startsWith('port-') ? 'port' : name.startsWith('held-') ? 'held' : name.startsWith('recovered-') || name.startsWith('restored-') ? 'recovered' : 'db')

/**
 * The copy's records written into this cluster, for a cluster that holds none: refused (409) while any record or login is here, or when the store holds no copy, so it never
 * overwrites. The cluster becomes the copy's origin, so that the writer carries on the same copy. `dry` reads and reports only. With `missing` it fills in a cluster that lost some
 * of its own records (a mistaken delete): only what is not there is written, from a copy this cluster wrote, and the origin stays.
 */
export async function restoreCopy(d: CopyDeps, dry: boolean, o: RestoreOptions = {}): Promise<{ status: number; body: RestoreResult | { error: string; holds?: Record<string, number> } }> {
  if (o.from !== undefined && !KEPT_COPY.test(o.from)) return { status: 400, body: { error: 'from is previous/<time>.json or replaced/<time>.json, as a kept copy is named' } }
  const parsed = parseCopy(await d.store.get(`${d.folder}/${o.from ?? 'records.json'}`))
  if (parsed.state === 'none') return { status: 404, body: { error: `the store holds no ${o.from ?? 'copy of the control layer\'s records'}` } }
  if (parsed.state === 'unreadable') return { status: 422, body: { error: `the copy cannot be read: ${parsed.why}` } }
  const doc = parsed.doc
  const held = await readHeld(d)
  let toWrite = doc.records, loginsToWrite = doc.logins, leftOut = doc.loginsLeftOut
  let left: RestoreResult['left']
  if (o.missing) {
    const mine = (await readOrigin(d)).id
    if (doc.origin !== mine) return { status: 409, body: { error: `this copy was written by another cluster (${doc.origin}), this one is ${mine}: nothing was written. \`missing\` fills in a cluster from its own copy` } }
    const have = new Set(held.objects.map((x) => x.name)), haveLogin = new Set(held.logins.map((x) => x.name))
    toWrite = doc.records.filter((r) => !have.has(r.name)); loginsToWrite = doc.logins.filter((l) => !haveLogin.has(l.name)); leftOut = doc.loginsLeftOut.filter((n) => !haveLogin.has(n))
    left = { records: doc.records.length - toWrite.length, logins: doc.logins.length + doc.loginsLeftOut.length - loginsToWrite.length - leftOut.length }
  } else if (!isEmpty(held)) {
    const holds: Record<string, number> = { logins: held.logins.length }
    for (const x of held.objects) holds[kindOf(x.name)] = (holds[kindOf(x.name)] ?? 0) + 1
    return { status: 409, body: { error: 'this cluster already holds records: nothing was written. A restore is for a cluster that holds none (no database made, no Database object applied since the cluster was made); for one that lost some of its own, add missing=1', holds } }
  }
  const opened: { name: string; tenant: string; password: string }[] = [], toSupply: RestoreResult['loginsToSupply'] = []
  for (const l of loginsToWrite) {
    const pw = d.key ? openPassword(d.key, l) : null
    if (pw !== null) opened.push({ name: l.name, tenant: l.tenant, password: pw })
    else toSupply.push({ name: l.name, tenant: l.tenant, why: !d.key ? 'this layer cannot read the platform\'s auth key' : doc.keyId && doc.keyId !== d.key.id ? `sealed under another key (${doc.keyId}, this platform's is ${d.key.id}): the platform's keys were made anew` : 'it does not open under this platform\'s key' })
  }
  for (const name of leftOut) toSupply.push({ name, tenant: '', why: 'the writer could not read the platform\'s auth key, so it never wrote this login' })
  const kinds: Record<string, number> = {}
  for (const x of toWrite) kinds[kindOf(x.name)] = (kinds[kindOf(x.name)] ?? 0) + 1
  const result: RestoreResult = { dry, copyWrittenAt: doc.writtenAt, origin: doc.origin, records: toWrite.length, restored: { records: toWrite.length, logins: opened.length }, ...(left ? { left } : {}), loginsToSupply: toSupply, kinds }
  if (dry) return { status: 200, body: result }
  // a write that fails takes back what this call wrote, so that the cluster holds no records again and the restore can be asked again; a delete that fails is tried again, and what stays is named
  const written: { path: string; what: string }[] = []
  try {
    for (const x of toWrite) {
      ok(await d.kube('POST', cms(d.ns), { apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: x.name, namespace: d.ns, labels: x.labels }, data: x.data }), `restore ${x.name}`)
      written.push({ path: `${cms(d.ns)}/${x.name}`, what: `configmap/${x.name}` })
    }
    for (const l of opened) {
      ok(await d.kube('POST', secrets(d.ns), { apiVersion: 'v1', kind: 'Secret', metadata: { name: l.name, namespace: d.ns, ...(l.tenant ? { annotations: { [TENANT_ANNOTATION]: l.tenant } } : {}) }, data: { password: Buffer.from(l.password).toString('base64') } }), `restore ${l.name}`)
      written.push({ path: `${secrets(d.ns)}/${l.name}`, what: `secret/${l.name}` })
    }
    if (!o.missing) await setOrigin(d, doc.origin)
  } catch (e) {
    const stayed: string[] = []
    for (const w of written.reverse()) {
      let gone = false
      for (let attempt = 0; attempt < 3 && !gone; attempt++) { const r = await d.kube('DELETE', w.path).catch(() => ({ status: 599 })); gone = r.status < 300 || r.status === 404 }
      if (!gone) stayed.push(w.what)
    }
    if (stayed.length) throw new Error(`${String((e as any)?.message ?? e)}; and ${stayed.length} of what this restore wrote could not be taken back and stays in ${d.ns}: ${stayed.join(', ')}. Delete them (kubectl -n ${d.ns} delete ${stayed.join(' ')}) before asking again: a restore refuses a cluster that holds records`)
    throw e
  }
  d.log?.(`records copy: restored ${toWrite.length} records and ${opened.length} logins from the copy written at ${doc.writtenAt}${o.missing ? ' (only what was missing)' : ''}; ${toSupply.length} logins to supply`)
  return { status: 200, body: result }
}
