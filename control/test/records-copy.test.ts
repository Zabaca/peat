import { generateKeyPairSync } from 'node:crypto'
import { beforeEach, describe, expect, test } from 'bun:test'
import { RECORD_LABEL, TENANT_ANNOTATION, claimPort, copyRecords, ensureLogin, hold, save, type Db, type Deps } from '../src/records'
import { ORIGIN_NAME, REFRESH_MS, RecordsCopy, buildDocument, dryRefusal, openPassword, PREVIOUS_KEEP, PREVIOUS_MAX_AGE_MS, parseCopy, readHeld, restoreCopy, sealPassword, sealingKey, type BlobStore, type CopyDeps } from '../src/records-copy'
import { FakeKube } from './fake-kube'

// The copy of the control layer's records in the store: what it holds and does not (no password in plain, no key), when it is written, that a failed store never throws, that an empty
// platform on an old bucket writes nothing over the old copy, and that a restore into a cluster that holds records, or from a store that holds none, changes nothing. The records in the
// fixtures are written by the control layer's own functions (records.ts), so their shape is the production one.

class Store implements BlobStore {
  readonly objects = new Map<string, Uint8Array>()
  puts: string[] = []
  down = false
  failPut = 0
  async get(key: string) { if (this.down) throw new Error('the store did not answer'); return this.objects.get(key) ?? null }
  async put(key: string, bytes: Uint8Array) { if (this.down || this.failPut > 0) { this.failPut = Math.max(0, this.failPut - 1); throw new Error('the store did not answer') }; this.puts.push(key); this.objects.set(key, bytes) }
  async delete(key: string) { if (this.down) throw new Error('the store did not answer'); this.objects.delete(key) }
  async list(prefix: string) { return [...this.objects.keys()].filter((k) => k.startsWith(prefix)).sort() }
  text(key: string) { return Buffer.from(this.objects.get(key) ?? new Uint8Array()).toString('utf8') }
}
// real keys, as the platform's auth key is (an ed25519 PKCS8 PEM): the sealing key is made from the key's bytes, so text that is no key makes none
const newPem = () => generateKeyPairSync('ed25519').privateKey.export({ format: 'pem', type: 'pkcs8' }).toString()
const PEM_A = newPem()
const PEM_B = newPem()
const hex = (c: string) => c.repeat(32)
const FOLDER = 'safekeeper/control-records'
const KEY = `${FOLDER}/records.json`

interface Cluster { kube: FakeKube; deps: Deps }
function cluster(): Cluster {
  const kube = new FakeKube()
  return { kube, deps: { kube: (m, p, b, ct) => kube.request(m, p, b, ct), storcon: async () => ({ status: 200, json: [{ timeline_id: hex('b'), ancestor_timeline_id: null }, { timeline_id: hex('c'), ancestor_timeline_id: hex('b') }] }), ns: 'peat', dbNs: 'peat-db' } }
}
const copyDeps = (c: Cluster, store: Store, pem: string | null = PEM_A, at = () => new Date('2026-12-01T00:00:00Z')): CopyDeps => ({ kube: c.deps.kube, ns: 'peat', store, folder: FOLDER, key: pem ? sealingKey(pem) : null, now: at })
const root = (name: string, tenant: string, more: Partial<Db> = {}): Db => ({ name, namespace: 'shop', tenant, timeline: hex('b'), parent: '', from: '', root: true, mode: 'primary', port: 0, created: '2026-11-01T00:00:00Z', pg: 18, closed: false, ...more })
const object = (c: Cluster, name: string, namespace = 'shop') => c.kube.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name, namespace, finalizers: ['peat.zabaca.com/database'] }, spec: {} })

/** A platform with a root, a branch of it with a recovery mark, a claimed port, a deleted database held, and the root's login: as the control layer writes them. */
async function populate(c: Cluster) {
  object(c, 'orders'); object(c, 'ordersdev')
  const orders = root('orders', hex('a'), { port: await claimPort(c.deps, 'orders', hex('b'), 15000, new Set()) })
  await save(c.deps, orders)
  await ensureLogin(c.deps, 'orders', hex('a'), () => 'orders-secret-password-1')
  const dev = root('ordersdev', hex('a'), { root: false, parent: 'orders', from: 'orders', timeline: hex('c'), port: await claimPort(c.deps, 'ordersdev', hex('c'), 15000, new Set([15000])) })
  await save(c.deps, dev)
  const gone = root('gone', hex('d'), { port: await claimPort(c.deps, 'gone', hex('e'), 15000, new Set([15000, 15001])), timeline: hex('e') })
  await hold(c.deps, gone, new Date('2027-01-01T00:00:00Z'))
  // a recovery's mark, as databases-run.ts writes it
  await c.kube.request('POST', '/api/v1/namespaces/peat/configmaps', { apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: `recovered-${hex('b')}`, namespace: 'peat', labels: { 'peat-recovered': 'true' } }, data: { database: 'orders', tenant: hex('a'), from: hex('b'), to: hex('f'), lsn: '0/16B3748', at: '2026-11-20T00:00:00Z', state: 'started' } })
  return { orders, dev }
}

let c: Cluster, store: Store
beforeEach(() => { c = cluster(); store = new Store() })

describe('what is copied', () => {
  test('every kind of record and the logins, and no password and no key in the copy', async () => {
    await populate(c)
    const w = new RecordsCopy(copyDeps(c, store))
    expect((await w.cycle()).state).toBe('ok')
    const doc = JSON.parse(store.text(KEY))
    expect(doc.records.map((r: any) => r.name).sort()).toEqual(['db-orders', 'db-ordersdev', `held-gone-${hex('e')}`, 'port-15000', 'port-15001', 'port-15002', `recovered-${hex('b')}`].sort())
    expect(doc.logins).toHaveLength(1)
    expect(doc.logins[0]).toMatchObject({ name: 'db-orders-login', tenant: hex('a') })
    const text = store.text(KEY)
    for (const secret of ['orders-secret-password-1', PEM_A, PEM_A.split('\n')[1]!, Buffer.from('orders-secret-password-1').toString('base64')]) expect(text).not.toContain(secret)
    expect(doc.origin).toBe(c.kube.get('v1', 'configmaps', 'peat', ORIGIN_NAME).data.id)
  })
  test('another cluster\'s logins open only under the same key, and a changed login name or tenant does not open', async () => {
    const k = sealingKey(PEM_A), other = sealingKey(PEM_B)
    expect(k.id).not.toBe(other.id)
    const s = sealPassword(k, 'db-x-login', hex('a'), 'pw')
    const l = { name: 'db-x-login', tenant: hex('a'), ...s }
    expect(openPassword(k, l)).toBe('pw')
    expect(openPassword(other, l)).toBeNull()
    expect(openPassword(k, { ...l, tenant: hex('b') })).toBeNull()
    expect(openPassword(k, { ...l, name: 'db-y-login' })).toBeNull()
    expect(sealPassword(k, 'db-x-login', hex('a'), 'pw').sealed).not.toBe(s.sealed)
  })
  test('the sealing key is the key\'s bytes, not its text: the same key with other line endings, wrapping or a missing final newline opens the same logins', () => {
    const body = PEM_A.split('\n')[1]!
    const wrapped = `-----BEGIN PRIVATE KEY-----\r\n${body.match(/.{1,16}/g)!.join('\r\n')}\r\n-----END PRIVATE KEY-----`
    const k = sealingKey(PEM_A), again = sealingKey(wrapped)
    expect(again.id).toBe(k.id)
    expect(openPassword(again, { name: 'db-x-login', tenant: hex('a'), ...sealPassword(k, 'db-x-login', hex('a'), 'pw') })).toBe('pw')
    expect(() => sealingKey('not a key')).toThrow()
  })
  test('with no key readable no login is written, and the copy names the ones left out', async () => {
    await populate(c)
    const w = new RecordsCopy(copyDeps(c, store, null))
    await w.cycle()
    const doc = JSON.parse(store.text(KEY))
    expect(doc.logins).toEqual([])
    expect(doc.loginsLeftOut).toEqual(['db-orders-login'])
    expect(doc.keyId).toBeNull()
    expect(w.status.loginsLeftOut).toBe(1)
  })
  test('the minimal shape the control layer writes (a record with only its own label, a login with only its tenant) is copied whole', async () => {
    c.kube.put({ apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: 'db-solo', namespace: 'peat', labels: { [RECORD_LABEL]: 'true' } }, data: { tenant: hex('a'), timeline: hex('b') } })
    const h = await readHeld({ kube: c.deps.kube, ns: 'peat' })
    expect(h.objects).toEqual([{ name: 'db-solo', labels: { [RECORD_LABEL]: 'true' }, data: { tenant: hex('a'), timeline: hex('b') } }])
    expect(parseCopy(Buffer.from(JSON.stringify(buildDocument(h, 'o', null, new Date())))).state).toBe('ok')
  })
})

describe('when it is written', () => {
  test('on the first pass, again when a record changes, and not on a pass that finds nothing changed until the refresh is due', async () => {
    await populate(c)
    let now = new Date('2026-12-01T00:00:00Z')
    const w = new RecordsCopy(copyDeps(c, store, PEM_A, () => now))
    await w.cycle(); await w.cycle(); await w.cycle()
    expect(store.puts).toHaveLength(1)
    await ensureLogin(c.deps, 'orders2', hex('9'), () => 'second-password')
    await w.cycle()
    expect(store.puts).toHaveLength(2)
    expect(JSON.parse(store.text(KEY)).logins.map((l: any) => l.name)).toEqual(['db-orders-login', 'db-orders2-login'])
    now = new Date(now.getTime() + REFRESH_MS + 1000)
    await w.cycle()
    expect(store.puts).toHaveLength(3)
  })
  test('a deleted record leaves the copy, even the last one (a cluster that emptied itself is not mistaken for a lost one)', async () => {
    await populate(c)
    const w = new RecordsCopy(copyDeps(c, store))
    await w.cycle()
    for (const o of c.kube.all('configmaps')) if (o.metadata.name !== ORIGIN_NAME) await c.kube.request('DELETE', `/api/v1/namespaces/peat/configmaps/${o.metadata.name}`)
    await c.kube.request('DELETE', '/api/v1/namespaces/peat/secrets/db-orders-login')
    expect((await w.cycle()).state).toBe('ok')
    const doc = JSON.parse(store.text(KEY))
    expect(doc.records).toEqual([]); expect(doc.logins).toEqual([])
  })
  test('a store that does not answer is a failed state and a count, never an error, and the next pass that finds it up writes', async () => {
    await populate(c)
    const w = new RecordsCopy(copyDeps(c, store))
    store.down = true
    const s = await w.cycle()
    expect(s.state).toBe('failed'); expect(s.message).toMatch(/did not answer/); expect(s.failures).toBe(1)
    await w.cycle()
    expect(w.status.failures).toBe(2)
    store.down = false
    expect((await w.cycle()).state).toBe('ok')
    expect(store.puts).toHaveLength(1)
  })
  test('a cluster that cannot be read is a failed state too', async () => {
    c.kube.forced.set('GET /api/v1/namespaces/peat/secrets', { status: 503, json: { message: 'down' } })
    const w = new RecordsCopy(copyDeps(c, store))
    expect((await w.cycle()).state).toBe('failed')
    expect(store.puts).toEqual([])
  })
})

describe('an empty platform on an old bucket does not overwrite the old copy', () => {
  async function oldCopy() {
    const old = cluster()
    await populate(old)
    await new RecordsCopy(copyDeps(old, store)).cycle()
    return store.text(KEY)
  }
  test('a new cluster with no records finds a copy of another origin: nothing is written, however many passes', async () => {
    const before = await oldCopy()
    store.puts = []
    const fresh = cluster()
    const w = new RecordsCopy(copyDeps(fresh, store))
    for (let i = 0; i < 3; i++) await w.cycle()
    expect(w.status.state).toBe('foreign')
    expect(w.status.message).toMatch(/another cluster.*POST \/records-copy\/restore.*take-over\?replace=8/)
    expect(store.puts).toEqual([])
    expect(store.text(KEY)).toBe(before)
  })
  test('and with a few new records of its own (a database made before anyone restored) it still writes nothing over it', async () => {
    const before = await oldCopy()
    store.puts = []
    const fresh = cluster()
    object(fresh, 'newdb'); await save(fresh.deps, root('newdb', hex('7')))
    const w = new RecordsCopy(copyDeps(fresh, store))
    await w.cycle()
    expect(w.status.state).toBe('foreign')
    expect(store.puts).toEqual([])
    expect(store.text(KEY)).toBe(before)
  })
  test('a cluster that kept its origin but lost every record (its objects wiped, a restore not yet made) writes nothing over the copy either', async () => {
    const old = cluster()
    await populate(old)
    await new RecordsCopy(copyDeps(old, store)).cycle()
    const before = store.text(KEY)
    store.puts = []
    for (const o of old.kube.all('configmaps')) if (o.metadata.name !== ORIGIN_NAME) await old.kube.request('DELETE', `/api/v1/namespaces/peat/configmaps/${o.metadata.name}`)
    for (const s of old.kube.all('secrets')) await old.kube.request('DELETE', `/api/v1/namespaces/peat/secrets/${s.metadata.name}`)
    const restarted = new RecordsCopy(copyDeps(old, store))
    await restarted.cycle()
    expect(restarted.status.state).toBe('held-back')
    expect(store.puts).toEqual([])
    expect(store.text(KEY)).toBe(before)
  })
  test('a copy that holds nothing is written over, and a first install writes its first copy', async () => {
    const first = new RecordsCopy(copyDeps(cluster(), store))
    await first.cycle()
    expect(first.status.state).toBe('ok')
    const second = new RecordsCopy(copyDeps(cluster(), store))
    await second.cycle()
    expect(second.status.state).toBe('ok')
  })
  test('a copy that cannot be read as one is never written over', async () => {
    await store.put(KEY, Buffer.from('{"format": 99}'))
    store.puts = []
    const w = new RecordsCopy(copyDeps(cluster(), store))
    await w.cycle()
    expect(w.status.state).toBe('unreadable')
    expect(store.puts).toEqual([])
  })
  test('taking it over is a person\'s word with the count the status shows: a wrong count changes nothing, a right one keeps the old copy under replaced/ and writes this cluster\'s', async () => {
    const before = await oldCopy()
    store.puts = []
    const fresh = cluster()
    const w = new RecordsCopy(copyDeps(fresh, store))
    await w.cycle()
    expect((await w.takeOver(3)).status).toBe(409)
    expect(store.puts).toEqual([])
    const r = await w.takeOver(8)
    expect(r.status).toBe(200)
    const kept = [...store.objects.keys()].find((k) => k.startsWith(`${FOLDER}/replaced/`))!
    expect(store.text(kept)).toBe(before)
    expect(JSON.parse(store.text(KEY)).records).toEqual([])
    expect((await w.cycle()).state).toBe('ok')
  })
})

describe('the restore', () => {
  async function lost() {
    const old = cluster()
    const made = await populate(old)
    await new RecordsCopy(copyDeps(old, store)).cycle()
    return { old, made }
  }
  test('the names, tenants, timelines, ports, held data, recovery marks and logins come back as they were, and the cluster carries on the same copy', async () => {
    const { old } = await lost()
    const fresh = cluster()
    const dry = await restoreCopy(copyDeps(fresh, store), true)
    expect(dry.status).toBe(200)
    expect(fresh.kube.all('configmaps')).toEqual([])
    const r = await restoreCopy(copyDeps(fresh, store), false)
    expect(r.status).toBe(200)
    expect((r.body as any).restored).toEqual({ records: 7, logins: 1 })
    expect((r.body as any).loginsToSupply).toEqual([])
    expect((r.body as any).kinds).toEqual({ db: 2, port: 3, held: 1, recovered: 1 })
    const was = await readHeld({ kube: old.deps.kube, ns: 'peat' }), now = await readHeld({ kube: fresh.deps.kube, ns: 'peat' })
    expect(now).toEqual(was)
    expect(Buffer.from(fresh.kube.get('v1', 'secrets', 'peat', 'db-orders-login').data.password, 'base64').toString()).toBe('orders-secret-password-1')
    expect(fresh.kube.get('v1', 'secrets', 'peat', 'db-orders-login').metadata.annotations[TENANT_ANNOTATION]).toBe(hex('a'))
    // the new cluster is the copy's origin now: its writer writes (it does not stop at "foreign")
    const w = new RecordsCopy(copyDeps(fresh, store))
    expect((await w.cycle()).state).toBe('ok')
  })
  test('the records restored are the ones /records/copy makes Database objects from, with the port, the login and the recovery marks kept', async () => {
    await lost()
    const fresh = cluster()
    await restoreCopy(copyDeps(fresh, store), false)
    const out = await copyRecords(fresh.deps, { dry: false })
    expect(out.copied.sort()).toEqual(['orders', 'ordersdev'])
    expect(out.refused).toEqual([])
    expect(out.differ).toEqual([])
    const o = fresh.kube.get('peat.zabaca.com/v1alpha1', 'databases', 'shop', 'orders')
    expect(o.status).toMatchObject({ tenant: hex('a'), timeline: hex('b'), record: { port: 15000 } })
  })
  test('a cluster that holds any record, a port claim or a login is refused, with what it holds, and nothing is written; the empty cluster beside it is restored', async () => {
    await lost()
    for (const make of [
      (f: Cluster) => { object(f, 'newdb'); return save(f.deps, root('newdb', hex('7'))) },
      (f: Cluster) => claimPort(f.deps, 'x', hex('1'), 15000, new Set()),
      (f: Cluster) => ensureLogin(f.deps, 'x', hex('1'), () => 'p'),
    ]) {
      const fresh = cluster()
      await make(fresh)
      const before = JSON.stringify(fresh.kube.all('configmaps').concat(fresh.kube.all('secrets')))
      const r = await restoreCopy(copyDeps(fresh, store), false)
      expect(r.status).toBe(409)
      expect((r.body as any).error).toMatch(/already holds records: nothing was written/)
      expect(JSON.stringify(fresh.kube.all('configmaps').concat(fresh.kube.all('secrets')))).toBe(before)
    }
    expect((await restoreCopy(copyDeps(cluster(), store), false)).status).toBe(200)
  })
  test('a restore that fails part way takes back what it wrote, and can be asked again', async () => {
    await lost()
    const fresh = cluster()
    fresh.kube.forcedOnce.set('POST /api/v1/namespaces/peat/secrets', { status: 500, json: { message: 'etcd is down' } })
    await expect(restoreCopy(copyDeps(fresh, store), false)).rejects.toThrow(/restore db-orders-login: 500/)
    expect(fresh.kube.all('configmaps')).toEqual([])
    expect((await restoreCopy(copyDeps(fresh, store), false)).status).toBe(200)
    expect(fresh.kube.get('v1', 'configmaps', 'peat', 'db-orders')).toBeDefined()
  })
  test('a store with no copy, and one that cannot be read, restore nothing', async () => {
    const fresh = cluster()
    expect((await restoreCopy(copyDeps(fresh, store), false)).status).toBe(404)
    await store.put(KEY, Buffer.from('not json'))
    expect((await restoreCopy(copyDeps(fresh, store), false)).status).toBe(422)
    expect(fresh.kube.all('configmaps')).toEqual([])
  })
  test('a platform whose keys were made anew gets its records back and the list of logins to supply, and no login Secret', async () => {
    await lost()
    const fresh = cluster()
    const r = await restoreCopy(copyDeps(fresh, store, PEM_B), false)
    expect(r.status).toBe(200)
    expect((r.body as any).restored).toEqual({ records: 7, logins: 0 })
    expect((r.body as any).loginsToSupply).toHaveLength(1)
    expect((r.body as any).loginsToSupply[0]).toMatchObject({ name: 'db-orders-login', tenant: hex('a') })
    expect((r.body as any).loginsToSupply[0].why).toMatch(/another key.*made anew/)
    expect(fresh.kube.all('secrets').filter((s) => /-login$/.test(s.metadata.name))).toEqual([])
    expect(fresh.kube.get('v1', 'configmaps', 'peat', 'db-orders')).toBeDefined()
  })
  test('with no key readable every login is listed to supply; and a login the writer never wrote (it had no key) is listed too', async () => {
    const old = cluster()
    await populate(old)
    await new RecordsCopy(copyDeps(old, store, null)).cycle()
    const r = await restoreCopy(copyDeps(cluster(), store, PEM_A), false)
    expect((r.body as any).loginsToSupply.map((l: any) => l.name)).toEqual(['db-orders-login'])
    const r2 = await restoreCopy(copyDeps(cluster(), store, null), true)
    expect((r2.body as any).loginsToSupply.map((l: any) => l.name)).toEqual(['db-orders-login'])
  })
})

const wipe = async (k: Cluster) => {
  for (const o of k.kube.all('configmaps')) if (o.metadata.name !== ORIGIN_NAME) await k.kube.request('DELETE', `/api/v1/namespaces/peat/configmaps/${o.metadata.name}`)
  for (const x of k.kube.all('secrets')) await k.kube.request('DELETE', `/api/v1/namespaces/peat/secrets/${x.metadata.name}`)
}
const previous = () => [...store.objects.keys()].filter((k) => k.startsWith(`${FOLDER}/previous/`))

describe('a mistaken delete does not leave the bucket with the mistake alone', () => {
  test('a write that takes a record or a login out keeps the copy it replaces under previous/, and one that only adds or changes keeps none', async () => {
    await populate(c)
    let now = new Date('2026-12-01T00:00:00Z')
    const w = new RecordsCopy(copyDeps(c, store, PEM_A, () => now))
    await w.cycle()
    await c.kube.request('PATCH', '/api/v1/namespaces/peat/configmaps/db-orders', { data: { port: '15000' } }, 'application/merge-patch+json')
    now = new Date(now.getTime() + 1000); await w.cycle()
    expect(previous()).toEqual([])
    const before = store.text(KEY)
    await c.kube.request('DELETE', '/api/v1/namespaces/peat/secrets/db-orders-login')
    now = new Date(now.getTime() + 1000); await w.cycle()
    expect(JSON.parse(store.text(KEY)).logins).toEqual([])
    expect(previous()).toHaveLength(1)
    expect(JSON.parse(store.text(previous()[0]!)).logins).toHaveLength(1)
    expect(store.text(previous()[0]!)).toBe(before)
  })
  test('they are bounded in number and in age: a database deleted on purpose does not leave its sealed password there for ever', async () => {
    await populate(c)
    let now = new Date('2026-12-01T00:00:00Z')
    const w = new RecordsCopy(copyDeps(c, store, PEM_A, () => now))
    await w.cycle()
    for (let i = 0; i < PREVIOUS_KEEP + 4; i++) {
      await ensureLogin(c.deps, `n${i}`, hex('a'), () => 'pw')
      now = new Date(now.getTime() + 1000); await w.cycle()
      await c.kube.request('DELETE', `/api/v1/namespaces/peat/secrets/db-n${i}-login`)
      now = new Date(now.getTime() + 1000); await w.cycle()
    }
    expect(previous()).toHaveLength(PREVIOUS_KEEP)
    now = new Date(now.getTime() + PREVIOUS_MAX_AGE_MS + 5000)
    await c.kube.request('DELETE', '/api/v1/namespaces/peat/secrets/db-orders-login')
    await w.cycle()
    expect(previous()).toHaveLength(1)
  })
  test('the records and logins deleted by mistake come back from the kept copy, and what the cluster still holds is left as it is', async () => {
    await populate(c)
    let now = new Date('2026-12-01T00:00:00Z')
    const w = new RecordsCopy(copyDeps(c, store, PEM_A, () => now))
    await w.cycle()
    await c.kube.request('DELETE', '/api/v1/namespaces/peat/secrets/db-orders-login')
    await c.kube.request('DELETE', '/api/v1/namespaces/peat/configmaps/db-ordersdev')
    await c.kube.request('PATCH', '/api/v1/namespaces/peat/configmaps/db-orders', { data: { port: '15000' } }, 'application/merge-patch+json')
    now = new Date(now.getTime() + 1000); await w.cycle()
    const kept = previous()[0]!.slice(FOLDER.length + 1)
    // a cluster that holds records is refused without `missing`, and a copy of another cluster is refused with it
    expect((await restoreCopy(copyDeps(c, store, PEM_A, () => now), false, { from: kept })).status).toBe(409)
    expect((await restoreCopy(copyDeps(cluster(), store, PEM_A, () => now), false, { from: kept, missing: true })).status).toBe(409)
    expect((await restoreCopy(copyDeps(c, store, PEM_A, () => now), false, { from: '../records.json', missing: true })).status).toBe(400)
    const dry = await restoreCopy(copyDeps(c, store, PEM_A, () => now), true, { from: kept, missing: true })
    expect(dry.body).toMatchObject({ dry: true, restored: { records: 1, logins: 1 } })
    expect(c.kube.get('v1', 'configmaps', 'peat', 'db-ordersdev')).toBeUndefined()
    const r = await w.restore(false, { from: kept, missing: true })
    expect(r.status).toBe(200)
    expect(c.kube.get('v1', 'configmaps', 'peat', 'db-ordersdev')).toBeDefined()
    expect(Buffer.from(c.kube.get('v1', 'secrets', 'peat', 'db-orders-login').data.password, 'base64').toString()).toBe('orders-secret-password-1')
    expect(c.kube.get('v1', 'configmaps', 'peat', 'db-orders').data.port).toBe('15000')
  })
})

describe('a restore holds the writer', () => {
  test('no pass writes the copy while a restore runs, so a copy is never written of a cluster half way through one', async () => {
    await populate(c)
    const w0 = new RecordsCopy(copyDeps(c, store))
    await w0.cycle()
    await c.kube.request('DELETE', '/api/v1/namespaces/peat/configmaps/db-ordersdev')
    await c.kube.request('DELETE', '/api/v1/namespaces/peat/secrets/db-orders-login')
    await w0.cycle()
    const kept = previous()[0]!.slice(FOLDER.length + 1)
    let release!: () => void
    const gate = new Promise<void>((r) => { release = r })
    const slow = { ...copyDeps(c, store), kube: async (m: string, p: string, b?: unknown, ct?: string) => { if (m === 'POST' && p.endsWith('/secrets')) await gate; return c.deps.kube(m, p, b, ct) } } as CopyDeps
    const w = new RecordsCopy(slow)
    store.puts = []
    const restoring = w.restore(false, { from: kept, missing: true })
    const pass = w.cycle()
    await new Promise((r) => setTimeout(r, 30))
    expect(store.puts).toEqual([])
    release()
    await Promise.all([restoring, pass])
    const doc = JSON.parse(store.text(KEY))
    expect(doc.records.map((r: any) => r.name)).toContain('db-ordersdev')
    expect(doc.logins).toHaveLength(1)
  })
})

describe('a restore that fails part way and cannot take everything back says what is left', () => {
  test('a delete that fails once is tried again, and the cluster holds no records', async () => {
    const old = cluster(); await populate(old); await new RecordsCopy(copyDeps(old, store)).cycle()
    const fresh = cluster()
    fresh.kube.forcedOnce.set('POST /api/v1/namespaces/peat/secrets', { status: 500, json: { message: 'etcd is down' } })
    fresh.kube.forcedOnce.set('DELETE /api/v1/namespaces/peat/configmaps/db-orders', { status: 500, json: { message: 'etcd is down' } })
    await expect(restoreCopy(copyDeps(fresh, store), false)).rejects.toThrow(/restore db-orders-login: 500/)
    expect(fresh.kube.all('configmaps')).toEqual([])
  })
  test('a delete that keeps failing is named, with the command that removes it', async () => {
    const old = cluster(); await populate(old); await new RecordsCopy(copyDeps(old, store)).cycle()
    const fresh = cluster()
    fresh.kube.forcedOnce.set('POST /api/v1/namespaces/peat/secrets', { status: 500, json: { message: 'etcd is down' } })
    fresh.kube.forced.set('DELETE /api/v1/namespaces/peat/configmaps/db-orders', { status: 500, json: { message: 'etcd is down' } })
    const err = await restoreCopy(copyDeps(fresh, store), false).catch((e) => String(e.message))
    expect(err).toMatch(/restore db-orders-login: 500/)
    expect(err).toMatch(/1 of what this restore wrote could not be taken back and stays in peat: configmap\/db-orders\./)
    expect(err).toMatch(/kubectl -n peat delete configmap\/db-orders/)
    expect(fresh.kube.all('configmaps').map((x: any) => x.metadata.name)).toEqual(['db-orders'])
  })
})

describe('a platform that emptied itself and restarted', () => {
  test('is not mistaken for a lost one when its last pass saw the records go but could not write the empty copy; one that lost its records unseen is still held back', async () => {
    await populate(c)
    await new RecordsCopy(copyDeps(c, store)).cycle()
    const w = new RecordsCopy(copyDeps(c, store))
    await w.cycle()
    await wipe(c)
    store.failPut = 1
    expect((await w.cycle()).state).toBe('failed')
    const restarted = new RecordsCopy(copyDeps(c, store))
    expect((await restarted.cycle()).state).toBe('ok')
    expect(JSON.parse(store.text(KEY)).records).toEqual([])
    // the mark is cleared once records are back, so a later loss is a loss again
    await ensureLogin(c.deps, 'later', hex('a'), () => 'pw')
    await restarted.cycle()
    await wipe(c)
    const again = new RecordsCopy(copyDeps(c, store))
    expect((await again.cycle()).state).toBe('held-back')
  })
})

describe('the routes\' rule for dry', () => {
  test('a take-over has no dry run, a restore has one', () => {
    expect(dryRefusal('/records-copy/take-over', true)?.status).toBe(400)
    expect(dryRefusal('/records-copy/take-over', false)).toBeNull()
    expect(dryRefusal('/records-copy/restore', true)).toBeNull()
  })
})
