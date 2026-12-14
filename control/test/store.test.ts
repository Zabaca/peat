import { afterAll, beforeAll, beforeEach, describe, expect, test } from 'bun:test'
import { S3Client } from 'bun'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { crds } from '../src/api/crds'
import { check } from '../src/api/schema'
import { STORE_FIELDS, platformSpec, platformStatus, type Platform } from '../src/api/v1alpha1'
import { makeMissing, newCa, newLeaf } from '../src/operator/keys'
import { choosePlacements, resolve, sameStore, specOf, storeIdentity, withRecordedStore, type Resolved } from '../src/operator/platform'
import { bunStoreProbe, presignedRead, storeProblems, type StoreProbe } from '../src/operator/prereqs'
import { reconcile } from '../src/operator/reconcile'
import { PAGESERVER_GRACE_S, STORE_CA_BUNDLE, controlEnv, render, type Manifest } from '../src/operator/render'
import { haltedAt } from '../src/operator/stop'
import type { Storage } from '../src/operator/storage'
import { safekeeperScript, safekeeperStatefulSet, uploadLimits, withUploadLimits } from '../src/storage-spec'
import { FakeKube, storeSecret } from './fake-kube'

// A store of the platform's own: the authority a private store is trusted by (every piece that reaches the store), the cap on each piece's
// requests, and the platform stopped and started as a whole so that the store can move: the order, what a store change waits for, the start.

// ---- what is rendered

const MACHINES = ['machine-1', 'machine-2', 'machine-3']
const KEPT = makeMissing({})
function resolved(store: Record<string, unknown> = {}, spec: Record<string, unknown> = {}): Resolved {
  const p = {
    apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Platform', metadata: { name: 'peat' },
    spec: { release: 'release-2026-12-01', objectStore: { endpoint: 'https://store.example.com', bucket: 'peat-data', credentialsSecret: 'peat-store', ...store }, ...spec },
  } as unknown as Platform
  const checked = specOf(p)
  if ('errors' in checked) throw new Error(checked.errors.join('; '))
  const chosen = choosePlacements(checked.spec, MACHINES)
  if ('errors' in chosen) throw new Error(chosen.errors.join('; '))
  return resolve(p, checked.spec, chosen.placements)
}
const named = (ms: Manifest[], kind: string, name: string) => ms.find((m) => m.kind === kind && m.metadata.name === name)!
const podOf = (m: Manifest) => m.spec.template.spec
const mainOf = (m: Manifest) => podOf(m).containers[0]
const envOf = (c: any) => Object.fromEntries((c.env as any[]).filter((e) => 'value' in e).map((e) => [e.name, e.value]))
const scriptOf = (m: Manifest) => String(podOf(m).initContainers.find((c: any) => c.name === 'config').args[0])
const CA = { ca: { configMap: 'store-ca' } }

describe('a store with an authority of its own (the ca field)', () => {
  const r = resolved(CA)
  const all = render(r, KEPT)
  test('with none, nothing about an authority is rendered anywhere', () => {
    const plain = JSON.stringify(render(resolved(), KEPT))
    expect(plain).not.toContain('store-ca')
    expect(plain).not.toContain('SSL_CERT_FILE')
    expect(plain).not.toContain('NODE_EXTRA_CA_CERTS')
    expect(plain).not.toContain(', concurrency_limit')
  })
  test('a pageserver makes a bundle of the image\'s public roots and the store\'s authority before it starts, and reads its roots from that one file', () => {
    const ps = named(all, 'StatefulSet', 'pageserver-w1')
    const script = scriptOf(ps)
    expect(script).toContain(`{ cat /etc/ssl/certs/ca-certificates.crt; echo; cat /store-ca/ca.crt; } > ${STORE_CA_BUNDLE}`)
    // the script runs in the init container and again in the container, so both mount the ConfigMap, and the container is given the bundle
    expect(JSON.stringify(podOf(ps).initContainers.find((c: any) => c.name === 'config').volumeMounts)).toContain('"/store-ca"')
    expect(mainOf(ps).command[2]).toContain(`cat /store-ca/ca.crt; } > ${STORE_CA_BUNDLE}`)
    expect(mainOf(ps).env).toContainEqual({ name: 'SSL_CERT_FILE', value: STORE_CA_BUNDLE })
    expect(mainOf(ps).volumeMounts).toContainEqual({ name: 'store-ca', mountPath: '/store-ca', readOnly: true })
    expect(podOf(ps).volumes).toContainEqual({ name: 'store-ca', configMap: { name: 'store-ca', items: [{ key: 'ca.crt', path: 'ca.crt' }] } })
  })
  test('the storage controller, whose records are copied to the store, does the same before it execs the controller with its own arguments', () => {
    const c = mainOf(named(all, 'Deployment', 'storage-controller'))
    expect(c.command.slice(0, 2)).toEqual(['/bin/sh', '-c'])
    expect(c.command[2]).toContain(`> ${STORE_CA_BUNDLE}\nexec "$@"`)
    expect(c.command[3]).toBe('sh')
    expect(c.command[4]).toBe('/usr/local/bin/storage_controller')
    expect(c.command).toContain('--records-copy-storage')
    expect(c.env).toContainEqual({ name: 'SSL_CERT_FILE', value: STORE_CA_BUNDLE })
    expect(podOf(named(all, 'Deployment', 'storage-controller')).volumes).toEqual([{ name: 'store-ca', configMap: { name: 'store-ca', items: [{ key: 'ca.crt', path: 'ca.crt' }] } }])
    // the broker never reaches the store
    expect(JSON.stringify(named(all, 'Deployment', 'storage-broker'))).not.toContain('store-ca')
  })
  test('with the records in a Postgres the controller never reaches the store, and is not given the authority', () => {
    const own = render(resolved(CA, { controller: { records: 'postgres', postgres: { urlSecret: 'records-db' } } }), KEPT)
    expect(JSON.stringify(named(own, 'Deployment', 'storage-controller'))).not.toContain('store-ca')
  })
  test('the control layer\'s runtime takes it in addition to its own roots, and the safekeepers it makes are told it', () => {
    const control = named(all, 'Deployment', 'peat-control')
    const env = envOf(mainOf(control))
    expect(env['NODE_EXTRA_CA_CERTS']).toBe('/store-ca/ca.crt')
    expect(env['S3_CA_CONFIGMAP']).toBe('store-ca')
    expect(env['S3_CA_KEY']).toBe('ca.crt')
    expect(mainOf(control).volumeMounts).toContainEqual({ name: 'store-ca', mountPath: '/store-ca', readOnly: true })
    expect(podOf(control).volumes.find((v: any) => v.name === 'store-ca').configMap.name).toBe('store-ca')
    expect(controlEnv(resolved({ ca: { configMap: 'x', key: 'root.pem' } })).find((e) => e.name === 'NODE_EXTRA_CA_CERTS')?.value).toBe('/store-ca/root.pem')
  })
  test('a safekeeper makes the same bundle in its command and trusts it for the safekeeper alone', () => {
    const o = {
      id: 1, node: 'machine-1', image: 'storage:x', namespace: 'peat', controlUrl: 'http://peat-control.peat.svc:8080', secrets: { store: 's', auth: 'a', tokens: 't' },
      placement: { nodeSelector: {}, tolerations: [] }, volumeRoot: '/v', walBackupParallelJobs: 2, resources: {},
    }
    const without = safekeeperStatefulSet({ ...o, remote: { endpoint: 'https://store.example.com', bucket: 'b', region: 'r', prefix: 'safekeeper', uploads: { concurrency: 4 } } })
    expect(JSON.stringify(without)).not.toContain('store-ca')
    const sts = safekeeperStatefulSet({ ...o, remote: { endpoint: 'https://store.example.com', bucket: 'b', region: 'r', prefix: 'safekeeper', uploads: { concurrency: 4 }, ca: { configMap: 'store-ca', key: 'ca.crt' } } })
    const script = String(sts.spec.template.spec.containers[0].args[0])
    expect(script).toContain(`> ${STORE_CA_BUNDLE}\nexport SSL_CERT_FILE=${STORE_CA_BUNDLE}\nexec /usr/local/bin/safekeeper`)
    expect(sts.spec.template.spec.containers[0].volumeMounts).toContainEqual({ name: 'store-ca', mountPath: '/store-ca', readOnly: true })
    expect(sts.spec.template.spec.volumes).toContainEqual({ name: 'store-ca', configMap: { name: 'store-ca', items: [{ key: 'ca.crt', path: 'ca.crt' }] } })
  })
  test('every command the authority is put into is a shell script that parses', () => {
    const scripts = [scriptOf(named(all, 'StatefulSet', 'pageserver-w1')), String(mainOf(named(all, 'Deployment', 'storage-controller')).command[2]),
      safekeeperScript({ id: 1, namespace: 'peat', controlUrl: 'http://c', walBackupParallelJobs: 2, remote: { endpoint: 'https://e', bucket: 'b', region: 'r', prefix: 'p', uploads: { concurrency: 4, requests: 16 }, ca: { configMap: 'store-ca', key: 'ca.crt' } } })]
    for (const s of scripts) expect(Bun.spawnSync(['sh', '-n', '-c', s]).exitCode).toBe(0)
  })
  test('the field names a ConfigMap and an entry, both of the forms Kubernetes accepts and a shell line cannot be broken by', () => {
    const base = { endpoint: 'https://s', bucket: 'b', credentialsSecret: 's' }
    expect(check(platformSpec, { release: 'r', objectStore: { ...base, ca: { configMap: 'store-ca' } } })).toEqual([])
    expect(check(platformSpec, { release: 'r', objectStore: { ...base, ca: {} } })).toEqual(['objectStore.ca.configMap: is required'])
    expect(check(platformSpec, { release: 'r', objectStore: { ...base, ca: { configMap: 'store-ca', key: 'a b; rm -rf /' } } })).toHaveLength(1)
    expect(check(platformSpec, { release: 'r', objectStore: { ...base, ca: { configMap: 'Store CA' } } })).toHaveLength(1)
  })
})

describe('a cap on the requests each piece makes to the store', () => {
  const r = resolved({ concurrency: 16 })
  const all = render(r, KEPT)
  test('the pageserver\'s and the controller\'s remote storage carry it, and nothing is said when none is set', () => {
    expect(scriptOf(named(all, 'StatefulSet', 'pageserver-w1'))).toContain("timeout='20m', write_concurrency_limit=4, concurrency_limit=16 }")
    const cmd = mainOf(named(all, 'Deployment', 'storage-controller')).command as string[]
    const args = cmd[cmd.indexOf('--records-copy-storage') + 1]
    expect(args).toContain("concurrency_limit=16")
    expect(scriptOf(named(render(resolved(), KEPT), 'StatefulSet', 'pageserver-w1'))).not.toContain(', concurrency_limit')
  })
  test('the control layer hands it to the safekeepers it makes, which carry it in their command', () => {
    expect(envOf(mainOf(named(all, 'Deployment', 'peat-control')))['S3_CONCURRENCY']).toBe('16')
    expect(safekeeperScript({ id: 1, namespace: 'peat', controlUrl: 'http://c', walBackupParallelJobs: 2, remote: { endpoint: 'https://e', bucket: 'b', region: 'r', prefix: 'p', uploads: { concurrency: 4, requests: 16 } } })).toContain("timeout='20m', write_concurrency_limit=4, concurrency_limit=16}")
  })
  test('a whole number from 1 to 1000', () => {
    const base = { endpoint: 'https://s', bucket: 'b', credentialsSecret: 's' }
    expect(check(platformSpec, { release: 'r', objectStore: { ...base, concurrency: 16 } })).toEqual([])
    expect(check(platformSpec, { release: 'r', objectStore: { ...base, concurrency: 0 } })).toHaveLength(1)
    expect(check(platformSpec, { release: 'r', objectStore: { ...base, concurrency: 1001 } })).toHaveLength(1)
  })
})

describe('the request cap in a safekeeper\'s command beside the upload limits', () => {
  const sk = (limits: { concurrency: number; maxMbit?: number; requests?: number }) => safekeeperScript({ id: 1, namespace: 'peat', controlUrl: 'http://c', walBackupParallelJobs: 2, remote: { endpoint: 'https://e', bucket: 'b', region: 'r', prefix: 'p', uploads: limits } })
  const keysOf = (script: string) => /--remote-storage "\{([^}"]*)\}"/.exec(script)![1]!.split(',').map((kv) => kv.split('=')[0]!.trim())
  test('applying the limits to a command that has them changes nothing, whatever the cap and the rate', () => {
    for (const u of [{ concurrency: 4, requests: 16 }, { concurrency: 4, maxMbit: 8, requests: 16 }, { concurrency: 2, maxMbit: 8 }, { concurrency: 4 }]) {
      const made = sk(u)
      expect(withUploadLimits(made, u)).toBe(made)
      expect(withUploadLimits(withUploadLimits(made, u), u)).toBe(made)
    }
  })
  test('a command made before the cap, or under another, is given the one now, and each key is in the setting once', () => {
    const old = sk({ concurrency: 4, maxMbit: 8, requests: 50 })
    const now = withUploadLimits(old, { concurrency: 4, maxMbit: 8, requests: 16 })
    expect(now).toBe(sk({ concurrency: 4, maxMbit: 8, requests: 16 }))
    expect(keysOf(now)).toEqual(['endpoint', 'bucket_name', 'bucket_region', 'prefix_in_bucket', 'timeout', 'write_concurrency_limit', 'upload_bytes_per_second', 'concurrency_limit'])
    expect(new Set(keysOf(now)).size).toBe(keysOf(now).length)
    // the cap taken away, and one given to a command without it
    expect(keysOf(withUploadLimits(old, { concurrency: 4 }))).not.toContain('concurrency_limit')
    expect(keysOf(withUploadLimits(sk({ concurrency: 4 }), { concurrency: 4, requests: 16 }))).toContain('concurrency_limit')
    expect(uploadLimits({ concurrency: 4, maxMbit: 8, requests: 16 })).toBe(', write_concurrency_limit=4, upload_bytes_per_second=1000000, concurrency_limit=16')
  })
})

describe('the pieces a stop holds at nothing', () => {
  const stopped = { gateways: true, control: true, controller: true, pageservers: true }
  test('the order of a stop: the door, the control layer, the computes, the controller, the pageservers; a start holds back only the door', () => {
    expect(haltedAt(undefined)).toEqual({ gateways: false, control: false, controller: false, pageservers: false })
    expect(haltedAt('door')).toEqual({ gateways: true, control: false, controller: false, pageservers: false })
    expect(haltedAt('control')).toEqual({ gateways: true, control: true, controller: false, pageservers: false })
    expect(haltedAt('computes')).toEqual({ gateways: true, control: true, controller: false, pageservers: false })
    expect(haltedAt('controller')).toEqual({ gateways: true, control: true, controller: true, pageservers: false })
    expect(haltedAt('pageservers')).toEqual(stopped)
    expect(haltedAt('keepers')).toEqual(stopped)
    expect(haltedAt('stopped')).toEqual(stopped)
    expect(haltedAt('starting')).toEqual({ gateways: true, control: false, controller: false, pageservers: false })
  })
  test('a halted piece is rendered with no replica, and nothing else of it changes', () => {
    const r = resolved()
    const whole = render(r, KEPT)
    r.halted = stopped
    const held = render(r, KEPT)
    for (const [kind, ns, name, was] of [['Deployment', 'peat-gateway', 'peat-gateway', 2], ['Deployment', 'peat', 'peat-control', 2], ['Deployment', 'peat', 'storage-controller', 1], ['Deployment', 'peat', 'storage-broker', 1], ['StatefulSet', 'peat', 'pageserver-w1', 1]] as const) {
      const a = whole.find((m) => m.kind === kind && m.metadata.name === name && m.metadata.namespace === ns)!
      const b = held.find((m) => m.kind === kind && m.metadata.name === name && m.metadata.namespace === ns)!
      expect([name, a.spec.replicas]).toEqual([name, was])
      expect([name, b.spec.replicas]).toEqual([name, 0])
      expect(JSON.stringify({ ...b.spec, replicas: 0 })).toBe(JSON.stringify({ ...a.spec, replicas: 0 }))
    }
  })
  test('a pageserver has time to flush and upload when it is stopped', () => {
    expect(podOf(named(render(resolved(), KEPT), 'StatefulSet', 'pageserver-w1')).terminationGracePeriodSeconds).toBe(PAGESERVER_GRACE_S)
    expect(PAGESERVER_GRACE_S).toBeGreaterThanOrEqual(120)
  })
})

describe('the kinds', () => {
  test('the store may be changed by a platform that has run only while it is stopped: a rule over the whole object names every field that says which store', () => {
    const rule = (crds() as any[])[0].spec.versions[0].schema.openAPIV3Schema['x-kubernetes-validations'] as { rule: string; message: string }[]
    expect(rule).toHaveLength(1)
    for (const f of STORE_FIELDS) expect(rule[0]!.rule).toContain(`self.spec.objectStore.${f} == oldSelf.spec.objectStore.${f}`)
    // a platform that was never Ready is left free (a first install fixes its settings), and a stopped one may change them
    expect(rule[0]!.rule.startsWith('!has(oldSelf.status) || !has(oldSelf.status.firstReadyAt) || (has(self.spec.stopped) && self.spec.stopped) || (has(oldSelf.status.stop) && oldSelf.status.stop.phase == \'stopped\') || ')).toBe(true)
    expect(rule[0]!.message).toContain('only while the platform is stopped')
    expect((crds() as any[])[1].spec.versions[0].schema.openAPIV3Schema['x-kubernetes-validations']).toBeUndefined()
  })
  test('the status names the phases of a stop, and every field the operator records about the store and the stop', () => {
    const phases = platformStatus.properties!.phase!.enum as string[]
    for (const p of ['Stopping', 'Stopped', 'Starting']) expect(phases).toContain(p)
    const spec = resolved({ ca: { configMap: 'c' }, walTrim: { credentialsSecret: 'w' } }).spec
    // as it is written: a merge patch, which takes a null as the removal of the key
    const written = JSON.parse(JSON.stringify(storeIdentity(spec), (_k, v) => v ?? undefined))
    expect(check(platformStatus, { phase: 'Stopped', store: written, stop: { phase: 'stopped', since: '2026-12-14T00:00:00Z', stoppedAt: '2026-12-14T00:00:00Z' } })).toEqual([])
    expect(written).toMatchObject({ ca: { configMap: 'c', key: 'ca.crt' }, walTrim: { credentialsSecret: 'w' }, bucket: 'peat-data' })
  })
  test('the recorded store is read as the Platform says it: absent fields and nulls are one thing, a different field is another', () => {
    const a = resolved().spec
    expect(sameStore(storeIdentity(a), { ...storeIdentity(a), ca: null, bucket: 'peat-data' })).toBe(true)
    expect(sameStore(storeIdentity(a), { ...storeIdentity(a), bucket: 'other' })).toBe(false)
    expect(sameStore(storeIdentity(a), { ...storeIdentity(a), ca: { configMap: 'x', key: 'ca.crt' } })).toBe(false)
    const back = withRecordedStore(resolved({ endpoint: 'http://new:9000', bucket: 'nb' }).spec, storeIdentity(a))
    expect(back.objectStore.endpoint).toBe('https://store.example.com')
    expect(back.objectStore.bucket).toBe('peat-data')
  })
})

// ---- the bucket check, with a store whose certificate a private authority signed

describe('the operator\'s own check of a store with an authority of its own', () => {
  const dir = mkdtempSync(join(tmpdir(), 'peat-store-'))
  const ca = newCa()
  const leaf = newLeaf(ca, ['localhost'])
  let server: ReturnType<typeof Bun.serve>
  let seen: string[] = []
  let answer: { status: number; code: string } = { status: 404, code: 'NoSuchKey' }
  let seenQuery: Record<string, string>[] = []
  const proxies = ['HTTP_PROXY', 'HTTPS_PROXY', 'http_proxy', 'https_proxy', 'ALL_PROXY', 'all_proxy']
  const kept: Record<string, string | undefined> = {}
  beforeAll(() => {
    // a machine that reaches the network through a proxy would send the probe there
    for (const p of proxies) { kept[p] = process.env[p]; delete process.env[p] }
    server = Bun.serve({
      port: 0, tls: { cert: leaf.certPem, key: leaf.keyPem },
      fetch(req) { seen.push(`${req.method} ${new URL(req.url).pathname}`); seenQuery.push(Object.fromEntries(new URL(req.url).searchParams)); if (answer.status === 200 && answer.code === 'x') return new Response('<ListBucketResult></ListBucketResult>', { status: 200 }); return new Response(`<?xml version="1.0"?><Error><Code>${answer.code}</Code><Message>as asked</Message></Error>`, { status: answer.status, headers: { 'content-type': 'application/xml' } }) },
    })
  })
  afterAll(() => { server.stop(true); rmSync(dir, { recursive: true, force: true }); for (const p of proxies) { if (kept[p] === undefined) delete process.env[p]; else process.env[p] = kept[p] } })
  const ask = (more: Partial<Parameters<StoreProbe>[0]> = {}) => bunStoreProbe({ endpoint: `https://localhost:${server.port}`, region: 'us-east-1', bucket: 'peat-pageserver', prefix: 'pageserver', id: 'AKID', secret: 'SECRET', ...more })
  test('a store whose certificate its authority signed is reached with the authority given, and not without it', async () => {
    seen = []; seenQuery = []; answer = { status: 200, code: 'x' }
    expect(await ask({ ca: ca.certPem })).toEqual({ ok: true })
    // a list of at most one key under the piece's folder, as it is without an authority: a key that may list and delete is enough
    expect(seen).toEqual(['GET /peat-pageserver'])
    expect(seenQuery[0]).toMatchObject({ 'list-type': '2', 'max-keys': '1', prefix: 'pageserver', 'X-Amz-SignedHeaders': 'host' })
    answer = { status: 404, code: 'NoSuchKey' }
    const without = await ask()
    expect(without.ok).toBe(false)
    expect((without as any).refused).toBe(false)
  })
  test('a bucket that is not there and a key the store refuses are the store\'s own errors, as the check says them for any store', async () => {
    answer = { status: 404, code: 'NoSuchBucket' }
    expect(await ask({ ca: ca.certPem })).toMatchObject({ ok: false, refused: true, error: 'NoSuchBucket: as asked' })
    answer = { status: 403, code: 'InvalidAccessKeyId' }
    expect(await ask({ ca: ca.certPem })).toMatchObject({ ok: false, refused: true })
    answer = { status: 500, code: 'InternalError' }
    expect(await ask({ ca: ca.certPem })).toMatchObject({ ok: false, refused: false })
  })
  test('the key is never in what is said', async () => {
    answer = { status: 403, code: 'AccessDenied' }
    const a = await ask({ ca: ca.certPem, secret: 'as asked' })
    expect(JSON.stringify(a)).not.toContain('as asked')
  })
  test('the control layer\'s runtime, given the authority by NODE_EXTRA_CA_CERTS, reaches the store with its own S3 client', async () => {
    answer = { status: 200, code: 'x' }
    server.reload({ tls: { cert: leaf.certPem, key: leaf.keyPem }, fetch() { return new Response('<?xml version="1.0"?><ListBucketResult><Name>b</Name><KeyCount>0</KeyCount><MaxKeys>1</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>', { headers: { 'content-type': 'application/xml' } }) } })
    const caFile = join(dir, 'ca.crt')
    writeFileSync(caFile, ca.certPem)
    const script = `import { S3Client } from 'bun'; const c = new S3Client({ accessKeyId: 'a', secretAccessKey: 'b', endpoint: 'https://localhost:${server.port}', region: 'r', bucket: 'b' }); try { await c.list({ maxKeys: 1 }); console.log('listed') } catch (e) { console.log('refused ' + (e.code ?? e.message)) }`
    // not spawnSync: the server is this process's, and a blocked loop answers nothing
    const run = async (extra: Record<string, string>) => {
      const p = Bun.spawn([process.execPath, '-e', script], { env: { PATH: process.env['PATH'] ?? '', HOME: dir, ...extra }, cwd: dir, stdout: 'pipe', stderr: 'pipe' })
      return (await new Response(p.stdout).text()).trim()
    }
    expect(await run({ NODE_EXTRA_CA_CERTS: caFile })).toBe('listed')
    expect(await run({})).toContain('refused')
  }, 30_000)
  test('the address signed here is the one Bun signs, for the same request and moment', () => {
    const c = new S3Client({ accessKeyId: 'AKID', secretAccessKey: 'SECRET', endpoint: 'https://store.example:9000', region: 'us-east-1', bucket: 'peat-b' })
    const theirs = new URL(c.presign('folder/a key.txt', { method: 'GET', expiresIn: 60 }))
    const at = theirs.searchParams.get('X-Amz-Date')!
    const when = new Date(`${at.slice(0, 4)}-${at.slice(4, 6)}-${at.slice(6, 8)}T${at.slice(9, 11)}:${at.slice(11, 13)}:${at.slice(13, 15)}Z`)
    const mine = new URL(presignedRead({ endpoint: 'https://store.example:9000', region: 'us-east-1', id: 'AKID', secret: 'SECRET' }, '/peat-b/folder/a key.txt', {}, when))
    expect(mine.pathname).toBe(theirs.pathname)
    expect(mine.searchParams.get('X-Amz-Signature')).toBe(theirs.searchParams.get('X-Amz-Signature'))
    // a list names its own query, which is signed with it
    const listed = new URL(presignedRead({ endpoint: 'https://store.example:9000', region: 'us-east-1', id: 'AKID', secret: 'SECRET' }, '/peat-b', { 'list-type': '2', 'max-keys': '1', prefix: 'a b/c' }, when))
    expect(listed.searchParams.get('prefix')).toBe('a b/c')
    expect(listed.searchParams.get('X-Amz-Signature')).not.toBe(mine.searchParams.get('X-Amz-Signature'))
  })
  test('a certificate that is not trusted says what to do about it, with or without an authority named', async () => {
    const r = resolved({ endpoint: 'https://store.example.com' })
    const creds = new Map([['peat-store', { id: 'a', secret: 'b' }]])
    const untrusted: StoreProbe = async () => ({ ok: false, refused: false, error: 'UNABLE_TO_VERIFY_LEAF_SIGNATURE: an unexpected error has occurred' })
    const a = await storeProblems(r, creds, untrusted)
    expect(a.unanswered[0]).toContain('put the authority\'s certificate in a ConfigMap in peat and name it in objectStore.ca')
    expect(a.unanswered[0]).not.toContain('is not the authority of this certificate')
    expect((await storeProblems(r, creds, untrusted, 'PEM')).unanswered[0]).toContain('(the one named is not the authority of this certificate)')
    const slow: StoreProbe = async () => ({ ok: false, refused: false, error: 'Timeout: no answer in 10 s' })
    expect((await storeProblems(r, creds, slow)).unanswered[0]).not.toContain('objectStore.ca')
  })
  test('the WAL trim\'s own key is asked for against the safekeepers\' bucket, and a key it shares with them is asked once', async () => {
    const asked: string[] = []
    const probeAll: StoreProbe = async (p) => { asked.push(`${p.bucket}:${p.id}`); return { ok: true } }
    const creds = new Map([['peat-store', { id: 'a', secret: 'b' }], ['trim-key', { id: 't', secret: 'u' }]])
    await storeProblems(resolved({ walTrim: { credentialsSecret: 'trim-key' } }), creds, probeAll)
    expect(asked.sort()).toEqual(['peat-data:a', 'peat-data:t'])
    asked.length = 0
    await storeProblems(resolved(), creds, probeAll)
    expect(asked).toEqual(['peat-data:a'])
  })
  test('on a first install the check goes with the authority the ConfigMap holds', async () => {
    const r = resolved(CA)
    const got: unknown[] = []
    const probe: StoreProbe = async (p) => { got.push(p.ca); return { ok: true } }
    const creds = new Map([['peat-store', { id: 'a', secret: 'b' }]])
    await storeProblems(r, creds, probe, 'PEM')
    expect(got).toEqual(['PEM'])
  })
})

// ---- the platform stopped and started, pass by pass

const LABEL = { 'peat.zabaca.com/machine': 'true' }
const NOW = new Date('2026-12-14T09:00:00Z')
let k: FakeKube
let clock: Date
let unsettled: string[]
let probeAnswers: Record<string, { ok: true } | { ok: false; refused: boolean; error: string }>
const probed: string[] = []
const storage: Storage = {
  problems: async () => [...unsettled],
  node: async () => ({ availability: 'Active', scheduling: 'Active' }),
  drain: async () => {}, drained: async () => ({ done: true, why: '' }), fill: async () => {}, filled: async () => ({ done: true, why: '' }),
}
const probe: StoreProbe = async (p) => { probed.push(`${p.endpoint} ${p.bucket}`); return probeAnswers[p.bucket] ?? { ok: true } }
const platform = (more: Record<string, unknown> = {}, store: Record<string, unknown> = {}) => ({
  apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Platform', metadata: { name: 'peat' },
  spec: { release: 'release-a', objectStore: { endpoint: 'https://s3.example.com', bucket: 'b', credentialsSecret: 's', ...store }, upgrades: { checkTimeout: '1m' }, ...more },
})
const platformObject = () => k.get('peat.zabaca.com/v1alpha1', 'platforms', null, 'peat')
const statusOf = () => platformObject().status
const respec = (more: Record<string, unknown> = {}, store: Record<string, unknown> = {}) => { const o = platformObject(); o.spec = platform(more, store).spec; o.metadata.generation = (o.metadata.generation ?? 1) + 1 }
/** The cluster's controllers, played here: every workload rolled out on its template, each pod made from it or ended with its replicas. */
const cluster = async () => {
  for (const o of [...k.all('deployments'), ...k.all('statefulsets')]) {
    const want = o.spec.replicas ?? 1
    o.status = { readyReplicas: want, updatedReplicas: want, replicas: want, observedGeneration: o.metadata.generation ?? 1 }
    const ns = o.metadata.namespace as string
    const labels = (o.spec.template?.metadata?.labels ?? {}) as Record<string, string>
    const mine = k.all('pods').filter((p) => p.metadata.namespace === ns && p.metadata.labels?.['sim-owner'] === o.metadata.name)
    for (let i = mine.length; i < want; i++) k.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: `${o.metadata.name}-${i}`, namespace: ns, labels: { ...labels, 'sim-owner': o.metadata.name } }, spec: { nodeName: o.spec.template?.spec?.nodeSelector?.['kubernetes.io/hostname'] ?? 'machine-1' } })
    for (const p of mine.slice(want)) await k.request('DELETE', `/api/v1/namespaces/${ns}/pods/${p.metadata.name}`)
  }
}
const pass = async () => { const r = await reconcile(k, { storage: () => storage, storeProbe: probe, now: () => clock }); await cluster(); clock = new Date(clock.getTime() + 10_000); return r }
const appPods = (ns: string, app: string) => k.all('pods').filter((p) => p.metadata.namespace === ns && p.metadata.labels?.app === app).length
const pods = () => ({ gateways: appPods('peat-gateway', 'peat-gateway'), control: appPods('peat', 'peat-control'), computes: appPods('peat-compute', 'peat-compute'), controller: appPods('peat', 'storage-controller') + appPods('peat', 'storage-broker'), pageservers: appPods('peat', 'pageserver'), keepers: appPods('peat', 'safekeeper') })
const keeper = (id: number) => k.get('apps/v1', 'statefulsets', 'peat', `safekeeper-w${id}`)
const pageserverScript = (id = 1) => String(k.get('apps/v1', 'statefulsets', 'peat', `pageserver-w${id}`).spec.template.spec.initContainers.find((c: any) => c.name === 'config').args[0])
const replicas = (kind: string, ns: string, name: string) => k.get('apps/v1', kind, ns, name).spec.replicas

beforeEach(async () => {
  k = new FakeKube()
  for (const n of MACHINES) k.put({ apiVersion: 'v1', kind: 'Node', metadata: { name: n, labels: LABEL } })
  k.put(storeSecret('s'))
  k.put(storeSecret('s2'))
  clock = new Date(NOW)
  unsettled = []
  probeAnswers = {}
  probed.length = 0
  k.put(platform())
  await pass()
  // the safekeepers are the control layer's: made here as it makes them, on the store as it is
  for (const [i, m] of MACHINES.entries()) {
    k.put(safekeeperStatefulSet({
      id: i + 1, node: m, image: 'ghcr.io/zabaca/peat/storage:release-a', namespace: 'peat', controlUrl: 'http://peat-control.peat.svc:8080',
      remote: { endpoint: 'https://s3.example.com', bucket: 'b', region: 'us-east-1', prefix: 'safekeeper', uploads: { concurrency: 4 } }, secrets: { store: 's', auth: 'peat-auth-public', tokens: 'peat-safekeeper-tokens' },
      placement: { nodeSelector: LABEL, tolerations: [] }, volumeRoot: '/var/lib/peat/safekeeper', walBackupParallelJobs: 2,
      resources: { requests: { cpu: '100m', memory: '128Mi' }, limits: { memory: '512Mi' } }, labels: { 'peat-sk': 'true' },
    }))
  }
  // a database that is awake, with its compute
  k.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Database', metadata: { name: 'orders', namespace: 'shop' }, spec: {}, status: { phase: 'Ready', awake: true } })
  k.put({ apiVersion: 'apps/v1', kind: 'Deployment', metadata: { name: 'compute-orders', namespace: 'peat-compute' }, spec: { replicas: 1, template: { metadata: { labels: { app: 'peat-compute', compute: 'orders' } }, spec: { containers: [{ name: 'compute', image: 'x' }] } } } })
  await cluster()
  await pass()
  expect(statusOf()).toMatchObject({ phase: 'Ready' })
  probed.length = 0
})

/** Passes until the phase is the one wanted (at most `n`), the phases it went through written down. */
const until = async (phase: string, n = 40) => {
  const seen: string[] = []
  for (let i = 0; i < n; i++) {
    await pass()
    const s = statusOf().stop?.phase ?? ''
    if (s && seen.at(-1) !== s) seen.push(s)
    if (statusOf().phase === phase) break
  }
  return seen
}

describe('a stop', () => {
  test('every piece that writes to the store ends in order, each only once the one before it is gone: the door, the control layer, the computes, the controller, the pageservers, the keepers', async () => {
    expect(pods()).toEqual({ gateways: 2, control: 2, computes: 1, controller: 2, pageservers: 2, keepers: 3 })
    respec({ stopped: true })
    // the pass at which each kind of pod is first found gone
    const gone: Record<string, number> = {}
    const phases: string[] = []
    for (let i = 1; i <= 40 && statusOf().phase !== 'Stopped'; i++) {
      await pass()
      const now = pods()
      for (const [what, n] of Object.entries(now)) if (n === 0 && gone[what] === undefined) gone[what] = i
      // at no moment is a piece gone while one that ends before it still runs
      const order = ['gateways', 'control', 'computes', 'controller', 'pageservers', 'keepers'] as const
      for (let a = 0; a < order.length; a++) for (let b = 0; b < a; b++) if (now[order[a]!] === 0 && now[order[b]!] > 0) throw new Error(`pass ${i}: ${order[a]} is gone while ${order[b]} runs: ${JSON.stringify(now)}`)
      const s = statusOf().stop?.phase
      if (s && phases.at(-1) !== s) phases.push(s)
    }
    // (the computes' phase is passed in the pass that asks them to end when no pod of one lingers, as here)
    expect(phases).toEqual(['door', 'control', 'controller', 'pageservers', 'keepers', 'stopped'])
    expect(statusOf()).toMatchObject({ phase: 'Stopped', stop: { phase: 'stopped' } })
    expect(Object.keys(gone)).toHaveLength(6)
    expect(pods()).toEqual({ gateways: 0, control: 0, computes: 0, controller: 0, pageservers: 0, keepers: 0 })
    // what ended stays ended, and each database reads asleep (its compute is gone)
    expect(replicas('Deployment'.toLowerCase() + 's', 'peat-compute', 'compute-orders')).toBe(0)
    expect(k.get('peat.zabaca.com/v1alpha1', 'databases', 'shop', 'orders').status.awake).toBe(false)
    expect([1, 2, 3].map((i) => keeper(i).spec.replicas)).toEqual([0, 0, 0])
    expect(statusOf().stop.stoppedAt).toBeDefined()
  })
  test('the platform is Stopped, with its pieces made and ready to start: nothing of it is deleted, and a pass over it changes nothing', async () => {
    respec({ stopped: true })
    await until('Stopped')
    const snapshot = () => JSON.stringify([...k.objects.entries()].filter(([key]) => !key.includes('|events|')).map(([key, o]: [string, any]) => [key, { ...o, metadata: { ...o.metadata, resourceVersion: undefined, generation: undefined } }]), (key, v) => (key === 'lastTransitionTime' || key === 'since' || key === 'observedGeneration' ? undefined : v))
    const before = snapshot()
    await pass(); await pass()
    expect(snapshot()).toBe(before)
    for (const [kind, ns, name] of [['deployments', 'peat', 'storage-controller'], ['deployments', 'peat', 'peat-control'], ['statefulsets', 'peat', 'pageserver-w1'], ['deployments', 'peat-gateway', 'peat-gateway']] as const) expect(k.get('apps/v1', kind, ns, name)).toBeDefined()
  })
  test('a stop waits while an upgrade runs, and says so: nothing of the platform is ended', async () => {
    respec({ release: 'release-b' })
    await pass(); await pass()
    expect(statusOf().phase).toBe('Upgrading')
    respec({ release: 'release-b', stopped: true })
    await pass(); await pass()
    expect(statusOf().stop).toBeUndefined()
    expect(statusOf().message).toContain('stopped is true and waits')
    expect(pods().gateways).toBe(2)
    expect(replicas('deployments', 'peat-gateway', 'peat-gateway')).toBe(2)
  })
  test('a release changed while it is stopped starts no upgrade: the pieces are as they were, and the upgrade is the start\'s to make', async () => {
    respec({ stopped: true })
    await until('Stopped')
    respec({ release: 'release-c', stopped: true })
    await pass(); await pass()
    expect(statusOf()).toMatchObject({ phase: 'Stopped', release: 'release-a' })
    expect(statusOf().upgrade?.step).toBeUndefined()
    expect(pods()).toEqual({ gateways: 0, control: 0, computes: 0, controller: 0, pageservers: 0, keepers: 0 })
  })
  test('a stop that is asked for again while it starts ends the pieces again in the same order (the door is shut already)', async () => {
    respec({ stopped: true })
    await until('Stopped')
    unsettled = ['a shard is not attached yet']
    respec({ stopped: false })
    await pass()
    expect(statusOf()).toMatchObject({ phase: 'Starting', stop: { phase: 'starting' } })
    respec({ stopped: true })
    expect(await until('Stopped')).toEqual(['control', 'controller', 'pageservers', 'keepers', 'stopped'])
  })
})

describe('a start', () => {
  test('every piece starts at once, and the gateways open only when the storage is settled', async () => {
    respec({ stopped: true })
    await until('Stopped')
    unsettled = ['node 1 is not Active']
    respec({ stopped: false })
    await pass()
    expect(statusOf()).toMatchObject({ phase: 'Starting' })
    expect(pods()).toMatchObject({ control: 2, controller: 2, pageservers: 2, keepers: 3, gateways: 0, computes: 0 })
    await pass(); await pass()
    expect(statusOf().message).toContain('the storage is not settled yet: node 1 is not Active')
    expect(pods().gateways).toBe(0)
    unsettled = []
    await until('Ready')
    expect(statusOf()).toMatchObject({ phase: 'Ready' })
    expect(statusOf().stop).toBeUndefined()
    expect(pods().gateways).toBe(2)
    // the databases are as they were left: asleep, to wake on their first connection
    expect(k.get('peat.zabaca.com/v1alpha1', 'databases', 'shop', 'orders').status.awake).toBe(false)
  })
})

describe('a start with a machine of the control layer lost (control.outside)', () => {
  const control = () => k.get('apps/v1', 'deployments', 'peat', 'peat-control')
  /**
   * The cluster as `pass` leaves it, except that the control layer's pod for the lost machine is Pending: `ready` of its pods are ready, and of
   * those `acting` carry the label the acting pod puts on itself (the first ones; the sim's pods carry no condition of their own).
   */
  const passWith = async (ready: number, acting = ready) => {
    const r = await pass()
    control().status = { ...control().status, readyReplicas: Math.min(ready, control().spec.replicas ?? 1) }
    k.all('pods').filter((p) => p.metadata.namespace === 'peat' && p.metadata.labels?.app === 'peat-control').forEach((p, i) => {
      p.status = { conditions: [{ type: 'Ready', status: i < ready ? 'True' : 'False' }] }
      const labels = { ...p.metadata.labels }
      delete labels['peat.zabaca.com/acting']
      p.metadata.labels = i < acting ? { ...labels, 'peat.zabaca.com/acting': 'true' } : labels
    })
    return r
  }
  const OUTSIDE = { control: { outside: { machines: ['cp-1', 'vm-1'] } } }
  const stopThenStart = async () => {
    respec({ stopped: true, ...OUTSIDE })
    await until('Stopped')
    respec({ stopped: false, ...OUTSIDE })
  }
  beforeEach(async () => {
    for (const n of ['cp-1', 'vm-1']) k.put({ apiVersion: 'v1', kind: 'Node', metadata: { name: n, labels: {} } })
    respec(OUTSIDE)
    await until('Ready')
    expect(statusOf()).toMatchObject({ phase: 'Ready' })
  })
  test('the start ends at one ready control layer pod: the gateways open, and the status says the other pod is not ready', async () => {
    await stopThenStart()
    for (let i = 0; i < 12; i++) await passWith(1)
    expect(statusOf().stop).toBeUndefined()
    expect(replicas('deployments', 'peat-gateway', 'peat-gateway')).toBe(2)
    // not Ready: a pod is still waiting for its machine, and the status says which
    expect(statusOf()).toMatchObject({ phase: 'Installing' })
    expect(statusOf().message).toContain('peat-control (1 of 2 ready)')
  })
  test('a ready pod that does not carry the acting label does not end it: the gateways wait for the pod the Service sends calls to, and open when it is labelled', async () => {
    await stopThenStart()
    for (let i = 0; i < 12; i++) await passWith(1, 0)
    expect(statusOf()).toMatchObject({ phase: 'Starting' })
    expect(statusOf().message).toContain('peat-control (no ready pod carries the label peat.zabaca.com/acting yet (1 of 2 ready))')
    expect(replicas('deployments', 'peat-gateway', 'peat-gateway')).toBe(0)
    for (let i = 0; i < 6; i++) await passWith(1, 1)
    expect(replicas('deployments', 'peat-gateway', 'peat-gateway')).toBe(2)
  })
  test('a labelled pod that is not ready, or that is going, does not end it either', async () => {
    await stopThenStart()
    for (let i = 0; i < 12; i++) await passWith(0, 1)
    expect(statusOf()).toMatchObject({ phase: 'Starting' })
    expect(replicas('deployments', 'peat-gateway', 'peat-gateway')).toBe(0)
    for (let i = 0; i < 3; i++) await passWith(1, 1)
    expect(replicas('deployments', 'peat-gateway', 'peat-gateway')).toBe(2)
    // stopped and started again, the one labelled pod now going
    respec({ stopped: true, ...OUTSIDE }); await until('Stopped')
    respec({ stopped: false, ...OUTSIDE })
    for (let i = 0; i < 12; i++) { await passWith(1, 1); for (const p of k.all('pods').filter((x) => x.metadata.labels?.app === 'peat-control' && x.metadata.labels['peat.zabaca.com/acting'])) p.metadata.deletionTimestamp = '2026-12-14T00:00:00Z' }
    expect(replicas('deployments', 'peat-gateway', 'peat-gateway')).toBe(0)
  })
  test('with no control layer pod ready the start still waits: the gateways stay closed', async () => {
    await stopThenStart()
    for (let i = 0; i < 12; i++) await passWith(0)
    expect(statusOf()).toMatchObject({ phase: 'Starting' })
    expect(statusOf().message).toContain('peat-control (no ready pod carries the label peat.zabaca.com/acting yet (0 of 2 ready))')
    expect(replicas('deployments', 'peat-gateway', 'peat-gateway')).toBe(0)
    // and a pod that is ready releases it
    for (let i = 0; i < 6; i++) await passWith(1)
    expect(replicas('deployments', 'peat-gateway', 'peat-gateway')).toBe(2)
  })
  test('on the platform\'s own machines (no control.outside) every pod is wanted, as before: one ready of two holds the gateways closed', async () => {
    respec({ stopped: true }); await until('Stopped')
    respec({ stopped: false })
    for (let i = 0; i < 12; i++) await passWith(1)
    expect(statusOf()).toMatchObject({ phase: 'Starting' })
    expect(statusOf().message).toContain('peat-control (1 of 2 ready)')
    expect(replicas('deployments', 'peat-gateway', 'peat-gateway')).toBe(0)
  })
})

describe('a change of the store', () => {
  const NEW = { endpoint: 'http://rustfs.store.svc:9000', bucket: 'nb', credentialsSecret: 's2' }
  test('is not applied while the platform runs: the pieces keep the store they have, and the status says why', async () => {
    const before = JSON.stringify(statusOf().store)
    expect(statusOf().store).toMatchObject({ endpoint: 'https://s3.example.com', bucket: 'b', credentialsSecret: 's' })
    respec({}, NEW)
    for (let i = 0; i < 4; i++) await pass()
    expect(statusOf().phase).toBe('Ready')
    expect(statusOf().message).toContain('the store in the Platform (http://rustfs.store.svc:9000) is not applied')
    expect(statusOf().message).toContain('keeps running on the store it has (https://s3.example.com)')
    expect(JSON.stringify(statusOf().store)).toBe(before)
    expect(pageserverScript()).toContain("endpoint='https://s3.example.com', bucket_name='b'")
    expect(pageserverScript()).not.toContain('rustfs')
    expect(JSON.stringify(k.get('apps/v1', 'deployments', 'peat', 'peat-control').spec)).not.toContain('rustfs')
    expect(keeper(1).spec.template.spec.containers[0].args[0]).not.toContain('rustfs')
    expect(probed).toEqual([])
  })
  test('is applied while stopped, and read by no piece until it starts; the keepers are given it as they start, every piece starts on it, and it is recorded when the platform is up', async () => {
    respec({ stopped: true }, NEW)
    await until('Stopped')
    // the store changed in the same request as the stop: the stop was carried out on the store the pieces had
    expect(statusOf().store.endpoint).toBe('https://s3.example.com')
    expect(statusOf().message).not.toContain('is not applied')
    await pass()
    // stopped: the pieces are made on the new store, with no replica; the keepers are the control layer's and are changed as they start
    expect(pageserverScript()).toContain("endpoint='http://rustfs.store.svc:9000', bucket_name='nb'")
    expect(keeper(1).spec.template.spec.containers[0].args[0]).not.toContain('rustfs')
    expect(replicas('statefulsets', 'peat', 'pageserver-w1')).toBe(0)
    respec({ stopped: false }, NEW)
    await pass()
    expect(statusOf()).toMatchObject({ phase: 'Starting' })
    // each bucket of the store was asked for, with the endpoint it is on now
    expect(probed).toEqual(['http://rustfs.store.svc:9000 nb'])
    for (const id of [1, 2, 3]) {
      const sts = keeper(id)
      expect(sts.spec.replicas).toBe(1)
      const c = sts.spec.template.spec.containers[0]
      expect(c.args[0]).toContain("endpoint='http://rustfs.store.svc:9000', bucket_name='nb'")
      expect(c.args[0]).toContain("prefix_in_bucket='safekeeper'")
      expect(JSON.stringify(c.env)).toContain('"s2"')
      // what the store does not reach is as it was
      expect(sts.spec.template.spec.nodeSelector['kubernetes.io/hostname']).toBe(MACHINES[id - 1])
      expect(c.image).toBe('ghcr.io/zabaca/peat/storage:release-a')
      expect(sts.metadata.labels['peat-sk']).toBe('true')
      expect(c.resources).toEqual({ requests: { cpu: '100m', memory: '128Mi' }, limits: { memory: '512Mi' } })
    }
    expect(pageserverScript()).toContain("endpoint='http://rustfs.store.svc:9000', bucket_name='nb'")
    expect(envOf(k.get('apps/v1', 'deployments', 'peat', 'peat-control').spec.template.spec.containers[0])['S3_ENDPOINT']).toBe('http://rustfs.store.svc:9000')
    // the store the pieces started on is recorded before the first of them starts
    expect(statusOf().store).toMatchObject({ endpoint: 'http://rustfs.store.svc:9000', bucket: 'nb', credentialsSecret: 's2' })
    // and the platform is up on it
    await until('Ready')
    expect(statusOf().store).toMatchObject({ endpoint: 'http://rustfs.store.svc:9000', bucket: 'nb', credentialsSecret: 's2' })
    expect(statusOf().stop).toBeUndefined()
    expect(statusOf().message).not.toContain('is not applied')
    // and a change after that is refused again
    respec({}, { ...NEW, bucket: 'third' })
    await pass()
    expect(statusOf().message).toContain('is not applied')
  })
  test('a start on a store that refuses a bucket does not happen: the platform stays Stopped with the store\'s own error, and starts when it answers', async () => {
    respec({ stopped: true }, NEW)
    await until('Stopped')
    probeAnswers['nb'] = { ok: false, refused: true, error: 'NoSuchBucket: the specified bucket does not exist' }
    respec({ stopped: false }, NEW)
    for (let i = 0; i < 3; i++) await pass()
    expect(statusOf()).toMatchObject({ phase: 'Stopped', stop: { phase: 'stopped' } })
    expect(statusOf().message).toContain('NoSuchBucket: the specified bucket does not exist')
    expect(pods()).toEqual({ gateways: 0, control: 0, computes: 0, controller: 0, pageservers: 0, keepers: 0 })
    expect(keeper(1).spec.replicas).toBe(0)
    expect(keeper(1).spec.template.spec.containers[0].args[0]).not.toContain('rustfs')
    delete probeAnswers['nb']
    await until('Ready')
    expect(statusOf().store.bucket).toBe('nb')
  })
  test('a store that does not answer at all is no better: the start waits for it', async () => {
    respec({ stopped: true }, NEW)
    await until('Stopped')
    probeAnswers['nb'] = { ok: false, refused: false, error: 'Timeout: no answer in 10 s' }
    respec({ stopped: false }, NEW)
    await pass()
    expect(statusOf()).toMatchObject({ phase: 'Stopped' })
    expect(statusOf().message).toContain('Timeout')
  })
  test('a start with the store as it was asks the store nothing', async () => {
    respec({ stopped: true })
    await until('Stopped')
    respec({ stopped: false })
    await until('Ready')
    expect(probed).toEqual([])
  })
})

describe('a stop and a start that cross', () => {
  const NEW = { endpoint: 'http://rustfs.store.svc:9000', bucket: 'nb', credentialsSecret: 's2' }
  const ctl = () => JSON.stringify(k.get('apps/v1', 'deployments', 'peat', 'storage-controller').spec.template.spec.containers[0].command)
  const onStore = () => ({
    controller: ctl().includes('rustfs') ? 'new' : 'old',
    pageserver: pageserverScript().includes('rustfs') ? 'new' : 'old',
    control: JSON.stringify(k.get('apps/v1', 'deployments', 'peat', 'peat-control').spec.template.spec.containers[0].env).includes('rustfs') ? 'new' : 'old',
    keepers: [1, 2, 3].map((i) => (keeper(i).spec.template.spec.containers[0].args[0].includes('rustfs') ? 'new' : 'old')),
  })
  test('a stop asked while a start on a new store is under way keeps every piece on the store it started on, through to Stopped', async () => {
    respec({ stopped: true }, NEW)
    await until('Stopped')
    unsettled = ['a shard is not attached yet']
    respec({ stopped: false }, NEW)
    await pass()
    expect(statusOf()).toMatchObject({ phase: 'Starting', store: { endpoint: NEW.endpoint } })
    respec({ stopped: true }, NEW)
    const seen = new Set<string>()
    for (let i = 0; i < 12 && statusOf().phase !== 'Stopped'; i++) {
      await pass()
      if (i === 0) k.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: 'peat-control-slow', namespace: 'peat', labels: { app: 'peat-control' } }, spec: { nodeName: 'machine-1' } })
      if (i === 2) await k.request('DELETE', '/api/v1/namespaces/peat/pods/peat-control-slow')
      const o = onStore()
      seen.add(JSON.stringify(o))
      expect(statusOf().store.endpoint).toBe(NEW.endpoint)
    }
    expect(statusOf().phase).toBe('Stopped')
    expect([...seen]).toEqual([JSON.stringify({ controller: 'new', pageserver: 'new', control: 'new', keepers: ['new', 'new', 'new'] })])
  })
  test('a stop asked with a store change and called off before Stopped starts on the store it had, and the change stays held', async () => {
    respec({ stopped: true }, NEW)
    await pass()
    // the control layer slow to end: the stop sits at the control phase
    k.put({ apiVersion: 'v1', kind: 'Pod', metadata: { name: 'peat-control-slow', namespace: 'peat', labels: { app: 'peat-control' } }, spec: { nodeName: 'machine-1' } })
    await pass()
    expect(statusOf().stop.phase).toBe('control')
    await k.request('DELETE', '/api/v1/namespaces/peat/pods/peat-control-slow')
    respec({ stopped: false }, NEW)
    for (let i = 0; i < 10; i++) {
      await pass()
      expect(onStore()).toEqual({ controller: 'old', pageserver: 'old', control: 'old', keepers: ['old', 'old', 'old'] })
      expect(statusOf().store.endpoint).toBe('https://s3.example.com')
      if (statusOf().phase === 'Ready') break
    }
    expect(statusOf().phase).toBe('Ready')
    expect(statusOf().stop).toBeUndefined()
    expect(statusOf().message).toContain('is not applied')
    expect(probed).toEqual([])
    // the held change is applied by a stop that is carried through
    respec({ stopped: true }, NEW)
    await until('Stopped')
    respec({ stopped: false }, NEW)
    await until('Ready')
    expect(onStore()).toEqual({ controller: 'new', pageserver: 'new', control: 'new', keepers: ['new', 'new', 'new'] })
    expect(statusOf().store.endpoint).toBe(NEW.endpoint)
  })
  test('a keeper that already has the settings, with the defaults the API server fills in, is not written again by a start', async () => {
    respec({ stopped: true }, NEW)
    await until('Stopped')
    respec({ stopped: false }, NEW)
    const writes: string[] = []
    const real = k.request.bind(k)
    k.request = async (method: string, path: string, body?: unknown, contentType?: string) => { if (method === 'PUT' && path.includes('/statefulsets/safekeeper-')) writes.push(path); return real(method, path, body, contentType) }
    await pass()
    expect(writes).toHaveLength(3)
    // the API server fills in a default the start did not set
    for (const i of [1, 2, 3]) for (const v of keeper(i).spec.template.spec.volumes) if (v.secret || v.configMap) v.secret ? (v.secret.defaultMode = 420) : (v.configMap.defaultMode = 420)
    unsettled = ['a shard is not attached yet']
    writes.length = 0
    await pass(); await pass()
    expect(writes).toEqual([])
  })
  test('the start is written down before a keeper is touched: a pass that fails at the first keeper leaves the platform starting on the new store, not stopped', async () => {
    respec({ stopped: true }, NEW)
    await until('Stopped')
    respec({ stopped: false }, NEW)
    const real = k.request.bind(k)
    let failed = 0
    k.request = async (method: string, path: string, body?: unknown, contentType?: string) => {
      if (method === 'PUT' && path.includes('/statefulsets/safekeeper-') && failed < 1) { failed++; throw new Error('the API server went away') }
      return real(method, path, body, contentType)
    }
    await pass().catch(() => {})
    expect(failed).toBe(1)
    expect(statusOf()).toMatchObject({ stop: { phase: 'starting' }, store: { endpoint: NEW.endpoint } })
    await until('Ready')
    expect(onStore().keepers).toEqual(['new', 'new', 'new'])
  })
})

describe('a platform that ran before the store was recorded', () => {
  test('records the store it has on its first pass and refuses nothing it cannot tell has changed', async () => {
    // the status a platform has from an operator that did not record the store, whatever the Platform says now
    const o = platformObject()
    delete o.status.store
    delete o.status.stop
    respec({}, { endpoint: 'http://rustfs.store.svc:9000', bucket: 'nb', credentialsSecret: 's2' })
    await pass()
    expect(statusOf().store).toMatchObject({ endpoint: 'http://rustfs.store.svc:9000', bucket: 'nb' })
    expect(statusOf().message).not.toContain('is not applied')
  })
})

describe('the authority\'s ConfigMap', () => {
  test('a Platform that names one that is not there fails with the command that makes it; with it there the install goes on, and the bucket check is made with it', async () => {
    k = new FakeKube()
    for (const n of MACHINES) k.put({ apiVersion: 'v1', kind: 'Node', metadata: { name: n, labels: LABEL } })
    k.put(storeSecret('s'))
    k.put(platform({}, { ca: { configMap: 'store-ca' } }))
    const r = await reconcile(k, { storage: () => storage, storeProbe: probe, now: () => clock })
    expect(r.phase).toBe('Failed')
    expect(r.message).toContain('objectStore.ca: the ConfigMap peat/store-ca is missing: make it with kubectl -n peat create configmap store-ca --from-file=ca.crt=')
    k.put({ apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: 'store-ca', namespace: 'peat' }, data: { 'ca.crt': 'not a certificate' } })
    expect((await reconcile(k, { storage: () => storage, storeProbe: probe, now: () => clock })).message).toContain('has no certificate (PEM) in its entry ca.crt')
    const pem = newCa().certPem
    k.put({ apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: 'store-ca', namespace: 'peat' }, data: { 'ca.crt': pem } })
    const seenCa: unknown[] = []
    const r3 = await reconcile(k, { storage: () => storage, storeProbe: async (p) => { seenCa.push(p.ca); return { ok: true } }, now: () => clock })
    expect(r3.phase).toBe('Installing')
    expect(seenCa).toEqual([pem])
    expect(JSON.stringify(k.get('apps/v1', 'statefulsets', 'peat', 'pageserver-w1').spec)).toContain('store-ca')
  })
})
