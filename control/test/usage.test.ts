import { autoscaleOf, growNow, mi, scaledRequest, scaleStep, watcherScript } from '../src/usage'
import { desiredMemory, liveResize, resizeMissing, resizeNote, resizePatch } from '../src/usage'
import { expect, test } from 'bun:test'
import { quantityBytes, usageLines } from '../src/usage'
import { appliedLimit, CACHE_FOLLOWS_MARK, cacheFollowStep, cacheInUseMb, confMb, withConfMb } from '../src/usage'

const pod = (compute: string, memory: string | undefined, more: any = {}) => ({
  metadata: { name: `compute-${compute}-x`, labels: { app: 'peat-compute', compute }, ...(more.deleting ? { deletionTimestamp: '2026-12-01T00:00:00Z' } : {}) },
  spec: { containers: [{ name: 'compute', resources: { requests: { memory: '256Mi' }, ...(memory ? { limits: { memory } } : {}) } }] },
  status: { phase: more.phase ?? 'Running' },
})

test('a memory quantity is read in bytes', () => {
  expect(quantityBytes('1Gi')).toBe(2 ** 30)
  expect(quantityBytes('512Mi')).toBe(512 * 2 ** 20)
  expect(quantityBytes('2G')).toBe(2e9)
  expect(quantityBytes('1.5Gi')).toBe(1.5 * 2 ** 30)
  expect(quantityBytes('1048576')).toBe(1048576)
  expect(quantityBytes('lots')).toBeUndefined()
  expect(quantityBytes(undefined)).toBeUndefined()
})

test('each running compute is its database awake, with the memory it may use', () => {
  expect(usageLines([pod('orders', '4Gi'), pod('shop', '1Gi')])).toEqual([
    'peat_database_awake{database="orders"} 1',
    'peat_database_awake{database="shop"} 1',
    `peat_database_compute_memory_bytes{database="orders"} ${4 * 2 ** 30}`,
    `peat_database_compute_memory_bytes{database="shop"} ${2 ** 30}`,
  ])
})

test('a database asleep has no series; a pod starting or on its way out does not count', () => {
  expect(usageLines([])).toEqual([])
  expect(usageLines([pod('orders', '1Gi', { phase: 'Pending' }), pod('shop', '1Gi', { deleting: true })])).toEqual([])
})

test('a compute being replaced counts once, and one without a limit counts its request', () => {
  expect(usageLines([pod('orders', '1Gi'), pod('orders', '2Gi')])).toEqual(['peat_database_awake{database="orders"} 1', `peat_database_compute_memory_bytes{database="orders"} ${2 * 2 ** 30}`])
  expect(usageLines([pod('orders', undefined)])[1]).toBe(`peat_database_compute_memory_bytes{database="orders"} ${256 * 2 ** 20}`)
})

test('a compute is started with the local cache at its database\'s own most, on a volume of its own, and without either when the Platform turns the cache off', async () => {
  const { readFileSync } = await import('node:fs')
  const { join } = await import('node:path')
  const src = (f: string) => readFileSync(join(import.meta.dir, '../src/control', f), 'utf8')
  const compute = src('compute.ts')
  // the largest is the database's own most (steps.ts: cacheCeilingMb); the size in use is the memory the compute starts with, never past it
  expect(compute).toContain("if (start.cacheMb > 0) conf.push(CACHE_FOLLOWS_MARK, `neon.max_file_cache_size=${start.cacheMb}MB`, `neon.file_cache_size_limit=${cacheInUseMb(quantityBytes(start.memoryLimit) ?? 0, start.cacheMb)}MB`, `neon.file_cache_path='${CACHE_DIR}/file.cache'`)")
  // the file's volume and its mount are there exactly when the lines are, and the scratch directory keeps its own limit
  expect(compute).toContain("...(cacheMb > 0 ? [{ name: 'cache', mountPath: CACHE_DIR }] : [])")
  expect(compute).toContain("...(cacheMb > 0 ? [{ name: 'cache', emptyDir: { sizeLimit: `${cacheVolumeMi(cacheMb)}Mi` } }] : [])")
  expect(compute).toContain("{ name: 'pgdata', emptyDir: { sizeLimit: `${dataVolumeMi(PGDATA_LIMIT)}Mi` } }")
  expect(src('config.ts')).toContain("cacheRuleOf(quantityBytes(process.env['COMPUTE_CACHE']), quantityBytes(process.env['COMPUTE_CACHE_MAX']))")
  // a start hands the Deployment the current template whole, so a database made before a setting changed gets the volume its new spec names
  const database = src('database.ts')
  expect(database).toContain("if (dep.status === 200 && dep.json.spec.replicas === 0) {")
  // and the spec is written new only for a pod made from the new template
  expect(database).toContain("if (dep.status === 200 && dep.json.spec.replicas !== 0) await refreshSpec(d)\n  else await writeSpec(d, startOf(size))")
  // and for the memory and buffer it is written for, the template is made from the same reading
  expect(database).toContain("const size = await sizeFor(d, { maxStep: opts.maxStep })\n  if (dep.status === 200")
  expect(database).toContain("template: computePodTemplate(d, size, opts.moveTarget) },")
  expect(database).toContain("const moveTarget = opts.moveTarget ?? dep.json.spec?.template?.metadata?.labels?.[MOVE_TARGET_LABEL] === 'target'")
  // and only while the Deployment is still at zero replicas: a slow start that finds another's compute up leaves its template alone
  expect(database).toContain("[{ op: 'test', path: '/spec/replicas', value: 0 }, { op: 'replace', path: '/spec/template', value: computePodTemplate(d, size, moveTarget) }, { op: 'replace', path: '/spec/replicas', value: 1 }]")
  // the step each new template was made in is written to the Database's status, never to its spec
  expect(database).toContain('await recordStep(d, size)')
})

test('the cache volume is a tripwire at twice the cache, not a bound the cache meets: at the old tenth over, a 1 GiB compute was evicted by the kubelet twice under a 2.8 and a 3.8 GB load', async () => {
  const { cacheVolumeMi } = await import('../src/usage')
  expect(cacheVolumeMi(1024)).toBe(2048)
  expect(cacheVolumeMi(256)).toBe(512)
  expect(cacheVolumeMi(8192)).toBe(16384)
  // never below what the old rule gave (the 1127 MiB the kubelet's eviction event named for 1024)
  for (const mb of [64, 256, 1024, 8192, 65536]) expect(cacheVolumeMi(mb)).toBeGreaterThanOrEqual(mb + Math.max(64, Math.ceil(mb / 10)))
})

test('the data volume holds the temporary files the Platform sets room for and the write-ahead log besides; the disk a compute asks for is its cache at its start and the log\'s share', async () => {
  const { dataVolumeMi, diskRequestMi, WAL_ROOM_MI } = await import('../src/usage')
  // the default 2 GiB of scratch was the whole volume, and the log shared it: a load of a few GB evicted the compute for it once
  expect(WAL_ROOM_MI).toBe(2048)
  expect(dataVolumeMi('2Gi')).toBe(4096)
  expect(dataVolumeMi('512Mi')).toBe(2560)
  expect(dataVolumeMi('1G')).toBe(954 + 2048) // a decimal quantity, rounded up to a whole MiB
  expect(dataVolumeMi(undefined)).toBe(4096)
  expect(diskRequestMi(1024)).toBe(2048)
  expect(diskRequestMi(0)).toBe(1024)
})

test('the cache, its bound, the scratch and a compute\'s memory take a quantity of bytes and nothing else', async () => {
  const { platformSpec } = await import('../src/api/v1alpha1')
  const c = platformSpec.properties!.computes!.properties!
  for (const f of ['cache', 'cacheMax', 'scratch']) {
    const re = new RegExp(c[f]!.pattern!)
    for (const ok of ['1Gi', '512Mi', '0', '2G', '1.5Gi']) expect(re.test(ok), `${f} ${ok}`).toBe(true)
    for (const bad of ['1GB', '1 Gi', '512m', '-1Gi', 'lots', '']) expect(re.test(bad), `${f} ${bad}`).toBe(false)
  }
  // a start writes the whole pod template, so a memory that is no quantity would stop every database from waking
  for (const f of ['request', 'limit']) expect(c['memory']!.properties![f]!.pattern).toBe(c['cache']!.pattern)
})

// ---- a compute's memory, resized while it runs
const platform = { request: '512Mi', limit: '1Gi' }
const running = (request: string, limit: string, more: any = {}) => ({
  metadata: { name: 'compute-orders-x', labels: { compute: 'orders' } },
  spec: { containers: [{ name: 'compute', resources: { requests: { cpu: '250m', memory: request }, limits: { memory: limit } } }] },
  status: { phase: 'Running', containerStatuses: [{ name: 'compute', resources: more.applied ?? { requests: { cpu: '250m', memory: request }, limits: { memory: limit } } }], conditions: more.conditions ?? [] },
})

test("a database's own memory wins part by part over the platform's, and a request never exceeds its limit", () => {
  expect(desiredMemory(undefined, platform)).toEqual(platform)
  expect(desiredMemory({}, platform)).toEqual(platform)
  expect(desiredMemory({ limit: '4Gi' }, platform)).toEqual({ request: '512Mi', limit: '4Gi' })
  expect(desiredMemory({ request: '2Gi', limit: '4Gi' }, platform)).toEqual({ request: '2Gi', limit: '4Gi' })
  expect(desiredMemory({ limit: '256Mi' }, platform)).toEqual({ request: '256Mi', limit: '256Mi' })
  expect(desiredMemory({ limit: 'lots' }, platform)).toEqual(platform)
})

test('a running compute with another size gets one change to its resources, its CPU kept; one with the size gets none', () => {
  expect(resizePatch(running('512Mi', '1Gi'), platform)).toBeNull()
  expect(resizePatch(running('512Mi', '1024Mi'), platform)).toBeNull()
  expect(resizePatch(running('512Mi', '1Gi'), { request: '1Gi', limit: '4Gi' })).toEqual([{ op: 'test', path: '/spec/containers/0/resources/limits/memory', value: '1Gi' }, { op: 'replace', path: '/spec/containers/0/resources', value: { requests: { cpu: '250m', memory: '1Gi' }, limits: { memory: '4Gi' } } }])
  expect(resizePatch({ spec: { containers: [] } }, platform)).toBeNull()
})

test('a size not applied yet is said in words: waiting for room, not fitting, or being applied', () => {
  expect(resizeNote(running('512Mi', '1Gi'))).toBe('')
  expect(resizeNote(running('1Gi', '4Gi', { conditions: [{ type: 'PodResizePending', status: 'True', reason: 'Deferred', message: 'Node didn\'t have enough resource: memory' }] }))).toContain('waits for room on its machine')
  expect(resizeNote(running('1Gi', '400Gi', { conditions: [{ type: 'PodResizePending', status: 'True', reason: 'Infeasible', message: 'Node didn\'t have enough capacity' }] }))).toContain('does not fit its machine')
  expect(resizeNote(running('1Gi', '4Gi', { applied: { requests: { memory: '512Mi' }, limits: { memory: '1Gi' } } }))).toBe('its new size is being applied')
})

test("a platform's size made smaller does not shrink a running compute; a database's own smaller limit does, and a larger size always reaches it", () => {
  const big = running('512Mi', '2Gi')
  expect(liveResize(big, undefined, platform)).toBeNull()
  expect(liveResize(big, { request: '256Mi' }, platform)).toBeNull()
  expect(liveResize(big, { limit: '1Gi' }, platform)?.at(-1)).toEqual({ op: 'replace', path: '/spec/containers/0/resources', value: { requests: { cpu: '250m', memory: '512Mi' }, limits: { memory: '1Gi' } } })
  expect((liveResize(running('512Mi', '1Gi'), undefined, { request: '512Mi', limit: '4Gi' })?.at(-1) as any)?.value).toEqual({ requests: { cpu: '250m', memory: '512Mi' }, limits: { memory: '4Gi' } })
  expect(liveResize(running('512Mi', '1Gi'), undefined, platform)).toBeNull()
})

test('a pod that went is not a cluster that cannot resize; a missing subresource is', () => {
  expect(resizeMissing(404, { message: 'pods "compute-orders-x" not found', details: { name: 'compute-orders-x', kind: 'pods' } })).toBe(false)
  expect(resizeMissing(404, { message: 'the server could not find the requested resource' })).toBe(true)
  expect(resizeMissing(405, {})).toBe(true)
  expect(resizeMissing(403, {})).toBe(false)
})

test("a size that is no whole number of bytes is read as the API server writes it back; a size of nothing is as if not named; a failed apply is said", () => {
  expect(quantityBytes('1181116006400m')).toBe(1181116006)
  expect(resizePatch(running('512Mi', '1181116006400m'), { request: '512Mi', limit: '1.1Gi' })).toBeNull()
  expect(desiredMemory({ limit: '0' }, platform)).toEqual(platform)
  expect(resizeNote(running('256Mi', '256Mi', { conditions: [{ type: 'PodResizeInProgress', status: 'True', reason: 'Error', message: 'attempting to set pod memory limit below current usage' }] }))).toBe('its new size could not be applied: attempting to set pod memory limit below current usage')
})

// ---- a size left to a database's use
const Gi = 2 ** 30, Mi = 2 ** 20
const bounds = { min: 512 * Mi, max: 4 * Gi }
const QUIET = 5 * 60_000

test('a compute that holds 85% of its limit grows at once by half again, at least 256 MiB, never past its most', () => {
  expect(scaleStep({ limit: 1 * Gi, working: 900 * Mi, now: 0 }, bounds, {}, QUIET).limit).toBe(1536 * Mi)
  expect(scaleStep({ limit: 512 * Mi, working: 500 * Mi, now: 0 }, bounds, {}, QUIET).limit).toBe(768 * Mi)
  expect(scaleStep({ limit: 3584 * Mi, working: 3500 * Mi, now: 0 }, bounds, {}, QUIET).limit).toBe(4 * Gi)
  expect(scaleStep({ limit: 4 * Gi, working: 4000 * Mi, now: 0 }, bounds, {}, QUIET).limit).toBe(4 * Gi)
  expect(scaleStep({ limit: 1 * Gi, working: 800 * Mi, now: 0 }, bounds, {}, QUIET).limit).toBe(1 * Gi)
})

test('it does not grow into a machine that has no room, and says so', () => {
  const r = scaleStep({ limit: 1 * Gi, working: 1000 * Mi, machineFree: 300 * Mi, now: 0 }, bounds, {}, QUIET)
  expect(r.limit).toBe(1 * Gi)
  expect(r.why).toBe('its machine has no room to grow it')
  expect(scaleStep({ limit: 1 * Gi, working: 1000 * Mi, machineFree: 2 * Gi, now: 0 }, bounds, {}, QUIET).limit).toBe(1536 * Mi)
})

test('it shrinks only after the quiet time in a row, to twice what it holds, never below its least; a busy moment starts the wait again', () => {
  const quiet = { limit: 2 * Gi, working: 300 * Mi }
  const first = scaleStep({ ...quiet, now: 1000 }, bounds, {}, QUIET)
  expect(first).toEqual({ limit: 2 * Gi, state: { quietSince: 1000 }, why: '' })
  expect(scaleStep({ ...quiet, now: 1000 + QUIET - 1 }, bounds, first.state, QUIET).limit).toBe(2 * Gi)
  expect(scaleStep({ ...quiet, now: 1000 + QUIET }, bounds, first.state, QUIET).limit).toBe(640 * Mi)
  expect(scaleStep({ limit: 2 * Gi, working: 100 * Mi, now: 1000 + QUIET }, bounds, first.state, QUIET).limit).toBe(512 * Mi)
  expect(scaleStep({ limit: 2 * Gi, working: 1 * Gi, now: 2000 }, bounds, first.state, QUIET).state).toEqual({})
  expect(scaleStep({ limit: 512 * Mi, working: 10 * Mi, now: 1000 + QUIET }, bounds, first.state, QUIET).limit).toBe(512 * Mi)
})

test('a limit outside its bounds is brought inside; bounds that are no bounds leave a fixed size', () => {
  expect(scaleStep({ limit: 256 * Mi, working: 10 * Mi, now: 0 }, bounds, {}, QUIET).limit).toBe(512 * Mi)
  expect(scaleStep({ limit: 8 * Gi, working: 1 * Gi, now: 0 }, bounds, {}, QUIET).limit).toBe(4 * Gi)
  expect(scaleStep({ limit: 8 * Gi, working: 7 * Gi, now: 0 }, bounds, {}, QUIET).limit).toBe(8 * Gi)
  expect(autoscaleOf({ autoscale: { min: '512Mi', max: '4Gi' } })).toEqual(bounds)
  expect(autoscaleOf({ autoscale: { min: '4Gi', max: '1Gi' } })).toBeUndefined()
  expect(autoscaleOf({ autoscale: { min: '1Gi' } })).toBeUndefined()
  expect(autoscaleOf({})).toBeUndefined()
  expect(mi(1536 * Mi)).toBe('1536Mi')
})

test('a compute that asks for room gets enough that what it holds is half of it, at least half again, never past its most', () => {
  expect(growNow({ limit: 512 * Mi, held: 400 * Mi }, bounds).limit).toBe(832 * Mi)
  expect(growNow({ limit: 512 * Mi, held: 380 * Mi }, bounds).limit).toBe(768 * Mi)
  expect(growNow({ limit: 2 * Gi, held: 1900 * Mi }, bounds).limit).toBe(3840 * Mi)
  expect(growNow({ limit: 3 * Gi, held: 2800 * Mi }, bounds).limit).toBe(4 * Gi)
  expect(growNow({ limit: 4 * Gi, held: 3900 * Mi }, bounds)).toEqual({ limit: 4 * Gi, why: 'it is at its most' })
  expect(growNow({ limit: 512 * Mi, held: 400 * Mi, machineFree: 100 * Mi }, bounds)).toEqual({ limit: 512 * Mi, why: 'its machine has no room to grow it' })
})

test("the watcher reads its own cgroup, asks only past three quarters of its limit, and names itself by the pod's own settings", () => {
  const w = watcherScript('peat-control.peat.svc')
  expect(w).toContain('[ $(( (cur - inact) * 4 )) -gt $(( max * 3 )) ]')
  expect(w).toContain('exec 3<>/dev/tcp/peat-control.peat.svc/8080')
  expect(w).toContain('POST /compute/grow?name=%s&pod=%s&held=%s&limit=%s')
  expect(w).toContain('"$COMPUTE_NAME" "$POD_NAME"')
  expect(w).not.toContain("'")
  // an answer that will not change soon is asked again after thirty seconds, any other after one
  expect(w).toContain('case "$line" in *\\"wait\\":30*) nap=30;; esac')
  expect(w).toContain('nap=1;')
  expect(w).toContain('sleep $nap;')
})

test("an autoscaled compute's request is its own or the platform's, never above its least, so only its limit moves", () => {
  expect(scaledRequest(undefined, '512Mi', 256 * Mi)).toBe('256Mi')
  expect(scaledRequest(undefined, '512Mi', 1 * Gi)).toBe('512Mi')
  expect(scaledRequest('2Gi', '512Mi', 1 * Gi)).toBe('1024Mi')
  expect(scaledRequest('128Mi', '512Mi', 1 * Gi)).toBe('128Mi')
})

// ---- the local cache follows a compute's memory
const MIB = 2 ** 20
/** The settings of a compute started by this release (marked), and of one started by the release before (the same lines, no mark: its largest is its size in use). */
const olderConf = (cache: number) => `ssl=on\nshared_buffers=128MB\nneon.max_file_cache_size=${cache}MB\nneon.file_cache_size_limit=${cache}MB\nneon.file_cache_path='/var/cache/peat/file.cache'\n`
const cachedConf = (max: number, now: number) => `ssl=on\nshared_buffers=128MB\n${CACHE_FOLLOWS_MARK}\nneon.max_file_cache_size=${max}MB\nneon.file_cache_size_limit=${now}MB\nneon.file_cache_path='/var/cache/peat/file.cache'\n`

test('the cache in use is the memory the compute has, whole MiB, never past the largest the compute started with', () => {
  expect(cacheInUseMb(1024 * MIB, 8192)).toBe(1024)
  expect(cacheInUseMb(4 * 2 ** 30, 8192)).toBe(4096)
  expect(cacheInUseMb(16 * 2 ** 30, 8192)).toBe(8192)
  expect(cacheInUseMb(1024 * MIB + 5000, 8192)).toBe(1024)
  expect(cacheInUseMb(64 * MIB, 8192)).toBe(64)
  expect(cacheInUseMb(0, 8192)).toBe(0)
})

test('a size line of the stored settings is read and set in place, and no other line is touched', () => {
  const conf = cachedConf(8192, 1024)
  expect(confMb(conf, 'neon.max_file_cache_size')).toBe(8192)
  expect(confMb(conf, 'neon.file_cache_size_limit')).toBe(1024)
  expect(confMb(conf, 'shared_buffers')).toBe(128)
  expect(confMb('ssl=on\n', 'neon.file_cache_size_limit')).toBeUndefined()
  // the dot of a name is a dot, not any letter
  expect(confMb('neonXfile_cache_size_limit=5MB\n', 'neon.file_cache_size_limit')).toBeUndefined()
  expect(withConfMb(conf, 'neon.file_cache_size_limit', 4096)).toBe(cachedConf(8192, 4096))
  expect(withConfMb('ssl=on\n', 'neon.file_cache_size_limit', 4096)).toBe('ssl=on\n')
})

test('the limit a compute pod has is the kubelet\'s applied one, else the one it asks for', () => {
  expect(appliedLimit(running('512Mi', '4Gi'))).toBe(4 * 2 ** 30)
  // a resize asked and not applied yet: the cache follows the memory the compute has, not the one it will have
  expect(appliedLimit(running('512Mi', '4Gi', { applied: { requests: { memory: '512Mi' }, limits: { memory: '1Gi' } } }))).toBe(2 ** 30)
  expect(appliedLimit({ spec: { containers: [{ name: 'compute', resources: { limits: { memory: '2Gi' } } }] } })).toBe(2 * 2 ** 30)
  expect(appliedLimit({ spec: { containers: [] } })).toBeUndefined()
})

test('a compute whose memory grew is told a larger cache, one whose memory shrank a smaller one, and one that has what its memory gives nothing', () => {
  // started at 1 GiB with the platform's largest at 8 GiB, then resized to 4 GiB
  expect(cacheFollowStep(running('512Mi', '4Gi'), cachedConf(8192, 1024))).toEqual({ from: 1024, to: 4096 })
  // past the largest it started with, it stops at the largest
  expect(cacheFollowStep(running('512Mi', '16Gi'), cachedConf(8192, 4096))).toEqual({ from: 4096, to: 8192 })
  expect(cacheFollowStep(running('512Mi', '16Gi'), cachedConf(8192, 8192))).toBeNull()
  // autoscale gave memory back
  expect(cacheFollowStep(running('512Mi', '1Gi'), cachedConf(8192, 4096))).toEqual({ from: 4096, to: 1024 })
  expect(cacheFollowStep(running('512Mi', '1Gi'), cachedConf(8192, 1024))).toBeNull()
  // the kubelet has not applied the new size: nothing yet
  expect(cacheFollowStep(running('512Mi', '4Gi', { applied: { requests: { memory: '512Mi' }, limits: { memory: '1Gi' } } }), cachedConf(8192, 1024))).toBeNull()
})

test('a compute with nothing to follow is left alone: started without a cache, or by the release before (its largest was its size in use, whatever its memory is now)', () => {
  expect(cacheFollowStep(running('512Mi', '4Gi'), 'ssl=on\nshared_buffers=128MB\n')).toBeNull()
  // the older release: largest = in use = 1 GiB, no mark: not past it, and not below it either (a pod of 512Mi or 256Mi keeps the 1 GiB cache it was made with)
  expect(cacheFollowStep(running('512Mi', '4Gi'), olderConf(1024))).toBeNull()
  expect(cacheFollowStep(running('256Mi', '512Mi'), olderConf(1024))).toBeNull()
  expect(cacheFollowStep(running('128Mi', '256Mi'), olderConf(1024))).toBeNull()
  expect(cacheFollowStep(running('256Mi', '256Mi'), olderConf(2048))).toBeNull()
  expect(cacheFollowStep({ spec: { containers: [] } }, cachedConf(8192, 1024))).toBeNull()
})

test('a compute started by this release that is at its largest cache shrinks with its memory (only an unmarked one is left alone for having its largest in use)', () => {
  expect(cacheFollowStep(running('256Mi', '512Mi'), cachedConf(1024, 1024))).toEqual({ from: 1024, to: 512 })
  expect(cacheFollowStep(running('512Mi', '2Gi'), cachedConf(1024, 512))).toEqual({ from: 512, to: 1024 })
  expect(cacheFollowStep(running('512Mi', '1Gi'), cachedConf(1024, 1024))).toBeNull()
})

test('a compute\'s /dev/shm is half of the memory limit it starts with, and no more than the limit leaves after the buffer and a headroom', async () => {
  const { shmMi } = await import('../src/usage')
  const Mi = 2 ** 20, Gi = 2 ** 30
  // the platform's own 1 GiB compute (buffer 128MB): 512 MiB where the container's 64 MiB failed a parallel HNSW build with maintenance_work_mem over 64 MB
  expect(shmMi(Gi)).toBe(512)
  expect(shmMi(4 * Gi, undefined, 512)).toBe(2048)
  expect(shmMi(64 * Gi, undefined, 8192)).toBe(32768)
  // the middle of the table: the room (the limit less the buffer and 128 MiB) is the smaller of the two
  expect(shmMi(512 * Mi)).toBe(256) // half is 256, the room 256
  expect(shmMi(768 * Mi)).toBe(384) // half is 384, the room 512
  expect(shmMi(384 * Mi)).toBe(128) // half is 192, the room 128
  // a limit that leaves under the container's 64 MiB of room gets the room, never under 16 MiB, and never past the limit
  expect(shmMi(256 * Mi)).toBe(16) // no room at all: the buffer and the headroom are the whole limit
  expect(shmMi(300 * Mi)).toBe(44) // 300 - 128 - 128
  expect(shmMi(100 * Mi)).toBe(16)
  expect(shmMi(10 * Mi)).toBe(10)
  // the floor of 64 holds where the room fits it, though half is less
  expect(shmMi(320 * Mi)).toBe(64) // half is 160, the room 64
  // a larger buffer takes room: a 1 GiB compute with a 512 MB buffer
  expect(shmMi(Gi, undefined, 512)).toBe(384)
  // a buffer under the 128 MB floor is read as the floor
  expect(shmMi(Gi, undefined, 16)).toBe(512)
  // a limit that cannot be read gives the container's own
  expect(shmMi(undefined)).toBe(64)
  expect(shmMi(0)).toBe(64)
})

test('a compute\'s /dev/shm follows the limit it starts with, so every memory step and every autoscaled start has its own', async () => {
  const { shmMi } = await import('../src/usage')
  const Gi = 2 ** 30
  // each step's own buffer (a quarter of its bottom, 128MB at least): 1, 2, 4, 8, 16 GiB limits
  const steps = [[1, 128], [2, 256], [4, 512], [8, 1024], [16, 2048]].map(([g, b]) => shmMi(g! * Gi, undefined, b))
  expect(steps).toEqual([512, 1024, 2048, 4096, 8192])
  for (let i = 1; i < steps.length; i++) expect(steps[i]).toBeGreaterThan(steps[i - 1]!)
})

test('the setting for /dev/shm is a percentage of the limit or a quantity, cut to the limit and not to the room, and anything else is not read', async () => {
  const { shmMi } = await import('../src/usage')
  const Gi = 2 ** 30, Mi = 2 ** 20
  expect(shmMi(Gi, '25%')).toBe(256)
  expect(shmMi(Gi, '100%')).toBe(1024)
  expect(shmMi(Gi, '1%')).toBe(10)
  expect(shmMi(4 * Gi, '25%')).toBe(1024) // a percentage follows the limit
  expect(shmMi(Gi, '256Mi')).toBe(256)
  expect(shmMi(4 * Gi, '256Mi')).toBe(256) // a quantity does not
  expect(shmMi(Gi, '1Gi')).toBe(1024)
  expect(shmMi(Gi, '2Gi')).toBe(1024) // past the limit: cut to it
  expect(shmMi(Gi, '1G')).toBe(954) // decimal, whole MiB below it
  expect(shmMi(Gi, '1.5Gi')).toBe(1024)
  // the owner's choice is not cut to the room (a 256 MiB compute's default is 16, a chosen 128Mi is 128)
  expect(shmMi(256 * Mi, '128Mi')).toBe(128)
  // not a setting: the default is taken, never a volume of nothing
  for (const bad of ['0%', '101%', '-5%', '12.5%', 'half', '1GB', '', '50 %']) expect(shmMi(Gi, bad), bad).toBe(512)
  expect(shmMi(Gi, '25')).toBe(1) // a bare number is bytes, a quantity: a volume of one MiB
})

test('what the Platform and a Database may say for /dev/shm is exactly what shmMi reads', async () => {
  const { platformSpec, databaseSpec } = await import('../src/api/v1alpha1')
  const { SHM_SETTING } = await import('../src/usage')
  const platform = platformSpec.properties!.computes!.properties!['shm']!
  const database = databaseSpec.properties!['shm']!
  expect(platform.pattern).toBe(database.pattern)
  const re = new RegExp(platform.pattern!)
  const samples = ['25%', '100%', '1%', '0%', '101%', '12.5%', '256Mi', '1Gi', '1.5Gi', '2G', '0', '1GB', '', 'half', '-1Gi', '50 %', '512m']
  for (const x of samples) expect(re.test(x), x).toBe(SHM_SETTING.test(x))
  // no default in either: left out, the compute takes half of its limit
  expect(platform.default).toBeUndefined()
  expect(database.default).toBeUndefined()
})
