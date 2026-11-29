import { desiredMemory, liveResize, resizeMissing, resizeNote, resizePatch } from '../src/usage'
import { expect, test } from 'bun:test'
import { quantityBytes, usageLines } from '../src/usage'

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

test('a compute is started with the local cache at the size the control layer was given, on a volume of its own, and without either at 0', async () => {
  const { readFileSync } = await import('node:fs')
  const { join } = await import('node:path')
  const src = (f: string) => readFileSync(join(import.meta.dir, '../src/control', f), 'utf8')
  const compute = src('compute.ts')
  expect(compute).toContain("if (COMPUTE_CACHE_MB > 0) conf.push(`neon.max_file_cache_size=${COMPUTE_CACHE_MB}MB`, `neon.file_cache_size_limit=${COMPUTE_CACHE_MB}MB`, `neon.file_cache_path='${CACHE_DIR}/file.cache'`)")
  // the file's volume and its mount are there exactly when the lines are, and the scratch directory keeps its own limit
  expect(compute).toContain("...(COMPUTE_CACHE_MB > 0 ? [{ name: 'cache', mountPath: CACHE_DIR }] : [])")
  expect(compute).toContain("...(COMPUTE_CACHE_MB > 0 ? [{ name: 'cache', emptyDir: { sizeLimit: `${cacheVolumeMi(COMPUTE_CACHE_MB)}Mi` } }] : [])")
  expect(compute).toContain("{ name: 'pgdata', emptyDir: { sizeLimit: PGDATA_LIMIT } }")
  expect(src('config.ts')).toContain("quantityBytes(process.env['COMPUTE_CACHE'] || '0')")
  // a start hands the Deployment the current template whole, so a database made before a setting changed gets the volume its new spec names
  const database = src('database.ts')
  expect(database).toContain("if (dep.status === 200 && dep.json.spec.replicas === 0) {")
  // and the spec is written new only for a pod made from the new template
  expect(database).toContain("if (dep.status === 200 && dep.json.spec.replicas !== 0) await refreshSpec(d)\n  else await writeSpec(d)")
  expect(database).toContain("const moveTarget = opts.moveTarget ?? dep.json.spec?.template?.metadata?.labels?.[MOVE_TARGET_LABEL] === 'target'")
  expect(database).toContain("[{ op: 'replace', path: '/spec/template', value: computePodTemplate(d, moveTarget, await memoryFor(d)) }, { op: 'replace', path: '/spec/replicas', value: 1 }]")
})

test('the cache volume is the cache and a little over: a tenth, at least 64 MiB', async () => {
  const { cacheVolumeMi } = await import('../src/usage')
  expect(cacheVolumeMi(1024)).toBe(1127)
  expect(cacheVolumeMi(256)).toBe(320)
  expect(cacheVolumeMi(8192)).toBe(9012)
})

test('the cache, the scratch and a compute\'s memory take a quantity of bytes and nothing else', async () => {
  const { platformSpec } = await import('../src/api/v1alpha1')
  const c = platformSpec.properties!.computes!.properties!
  for (const f of ['cache', 'scratch']) {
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
  expect(resizePatch(running('512Mi', '1Gi'), { request: '1Gi', limit: '4Gi' })).toEqual([{ op: 'replace', path: '/spec/containers/0/resources', value: { requests: { cpu: '250m', memory: '1Gi' }, limits: { memory: '4Gi' } } }])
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
  expect(liveResize(big, { limit: '1Gi' }, platform)).toEqual([{ op: 'replace', path: '/spec/containers/0/resources', value: { requests: { cpu: '250m', memory: '512Mi' }, limits: { memory: '1Gi' } } }])
  expect(liveResize(running('512Mi', '1Gi'), undefined, { request: '512Mi', limit: '4Gi' })?.[0]?.value).toEqual({ requests: { cpu: '250m', memory: '512Mi' }, limits: { memory: '4Gi' } })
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
