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

test('a compute is started with the local cache at the size the control layer was given, and without it at 0', async () => {
  const { readFileSync } = await import('node:fs')
  const { join } = await import('node:path')
  const src = (f: string) => readFileSync(join(import.meta.dir, '../src/control', f), 'utf8')
  expect(src('compute.ts')).toContain('if (COMPUTE_CACHE_MB > 0) conf.push(`neon.max_file_cache_size=${COMPUTE_CACHE_MB}MB`, `neon.file_cache_size_limit=${COMPUTE_CACHE_MB}MB`)')
  expect(src('config.ts')).toContain("quantityBytes(process.env['COMPUTE_CACHE'] || '0')")
})
