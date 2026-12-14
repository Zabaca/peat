import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import { join } from 'node:path'

// The control layer's client of the object store (src/control/store.ts), the real one (Bun's S3 client) against a server in memory that answers the way S3 does for the three calls the cache's saved
// lists use: put, get and delete of one object. It is what tells "the object is not there" from "the store did not answer", which the control layer answers differently (404, 502).
// The client runs in a process of its own with the environment the control layer's pod has (the store's endpoint and key, and no proxy): not spawnSync, the server is this process's.

const objects = new Map<string, Uint8Array>()
const seen: string[] = []
const conditional: string[] = []
let behaviour: 'ok' | 'error' | 'hang' = 'ok'
let server: ReturnType<typeof Bun.serve>
beforeAll(() => {
  server = Bun.serve({
    port: 0,
    async fetch(req) {
      const key = decodeURIComponent(new URL(req.url).pathname)
      seen.push(`${req.method} ${key}`)
      if (behaviour === 'hang') return new Promise<Response>(() => {})
      if (behaviour === 'error') return new Response('<?xml version="1.0"?><Error><Code>InternalError</Code><Message>try again</Message></Error>', { status: 500, headers: { 'content-type': 'application/xml' } })
      if (req.method === 'PUT') {
        if (req.headers.get('if-none-match') === '*') { conditional.push(key); if (objects.has(key)) return new Response('<?xml version="1.0"?><Error><Code>PreconditionFailed</Code><Message>At least one of the pre-conditions you specified did not hold</Message></Error>', { status: 412, headers: { 'content-type': 'application/xml' } }) }
        objects.set(key, new Uint8Array(await req.arrayBuffer())); return new Response('', { status: 200, headers: { etag: '"e"' } })
      }
      if (req.method === 'DELETE') { objects.delete(key); return new Response(null, { status: 204 }) }
      const got = objects.get(key)
      if (req.method === 'GET' && got) return new Response(Buffer.from(got), { status: 200 })
      return new Response('<?xml version="1.0"?><Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>', { status: 404, headers: { 'content-type': 'application/xml' } })
    },
  })
})
afterAll(() => { server.stop(true) })

const storeModule = join(import.meta.dir, '../src/control/store.ts')
/** A script run by Bun with the pod's environment; what it prints (JSON) is what it saw. */
async function run(script: string): Promise<any> {
  const env = { PATH: process.env['PATH'] ?? '', HOME: process.env['TMPDIR'] ?? '/tmp', AWS_ACCESS_KEY_ID: 'test-key-id', AWS_SECRET_ACCESS_KEY: 'test-secret-key', S3_BUCKET: 'peat-b', S3_ENDPOINT: `http://localhost:${server.port}`, S3_REGION: 'us-east-1' }
  const p = Bun.spawn([process.execPath, '-e', `import { objectStore, storeCall } from ${JSON.stringify(storeModule)}\n${script}`], { env, cwd: process.env['TMPDIR'] ?? '/tmp', stdout: 'pipe', stderr: 'pipe' })
  const out = await new Response(p.stdout).text()
  await p.exited
  try { return JSON.parse(out.trim().split('\n').at(-1) ?? '') } catch { throw new Error(`the script said: ${out}\n${await new Response(p.stderr).text()}`) }
}

describe('the object store as the cache lists use it', () => {
  test('an object is written whole, read back whole, and deleted; one that is not there is null, not an error', async () => {
    const key = 'safekeeper/cache-state/orders'
    const saw = await run(`
      const key = ${JSON.stringify(key)}, list = Uint8Array.from({ length: 300_000 }, (_, i) => (i * 31) % 256)
      const out: any = {}
      out.before = await objectStore.get(key)
      await objectStore.put(key, list)
      const back = await objectStore.get(key)
      out.same = back !== null && back.length === list.length && back.every((v, i) => v === list[i])
      await objectStore.delete(key)
      out.after = await objectStore.get(key)
      await objectStore.delete(key)
      console.log(JSON.stringify(out))`)
    expect(saw).toEqual({ before: null, same: true, after: null })
    expect(seen).toContain(`PUT /peat-b/${key}`)
    expect(seen).toContain(`DELETE /peat-b/${key}`)
    expect(objects.size).toBe(0)
  })
  test('a conditional write is made by the real client with If-None-Match: it writes an object that is not there, and is refused (false) over one that is, which stays as it was', async () => {
    const key = 'safekeeper/cache-state/ledger'
    const saw = await run(`
      const key = ${JSON.stringify(key)}
      const first = new Uint8Array(1000).fill(1), second = new Uint8Array(1000).fill(2)
      const out: any = {}
      out.first = await objectStore.putIfAbsent(key, first)
      out.second = await objectStore.putIfAbsent(key, second)
      const back = await objectStore.get(key)
      out.kept = back !== null && back.length === 1000 && back.every((v) => v === 1)
      await objectStore.delete(key)
      console.log(JSON.stringify(out))`)
    expect(saw).toEqual({ first: true, second: false, kept: true })
    expect(conditional).toEqual([`/peat-b/${key}`, `/peat-b/${key}`])
    expect(objects.size).toBe(0)
  })
  test('a store that answers with an error, or does not answer in time, throws: it is never taken for an object that is not there', async () => {
    behaviour = 'error'
    try {
      const err = await run(`
        const out: any = {}
        for (const [what, f] of [['get', () => objectStore.get('k')], ['put', () => objectStore.put('k', new Uint8Array(10))], ['delete', () => objectStore.delete('k')], ['conditional', () => objectStore.putIfAbsent('k', new Uint8Array(10))]] as const) {
          try { await f(); out[what] = 'answered' } catch (e) { out[what] = 'threw' }
        }
        console.log(JSON.stringify(out))`)
      expect(err).toEqual({ get: 'threw', put: 'threw', delete: 'threw', conditional: 'threw' })
      behaviour = 'hang'
      const late = await run(`
        storeCall.limitMs = 300
        const t0 = Date.now()
        let said = ''
        try { await objectStore.get('k') } catch (e) { said = String(e) }
        console.log(JSON.stringify({ said, ms: Date.now() - t0 }))
        process.exit(0)`)
      expect(late.said).toContain('did not answer')
      expect(late.ms).toBeLessThan(3000)
    } finally { behaviour = 'ok' }
  }, 60_000)
})
