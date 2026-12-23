// Part of the control layer's program (src/control.ts says what the program is): its client of the object store, the safekeepers' bucket, with the key the operator hands this pod (`r.store.walTrim`).
// The WAL trim lists and deletes with it (wal-trim.ts) and the cache's saved lists are written, read and deleted with it (lfc.ts).
let s3client: any
export const s3 = () => {
  if (s3client) return s3client
  const key = process.env['AWS_ACCESS_KEY_ID'], secret = process.env['AWS_SECRET_ACCESS_KEY']
  if (!key || !secret || !process.env['S3_BUCKET'] || !process.env['S3_ENDPOINT']) throw new Error('no object store credentials, bucket or endpoint in this pod')
  s3client = new (Bun as any).S3Client({ accessKeyId: key, secretAccessKey: secret, bucket: process.env['S3_BUCKET'] ?? '', endpoint: process.env['S3_ENDPOINT'] ?? '', region: process.env['S3_REGION'] ?? 'auto' })
  return s3client
}

/** How long a call to the store may take before this layer gives up on it (a compute_ctl waits on the answer to its own call). */
export const storeCall = { limitMs: 10_000 }
async function within<T>(what: string, call: () => Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined
  const late = new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error(`${what}: the store did not answer in ${storeCall.limitMs / 1000} s`)), storeCall.limitMs) })
  try { return await Promise.race([call(), late]) } finally { clearTimeout(timer) }
}
/**
 * A call on a URL the client signs, its answer read whole. Bun's error for such a call holds the URL, signature and all (in `path`, and in the message of most failures), and whoever has the URL can make the
 * call: the errors of this module reach the log and the answers of the records-copy routes, so of Bun's error only its code goes on.
 */
async function signed(what: string, url: string, init?: RequestInit): Promise<{ status: number; ok: boolean; body: Uint8Array; said: () => string }> {
  try {
    const r = await fetch(url, init)
    const body = new Uint8Array(await r.arrayBuffer())
    return { status: r.status, ok: r.ok, body, said: () => new TextDecoder().decode(body) }
  } catch (e: any) { throw new Error(`${what}: the call to the store failed (${String(e?.code ?? 'no code')})`) }
}
/**
 * One object, read whole on a signed URL and not by `s3().file(key).bytes()`: Bun 1.3.14's S3 client keeps the body of a download for as long as the process runs (oven-sh/bun issue 29083; not seen in Bun
 * 1.4.0). The acting control layer reads its records' copy every ten seconds, so it grew by the copy's size at every look until the kernel killed it at its memory limit. A 404 that names no code is
 * `NoSuchKey`, as the client reads it. The URL lives 900 s, so a clock that is wrong is forgiven as much as on a call the client signs itself.
 */
async function read(key: string): Promise<Uint8Array | null> {
  const r = await signed(`read ${key}`, s3().file(key).presign({ method: 'GET', expiresIn: 900 }))
  if (r.ok) return r.body
  const said = r.said()
  if (r.status === 404 && (/<Code>([^<]*)<\/Code>/.exec(said)?.[1] ?? 'NoSuchKey') === 'NoSuchKey') return null
  throw new Error(`read ${key}: the store answered ${r.status} ${said.slice(0, 160)}`)
}
/**
 * One object of the store by key, whole: a test replaces it with a store in memory. `get` answers null for an object that is not there (the store's `NoSuchKey`) and throws for a store that did not
 * answer (the two are told apart: "nothing saved yet" is a 404 to compute_ctl, a store that is down is not), and `put` has returned only once the store has the object.
 *
 * `putIfAbsent` writes only when no object has the key, and answers false when one does (the store's 412). Bun's S3 client has no option for the condition, so the call is made on a URL the client signs
 * (`presign`, which signs the host alone) with the header `If-None-Match: *` sent beside it. A store that does not know the header writes unconditionally, as `put` does; one that refuses the call throws.
 * Whether the store holds the condition is the store's: AWS S3 has since August 2024; no store was tried (the tests run a server that holds it).
 */
export const objectStore = {
  async get(key: string): Promise<Uint8Array | null> { return within(`read ${key}`, () => read(key)) },
  async put(key: string, bytes: Uint8Array): Promise<void> { await within(`write ${key}`, async () => s3().file(key).write(bytes)) },
  async putIfAbsent(key: string, bytes: Uint8Array): Promise<boolean> {
    return within(`write ${key}`, async () => {
      const url = s3().file(key).presign({ method: 'PUT', expiresIn: 60 })
      const r = await signed(`write ${key}`, url, { method: 'PUT', headers: { 'if-none-match': '*' }, body: Buffer.from(bytes) })
      if (r.status === 412) return false
      if (!r.ok) throw new Error(`write ${key}: the store answered ${r.status} ${r.said().slice(0, 160)}`)
      return true
    })
  },
  async delete(key: string): Promise<void> { await within(`delete ${key}`, async () => s3().file(key).delete()) },
  /** The keys that begin with `prefix`, every page of the listing. */
  async list(prefix: string): Promise<string[]> {
    return within(`list ${prefix}`, async () => {
      const keys: string[] = []
      let token: string | undefined
      do {
        const page = await s3().list({ prefix, maxKeys: 1000, ...(token ? { continuationToken: token } : {}) })
        for (const o of (page.contents ?? []) as { key: string }[]) keys.push(o.key)
        token = page.isTruncated ? page.nextContinuationToken : undefined
      } while (token)
      return keys
    })
  },
}
