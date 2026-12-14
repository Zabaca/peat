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
 * One object of the store by key, whole: a test replaces it with a store in memory. `get` answers null for an object that is not there and throws for a store that did not answer (the two are told
 * apart: "nothing saved yet" is a 404 to compute_ctl, a store that is down is not), and `put` has returned only once the store has the object.
 */
export const objectStore = {
  async get(key: string): Promise<Uint8Array | null> {
    try { return await within(`read ${key}`, async () => s3().file(key).bytes()) } catch (e: any) {
      if (e?.code === 'NoSuchKey' || e?.status === 404) return null
      throw e
    }
  },
  async put(key: string, bytes: Uint8Array): Promise<void> { await within(`write ${key}`, async () => s3().file(key).write(bytes)) },
  async delete(key: string): Promise<void> { await within(`delete ${key}`, async () => s3().file(key).delete()) },
}
