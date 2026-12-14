// An API server in memory, enough of one for the operator's tests: objects by path, lists by label (a value, or the label's presence), create, replace,
// server-side apply (as a whole-object replace that keeps status and the server's metadata), merge patch, status patch, delete.
import { check } from '../src/api/schema'
import { KINDS } from '../src/api/v1alpha1'
import { pluralOf, type Answer, type Kube } from '../src/kube'

const clone = <T>(v: T): T => structuredClone(v)
function merge(into: any, patch: any): any {
  if (patch === null || typeof patch !== 'object' || Array.isArray(patch)) return clone(patch)
  const out = into && typeof into === 'object' && !Array.isArray(into) ? { ...into } : {}
  for (const [k, v] of Object.entries(patch)) { if (v === null) delete out[k]; else out[k] = merge(out[k], v) }
  return out
}

/** An empty list is not stored, as a real API server stores none (its fields are omitempty): a test sees what a real one keeps. */
function dropEmptyLists(v: any): any {
  if (Array.isArray(v)) return v.map(dropEmptyLists)
  if (!v || typeof v !== 'object') return v
  return Object.fromEntries(Object.entries(v).filter(([, x]) => !(Array.isArray(x) && x.length === 0)).map(([k, x]) => [k, dropEmptyLists(x)]))
}

/** `/api/v1/namespaces/a/pods/b` into its parts. */
function parse(path: string): { group: string; ns: string | null; plural: string; name: string | null; sub: string | null } {
  const p = path.replace(/^\/(api|apis)\//, '').split('/')
  const group = path.startsWith('/api/') ? p.splice(0, 1).join('/') : p.splice(0, 2).join('/')
  let ns: string | null = null
  if (p[0] === 'namespaces' && p.length >= 3) { ns = p[1]!; p.splice(0, 2) }
  else if (p[0] === 'namespaces' && p.length === 2) return { group, ns: null, plural: 'namespaces', name: p[1]!, sub: null }
  return { group, ns, plural: p[0]!, name: p[1] ?? null, sub: p[2] ?? null }
}

/** The store's Secret a Platform of the tests names (objectStore.credentialsSecret peat-store), with both keys: what an installer puts in first. */
export const storeSecret = (name = 'peat-store', ns = 'peat', data: Record<string, string> = { AWS_ACCESS_KEY_ID: 'test-key-id', AWS_SECRET_ACCESS_KEY: 'test-secret-key' }) =>
  ({ apiVersion: 'v1', kind: 'Secret', metadata: { name, namespace: ns }, data: Object.fromEntries(Object.entries(data).map(([a, v]) => [a, Buffer.from(v).toString('base64')])) })

export class FakeKube implements Kube {
  namespace = 'peat-system'
  readonly objects = new Map<string, any>()
  readonly calls: string[] = []
  private generated = 0
  private rv = 1
  /** Answers to force, by "METHOD path" (for a refusal or an outage); `forcedOnce` answers once and is gone. */
  readonly forced = new Map<string, Answer>()
  readonly forcedOnce = new Map<string, Answer>()
  /** Namespaces where the operator's account may not list Secrets (an install whose --namespaces left them out); its access reviews say so. */
  readonly noSecretsIn = new Set<string>()

  private keyOf(group: string, ns: string | null, plural: string, name: string) { return `${group}|${ns ?? ''}|${plural}|${name}` }
  put(o: any) {
    o = dropEmptyLists(o)
    const plural = pluralOf(o.kind)
    const group = o.apiVersion
    const stored = { ...clone(o), metadata: { creationTimestamp: new Date(1_800_000_000_000 + this.rv * 1000).toISOString(), uid: `uid-${this.rv}`, generation: 1, ...clone(o.metadata), resourceVersion: String(this.rv++) } }
    this.objects.set(this.keyOf(group, o.metadata.namespace ?? null, plural, o.metadata.name), stored)
    return stored
  }
  get(apiVersion: string, plural: string, ns: string | null, name: string): any { return this.objects.get(this.keyOf(apiVersion, ns, plural, name)) }
  all(plural: string): any[] { return [...this.objects.entries()].filter(([k]) => k.split('|')[2] === plural).map(([, v]) => v) }

  async request(method: string, path: string, body?: unknown, contentType?: string): Promise<Answer> {
    this.calls.push(`${method} ${path}`)
    const forced = this.forced.get(`${method} ${path.split('?')[0]}`)
    if (forced) return clone(forced)
    const once = this.forcedOnce.get(`${method} ${path.split('?')[0]}`)
    if (once) { this.forcedOnce.delete(`${method} ${path.split('?')[0]}`); return clone(once) }
    const [bare, query] = path.split('?') as [string, string | undefined]
    const q = new URLSearchParams(query ?? '')
    const dryRun = q.get('dryRun') === 'All'
    const { group, ns, plural, name, sub } = parse(bare)
    const k = name ? this.keyOf(group, ns, plural, name) : ''
    // a body as the API server receives it: JSON (a field set to undefined is not sent at all)
    const parsed = body === undefined ? undefined : typeof body === 'string' ? JSON.parse(body) : JSON.parse(JSON.stringify(body))
    if (method === 'GET' && !name) {
      const sel = (q.get('labelSelector') ?? '').split(',').filter(Boolean).map((x) => x.split('=') as [string, string])
      const items = [...this.objects.entries()].filter(([key]) => { const [g, n, pl] = key.split('|'); return g === group && pl === plural && (ns === null || n === ns) }).map(([, v]) => v)
        // `key=value`, or a key alone: every object that carries the label, whatever its value
        .filter((o) => sel.every(([a, b]) => b === undefined ? o.metadata?.labels?.[a] !== undefined : o.metadata?.labels?.[a] === b))
      return { status: 200, json: { items: clone(items) } }
    }
    const live = this.objects.get(k)
    if (method === 'GET') return live ? { status: 200, json: clone(live) } : { status: 404, json: { message: 'not found' } }
    if (method === 'POST' && plural === 'selfsubjectaccessreviews') {
      const a = (parsed as any).spec.resourceAttributes
      return { status: 201, json: { ...(parsed as any), status: { allowed: !(a.resource === 'secrets' && this.noSecretsIn.has(a.namespace)) } } }
    }
    if (method === 'POST') {
      const o = parsed as any
      // a name the API server makes from `generateName` (an Event's)
      if (!o.metadata.name && o.metadata.generateName) o.metadata.name = `${o.metadata.generateName}${(this.generated += 1).toString(36).padStart(6, '0')}`
      const key = this.keyOf(group, ns, plural, o.metadata.name)
      if (this.objects.has(key)) return { status: 409, json: { message: 'exists' } }
      return { status: 201, json: clone(this.put({ ...o, ...(o.stringData ? { data: Object.fromEntries(Object.entries(o.stringData).map(([a, v]) => [a, Buffer.from(String(v)).toString('base64')])), stringData: undefined } : {}) })) }
    }
    if (method === 'PUT') {
      if (!live) return { status: 404, json: { message: 'not found' } }
      const o = parsed as any
      if (o.metadata?.resourceVersion && o.metadata.resourceVersion !== live.metadata.resourceVersion) return { status: 409, json: { message: 'conflict' } }
      // a replace with `stringData` stores it as `data`, as the API server does (as a create does above)
      const data = o.stringData ? { data: Object.fromEntries(Object.entries(o.stringData).map(([a, v]) => [a, Buffer.from(String(v)).toString('base64')])), stringData: undefined } : {}
      return { status: 200, json: clone(this.put({ ...o, ...data, metadata: { ...live.metadata, ...o.metadata } })) }
    }
    if (method === 'PATCH' && sub === 'status') {
      if (!live) return { status: 404, json: { message: 'not found' } }
      // a status patch that names a resourceVersion is made only on that version of the object (the API server's precondition); every status write is a new version
      const at = (parsed as any).metadata?.resourceVersion
      if (at && at !== live.metadata.resourceVersion) return { status: 409, json: { message: 'the object has been modified' } }
      const next = merge(live.status ?? {}, (parsed as any).status)
      // the API server keeps only the fields a kind's status schema names (it prunes the rest): here a field it would drop is an error, so a test sees it
      const kind = KINDS[live.kind as keyof typeof KINDS]
      if (kind) { const unknown = check(kind.status, next).filter((e) => e.endsWith('is not a field')); if (unknown.length) throw new Error(`the API server would drop these status fields of ${live.kind} ${live.metadata.name}: ${unknown.join(', ')}`) }
      // a write that changes nothing is not a new version, as the API server has it
      if (JSON.stringify(next) === JSON.stringify(live.status ?? {})) return { status: 200, json: clone(live) }
      live.status = next
      live.metadata.resourceVersion = String(this.rv++)
      return { status: 200, json: clone(live) }
    }
    // a Job's pod template cannot change, as the API server has it (422)
    const jobTemplateChanged = (o: any) => plural === 'jobs' && live && o?.spec?.template && JSON.stringify(dropEmptyLists(o.spec.template)) !== JSON.stringify(live.spec?.template)
    if ((method === 'PUT' || (method === 'PATCH' && contentType === 'application/apply-patch+yaml')) && jobTemplateChanged(parsed)) return { status: 422, json: { message: 'spec.template: field is immutable' } }
    if (method === 'PATCH' && contentType === 'application/apply-patch+yaml') {
      const o = parsed as any
      // as the real API server has it, an applied `stringData` is added to the Secret's `data`, and a key it no longer names stays there
      const data = o.stringData ? { data: { ...(live?.data ?? {}), ...Object.fromEntries(Object.entries(o.stringData).map(([a, v]) => [a, Buffer.from(String(v)).toString('base64')])) } } : {}
      const next = { ...o, ...data, stringData: undefined, metadata: { ...(live?.metadata ?? {}), ...o.metadata }, ...(live?.status ? { status: live.status } : {}) }
      if (live) next.metadata.generation = (live.metadata.generation ?? 1) + (JSON.stringify(live.spec) === JSON.stringify(o.spec) ? 0 : 1)
      // a dry run stores nothing
      if (dryRun) return { status: live ? 200 : 201, json: clone(dropEmptyLists(next)) }
      return { status: live ? 200 : 201, json: clone(this.put(next)) }
    }
    if (method === 'PATCH' && contentType === 'application/json-patch+json') {
      if (!live) return { status: 404, json: { message: 'not found' } }
      const next = clone(live)
      for (const op of parsed as { op: string; path: string; value: unknown }[]) {
        // (a pointer's `~1` is a `/` and `~0` a `~` in a name, as RFC 6901 has it)
        const parts = op.path.split('/').slice(1).map((x) => x.replace(/~1/g, '/').replace(/~0/g, '~'))
        let at: any = next
        for (const part of parts.slice(0, -1)) at = at[part]
        // a `test` that does not hold refuses the whole patch (422), as the API server has it
        if (op.op === 'test') {
          if (JSON.stringify(at[parts.at(-1)!]) !== JSON.stringify(op.value)) return { status: 422, json: { message: `the server rejected our request due to an error in our request: testing value ${op.path} failed` } }
          continue
        }
        if (op.op !== 'replace' && op.op !== 'add') return { status: 422, json: { message: `${op.op} not handled` } }
        at[parts.at(-1)!] = op.value
      }
      next.metadata.generation = (live.metadata.generation ?? 1) + (JSON.stringify(live.spec) === JSON.stringify(next.spec) ? 0 : 1)
      return { status: 200, json: clone(this.put(next)) }
    }
    if (method === 'PATCH') {
      if (!live) return { status: 404, json: { message: 'not found' } }
      const p = { ...(parsed as any) }
      // a merge patch that names a resourceVersion is made only on that version of the object, as the API server has it
      if (p.metadata?.resourceVersion && p.metadata.resourceVersion !== live.metadata.resourceVersion) return { status: 409, json: { message: 'the object has been modified' } }
      if (p.stringData) { p.data = { ...(p.data ?? {}), ...Object.fromEntries(Object.entries(p.stringData).map(([a, v]) => [a, Buffer.from(String(v)).toString('base64')])) }; delete p.stringData }
      // a merge patch that changes the spec is a new generation, as the API server counts it
      const merged = merge(live, p)
      merged.metadata = { ...merged.metadata, generation: (live.metadata.generation ?? 1) + (JSON.stringify(live.spec) === JSON.stringify(merged.spec) ? 0 : 1) }
      // a write that changes nothing is not a new version, as the API server has it
      if (JSON.stringify(merged) === JSON.stringify(live)) return { status: 200, json: clone(live) }
      return { status: 200, json: clone(this.put(merged)) }
    }
    if (method === 'DELETE') {
      if (!live) return { status: 404, json: { message: 'not found' } }
      // a delete with a UID precondition removes only that very object
      const want = (parsed as any)?.preconditions?.uid
      if (want && want !== live.metadata.uid) return { status: 409, json: { message: 'the UID in the precondition does not match' } }
      // and one with a resourceVersion precondition only that version of it
      const version = (parsed as any)?.preconditions?.resourceVersion
      if (version && version !== live.metadata.resourceVersion) return { status: 409, json: { message: 'the ResourceVersion in the precondition does not match' } }
      this.objects.delete(k)
      return { status: 200, json: {} }
    }
    return { status: 405, json: { message: `${method} not handled` } }
  }
}
