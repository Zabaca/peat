import { beforeEach, describe, expect, test } from 'bun:test'
import { Fenced, fence, fenced, stopOnTerm, term } from '../src/operator/fence'
import { HOLD_S, LEASE, LEASE_S, operatorLease } from '../src/operator/lease'
import { reconcile } from '../src/operator/reconcile'
import { FakeKube, storeSecret } from './fake-kube'

// What stops the operator: a SIGTERM (a scale to zero, a rollout, a drain) and a Lease that was not renewed in time. The pod once went on for its whole
// 30 s of grace after a SIGTERM (Bun as the pod's first process, with no handler, does not end on it), and scaled back what a person had just scaled down.

const sleep = (ms: number) => new Promise((res) => setTimeout(res, ms))
beforeEach(() => { term.stopping = false })

/** A process that can be sent a signal. */
const process_ = () => {
  const handlers = new Map<string, () => void>()
  return { once: (sig: string, f: () => void) => { handlers.set(sig, f) }, send: (sig: string) => handlers.get(sig)?.() }
}

describe('told to stop (SIGTERM)', () => {
  test('the pass in hand is awaited, the Lease given up, the process ended with 0, and the wait between passes cut short', async () => {
    const proc = process_()
    const seen: string[] = []
    let finish!: () => void
    const inFlight = new Promise<void>((res) => { finish = () => { seen.push('pass ended'); res() } })
    stopOnTerm({
      proc: proc as any, inFlight: () => inFlight, wake: () => seen.push('woken'), release: async () => { seen.push('released'); return true }, exit: (c) => seen.push(`exit ${c}`), log: () => {},
    })
    proc.send('SIGTERM')
    expect(term.stopping).toBe(true)
    await sleep(20)
    expect(seen).toEqual(['woken']) // the pass has not ended: the Lease is still this pod's
    finish()
    await sleep(20)
    expect(seen).toEqual(['woken', 'pass ended', 'released', 'exit 0'])
  })
  test('a pass that does not end is given waitMs, then the Lease is given up and the process ends all the same; a Lease that cannot be given up is given releaseMs', async () => {
    const proc = process_()
    const seen: string[] = []
    const began = Date.now()
    stopOnTerm({ proc: proc as any, inFlight: () => new Promise(() => {}), wake: () => {}, release: () => new Promise(() => {}), exit: (c) => seen.push(`exit ${c}`), waitMs: 50, releaseMs: 50, log: () => {} })
    proc.send('SIGINT')
    await sleep(200)
    expect(seen).toEqual(['exit 0'])
    expect(Date.now() - began).toBeLessThan(1000)
  })
  test('a second signal changes nothing', async () => {
    const proc = process_()
    let released = 0
    stopOnTerm({ proc: proc as any, inFlight: () => undefined, wake: () => {}, release: async () => { released++ }, exit: () => {}, log: () => {} })
    proc.send('SIGTERM'); proc.send('SIGINT')
    await sleep(20)
    expect(released).toBe(1)
  })
})

describe('a write after the stop, or without the Lease, is refused; a read is not', () => {
  test('the fence names why', () => {
    expect(() => fence(() => true, () => false)).not.toThrow()
    expect(() => fence(() => true, () => true)).toThrow('told to stop')
    expect(() => fence(() => false, () => false)).toThrow('lease was not renewed in time')
    expect(() => fence(() => false, () => false)).toThrow(Fenced)
  })
  test('every request that is not a GET asks first', async () => {
    const k = new FakeKube()
    let open = true
    const kube = fenced(k, () => { if (!open) throw new Fenced('closed') })
    await kube.request('POST', '/api/v1/namespaces/peat/configmaps', { apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: 'a', namespace: 'peat' } })
    open = false
    expect((await kube.request('GET', '/api/v1/namespaces/peat/configmaps/a')).status).toBe(200)
    for (const m of ['POST', 'PUT', 'PATCH', 'DELETE']) await expect(kube.request(m, '/api/v1/namespaces/peat/configmaps/a', {})).rejects.toThrow('closed')
    expect(k.calls.filter((c) => !c.startsWith('GET'))).toHaveLength(1)
  })
  test('a pass told to stop part way writes nothing more, and is abandoned, not failed: the next pass (of this pod or another) finishes it', async () => {
    const k = new FakeKube()
    for (const n of ['machine-1', 'machine-2', 'machine-3']) k.put({ apiVersion: 'v1', kind: 'Node', metadata: { name: n, labels: { 'peat.zabaca.com/machine': 'true', 'kubernetes.io/hostname': n } }, status: { conditions: [{ type: 'Ready', status: 'True' }] } })
    k.put(storeSecret())
    k.put({ apiVersion: 'discovery.k8s.io/v1', kind: 'EndpointSlice', metadata: { name: 'kubernetes', namespace: 'default' }, addressType: 'IPv4', endpoints: [{ addresses: ['192.0.2.1'] }], ports: [{ name: 'https', port: 6443, protocol: 'TCP' }] })
    k.put({ apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Platform', metadata: { name: 'peat' }, spec: { release: 'release-2026-12-01', objectStore: { endpoint: 'https://s3.example.com', bucket: 'peat-data', credentialsSecret: 'peat-store' } } })
    let writes = 0
    const allowed = 6 // past the four access reviews, so some objects were made
    const kube = fenced(k, () => { if (writes++ >= allowed) { term.stopping = true; fence(() => true) } })
    await expect(reconcile(kube, { mayWrite: () => fence(() => true) })).rejects.toThrow(Fenced)
    expect(k.calls.filter((c) => !c.startsWith('GET'))).toHaveLength(allowed) // the access reviews are POSTs too
    // nothing was half made that the next pass cannot finish: it is the same pass, from the cluster as it is
    term.stopping = false
    const again = await reconcile(k)
    expect(again.phase).toBe('Installing')
    expect(k.all('statefulsets').length).toBeGreaterThan(0)
  })
})

describe('the Lease', () => {
  let k: FakeKube
  let clock: number
  const T0 = 1_800_000_000_000
  const lease = () => k.get('coordination.k8s.io/v1', 'leases', 'peat-system', LEASE)
  const mineAt = (me: string) => operatorLease('peat-system', me, () => clock)
  beforeEach(() => { k = new FakeKube(); clock = T0 })
  test('made when there is none, renewed by its holder, held for HOLD_S after each renewal and no longer', async () => {
    const a = mineAt('pod-a')
    expect(a.held()).toBe(false)
    expect(await a.take(k)).toBe(true)
    expect(lease().spec.holderIdentity).toBe('pod-a')
    expect(a.held()).toBe(true)
    clock += (HOLD_S - 1) * 1000
    expect(a.held()).toBe(true)
    clock += 2000
    expect(a.held()).toBe(false) // not renewed for HOLD_S: it acts no more, before another pod could take the Lease (LEASE_S)
    expect(HOLD_S).toBeLessThan(LEASE_S)
    expect(await a.take(k)).toBe(true)
    expect(a.held()).toBe(true)
  })
  test('another holder\'s Lease is taken only when it has not changed for LEASE_S on this pod\'s own clock; a holder that renews keeps it', async () => {
    const a = mineAt('pod-a'), b = mineAt('pod-b')
    await a.take(k)
    expect(await b.take(k)).toBe(false)
    expect(b.held()).toBe(false)
    for (let i = 0; i < 4; i++) { clock += 10_000; expect(await a.take(k)).toBe(true); expect(await b.take(k)).toBe(false) }
    clock += (LEASE_S + 1) * 1000 // pod-a goes silent (a partition, a dead machine)
    expect(await b.take(k)).toBe(true)
    expect(lease().spec.holderIdentity).toBe('pod-b')
    // pod-a, back, is refused the write (the version it read is old) or finds it is not its own: it does not act again
    expect(await a.take(k)).toBe(false)
    expect(a.held()).toBe(false)
  })
  test('a pod that stopped acting (HOLD_S) did so before another could take the Lease (LEASE_S from when it first saw it unchanged)', async () => {
    const a = mineAt('pod-a'), b = mineAt('pod-b')
    await a.take(k)
    const renewed = clock
    await b.take(k) // b first looks
    clock += HOLD_S * 1000 + 1
    expect(a.held()).toBe(false)
    expect(await b.take(k)).toBe(false) // still within LEASE_S of its first look
    clock = renewed + LEASE_S * 1000 + 1
    expect(await b.take(k)).toBe(true)
  })
  test('given up on the way out: the holder is emptied and the next pod takes it at once; a pod that does not hold it gives up nothing', async () => {
    const a = mineAt('pod-a'), b = mineAt('pod-b')
    await a.take(k)
    expect(await b.release(k)).toBe(false)
    expect(lease().spec.holderIdentity).toBe('pod-a')
    expect(await a.release(k)).toBe(true)
    expect(a.held()).toBe(false)
    expect(lease().spec.holderIdentity).toBe('')
    expect(await b.take(k)).toBe(true) // no wait of LEASE_S
    expect(lease().spec.holderIdentity).toBe('pod-b')
  })
  test('it is timed on the process clock, never the wall clock: a clock set forward or back changes neither how long a holder acts nor when a taker may take', async () => {
    const real = Date.now
    let offset = 0
    Date.now = () => real() + offset // the wall clock, as an operator can set it
    try {
      const a = operatorLease('peat-system', 'pod-a'), b = operatorLease('peat-system', 'pod-b') // the default clock
      await a.take(k)
      expect(await b.take(k)).toBe(false)
      offset = 3_600_000 // an hour forward
      expect(a.held()).toBe(true)
      expect(await b.take(k)).toBe(false)
      offset = -3_600_000 // and an hour back
      expect(a.held()).toBe(true)
      expect(await b.take(k)).toBe(false)
    } finally { Date.now = real }
  })
  test('two pods that both find it empty: one wins, the other\'s write is refused', async () => {
    const a = mineAt('pod-a'), b = mineAt('pod-b'), c = mineAt('pod-c')
    await c.take(k); await c.release(k)
    const [x, y] = await Promise.all([a.take(k), b.take(k)])
    expect([x, y].filter(Boolean)).toHaveLength(1)
  })
})
