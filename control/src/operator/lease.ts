// The operator's Lease: one pod acts at a time, timed on the process's monotonic clock. Taken and renewed by compare-and-swap (every write carries the resourceVersion it read, so the API
// server refuses it if anyone wrote since), as the control layer's is. Another holder's Lease is taken over only when it has not changed for LEASE_S
// seconds on this pod's own clock, or when its holder is empty (a pod that was told to stop gave it up: `release`).
//
// A pod that cannot renew must stop acting before another may take over, so it holds the Lease for HOLD_S (less than LEASE_S) after each renewal that the
// API server accepted, and `held` says whether that time has not run out: the operator's writes are refused after it (fence.ts), whatever pass they
// belong to, and a pass renews every RENEW_EVERY_S while it runs (main.ts), so a long pass is not what lets it go. What the fence cannot do (a write sent
// just before the time ran out, or after a pause between its check and its send, may still land) is said in fence.ts.
import type { Kube } from '../kube'
import { ok } from '../kube'

export const LEASE = 'peat-operator'
export const LEASE_S = 15
/** How long after a renewal the pod still acts: the other pod waits LEASE_S from when it first sees the Lease unchanged, which is never earlier than the renewal. */
export const HOLD_S = LEASE_S - 3
export const RENEW_EVERY_S = 4
const micro = () => new Date().toISOString().replace('Z', '000Z')

/**
 * Milliseconds on a clock that only goes forward (the process's own, not the wall clock): a clock set back on the holder would lengthen its hold, and
 * one set forward on the taker would shorten the wait, and two pods would write at once. `now` is only for a test.
 */
const monotonic = () => performance.now()

export function operatorLease(ns: string, me: string, now: () => number = monotonic) {
  const path = `/apis/coordination.k8s.io/v1/namespaces/${ns}/leases`
  let seen: { rv: string; at: number } | undefined
  let renewedAt: number | undefined
  let turn: Promise<unknown> = Promise.resolve()
  const once = <T>(f: () => Promise<T>): Promise<T> => { const next = turn.then(f, f); turn = next.catch(() => undefined); return next }

  async function takeNow(kube: Kube): Promise<boolean> {
    const began = now()
    const got = await kube.request('GET', `${path}/${LEASE}`)
    if (got.status === 404) {
      const made = (await kube.request('POST', path, { apiVersion: 'coordination.k8s.io/v1', kind: 'Lease', metadata: { name: LEASE, namespace: ns }, spec: { holderIdentity: me, leaseDurationSeconds: LEASE_S, acquireTime: micro(), renewTime: micro(), leaseTransitions: 0 } })).status < 300
      renewedAt = made ? began : undefined
      return made
    }
    ok(got, 'read the lease')
    const l = got.json
    const rv = String(l.metadata.resourceVersion)
    if (!seen || seen.rv !== rv) seen = { rv, at: now() }
    const mine = l.spec.holderIdentity === me
    const free = !l.spec.holderIdentity
    if (!mine && !free && now() - seen.at <= LEASE_S * 1000) { renewedAt = undefined; return false }
    const next = { ...l, spec: { ...l.spec, holderIdentity: me, leaseDurationSeconds: LEASE_S, renewTime: micro(), ...(mine ? {} : { acquireTime: micro(), leaseTransitions: (l.spec.leaseTransitions ?? 0) + 1 }) } }
    const r = await kube.request('PUT', `${path}/${LEASE}`, next)
    if (r.status >= 300) { renewedAt = undefined; return false }
    seen = { rv: String(r.json.metadata.resourceVersion), at: now() }
    renewedAt = began
    return true
  }

  /** Empties the holder, when this pod holds it, so that the next pod takes it at once instead of waiting LEASE_S out. The write carries the version read: refused if anyone wrote since. */
  async function releaseNow(kube: Kube): Promise<boolean> {
    renewedAt = undefined
    const got = await kube.request('GET', `${path}/${LEASE}`)
    if (got.status >= 300 || got.json?.spec?.holderIdentity !== me) return false
    return (await kube.request('PUT', `${path}/${LEASE}`, { ...got.json, spec: { ...got.json.spec, holderIdentity: '', renewTime: micro() } })).status < 300
  }

  return {
    /** Takes or renews the Lease: whether this pod holds it now. */
    take: (kube: Kube) => once(() => takeNow(kube)),
    release: (kube: Kube) => once(() => releaseNow(kube)),
    /** Whether the Lease was renewed so recently that no other pod may have taken it. */
    held: () => renewedAt !== undefined && now() - renewedAt < HOLD_S * 1000,
  }
}
