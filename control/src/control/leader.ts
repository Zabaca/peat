// Part of the control layer's program (src/control.ts says what the program is): two control layer pods, one acting at a time.
import { randomBytes } from 'node:crypto'
import { CONTROL_PREFERRED_MACHINE, GW_NS, NS, OWN_MACHINE } from './config'
import { leaseWaitS } from '../storage-spec'
import { kube, ok } from './cluster'
import { podReady } from './compute'
import { bump, nodeStates } from './watch'

// ---- two control layer pods, one acting at a time
// A Lease `peat-control-leader` in this namespace, taken and renewed by compare-and-swap on its resourceVersion (the Kubernetes API refuses a write made on a stale version, so two pods cannot both hold it). A pod that
// does not see the Lease change for LEASE_S seconds takes it over (it watches for change on its own clock, as client-go's leader election does, so no clock of another machine is compared). Only the pod that holds it
// taints machines and reconciles computes; both pods serve every call (the state is Kubernetes objects) and both probe the machines (so a new leader already knows which are dead).
// The same arbitration serves the gateways' sleep decision (`POST /gateway/lease`): a second Lease, held by the gateway pod that last asked and kept for 15 s after its last ask.
export const ME = process.env['POD_NAME'] ?? `control-${randomBytes(3).toString('hex')}`
const LEASE_S = Number(process.env['LEASE_S'] ?? '10')
// With `control.outside` the first machine named is preferred to act: a pod on any other waits this many seconds more before it contends (a
// missing lease is made, a stale one taken over), so the preferred pod, when it is up, gets there first. It is a preference of the moment of
// contention alone: the pod that holds the lease renews it whichever machine it is on, and nothing hands the lease back to the preferred pod.
// Doing so would end, on the pod that gives it up, every move, rollover and replacement under way (`leading`, below), as a failure does.
const PREFER_WAIT_S = Number(process.env['LEASE_PREFER_WAIT_S'] ?? '5')
export const LEASE_WAIT_S = leaseWaitS(CONTROL_PREFERRED_MACHINE, OWN_MACHINE, PREFER_WAIT_S)
export let isLeader = false
/** Thrown where a move's next step is the acting control layer's alone and this pod no longer is it. */
export class NotLeading extends Error {}
/**
 * A move, its switch and its way back run for minutes in the background of the pod that began them. A pod that loses the Lease meanwhile
 * stops at its next step and touches nothing more (no clean-up, no status): the acting pod goes on from the checkpoint in status.move, and
 * the two never work the same move at once for longer than it takes this pod to see the Lease go (the election's tick, 2 s).
 */
export function leading(what: string): void { if (!isLeader) throw new NotLeading(`${what}: this pod is no longer the acting control layer; the acting one goes on from the checkpoint`) }
const micro = () => new Date().toISOString().replace('Z', '000Z')
export const leaseSeen = new Map<string, { rv: string; at: number }>()
/** When a lease that does not exist was first seen so, for a pod that waits `waitS` before it makes it. */
export const leaseMissingSince = new Map<string, number>()
/**
 * Takes or renews the Lease. Another holder's is taken over only when it has not changed for `durS` seconds on this pod's own clock, and
 * a pod with `waitS` (the preference: leaseWaitS) waits that much longer, whether the lease is stale or does not exist yet; its own
 * lease it renews at once.
 */
export async function acquireLease(ns: string, name: string, holder: string, durS: number, waitS = 0): Promise<boolean> {
  const path = `/apis/coordination.k8s.io/v1/namespaces/${ns}/leases`
  const got = await kube('GET', `${path}/${name}`)
  const key = `${ns}/${name}`
  if (got.status === 404) {
    if (waitS > 0) {
      const since = leaseMissingSince.get(key) ?? Date.now()
      leaseMissingSince.set(key, since)
      if (Date.now() - since < waitS * 1000) return false
    }
    const made = await kube('POST', path, { apiVersion: 'coordination.k8s.io/v1', kind: 'Lease', metadata: { name, namespace: ns }, spec: { holderIdentity: holder, leaseDurationSeconds: durS, acquireTime: micro(), renewTime: micro(), leaseTransitions: 0 } })
    leaseMissingSince.delete(key)
    return made.status < 300
  }
  ok(got, `read lease ${name}`)
  leaseMissingSince.delete(key)
  const l = got.json
  const rv = l.metadata.resourceVersion as string
  const seen = leaseSeen.get(key)
  if (!seen || seen.rv !== rv) leaseSeen.set(key, { rv, at: Date.now() })
  const mine = l.spec.holderIdentity === holder
  if (!mine && Date.now() - leaseSeen.get(key)!.at <= (durS + waitS) * 1000) return false
  const next = { ...l, spec: { ...l.spec, holderIdentity: holder, leaseDurationSeconds: durS, renewTime: micro(), ...(mine ? {} : { acquireTime: micro(), leaseTransitions: (l.spec.leaseTransitions ?? 0) + 1 }) } }
  const r = await kube('PUT', `${path}/${name}`, next) // carries the resourceVersion read above: refused if anyone wrote since
  if (r.status >= 300) return false
  leaseSeen.set(key, { rv: r.json.metadata.resourceVersion, at: Date.now() })
  return true
}
export async function leaderTick(waitS = LEASE_WAIT_S) {
  const was = isLeader
  isLeader = await acquireLease(NS, 'peat-control-leader', ME, LEASE_S, waitS).catch(() => false)
  if (isLeader !== was) console.log(`leader: ${ME} ${isLeader ? 'is now the acting control layer' : 'is no longer the acting control layer'}`)
}
/** Pods of ours that Deployments own on a machine this layer has declared dead (a control layer or gateway pod): deleted at once so that their Service endpoints go and the Deployment makes the next one elsewhere. */
export async function reapHaPods() {
  for (const ns of [NS, GW_NS]) {
    const pods = ok(await kube('GET', `/api/v1/namespaces/${ns}/pods?labelSelector=peat-ha%3Dtrue`), 'list ha pods').json.items as any[]
    for (const p of pods) {
      // a pod that ended (a rollout's old pod reads `Error`) is removed; a pod on a dead machine is replaced
      if (p.status?.phase !== 'Failed' && !nodeStates.get(p.spec?.nodeName)?.dead) continue
      console.log(`reconcile: replacing ${ns}/${p.metadata.name}: ${p.status?.phase === 'Failed' ? 'it has ended' : `on dead machine ${p.spec.nodeName}`}`)
      bump('ha_pods_replaced_total')
      await kube('DELETE', `/api/v1/namespaces/${ns}/pods/${p.metadata.name}`, { gracePeriodSeconds: 0 })
    }
  }
}
export async function gatewayPeers(): Promise<{ name: string; ip: string }[]> {
  const pods = ok(await kube('GET', `/api/v1/namespaces/${GW_NS}/pods?labelSelector=app%3Dpeat-gateway`), 'list gateways').json.items as any[]
  return pods.filter((p) => !p.metadata.deletionTimestamp && p.status?.podIP && podReady(p) && !nodeStates.get(p.spec?.nodeName)?.dead).map((p) => ({ name: p.metadata.name as string, ip: p.status.podIP as string }))
}
