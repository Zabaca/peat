// Part of the control layer's program (src/control.ts says what the program is): two control layer pods, one acting at a time.
import { randomBytes } from 'node:crypto'
import { GW_NS, NS } from './config'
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
export async function acquireLease(ns: string, name: string, holder: string, durS: number): Promise<boolean> {
  const path = `/apis/coordination.k8s.io/v1/namespaces/${ns}/leases`
  const got = await kube('GET', `${path}/${name}`)
  if (got.status === 404) {
    const made = await kube('POST', path, { apiVersion: 'coordination.k8s.io/v1', kind: 'Lease', metadata: { name, namespace: ns }, spec: { holderIdentity: holder, leaseDurationSeconds: durS, acquireTime: micro(), renewTime: micro(), leaseTransitions: 0 } })
    return made.status < 300
  }
  ok(got, `read lease ${name}`)
  const l = got.json
  const key = `${ns}/${name}`
  const rv = l.metadata.resourceVersion as string
  const seen = leaseSeen.get(key)
  if (!seen || seen.rv !== rv) leaseSeen.set(key, { rv, at: Date.now() })
  const mine = l.spec.holderIdentity === holder
  if (!mine && Date.now() - leaseSeen.get(key)!.at <= durS * 1000) return false
  const next = { ...l, spec: { ...l.spec, holderIdentity: holder, leaseDurationSeconds: durS, renewTime: micro(), ...(mine ? {} : { acquireTime: micro(), leaseTransitions: (l.spec.leaseTransitions ?? 0) + 1 }) } }
  const r = await kube('PUT', `${path}/${name}`, next) // carries the resourceVersion read above: refused if anyone wrote since
  if (r.status >= 300) return false
  leaseSeen.set(key, { rv: r.json.metadata.resourceVersion, at: Date.now() })
  return true
}
export async function leaderTick() {
  const was = isLeader
  isLeader = await acquireLease(NS, 'peat-control-leader', ME, LEASE_S).catch(() => false)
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
