// Part of the control layer's program (src/control.ts says what the program is): two control layer pods, one acting at a time.
import { randomBytes } from 'node:crypto'
import { CONTROL_MACHINES, CONTROL_PREFERRED_MACHINE, GW_NS, NS, OWN_MACHINE } from './config'
import { ACTING_LABEL } from '../names'
import { leaseWaitS } from '../storage-spec'
import { kube, ok } from './cluster'
import { podReady } from './compute'
import { bump, nodeStates } from './watch'

// ---- two control layer pods, one acting at a time
// A Lease `peat-control-leader` in this namespace, taken and renewed by compare-and-swap on its resourceVersion (the Kubernetes API refuses a write made on a stale version, so two pods cannot both hold it). A pod that
// does not see the Lease change for LEASE_S seconds takes it over (it watches for change on its own clock, as client-go's leader election does, so no clock of another machine is compared). Only the pod that holds it
// taints machines and reconciles computes; both pods serve every call (the state is Kubernetes objects) and both probe the machines (so a new leader already knows which are dead). With `control.outside`
// only the acting pod is sent calls: it carries a label (ACTING_LABEL) that the Service of the control layer selects by (below, `actingLabelTick`).
// The same arbitration serves the gateways' sleep decision (`POST /gateway/lease`): a second Lease, held by the gateway pod that last asked and kept for 15 s after its last ask.
export const ME = process.env['POD_NAME'] ?? `control-${randomBytes(3).toString('hex')}`
const LEASE_S = Number(process.env['LEASE_S'] ?? '10')
// With `control.outside` the first machine named is preferred to act: a pod on any other waits this many seconds more before it contends (a
// missing lease is made, a stale one taken over), so the preferred pod, when it is up, gets there first. It is a preference of the moment of
// contention alone: the pod that holds the lease renews it whichever machine it is on, and nothing hands the lease back to the preferred pod.
// Doing so would end, on the pod that gives it up, every move, rollover and replacement under way (`leading`, below), as a failure does.
const PREFER_WAIT_S = Number(process.env['LEASE_PREFER_WAIT_S'] ?? '5')
export const LEASE_WAIT_S = leaseWaitS(CONTROL_PREFERRED_MACHINE, OWN_MACHINE, PREFER_WAIT_S)
/**
 * The renew deadline (client-go's, in its election): a pod stops acting once its last successful renew began more than LEASE_S less a margin
 * ago (3 s by default: 7 of the 10), whether or not a tick has returned. Another pod takes the lease only when it has not changed for
 * LEASE_S on that pod's clock, counted from when it saw the last renew, which is after the renew began, so the two never act at once.
 * Without it the holder dropped `isLeader` only when its tick returned, and a call to the API server may take 15 s (cluster.ts).
 */
const RENEW_MARGIN_S = Number(process.env['LEASE_RENEW_MARGIN_S'] ?? '3')
export const RENEW_DEADLINE_MS = Math.max(1000, (LEASE_S - RENEW_MARGIN_S) * 1000)
export let isLeader = false
/** When the renew that made this pod the acting one began (the clock reads at the start of the call, never at its end: the lease was written somewhere in between). */
let renewedAt = 0
/**
 * Whether this pod is the acting control layer now: `isLeader`, unless its last renew is older than the deadline, which ends it (logged once).
 * Every `isLeader` reader sees it end within a second (the watchdog in control.ts calls this); `leading` reads it at once.
 */
export function leaseHeld(now = Date.now()): boolean {
  if (isLeader && now - renewedAt > RENEW_DEADLINE_MS) {
    isLeader = false
    console.log(`leader: ${ME} has not renewed the lease for ${Math.round((now - renewedAt) / 1000)} s (the deadline is ${RENEW_DEADLINE_MS / 1000} s of ${LEASE_S}): it is no longer the acting control layer`)
  }
  return isLeader
}
/** Thrown where a move's next step is the acting control layer's alone and this pod no longer is it. */
export class NotLeading extends Error {}
/**
 * A move, its switch and its way back run for minutes in the background of the pod that began them. A pod that loses the Lease meanwhile
 * stops at its next step and touches nothing more (no clean-up, no status): the acting pod goes on from the checkpoint in status.move, and
 * the two never work the same move at once: this pod stops at the renew deadline (`leaseHeld`), before another may take the lease, even when its
 * election tick is waiting on an API call that has not returned.
 */
export function leading(what: string): void { if (!leaseHeld()) throw new NotLeading(`${what}: this pod is no longer the acting control layer; the acting one goes on from the checkpoint`) }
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
  // a lease its holder gave up (an empty holder: `releaseLease`) is taken at once, after the preference's wait alone; any other not mine, when it has not changed for `durS` besides
  const released = !l.spec.holderIdentity
  if (!mine) {
    const since = Date.now() - leaseSeen.get(key)!.at
    if (released ? since < waitS * 1000 : since <= (durS + waitS) * 1000) return false
  }
  const next = { ...l, spec: { ...l.spec, holderIdentity: holder, leaseDurationSeconds: durS, renewTime: micro(), ...(mine ? {} : { acquireTime: micro(), leaseTransitions: (l.spec.leaseTransitions ?? 0) + 1 }) } }
  if (election.stopping && holder === ME) return false // told to stop meanwhile: this pod takes no lease again
  const r = await kube('PUT', `${path}/${name}`, next) // carries the resourceVersion read above: refused if anyone wrote since
  if (r.status >= 300) return false
  leaseSeen.set(key, { rv: r.json.metadata.resourceVersion, at: Date.now() })
  return true
}
/**
 * Gives the Lease up when this pod is told to stop (SIGTERM: a drain, a rollout, a delete): the holder is emptied, so the other pod takes it at
 * its next tick (after the preference's wait, for a pod that is not on the preferred machine) and does not wait the lease's ten seconds out. Only
 * the pod that holds it releases it, on the version it read (the API refuses the write if anyone wrote since); this pod stops acting first.
 * Returns whether a lease was released.
 */
export async function releaseLease(ns = NS, name = 'peat-control-leader', holder = ME): Promise<boolean> {
  isLeader = false
  election.stopping = true
  const path = `/apis/coordination.k8s.io/v1/namespaces/${ns}/leases/${name}`
  const got = await kube('GET', path)
  if (got.status >= 300 || got.json?.spec?.holderIdentity !== holder) return false
  const r = await kube('PUT', path, { ...got.json, spec: { ...got.json.spec, holderIdentity: '', renewTime: micro() } })
  if (r.status >= 300) return false
  console.log(`leader: ${holder} released the lease on its way out`)
  return true
}
/**
 * On SIGTERM the pod gives the lease up (within `graceMs`, the API server being slow or gone), then takes no new call and lets the calls it is
 * serving finish (within `drainMs`, under the pod's 30 s of grace) before it exits: a wake cut half way is not tried again by a gateway (the
 * caller is closed and the wake counted as timed out), so the exit waits for it. `proc`, `exit` and the times are the process's own but for a test.
 */
export function releaseOnTerm(server: { stop(): unknown; readonly pendingRequests: number }, o: { proc?: { once(sig: 'SIGTERM', f: () => void): unknown }; exit?: (code: number) => void; graceMs?: number; drainMs?: number } = {}): void {
  const { proc = process, exit = (c: number) => process.exit(c), graceMs = 5000, drainMs = 20_000 } = o
  proc.once('SIGTERM', () => {
    void (async () => {
      await Promise.race([releaseLease().catch(() => false), new Promise((res) => setTimeout(res, graceMs))])
      // no new call (the Service has already dropped this pod), the ones in hand finish
      try { server.stop() } catch { /* already stopped */ }
      const until = performance.now() + drainMs
      while (server.pendingRequests > 0 && performance.now() < until) await new Promise((res) => setTimeout(res, 50))
      exit(0)
    })()
  })
}
/**
 * The election's own state. `ticked`: it has ticked once since the program began (before that this pod does not know whether the lease is its
 * own). `stopping`: this pod is told to stop, so it takes no lease again (the one it just gave up is empty, and would be its own to take).
 */
export const election = { ticked: false, stopping: false }
export async function leaderTick(waitS = LEASE_WAIT_S) {
  if (election.stopping) return
  const was = isLeader
  const began = Date.now()
  const got = await acquireLease(NS, 'peat-control-leader', ME, LEASE_S, waitS).catch(() => false)
  election.ticked = true
  // told to stop while this tick was in flight: the lease was given up (or is being) and a renew that returns now must not make the pod the acting one again; a lease this tick took after the release is given up once more
  if (election.stopping) {
    isLeader = false
    if (got) await releaseLease().catch(() => false)
    return
  }
  // a renew that took longer than the deadline (a slow API server) leaves the lease this pod's but does not make it the acting one: the next tick, if quick, does
  isLeader = got && Date.now() - began <= RENEW_DEADLINE_MS
  if (isLeader) renewedAt = began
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

/**
 * With `control.outside` (CONTROL_MACHINES set) the Service of the control layer selects the pod that carries ACTING_LABEL, so that a spare on
 * a distant machine is sent no calls (a wake, the pooler's login, the gateways' lease, the computes' addresses) that would cross its link,
 * and none while its link to the platform is down and its /healthz still answers. Every second each pod reads the control layer's pods:
 * the acting pod (`leaseHeld`) puts the label on itself first, and takes it off every other pod, which is how a pod that cannot reach the
 * API server (the reason it lost the lease) loses a label it cannot remove itself; a pod that is not the acting one takes it off itself only
 * (it never touches another's). A pod whose container restarted keeps its label on the pod object: this read, not memory, finds it.
 * Returns what it changed, for the log and the tests. Without `control.outside` nothing is labelled and the Service selects every pod.
 */
export async function actingLabelTick(enabled = CONTROL_MACHINES.length > 0): Promise<string[]> {
  if (!enabled) return []
  const acting = leaseHeld()
  const pods = (ok(await kube('GET', `/api/v1/namespaces/${NS}/pods?labelSelector=app%3Dpeat-control`), 'list the control layer pods').json.items as any[]).filter((p) => !p.metadata.deletionTimestamp)
  // a merge patch: a value sets the label, null takes it off
  const set = (name: string, on: boolean) => {
    const labels = { [ACTING_LABEL]: on ? 'true' : null }
    return kube('PATCH', `/api/v1/namespaces/${NS}/pods/${name}`, { metadata: { labels } }, 'application/merge-patch+json')
  }
  const did: string[] = []
  const mine = pods.find((p) => p.metadata.name === ME)
  actingLabelled = mine?.metadata?.labels?.[ACTING_LABEL] === 'true'
  // the label goes on first, then off the others: for the moment between there are two endpoints, never none
  if (acting && mine && !actingLabelled) {
    if (!leaseHeld()) return did
    ok(await set(ME, true), `label ${ME} as the acting control layer`)
    actingLabelled = true
    did.push(`${ME} labelled`)
  }
  for (const p of pods) {
    const name = p.metadata.name as string
    if (p.metadata?.labels?.[ACTING_LABEL] !== 'true' || (name === ME && acting)) continue
    // another pod's label is taken off by the acting pod only; a pod that is not acting takes off its own, but not before its election
    // has ticked once: a container that restarted in the acting pod has not renewed yet, and its label is the Service's only endpoint
    if (name !== ME && !acting) continue
    if (name === ME && !election.ticked) continue
    // the lease may have gone while the pods were read or the last one was patched: another pod's label is not touched without it
    if (name !== ME && !leaseHeld()) break
    ok(await set(name, false), `take the acting label off ${name}`)
    if (name === ME) actingLabelled = false
    did.push(`${name} unlabelled`)
  }
  if (did.length) console.log(`leader: acting label: ${did.join(', ')}`)
  return did
}
/** Whether this pod carries the label, as the last read of the pods found it (the metric `peat_control_acting_label`). */
export let actingLabelled = false
