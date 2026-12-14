// Part of the control layer's program (src/control.ts says what the program is): the storage controller's compute hooks.
import { CNS } from './config'
import { kube, ok, pageserverHost } from './cluster'
import { getDb, listDbs } from './db-records'
import { livePod, postConfigure, psConnstr, readStoredSpec, refreshSpec, storeSpec, withComputeLock } from './compute'
import { nodeStates, replaceCompute } from './watch'
import { isStandbyPod } from '../rollover'
import { dbObjects, recordObjects } from './db-records'

// ---- the compute hook: the tenant's pageserver moved. Repoint each running compute of the tenant: ask compute_ctl to reconfigure (its /configure takes a whole spec), else restart the compute.
// Every compute of the tenant is handled at once (a compute on a machine that is gone must not hold the others' repoint for its 20 s). A sleeping database's spec is NOT refreshed here (a wake writes a fresh one):
// an earlier version listed every database record on every notification, and with 1,001 databases and about 680 tenants moved at once that made a pageserver's loss take 76 s to reach a compute instead of 31 s (2026-11-19).
/** What a hook waits for a compute_ctl that answers 412 (it is applying another spec) before it gives the compute up and replaces it: 5 more tries, 2 s apart. */
/** A hook answered with a failure that the storage controller asks again about (503: it is a status the controller retries; a 500 it counts as permanent for that call and leaves the notification pending). */
export class HookRetry extends Error { readonly status = 503 }
const HOOK_BUSY_RETRY = { retryBusy: 5, retryMs: 2000 }
export async function repoint(tenant: string, nodeId: number): Promise<{ repointed: string[]; restarted: string[]; skipped: string[] }> {
  const out = { repointed: [] as string[], restarted: [] as string[], skipped: [] as string[] }
  const pods = ok(await kube('GET', `/api/v1/namespaces/${CNS}/pods?labelSelector=app%3Dpeat-compute%2Ctenant%3D${tenant}`), 'list pods').json.items as any[]
  const running = new Set<string>()
  const unwritten: string[] = []
  const rollovers = new Map((await recordObjects()).map((o) => [String(o.metadata.name), o.status?.rollover]))
  // a rollover's switch stops the old compute and promotes the standby with a spec of its own, built from where the tenant is attached then: a hook that came meanwhile is asked again (the controller does), and finds the new compute
  if (pods.some((p) => rollovers.get(String(p.metadata.labels?.compute))?.phase === 'switching')) throw new HookRetry('a compute of the tenant is being rolled over: asked again')
  await Promise.all(pods.map(async (p) => {
    if (p.metadata.deletionTimestamp) return
    const name = p.metadata.labels.compute as string
    // a rollover's standby is made from its own spec and is pointed by the promotion, not by a hook
    if (isStandbyPod(p, rollovers.get(name))) return
    // a pod with no address yet (being made after a replacement) reads its spec when it starts: bring the stored one up to date
    if (!p.status?.podIP) { const dd = await getDb(name); if (dd) await refreshSpec(dd).catch(() => {}); return }
    running.add(name)
    const d = await getDb(name)
    if (!d) return
    // read, change, write and post under the compute's lock, so that no other call to its compute_ctl or write of its spec comes between; a 412 (compute_ctl busy) is waited out before the compute is given up on
    const result = await withComputeLock(name, async () => {
      const stored = await readStoredSpec(name)
      if (!stored) throw new Error(`read spec: compute-${name} has none`)
      const cfg = stored.cfg
      cfg.spec.pageserver_connstring = psConnstr(pageserverHost(nodeId))
      // the post goes out even when the write did not: the compute is pointed at the new pageserver, and the answer below is a failure so that the controller asks again and the spec is written then
      if (!(await storeSpec(name, cfg))) unwritten.push(name)
      if (nodeStates.get(p.spec?.nodeName)?.dead) return 'skipped' as const // the reconciler replaces it, from the spec just written
      const r = await postConfigure(p.status.podIP, cfg, HOOK_BUSY_RETRY)
      if (!r.ok) console.log(`configure ${name}: ${r.why}`)
      return r.ok ? 'done' as const : 'failed' as const
    })
    if (result === 'skipped') { out.skipped.push(name); return }
    const done = result === 'done'
    if (done) out.repointed.push(name)
    else {
      // fall back: a new compute from the updated spec (open sessions are lost): delete the pod, the Deployment makes the next
      await replaceCompute(p, d, 'the hook could not reconfigure it')
      out.restarted.push(name)
    }
  }))
  if (unwritten.length) throw new HookRetry(`the new pageserver could not be written into the stored spec of ${unwritten.join(', ')} (the computes were pointed at it): asked again`)
  return out
}


// ---- the compute hook, second kind: a timeline's safekeepers changed. The controller sends the new generation and the members' host names (the port is the safekeepers' libpq port, 5454).
export async function resafekeepers(tenant: string, timeline: string, generation: number, hosts: string[]): Promise<{ configured: string[]; replaced: string[]; stored: string[] }> {
  const out = { configured: [] as string[], replaced: [] as string[], stored: [] as string[] }
  const unwritten: string[] = []
  if (!hosts.length) return out
  const dbs = (await listDbs()).filter((d) => d.tenant === tenant && d.timeline === timeline && d.mode === 'primary')
  if ((await dbObjects()).some((o) => dbs.some((d) => d.name === o.metadata.name) && o.status?.rollover?.phase === 'switching')) throw new HookRetry('a compute of the timeline is being rolled over: asked again')
  await Promise.all(dbs.map(async (d) => {
    const pod = await livePod(d.name)
    const result = await withComputeLock(d.name, async () => {
      const stored = await readStoredSpec(d.name)
      if (!stored) return 'none' as const
      const cfg = stored.cfg
      cfg.spec.safekeeper_connstrings = hosts.map((h) => `${h}:5454`)
      cfg.spec.safekeepers_generation = generation
      if (!(await storeSpec(d.name, cfg))) unwritten.push(d.name) // the post goes out all the same, and the answer is a failure, so that the controller asks again
      else out.stored.push(d.name)
      if (!pod?.status?.podIP) return 'nopod' as const
      const r = await postConfigure(pod.status.podIP, cfg, HOOK_BUSY_RETRY)
      if (!r.ok) console.log(`configure ${d.name}: ${r.why}`)
      return r.ok ? 'done' as const : 'failed' as const
    })
    if (result === 'none' || result === 'nopod') return
    const done = result === 'done'
    if (done) out.configured.push(d.name)
    else { await replaceCompute(pod, d, 'the hook could not reconfigure it for the new safekeepers'); out.replaced.push(d.name) }
  }))
  if (unwritten.length) throw new HookRetry(`the new safekeepers could not be written into the stored spec of ${unwritten.join(', ')} (the computes were given them): asked again`)
  return out
}
