// Part of the control layer's program (src/control.ts says what the program is): the storage controller's compute hooks.
import { CNS } from './config'
import { kube, ok, pageserverHost } from './cluster'
import { getDb, listDbs } from './db-records'
import { adminToken, livePod, psConnstr, refreshSpec } from './compute'
import { nodeStates, replaceCompute } from './watch'

// ---- the compute hook: the tenant's pageserver moved. Repoint each running compute of the tenant: ask compute_ctl to reconfigure (its /configure takes a whole spec), else restart the compute.
// Every compute of the tenant is handled at once (a compute on a machine that is gone must not hold the others' repoint for its 20 s). A sleeping database's spec is NOT refreshed here (a wake writes a fresh one):
// an earlier version listed every database record on every notification, and with 1,001 databases and about 680 tenants moved at once that made a pageserver's loss take 76 s to reach a compute instead of 31 s (2026-11-19).
export async function repoint(tenant: string, nodeId: number): Promise<{ repointed: string[]; restarted: string[]; skipped: string[] }> {
  const out = { repointed: [] as string[], restarted: [] as string[], skipped: [] as string[] }
  const pods = ok(await kube('GET', `/api/v1/namespaces/${CNS}/pods?labelSelector=app%3Dpeat-compute%2Ctenant%3D${tenant}`), 'list pods').json.items as any[]
  const running = new Set<string>()
  await Promise.all(pods.map(async (p) => {
    if (p.metadata.deletionTimestamp) return
    const name = p.metadata.labels.compute as string
    // a pod with no address yet (being made after a replacement) reads its spec when it starts: bring the stored one up to date
    if (!p.status?.podIP) { const dd = await getDb(name); if (dd) await refreshSpec(dd).catch(() => {}); return }
    running.add(name)
    const d = await getDb(name)
    if (!d) return
    const specSecret = ok(await kube('GET', `/api/v1/namespaces/${CNS}/secrets/compute-${name}`), 'read spec').json.data['config.json']
    const cfg = JSON.parse(Buffer.from(specSecret, 'base64').toString())
    cfg.spec.pageserver_connstring = psConnstr(pageserverHost(nodeId))
    await kube('PATCH', `/api/v1/namespaces/${CNS}/secrets/compute-${name}`, { stringData: { 'config.json': JSON.stringify(cfg) } }, 'application/merge-patch+json')
    if (nodeStates.get(p.spec?.nodeName)?.dead) { out.skipped.push(name); return } // the reconciler replaces it, from the spec just written
    let done = false
    try {
      const r = await fetch(`http://${p.status.podIP}:3080/configure`, { method: 'POST', headers: { 'content-type': 'application/json', authorization: `Bearer ${await adminToken()}` }, body: JSON.stringify(cfg), signal: AbortSignal.timeout(20_000) })
      done = r.ok
      if (!r.ok) console.log(`configure ${name}: ${r.status} ${(await r.text()).slice(0, 200)}`)
    } catch (e) { console.log(`configure ${name} failed: ${e}`) }
    if (done) out.repointed.push(name)
    else {
      // fall back: a new compute from the updated spec (open sessions are lost): delete the pod, the Deployment makes the next
      await replaceCompute(p, d, 'the hook could not reconfigure it')
      out.restarted.push(name)
    }
  }))
  return out
}


// ---- the compute hook, second kind: a timeline's safekeepers changed. The controller sends the new generation and the members' host names (the port is the safekeepers' libpq port, 5454).
export async function resafekeepers(tenant: string, timeline: string, generation: number, hosts: string[]): Promise<{ configured: string[]; replaced: string[]; stored: string[] }> {
  const out = { configured: [] as string[], replaced: [] as string[], stored: [] as string[] }
  if (!hosts.length) return out
  const dbs = (await listDbs()).filter((d) => d.tenant === tenant && d.timeline === timeline && d.mode === 'primary')
  await Promise.all(dbs.map(async (d) => {
    const got = await kube('GET', `/api/v1/namespaces/${CNS}/secrets/compute-${d.name}`)
    if (got.status !== 200) return
    const cfg = JSON.parse(Buffer.from(got.json.data['config.json'], 'base64').toString())
    cfg.spec.safekeeper_connstrings = hosts.map((h) => `${h}:5454`)
    cfg.spec.safekeepers_generation = generation
    await kube('PATCH', `/api/v1/namespaces/${CNS}/secrets/compute-${d.name}`, { stringData: { 'config.json': JSON.stringify(cfg) } }, 'application/merge-patch+json')
    out.stored.push(d.name)
    const pod = await livePod(d.name)
    if (!pod?.status?.podIP) return
    let done = false
    try {
      const r = await fetch(`http://${pod.status.podIP}:3080/configure`, { method: 'POST', headers: { 'content-type': 'application/json', authorization: `Bearer ${await adminToken()}` }, body: JSON.stringify(cfg), signal: AbortSignal.timeout(20_000) })
      done = r.ok
      if (!r.ok) console.log(`configure ${d.name}: ${r.status} ${(await r.text()).slice(0, 200)}`)
    } catch (e) { console.log(`configure ${d.name} failed: ${e}`) }
    if (done) out.configured.push(d.name)
    else { await replaceCompute(pod, d, 'the hook could not reconfigure it for the new safekeepers'); out.replaced.push(d.name) }
  }))
  return out
}
