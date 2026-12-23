// The platform's control layer: the small program that turns "a database" into Neon's terms (a tenant, a timeline, a compute), and keeps
// the storage it runs on whole. Two pods of it run, one acting at a time (a Lease, below); both serve every call.
//   - The namespaces are the install's (src/names.ts): the control layer, the storage and the records in the platform namespace, the
//     computes in the compute namespace, the gateways in theirs and each database's name in the database namespace.
//   - Every pod it makes selects the platform's machines and tolerates their taint (the computes run tenants' SQL), has no service
//     account token, and carries a TLS certificate of its own: a cert-manager Certificate per database for `<db>.<database namespace>.svc`
//     (the platform's CA signs it), and an ExternalName Service `<db>` in the database namespace that leads to the gateways' one front door.
//   - It sees only the platform's machines: nodes are listed by the machine label, so its probes, its "half the machines at once" rule and
//     its dead taint cover them and no other (an admission rule also refuses its account any change to any other node).
//   - The safekeeper's pod is `storage-spec.ts`'s, the same one the platform starts with.
//   - The WAL trim reads each timeline at most hourly and lists the store only when its floor has moved (a 30 s cycle over 150 timelines
//     would be about 13 million listings a month).
// Its records are the Database objects (the status of each holds its record); its other marks are ConfigMaps and Secrets in the platform
// namespace. Run by Bun from the control image, under the account `peat-control`.
// The program is this file, which answers the calls and starts the loops, and the files of src/control/, one per part of the work.
import { dryRefusal, restoreCopy } from './records-copy'
import { callerVerdict, CONTROLLER_ASK_MS, controllerWait, decommissionDecision, refusalWhileMoving, type MemberAt, memoryGauges, moveDecision, totalLossEvidence } from './storage-spec'
import { copyRecords, type Db, DB_API, dbObjectPath, HELD_SELECTOR, purgeHeld } from './records'
import { DB_NAME, DRILL, NEW_DB_NAME } from './databases'
import { GROUP } from './names'
import { CNS, CONTROL_MACHINES, DB_NS, GW_NS, KEEPER_MACHINES, NS, SK_MAX_ID, SK_SUFFIX } from './control/config'
import { hookTokenOk, kube, ok, scoped, storcon } from './control/cluster'
import { dbObject, forgetDbs, getDb, listDbs, recordOf, RECORDS } from './control/db-records'
import { depPath, livePod, PROBE_EVERY_MS } from './control/compute'
import { makeLookups, poolerLogin, pooledCert, readyForPooling } from './control/pooling'
import { ClosedDb, GoneDb, reconcilePooledNames, renewOwnCerts, shutTheDoor, startCompute, startPlaced, stopBehindTheDoor, stopCompute } from './control/database'
import { bump, certReloaded, counters, missingAttached, missingSince, nodeStates, nodeWarming, podFails, pollStorageNodes, probeNodes, reconcileComputes, recoveredAt, reloadRenewedCerts, witnessStates } from './control/watch'
import { trimmedAt, trimTimeline, WAL_TRIM_EVERY_S, walFloors, walTrimCycle } from './control/wal-trim'
import { firstStarted, gauges, keeperProblem, loop, readTimelines, registerSafekeeper, replacementOpen, retirementGate, replaceSafekeeper, seedSafekeepers, skJob, skJobHistory, skMachine, skSeen, skStatefulSet, skWatch } from './control/safekeepers'
import { actingLabelled, actingLabelTick, acquireLease, gatewayPeers, isLeader, leaderTick, leaseHeld, leaseSeen, ME, releaseOnTerm } from './control/leader'
import { notDeleting, reconcileNames, restartStaleComputes } from './control/calls'
import { MOVE_STATES_DONE } from './control/move-run'
import { growCompute, reconcileDatabases, reconcileSizes, recoverDatabase } from './control/databases-run'
import { clusterOne, clusters, computeAddrs, computeUsage, json, read, routePortUsage, routeRows } from './control/gateway-view'
import { repoint, resafekeepers, HookRetry } from './control/hooks'
import { reconcileRollovers } from './control/rollover'
import { copyDeps, recordsCopy, recordsCopyCycle, recordsCopyMetrics } from './control/records-copy'
import { lfcStateCall, migrateLfcSecrets } from './control/lfc'
import { LFC_PATH } from './lfc'
import { currentDuringRollover, FAULT_ENV, faultFor, ROLL_ID, rolloverActive, standbyAnswer } from './rollover'

// ---- who may call what
// The API has no login (the network policy names its callers, and a `kubectl exec` or port-forward is the admin's). So a caller is held to the routes it uses, by the class its pod address says it is: the gateways (which accept
// connections from ANY pod of the cluster, so are the piece an attacker would reach first), the safekeepers (one question), the storage controller (its hook) and the computes (one question: a compute runs tenants' SQL). **It fails
// closed:** an address that is in no class gets `/healthz` and `/metrics` and nothing else (the kubelet's probes and Prometheus are such callers); only a call from the pod's own loopback (`kubectl exec`, a port-forward) is not
// narrowed. `/healthz` is answered before the caller is looked up, so every class reads it, listed for it below or not. A pod that is new (a replacement gateway, a restarted compute) is not in a map made seconds ago, so an address not found is looked up once more, fresh (at most twice a second), before it is called unknown.
// DB_NAME (databases.ts), NAMESPACE_NAME and POD_NAME are what a name in a path, a query or a body may be: the control layer builds a Kubernetes API path from it with its own token, so it never carries a `/` or a `..`.
const NAMESPACE_NAME = /^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$/
const POD_NAME = /^[a-z0-9]([a-z0-9-]{0,250}[a-z0-9])?$/
const CALLER_ROUTES: Record<string, [string, RegExp][]> = {
  gateway: [
    ['GET', /^\/(healthz|metrics|clusters|services|compute-addrs|gateway\/peers)$/],
    ['GET', /^\/(cluster|route)\/[a-z][a-z0-9-]{0,30}$/],
    ['GET', /^\/pod\/[a-z0-9]([a-z0-9-]{0,250}[a-z0-9])?$/],
    ['POST', /^\/gateway\/lease$/],
    ['POST', /^\/db\/[a-z][a-z0-9-]{0,30}\/(start|stop)$/],
    // the pooled address: the pooler's login, a pooled name's certificate, a database readied for a pooled client
    ['GET', /^\/(pooler\/login|pooled-cert\/[a-z][a-z0-9-]{0,30})$/],
    ['POST', /^\/pooling\/[a-z][a-z0-9-]{0,30}$/],
  ],
  safekeeper: [['GET', /^\/sk\/\d+\/may-start-empty$/]],
  controller: [['PUT', /^\/hook\/[^/]+$/]],
  // and compute_ctl's own two calls for the cache's saved list (lfc.ts): a compute may read and write a list under a path made of its own tenant, timeline and endpoint, which the call checks against its token (the same pattern as LFC_PATH, lfc.ts: this table is read as text by a test)
  compute: [['GET', /^\/compute\/(current|standby)$/], ['POST', /^\/compute\/grow$/], ['GET', /^\/[0-9a-f]{32}\/[0-9a-f]{32}\/peat-[a-z][a-z0-9-]{0,35}\/lfc_state$/], ['PUT', /^\/[0-9a-f]{32}\/[0-9a-f]{32}\/peat-[a-z][a-z0-9-]{0,35}\/lfc_state$/]],
  unknown: [['GET', /^\/(healthz|metrics)$/]],
}
let callerCache: { at: number; ips: Promise<Map<string, string>> } | undefined
async function callerIps(fresh = false): Promise<Map<string, string>> {
  if (callerCache && Date.now() - callerCache.at < (fresh ? 500 : 3000)) return callerCache.ips
  const ips = (async () => {
    const m = new Map<string, string>()
    for (const p of ok(await kube('GET', `/api/v1/namespaces/${GW_NS}/pods`), 'list gateway pods').json.items as any[]) if (p.status?.podIP) m.set(p.status.podIP, 'gateway')
    const sel = encodeURIComponent('app in (safekeeper,storage-controller)')
    for (const p of ok(await kube('GET', `/api/v1/namespaces/${NS}/pods?labelSelector=${sel}`), 'list storage pods').json.items as any[]) if (p.status?.podIP) m.set(p.status.podIP, p.metadata.labels.app === 'safekeeper' ? 'safekeeper' : 'controller')
    for (const p of ok(await kube('GET', `/api/v1/namespaces/${CNS}/pods?labelSelector=app%3Dpeat-compute`), 'list compute pods').json.items as any[]) if (p.status?.podIP) m.set(p.status.podIP, 'compute')
    return m
  })()
  callerCache = { at: Date.now(), ips }
  ips.catch(() => { if (callerCache?.ips === ips) callerCache = undefined })
  return ips
}
/** The class a caller is held to: null for the pod's own loopback (not narrowed), `unknown` for an address in no class or when the API cannot be read. */
async function callerClass(address: string | undefined): Promise<string | null> {
  if (address && /^(127\.|::1$|::ffff:127\.)/.test(address)) return null
  if (!address) return 'unknown'
  const ip = address.replace(/^::ffff:/, '')
  try { return (await callerIps()).get(ip) ?? (await callerIps(true)).get(ip) ?? 'unknown' } catch { return 'unknown' }
}

// Names that start with `drill` are the platform drills': the control layer refuses to give one to anyone else, so a tenant's database can never be mistaken for a drill's and wiped or deleted by one.
// The drills say so with a header on their own calls (`x-peat-drill: 1`); this is a guard against a mistake, not against a caller who means it (every caller of the creating routes has an administrator's reach).
const reservedName = (name: unknown, req: Request) => typeof name === 'string' && name.startsWith('drill') && req.headers.get('x-peat-drill') !== '1'
const RESERVED_MESSAGE = { error: 'database names that start with drill are reserved for the platform drills' }

const hookLog: any[] = []
const server = Bun.serve({
  port: 8080,
  idleTimeout: 120,
  async fetch(req, server) {
    const reqAt = Date.now()
    const url = new URL(req.url)
    const path = url.pathname
    try {
      // before the caller is looked up: the lookup lists pods at the API server, and the kubelet's probe gives 1 s to answer, so a slow API would have a healthy process killed
      if (req.method === 'GET' && path === '/healthz') return json({ ok: true })
      const cls = await callerClass(server.requestIP(req)?.address)
      const verdict = cls ? callerVerdict(CALLER_ROUTES, cls, req.method, path) : 'pass'
      if (verdict === 'again') { bump('caller_not_listed_total'); console.log(`not yet: an address no piece is listed at may not ${req.method} ${path}: asked to call again`); return new Response(JSON.stringify({ error: 'this address is not listed as a piece of the platform (yet): call again' }), { status: 503, headers: { 'content-type': 'application/json', 'retry-after': '1' } }) }
      if (verdict === 'refuse') { bump('caller_refused_total'); console.log(`refused: a ${cls} may not ${req.method} ${path}`); return json({ error: `a ${cls} may not call this` }, 403) }
      // the storage controller's compute hook
      if (req.method === 'PUT' && path.startsWith('/hook/')) {
        if (!hookTokenOk(req.headers.get('authorization'))) { console.log(`hook ${path}: refused, no valid token`); bump('hook_refused_total'); return json({ error: 'unauthorized' }, 401) }
        const kind = path.slice('/hook/'.length)
        const body = await read(req)
        hookLog.push({ at: new Date().toISOString(), kind, body })
        if (hookLog.length > 200) hookLog.shift()
        console.log(JSON.stringify({ kind, body }))
        if (kind === 'notify-attach') {
          const node = body.shards?.[0]?.node_id as number | undefined
          if (node) {
            // answer 200 only after the computes were repointed, as the controller expects (it retries until it succeeds)
            const r = await repoint(body.tenant_id, node)
            console.log(`repoint ${body.tenant_id} -> node ${node}: ${JSON.stringify(r)}`)
          }
        }
        if (kind === 'notify-safekeepers') {
          // a timeline's safekeepers changed (one was replaced): the computes of that timeline carry the new set and generation, by /configure, else by a new pod
          const r = await resafekeepers(body.tenant_id, body.timeline_id, body.generation, (body.safekeepers ?? []).map((x: any) => x.hostname))
          console.log(`safekeepers of ${body.tenant_id}/${body.timeline_id} -> generation ${body.generation} ${JSON.stringify((body.safekeepers ?? []).map((x: any) => x.id))}: ${JSON.stringify(r)}`)
        }
        return json({})
      }
      // An operator's way to bring a database back under its own name after every safekeeper lost its data (`?dry=1` says what it would do and changes nothing). Held to the pod's own loopback like the routes below: no caller class lists it.
      const rec = path.match(/^\/db\/([a-z][a-z0-9-]{0,30})\/recover$/)
      if (req.method === 'POST' && rec) {
        // a real call runs on the acting control layer only (as a move does): two pods would each make a timeline, since the guard against a second call is in one pod's memory
        if (!isLeader && url.searchParams.get('dry') !== '1') {
          const lease = await kube('GET', `/apis/coordination.k8s.io/v1/namespaces/${NS}/leases/peat-control-leader`)
          return json({ error: `this pod is not the acting control layer: call the pod that holds the lease, ${lease.json?.spec?.holderIdentity ?? 'unknown'}` }, 409)
        }
        const r = await recoverDatabase(rec[1]!, url.searchParams.get('dry') === '1')
        return json(r.body, r.status)
      }
      // An operator's way to give up a safekeeper that cannot come back (a total loss: every member lost its disk, so none is replaced on its own). Held to the pod's own loopback by CALLER_ROUTES (no caller class lists it, so a
      // `kubectl port-forward` is the only way in). It refuses a member that answers; otherwise the member is decommissioned in the storage controller and its StatefulSet removed, and the seeding makes three again once none is left.
      // A database's history window and checkpoint (operator only, like decommission and move: no caller class lists it): `POST /db/<name>/history?days=30&checkpoint=60` sets the tenant's `pitr_interval` (how far back a
      // restore to a moment reaches) and `checkpoint_timeout` (how long a write may sit only in the pageserver's memory and the safekeepers before it is uploaded) through the storage controller. (A database that must be restorable for a month: 30 days and 60 seconds.)
      const hist = path.match(/^\/db\/([a-z][a-z0-9-]{0,30})\/history$/)
      if (req.method === 'POST' && hist) {
        const days = Number(url.searchParams.get('days') ?? ''), checkpoint = Number(url.searchParams.get('checkpoint') ?? '')
        if (!Number.isInteger(days) || days < 7 || days > 365) return json({ error: 'days is a whole number from 7 to 365' }, 400)
        if (!Number.isInteger(checkpoint) || checkpoint < 10 || checkpoint > 600) return json({ error: 'checkpoint is a whole number of seconds from 10 to 600' }, 400)
        const d = await getDb(hist[1]!)
        if (!d) return json({ error: `no database ${hist[1]}` }, 404)
        // PATCH, not PUT: a PUT replaces the tenant's whole config (read in the storage controller's `tenant_config_set`), a PATCH changes only the fields named (checked on a drill tenant: the other field kept its value)
        const r = await storcon('PATCH', '/v1/tenant/config', { tenant_id: d.tenant, pitr_interval: `${days}days`, checkpoint_timeout: `${checkpoint}s` })
        console.log(`history: ${d.name} (${d.tenant}): ${days} days, checkpoint ${checkpoint} s: ${r.status}`)
        return json({ database: d.name, tenant: d.tenant, days, checkpoint, status: r.status }, r.status < 300 ? 200 : 502)
      }
      // MOVE a live member to another machine (operator only, like decommission: no caller class lists it): a member is put on a keeper machine this way, by migrating it, never by wiping. `moveDecision` (storage-spec.ts) says when.
      const mv = path.match(/^\/sk\/(\d+)\/move$/)
      if (req.method === 'POST' && mv) {
        const id = Number(mv[1]), to = url.searchParams.get('to') ?? ''
        // the job runs on THIS pod and its guards (the one-job rule, the reruns) are the acting pod's: only the acting control layer may start a move
        if (!isLeader) {
          const lease = await kube('GET', `/apis/coordination.k8s.io/v1/namespaces/${NS}/leases/peat-control-leader`)
          return json({ error: `this pod is not the acting control layer: call the pod that holds the lease, ${lease.json?.spec?.holderIdentity ?? 'unknown'}` }, 409)
        }
        const list = await storcon('GET', '/control/v1/safekeeper')
        if (list.status !== 200 || !Array.isArray(list.json)) return json({ error: 'the storage controller did not answer' }, 503)
        const members: MemberAt[] = await Promise.all((list.json as any[]).filter((x) => !/^decom/i.test(String(x.scheduling_policy))).map(async (x) => ({
          id: x.id as number, scheduling_policy: String(x.scheduling_policy), machine: await skMachine(x.id),
          answers: await fetch(`http://${x.host}:${x.http_port}/v1/status`, { headers: scoped('safekeeperdata'), signal: AbortSignal.timeout(3000) }).then((r) => r.ok).catch(() => false),
        })))
        const platformMachines = [...nodeStates.keys()]
        const verdict = moveDecision({ id, target: to, members, keeperMachines: KEEPER_MACHINES, platformMachines, replacementOpen: await replacementOpen() })
        if (!verdict.allow) return json({ error: `safekeeper ${id} is not moved: ${verdict.why}` }, 409)
        if (KEEPER_MACHINES.includes(to)) {
          const why = await keeperProblem(to)
          if (why) return json({ error: why }, 409)
        }
        console.log(`sk-move: ${verdict.why}`)
        void replaceSafekeeper(id, list.json as any[], false, to)
        return json({ moving: id, to })
      }
      const decom = path.match(/^\/sk\/(\d+)\/decommission$/)
      if (req.method === 'POST' && decom) {
        const id = Number(decom[1])
        // a controller that is not back is a quick refusal that says what it waits for (the ask would hang a minute and answer 500); nothing is changed
        const back = controllerWait(await storcon('GET', '/control/v1/safekeeper', undefined, CONTROLLER_ASK_MS).catch(() => null))
        if (!back.allow) return json({ error: `safekeeper ${id} is not decommissioned: ${back.why}`, waitingFor: back.waitingFor, retryAfterS: back.retryAfterS }, 409)
        const list = back.list
        const sk = list.find((x) => x.id === id)
        if (!sk) return json({ error: `no safekeeper ${id}` }, 404)
        const highestId = Math.max(...list.map((x) => x.id as number))
        const answers = (h: any) => fetch(`http://${h.host}:${h.http_port}/v1/status`, { headers: scoped('safekeeperdata'), signal: AbortSignal.timeout(3000) }).then((r) => r.ok).catch(() => false)
        const live = list.filter((x) => x.id !== id && !/^decom/i.test(String(x.scheduling_policy)))
        let othersAnswering = (await Promise.all(live.map(answers))).filter(Boolean).length
        const answersItself = await answers(sk)
        // a member whose machine is gone is retired only once its replacement runs (`retirementWait`): the other way the control layer seeds its new members on the machine that is gone. A member that answers, one whose Node is there and one with no pod are never held here.
        if (!answersItself) {
          const wait = await retirementGate(id)
          if (!wait.allow) return json({ error: `safekeeper ${id} is not decommissioned: ${wait.why}`, waitingFor: wait.waitingFor, retryAfterS: wait.retryAfterS }, 409)
        }
        // Nobody answering is not evidence of a total loss (a box reboot or a blip on this pod silences every member): each other member must carry a lost-disk mark, or have its pod Running on a Ready node and still be silent after a minute
        let lossEvidenced = false
        if (!answersItself && othersAnswering === 0) {
          const info = await Promise.all(live.map(async (x) => ({
            lostMark: (await kube('GET', `/api/v1/namespaces/${NS}/configmaps/sk-lost-${x.id}`)).status === 200,
            podRunningOnReadyNode: await (async () => {
              const pod = await kube('GET', `/api/v1/namespaces/${NS}/pods/safekeeper-w${x.id}-0`)
              const node = pod.status === 200 ? pod.json?.spec?.nodeName : null
              if (!node || pod.json?.status?.phase !== 'Running') return false
              const n = await kube('GET', `/api/v1/nodes/${node}`)
              return n.status === 200 && (n.json?.status?.conditions ?? []).some((c: any) => c.type === 'Ready' && c.status === 'True')
            })(),
          })))
          if (info.every((i) => i.lostMark || i.podRunningOnReadyNode)) {
            const needWait = info.some((i) => !i.lostMark)
            let again: boolean[] = live.map(() => false)
            if (needWait) { await new Promise((r) => setTimeout(r, 60_000)); again = await Promise.all(live.map(answers)); othersAnswering = again.filter(Boolean).length }
            lossEvidenced = totalLossEvidence(info.map((i, k) => ({ ...i, silentAfterWait: !again[k] })))
          }
        }
        // read before the count: a count taken while the job moves timelines is one that is still falling
        const moving = skJob?.lost === id
        // the closing count is read only when it can decide (it is slow at many databases): not for a member that answers, nor when nobody does
        const count = answersItself || othersAnswering === 0 ? null : await readTimelines(id, sk.host, highestId, true).then((c) => ({ todo: c.todo.length, unknown: c.unknown, close: c.close })).catch(() => null)
        // a member only known to have lost its Node (`sk-nodegone-<id>`) may have its disk: that is never evidence of a loss (`decommissionDecision`)
        const nodeGone = await kube('GET', `/api/v1/namespaces/${NS}/configmaps/sk-nodegone-${id}`)
        const verdict = decommissionDecision({ answers: answersItself, othersAnswering, lossEvidenced, count, force: url.searchParams.get('force') === '1', goneMachine: nodeGone.status === 200 ? String(nodeGone.json?.data?.machine ?? 'its machine') : undefined })
        if (!verdict.allow) {
          const said = refusalWhileMoving({ id, why: verdict.why, answers: answersItself, moving })
          return json({ error: `safekeeper ${id} is not decommissioned: ${said.why}`, waitingFor: said.waitingFor, retryAfterS: said.retryAfterS, ...(count ?? {}) }, 409)
        }
        console.log(`sk-decommission: safekeeper ${id}: ${verdict.why}`)
        ok(await storcon('POST', `/control/v1/safekeeper/${id}/scheduling_policy`, { scheduling_policy: 'Decomissioned' }), 'decommission')
        await kube('DELETE', `/apis/apps/v1/namespaces/${NS}/statefulsets/safekeeper-w${id}`)
        await kube('DELETE', `/api/v1/namespaces/${NS}/configmaps/sk-replacement-${id}`)
        await kube('DELETE', `/api/v1/namespaces/${NS}/configmaps/sk-lost-${id}`)
        await kube('DELETE', `/api/v1/namespaces/${NS}/configmaps/sk-nodegone-${id}`)
        await kube('DELETE', `/api/v1/namespaces/${NS}/configmaps/sk-keeper-tried-${id}`)
        console.log(`sk-decommission: safekeeper ${id} decommissioned by an operator`)
        return json({ decommissioned: id })
      }
      // An operator's way to bring the records (ConfigMaps `db-<name>` labelled `peat-record`: what this layer kept before Database
      // objects, and the durable copy it keeps of each since) into Database objects, with the control layer's loops stopped from acting on
      // them until each is written (the COPYING mark), and to compare the two (records.ts, copyRecords). `?dry=1` compares and writes
      // nothing; `?held=<name>` (repeated) brings a deleted database back from its held data first. The ConfigMaps stay, marked
      // `peat-superseded`. Loopback only, like the routes below.
      if (req.method === 'POST' && path === '/records/copy') return json(await copyRecords(RECORDS, { dry: url.searchParams.get('dry') === '1', held: url.searchParams.getAll('held').filter((n) => HELD_SELECTOR.test(n)) }))
      // The copy of the records in the store (records-copy.ts): its state, a restore of it into a cluster that holds no records (`?dry=1` reports only), and a person's word that another cluster's copy is to go
      // (`replace` is the count the state shows). Loopback only. A restore and a take-over run on the acting pod, which holds the copy's writer.
      if (req.method === 'GET' && path === '/records-copy') return json({ leader: isLeader, ...recordsCopy.status })
      if (req.method === 'POST' && (path === '/records-copy/restore' || path === '/records-copy/take-over')) {
        const dry = url.searchParams.get('dry') === '1'
        const refused = dryRefusal(path, url.searchParams.has('dry'))
        if (refused) return json({ error: refused.error }, refused.status)
        if (!isLeader && !(dry && path === '/records-copy/restore')) {
          const lease = await kube('GET', `/apis/coordination.k8s.io/v1/namespaces/${NS}/leases/peat-control-leader`)
          return json({ error: `this pod is not the acting control layer: call the pod that holds the lease, ${lease.json?.spec?.holderIdentity ?? 'unknown'}` }, 409)
        }
        if (path === '/records-copy/take-over') { const n = Number(url.searchParams.get('replace')); const r = Number.isInteger(n) && n >= 0 ? await recordsCopy.takeOver(n) : { status: 400, body: { error: 'replace=<the number of records and logins the copy holds>' } }; return json(r.body, r.status) }
        // `from=previous/<time>.json` restores a kept copy, `missing=1` writes only what a cluster that lost some of its own records lacks
        const opts = { ...(url.searchParams.get('from') ? { from: url.searchParams.get('from')! } : {}), ...(url.searchParams.get('missing') === '1' ? { missing: true } : {}) }
        const r = dry ? await restoreCopy(copyDeps(), true, opts) : await recordsCopy.restore(false, opts)
        return json(r.body, r.status)
      }
      if (req.method === 'GET' && path === '/hook-log') return json(hookLog)
      // compute_ctl's save and read of its cache's list of pages (the "endpoint storage" its spec names: this layer)
      if ((req.method === 'GET' || req.method === 'PUT') && LFC_PATH.test(path)) return lfcStateCall(req, path)
      if (req.method === 'GET' && path === '/compute/current') {
        // is this pod still the current compute of its database? (asked by the compute pod's own shell when compute_ctl exits)
        const name = url.searchParams.get('name') ?? '', pod = url.searchParams.get('pod') ?? ''
        if (!DB_NAME.test(name) || !POD_NAME.test(pod)) return json({ current: false })
        const dep = await kube('GET', depPath(name))
        const cur = await livePod(name)
        // during a rollover's switch the old compute is never current (its compute_ctl has ended or is ending, and is never started again: the standby takes over)
        const rollover = (await dbObject(name))?.status?.rollover
        // newline-terminated: the pod's shell reads the answer with grep, which does not act on an unterminated last line until the connection closes
        return new Response(JSON.stringify({ current: dep.status === 200 && dep.json.spec.replicas === 1 && cur?.metadata?.name === pod && currentDuringRollover(cur, rollover) }) + '\n', { headers: { 'content-type': 'application/json' } })
      }
      if (req.method === 'GET' && path === '/compute/standby') {
        // which spec a pod made for a rollover starts from (standbyAnswer says what the answers mean); asked by the pod's own shell before compute_ctl, until it is told
        const name = url.searchParams.get('name') ?? '', roll = url.searchParams.get('roll') ?? ''
        if (!DB_NAME.test(name) || !ROLL_ID.test(roll)) return json({ as: 'hold' })
        const o = await dbObject(name)
        return new Response(JSON.stringify({ as: standbyAnswer(roll, o?.status?.rollover, faultFor(process.env[FAULT_ENV], name)) }) + '\n', { headers: { 'content-type': 'application/json' } })
      }
      if (req.method === 'POST' && path === '/compute/grow') {
        // a compute whose size is left to its use asks for room (its own watcher saw it hold three quarters of its limit)
        const name = url.searchParams.get('name') ?? '', pod = url.searchParams.get('pod') ?? '', held = Number(url.searchParams.get('held'))
        if (!DB_NAME.test(name) || !POD_NAME.test(pod) || !Number.isFinite(held)) return json({ grown: false, why: 'bad ask' }, 400)
        const r = await growCompute(name, pod, held, server.requestIP(req)?.address)
        return new Response(JSON.stringify(r.body) + '\n', { status: r.status, headers: { 'content-type': 'application/json' } })
      }
      if (req.method === 'POST' && path === '/wal-trim') {
        // one database now: ?db=<name>&dry=1 reads and reports without deleting; without dry it deletes (needs a look before: the first call with dry=0 only records the floor)
        const d = await getDb(url.searchParams.get('db') ?? '')
        if (!d) return json({ error: 'no such database' }, 404)
        return json(await trimTimeline(d.tenant, d.timeline, url.searchParams.get('dry') === '1'))
      }
      if (req.method === 'POST' && path === '/sk-replace/parallel') { if (!skJob) return json({ error: 'no replacement is running' }, 409); skJob.parallel = Math.max(1, Math.min(128, Number(url.searchParams.get('n') ?? '16'))); return json({ parallel: skJob.parallel }) }
      { const m = path.match(/^\/sk\/(\d+)\/may-start-empty$/)
        if (req.method === 'GET' && m) {
          const id = Number(m[1])
          const list = await storcon('GET', '/control/v1/safekeeper')
          if (list.status !== 200 || !Array.isArray(list.json)) return json({ allowed: false, reason: 'the storage controller did not answer' })
          if (!(list.json as any[]).some((x) => x.id === id)) return json({ allowed: true, reason: 'a new id' })
          const made = await kube('POST', `/api/v1/namespaces/${NS}/configmaps`, { apiVersion: 'v1', kind: 'ConfigMap', metadata: { name: `sk-lost-${id}`, namespace: NS, labels: { 'peat-sk-lost': 'true', 'peat-sk-open': 'true' } }, data: { id: String(id), at: new Date().toISOString() } })
          if (made.status < 300) console.log(`sk-replace: safekeeper ${id} asked to start on an empty disk: refused, marked lost`)
          return json({ allowed: false, reason: 'a registered member with an empty disk is lost' })
        }
        const up = path.match(/^\/sk-upgrade$/)
        if (req.method === 'POST' && up) {
          // regenerate one safekeeper's StatefulSet from the current template (same machine, same directory): a rolling restart of that one pod
          const id = Number(url.searchParams.get('id'))
          const cur = await kube('GET', `/apis/apps/v1/namespaces/${NS}/statefulsets/safekeeper-w${id}`)
          if (cur.status !== 200) return json({ error: 'no such statefulset' }, 404)
          const node = cur.json.spec.template.spec.nodeSelector['kubernetes.io/hostname'] as string
          const next = skStatefulSet(id, node) as any
          next.metadata.resourceVersion = cur.json.metadata.resourceVersion
          const r = await kube('PUT', `/apis/apps/v1/namespaces/${NS}/statefulsets/safekeeper-w${id}`, next)
          return json({ status: r.status, node })
        }
      }
      if (req.method === 'POST' && path === '/sk-register') {
        // Registers a safekeeper that exists: its pod must answer, and one the controller already lists as anything but Active (decommissioned, paused) is refused unless `force=1` (an Active-listed one that answers is an upsert of the same values)
        const id = Number(url.searchParams.get('id'))
        if (!Number.isInteger(id) || id < 1 || id > SK_MAX_ID) return json({ error: 'bad id' }, 400)
        const up = await fetch(`http://safekeeper-w${id}-0${SK_SUFFIX}:7676/v1/status`, { headers: scoped('safekeeperdata'), signal: AbortSignal.timeout(3000) }).catch(() => null)
        if (!up?.ok) return json({ error: `safekeeper ${id} does not answer on /v1/status: nothing registered` }, 409)
        const list = await storcon('GET', '/control/v1/safekeeper')
        if (list.status !== 200 || !Array.isArray(list.json)) return json({ error: 'the storage controller did not answer: nothing registered' }, 409)
        const listed = (list.json as any[]).find((x) => x.id === id)
        if (listed && listed.scheduling_policy !== 'Active' && url.searchParams.get('force') !== '1') return json({ error: `safekeeper ${id} is listed as ${listed.scheduling_policy}: add force=1 to register it Active again` }, 409)
        await registerSafekeeper(id)
        return json({ registered: id })
      }
      if (req.method === 'GET' && path === '/sk-audit') {
        // the members of every timeline, read from the safekeepers: how many timelines have each set, and how many have no answering member
        const sets = new Map<string, number>(); let unread = 0, joint = 0
        const pairs: [string, string][] = []; const seen = new Set<string>()
        for (const d of await listDbs()) { const k = `${d.tenant}/${d.timeline}`; if (d.mode === 'primary' && !seen.has(k)) { seen.add(k); pairs.push([d.tenant, d.timeline]) } }
        let pi = 0
        await Promise.all(Array.from({ length: 16 }, async () => { for (;;) { const i = pi++; if (i >= pairs.length) return; const [t, tl] = pairs[i]!
          let got = false
          for (let id = 1; id <= SK_MAX_ID + 4 && !got; id++) {
            const r = await fetch(`http://safekeeper-w${id}-0${SK_SUFFIX}:7676/v1/tenant/${t}/timeline/${tl}`, { headers: scoped('safekeeperdata'), signal: AbortSignal.timeout(2500) }).catch(() => null)
            if (!r?.ok) continue
            const m = ((await r.json()) as any).mconf; got = true
            if (m.new_members) joint++
            const k = (m.members as any[]).map((x) => x.id).sort((a, b) => a - b).join(','); sets.set(k, (sets.get(k) ?? 0) + 1)
          }
          if (!got) unread++ } }))
        return json({ timelines: pairs.length, unread, joint, sets: Object.fromEntries(sets) })
      }
      if (req.method === 'GET' && path === '/sk-replace') return json({ current: skJob ? { ...skJob, durationsMs: undefined } : null, history: skJobHistory.map((j) => ({ ...j, durationsMs: undefined, median_s: j.durationsMs.length ? [...j.durationsMs].sort((a, b) => a - b)[Math.floor(j.durationsMs.length / 2)]! / 1000 : null, wall_s: Math.round(((j.endedAt ?? Date.now()) - j.startedAt) / 1000) })) })
      if (req.method === 'GET' && path === '/gateway/peers') return json(await gatewayPeers())
      if (req.method === 'POST' && path === '/gateway/lease') {
        const b = await read(req)
        return json({ leader: await acquireLease(NS, 'peat-gateway-sleep', String(b.holder), 15) })
      }
      // an operator route (no caller class lists it): the process's memory and the JS heap's most numerous object types, to read what grows without a heap snapshot (2026-11-21)
      if (req.method === 'GET' && path === '/memory') {
        const { heapStats } = await import('bun:jsc')
        const h = heapStats() as { objectTypeCounts?: Record<string, number>; heapSize?: number; heapCapacity?: number; extraMemorySize?: number }
        const top = Object.entries(h.objectTypeCounts ?? {}).sort((a, b) => b[1] - a[1]).slice(0, 25)
        return json({ me: ME, leader: isLeader, uptimeS: Math.round(process.uptime()), memory: process.memoryUsage(), heap: { size: h.heapSize, capacity: h.heapCapacity, extra: h.extraMemorySize }, objectTypes: Object.fromEntries(top), maps: { nodeStates: nodeStates.size, podFails: podFails.size, certReloaded: certReloaded.size, missingSince: missingSince.size, recoveredAt: recoveredAt.size, walFloors: walFloors.size, trimmedAt: trimmedAt.size, skSeen: skSeen.size, skJobHistory: skJobHistory.length, hookLog: hookLog.length, gauges: Object.keys(gauges).length, counters: Object.keys(counters).length, firstStarted: firstStarted.size, leaseSeen: leaseSeen.size } })
      }
      if (req.method === 'GET' && path === '/reconcile') return json({ me: ME, leader: isLeader, counters, machines: [...nodeStates.values()], witnesses: [...witnessStates.values()] })
      if (req.method === 'GET' && path === '/metrics') {
        const lines = Object.entries(counters).map(([k, v]) => `peat_control_${k} ${v}`)
        lines.push(`peat_control_is_leader ${isLeader ? 1 : 0}`)
        if (CONTROL_MACHINES.length > 0) lines.push(`peat_control_acting_label ${actingLabelled ? 1 : 0}`)
        for (const [k, v] of Object.entries(memoryGauges(process.memoryUsage()))) lines.push(`peat_control_${k} ${v}`)
        for (const [k, v] of Object.entries(gauges)) lines.push(`peat_control_${k} ${v}`)
        if (skJob) lines.push(`peat_control_sk_migrations_done ${skJob.done}`, `peat_control_sk_migrations_total ${skJob.total}`, `peat_control_sk_migrations_failed ${skJob.failed}`)
        for (const [id, n] of Object.entries(missingAttached)) lines.push(`peat_control_attached_tenants_missing{node="${id}"} ${n}`)
        for (const [id, sec] of Object.entries(nodeWarming)) lines.push(`peat_control_node_warming_up_seconds{node="${id}"} ${sec}`)
        for (const s of nodeStates.values()) lines.push(`peat_control_machine_dead{machine="${s.name}"} ${s.dead ? 1 : 0}`)
        for (const s of witnessStates.values()) lines.push(`peat_control_witness_failing{machine="${s.name}"} ${s.down ? 1 : 0}`)
        // the databases' computes and the gateway ports taken, from the pod that acts only (a sum over the pods is then the platform's); a list that fails leaves them out of this reading
        lines.push(...recordsCopyMetrics())
        if (isLeader) lines.push(...await computeUsage().catch(() => []), ...await routePortUsage().catch(() => []))
        return new Response(lines.join('\n') + '\n', { headers: { 'content-type': 'text/plain' } })
      }
      if (req.method === 'GET' && path === '/clusters') return json(await clusters())
      if (req.method === 'GET' && path.startsWith('/cluster/')) { if (!DB_NAME.test(path.slice('/cluster/'.length))) return json({ error: 'bad name' }, 400); const row = await clusterOne(path.slice('/cluster/'.length)); return row ? json(row) : json({ error: 'no such database' }, 404) }
      if (req.method === 'GET' && path === '/services') return json(await routeRows())
      if (req.method === 'GET' && path === '/compute-addrs') return json(await computeAddrs())
      if (req.method === 'GET' && path.startsWith('/route/')) { if (!DB_NAME.test(path.slice('/route/'.length))) return json({ error: 'bad name' }, 400); const d = await getDb(path.slice('/route/'.length)); return d && d.port && !d.closed ? json({ port: d.port }) : d?.closed ? json({ error: `${d.name} is closed` }, 409) : json({ error: 'no such database' }, 404) }
      // the pooled address (control/pooling.ts): the pooler's login, a pooled name's certificate (made here by the platform's authority, handed to the gateways, never logged), a database made ready
      if (req.method === 'GET' && path === '/pooler/login') { try { return json(await poolerLogin()) } catch (e) { return json({ error: String((e as any)?.message ?? e) }, 501) } }
      if (req.method === 'GET' && path.startsWith('/pooled-cert/')) { const n = path.slice('/pooled-cert/'.length); if (!DB_NAME.test(n)) return json({ error: 'bad name' }, 400); const c = await pooledCert(n); return c ? json(c) : json({ error: 'no such database' }, 404) }
      const pooling = path.match(/^\/pooling\/([a-z][a-z0-9-]{0,30})$/)
      if (req.method === 'POST' && pooling) { const r = await readyForPooling(pooling[1]!); return r.ok ? json({ port: r.port, password: r.password }) : json({ error: r.error }, r.status) }
      if (req.method === 'GET' && path.startsWith('/pod/')) { if (!POD_NAME.test(path.slice(5))) return json({ error: 'bad name' }, 400); const r = await kube('GET', `/api/v1/namespaces/${CNS}/pods/${path.slice(5)}`); return json(r.json, r.status) }
      // Making a database through the API writes its Database object (in DB_NS, or `namespace`; a branch, a restore and a replica in their
      // parent's) and waits for the acting layer to make it, as the command does: one record, whoever asks.
      if (req.method === 'POST' && (path === '/db' || path === '/branch' || path === '/restore' || path === '/replica')) {
        const b = await read(req)
        if (reservedName(b.name, req)) return json(RESERVED_MESSAGE, 403)
        if (typeof b.name !== 'string' || !NEW_DB_NAME.test(b.name)) return json({ error: `bad name ${JSON.stringify(b.name)}: 1 to 31 lowercase letters, digits or hyphens, starting with a letter, not ending in -pooled and not pgbouncer` }, 400)
        if (path === '/restore' && !b.at) return json({ error: 'restore needs "at"' }, 400)
        if (b.namespace !== undefined && (typeof b.namespace !== 'string' || !NAMESPACE_NAME.test(b.namespace))) return json({ error: `bad namespace ${JSON.stringify(b.namespace)}` }, 400)
        const parent = path === '/db' ? null : await getDb(String(b.from ?? ''))
        if (path !== '/db' && !parent) return json({ error: `no database ${b.from}` }, 404)
        const open = await replacementOpen()
        if (open) return json({ error: `new databases wait while a safekeeper replacement is open: ${open}` }, 503)
        const ns = parent?.namespace ?? (b.namespace || DB_NS)
        const spec = path === '/db' ? (b.pg_version !== undefined ? { pgVersion: Number(b.pg_version) } : {}) : path === '/replica' ? { replicaOf: b.from } : { parent: b.from, ...(b.at ? { at: String(b.at) } : {}) }
        const t0 = Date.now()
        const made = await kube('POST', `${DB_API}/namespaces/${ns}/databases`, { apiVersion: `${GROUP}/v1alpha1`, kind: 'Database', metadata: { name: b.name, namespace: ns, ...(req.headers.get('x-peat-drill') === '1' ? { annotations: { [DRILL]: 'true' } } : {}) }, spec })
        if (made.status === 409) return json({ error: `${b.name} exists` }, 409)
        ok(made, `make the Database ${ns}/${b.name}`)
        let d: Db | null = null, last: any = null
        for (let i = 0; i < 240 && !d; i++) {
          await new Promise((res) => setTimeout(res, 500))
          forgetDbs()
          last = ok(await kube('GET', dbObjectPath(ns, b.name)), 'read the Database').json
          d = recordOf(last)
          if (!d && last?.status?.phase === 'Failed') break
        }
        if (!d) {
          // a call that did not get its database takes its object back, so the name is not held by an object nobody waits for
          await kube('DELETE', dbObjectPath(ns, b.name), { preconditions: { uid: made.json.metadata?.uid } })
          forgetDbs()
          if (last?.status?.phase === 'Failed') return json({ error: last.status.message }, 409)
          return json({ error: `${b.name} was not made in 120 s: ${last?.status?.message ?? 'no word from the acting control layer'}` }, 504)
        }
        const madeMs = Date.now() - t0
        if (b.start !== false) await startCompute(d)
        return json({ ...d, ms: { made: madeMs, total: Date.now() - t0 } })
      }
      const m = path.match(/^\/db\/([a-z][a-z0-9-]*)(?:\/(start|stop))?$/)
      if (m) {
        const name = m[1]!
        const d = await getDb(name)
        if (!d) return json({ error: `no database ${name}` }, 404)
        // a delete is the object's: its compute goes at once and its data after the hold (reconcileDatabases)
        if (req.method === 'DELETE') { ok(await kube('DELETE', dbObjectPath(d.namespace, name)), `delete ${name}`, [404]); forgetDbs(); return json({ deleted: name }) }
        if (req.method === 'POST' && m[2] === 'start') {
          if (d.closed) return json({ error: `${name} is closed: it is opened before anything connects` }, 409)
          const r = await startPlaced(d, reqAt).catch((e) => { if (e instanceof ClosedDb) return { closed: e.message }; if (e instanceof GoneDb) return { gone: e.message }; throw e })
          if ('gone' in r) return json({ error: `no database ${name}` }, 404)
          if ('closed' in r) return json({ error: r.closed }, 409)
          if ('refused' in r) return json({ error: `cannot start ${name}: the machines are full: ${r.refused}`, refused: r.refused }, 503)
          return json(r)
        }
        if (req.method === 'POST' && m[2] === 'stop') {
          // the database's own object, past every cache: another control pod may just have begun a move or a rollover of it. That one object and
          // not the list of all of them: when many databases go to sleep at once, a list for each is the square of their number
          const read = ok(await kube('GET', dbObjectPath(d.namespace, name)), `read ${name}`, [404])
          const now = read.status === 404 ? undefined : read.json.status
          // a move's copy needs its source awake: a stop asked meanwhile (the gateways' idle sleep included) waits for the move
          const mvState = now?.move?.state
          if (mvState && !MOVE_STATES_DONE.includes(mvState)) return json({ error: `${name} is being moved: it is stopped when the move ends` }, 409)
          // a rollover's switch needs its database's compute: a stop asked meanwhile waits for it (the gateways' idle sleep asks again)
          if (rolloverActive(now?.rollover)) return json({ error: `${name} is being rolled over: it is stopped when the rollover ends` }, 409)
          // the gateway's sleep: the door is shut before the answer (no address, the row asleep); the stop goes on after it, within the gateway's 10 s limit or not
          // a gateway's stop that meets another's door answers at once: that stop goes on, and the gateway's sleep is under way
          const shut = await shutTheDoor(name, { waitIfJoined: false })
          if (shut && shut !== 'joined') void stopBehindTheDoor(shut).catch((e) => console.log(`stop ${name}: ${e}`)); else if (!shut) await stopCompute(name)
          return json({ stopped: name })
        }
        if (req.method === 'GET') return json({ ...d, pod: (await livePod(name))?.metadata?.name ?? null })
      }
      if (req.method === 'GET' && path === '/dbs') return json(await listDbs())
      return json({ error: 'not found' }, 404)
    } catch (e) {
      console.log(`error ${req.method} ${path}: ${e}`)
      return json({ error: String(e) }, e instanceof HookRetry ? e.status : 500)
    }
  },
})
console.log('peat control layer listening on 8080')
void loop('leader election', 2000, leaderTick)
// told to stop (a drain, a rollout, a delete), the acting pod gives the lease up: the other takes it at its next tick and not when the ten seconds have run out
releaseOnTerm(server)
// the renew deadline is read by a timer of its own: the election's tick may be waiting on an API call (up to 15 s) while the lease is about to be taken by the other pod
setInterval(() => { leaseHeld() }, 1000)
// with the control layer on named machines only the acting pod is sent calls: it carries the label the Service selects by
if (CONTROL_MACHINES.length > 0) void loop('acting label', 1000, async () => { await actingLabelTick() })
void loop('safekeepers', 5000, skWatch)
void loop('seed the safekeepers', 5000, seedSafekeepers)
if (WAL_TRIM_EVERY_S > 0) void loop('wal trim', WAL_TRIM_EVERY_S * 1000, walTrimCycle)
void loop('storage nodes', 5000, pollStorageNodes)
void loop('probe machines', PROBE_EVERY_MS, probeNodes)
void loop('reconcile computes', PROBE_EVERY_MS + 1000, reconcileComputes)
void loop('reload renewed certificates', 300_000, reloadRenewedCerts)
void loop('renew the certificates this layer signs', 3_600_000, renewOwnCerts)
void loop('pooled names', 60_000, reconcilePooledNames)
void loop('database names', 30_000, reconcileNames)
void loop('pooler lookups', 5_000, async () => { await makeLookups() })
void loop('databases', 2000, reconcileDatabases)
void loop('sizes', 5000, reconcileSizes)
void loop('move the cache lists from Secrets to the store', 30_000, migrateLfcSecrets)
void loop('restart hours', 60_000, restartStaleComputes)
void loop('rollovers', 2000, reconcileRollovers)
void loop('copy the records into the store', 10_000, recordsCopyCycle)
void loop('remove held data whose hold is over', 3_600_000, async () => { if (isLeader) await purgeHeld(RECORDS, await notDeleting()) })
// JavaScriptCore collects lazily and does not know the container's memory limit: run in the pod, the garbage of the loops and of every call piled up until the kernel killed the process at 256 MiB (read 2026-11-21: with the
// program's own loops and calls, a local run of the same Bun held 1.6 MiB of heap with a full collection every 30 s and grew its live promises and closures without one). A full collection of a heap this small takes
// milliseconds. `GC_EVERY_S` 0 turns it off.
const GC_EVERY_S = Number(process.env['GC_EVERY_S'] ?? '30')
if (GC_EVERY_S > 0) setInterval(() => { Bun.gc(true); bump('gc_runs_total') }, GC_EVERY_S * 1000)
