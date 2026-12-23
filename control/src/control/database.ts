// Part of the control layer's program (src/control.ts says what the program is): a database's name and certificate.
import { readFileSync } from 'node:fs'
import { randomBytes, X509Certificate } from 'node:crypto'
import { issuedUnder, newLeaf } from '../operator/keys'
import { type Db, dbObjectPath } from '../records'
import { computeImageFor, startVerdict, within } from '../storage-spec'
import { CA_DIR, CNS, COMPUTE_IMAGES, COMPUTE_MEMORY_LIMIT, COMPUTE_MEMORY_REQUEST, DB_DOMAIN, DB_NS, FRONT_DOOR, STEP_SETTINGS, certIssuer } from './config'
import { apply, kube, ok } from './cluster'
import { freshDb, getDb, listDbs, markAwake, noteDbWrite, patchDbStatus, recordObjects, recordOf } from './db-records'
import { commitLsnOf, computePlacementOps, computePodTemplate, computeSelector, depPath, livePod, podsOf, refreshSpec, replicaCatchup, sizeFor, startOf, storedTimeline, writeSpec } from './compute'
import { bump, nodeStates } from './watch'
import { isLeader, ME } from './leader'
import { forgetAddrs, forgetClusters } from './gateway-view'
import { MOVE_TARGET_LABEL } from '../move'
import { markOf, type StartPlan, stepIndexOf } from '../steps'
import { quantityBytes } from '../usage'
import { mayBePooled, POOLED_SUFFIX, pooledName } from '../pooling'
import { hasPooledAddress, pooledDnsNames, pooledTlsSecret, poolingOffered, poolingSwitchedOff } from './pooling'
import { saveBeforeStop } from './lfc'

// ---- a database's name and certificate
// A client dials `<db>.<database namespace>.svc` (or `<db>.<DB_DOMAIN>` from outside): an ExternalName Service that leads to the gateways'
// one front door (`pg-front`), which learns the database from the TLS server name. kube-proxy programs nothing for an ExternalName Service
// (it is a DNS answer), so a thousand databases do not add two thousand Services to every machine's rules. The compute's certificate names
// the database's names and is signed by the platform's authority: by a cert-manager issuer when one is named (a Certificate, which fills the
// Secret `tls-<db>`), or by this layer itself (it writes the Secret, and renews it 30 days before it expires). The compute mounts the Secret;
// both go with the database.
export const tlsSecret = (name: string) => `tls-${name}`
const dnsNamesOf = (name: string) => [`${name}.${DB_NS}.svc`, `${name}.${DB_NS}.svc.cluster.local`, ...(DB_DOMAIN ? [`${name}.${DB_DOMAIN}`] : [])]
/** The Certificate the issuer is asked for: `secretName` is also its name. */
const certificate = (secretName: string, dnsNames: string[], label: string) => {
  const [kind, issuer] = certIssuer().includes('/') ? certIssuer().split('/', 2) : ['Issuer', certIssuer()]
  return {
    apiVersion: 'cert-manager.io/v1', kind: 'Certificate',
    metadata: { name: secretName, namespace: CNS, labels: { [label]: 'true' } },
    spec: {
      secretName, issuerRef: { name: issuer, kind },
      dnsNames,
      duration: '8760h', renewBefore: '720h', privateKey: { algorithm: 'ECDSA', size: 256 }, usages: ['digital signature', 'key encipherment', 'server auth'],
    },
  }
}
const RENEW_BEFORE_MS = 30 * 86_400_000
/** The authority as the mounted Secret holds it now (read each time, as `pooledCert` does: a changed mount is followed, and a certificate is judged against the authority in use). */
const ca = () => ({ certPem: readFileSync(`${CA_DIR}/tls.crt`, 'utf8'), keyPem: readFileSync(`${CA_DIR}/tls.key`, 'utf8') })
/** The database's certificate exists and is not about to expire: made once by the issuer, or signed here and renewed here. */
export async function ensureCertificate(name: string): Promise<void> {
  if (certIssuer()) {
    // created once and left to cert-manager to renew: a replace of a custom resource needs its resourceVersion (found 2026-11-19, the first wake: 422), so an existing one is not touched
    ok(await kube('POST', `/apis/cert-manager.io/v1/namespaces/${CNS}/certificates`, certificate(tlsSecret(name), dnsNamesOf(name), 'peat-db-cert')), `create certificate ${tlsSecret(name)}`, [409])
    return
  }
  const got = await kube('GET', `/api/v1/namespaces/${CNS}/secrets/${tlsSecret(name)}`)
  if (got.status === 200) {
    const held = Buffer.from(String(got.json?.data?.['tls.crt'] ?? ''), 'base64').toString()
    const notAfter = (() => { try { return Date.parse(new X509Certificate(held).validTo) } catch { return 0 } })()
    // one an older operator signed in its own authority's name, under a supplied authority of another name, is no use to a client whatever its dates
    const ours = (() => { try { return issuedUnder(held, ca().certPem) } catch { return true } })() // a certificate that cannot be read is by its dates (0, so replaced)
    if (notAfter - Date.now() > RENEW_BEFORE_MS && ours) return
  }
  const leaf = newLeaf(ca(), dnsNamesOf(name))
  await apply(`/api/v1/namespaces/${CNS}/secrets`, tlsSecret(name), { apiVersion: 'v1', kind: 'Secret', type: 'kubernetes.io/tls', metadata: { name: tlsSecret(name), namespace: CNS, labels: { 'peat-db-cert': 'true' } }, stringData: { 'tls.crt': leaf.certPem, 'tls.key': leaf.keyPem, 'ca.crt': ca().certPem } })
  if (got.status === 200) console.log(`cert: ${name}'s certificate renewed`)
}
/** Every database's own certificate renewed in time (this layer signs them when no issuer does): the acting layer, once an hour. */
export async function renewOwnCerts() {
  if (!isLeader || certIssuer()) return
  for (const d of await listDbs()) await ensureCertificate(d.name).catch((e) => console.log(`cert ${d.name}: ${e}`)) // a replica's compute has a certificate of its own too
}
export const nameService = (name: string) => ({
  apiVersion: 'v1', kind: 'Service',
  metadata: { name, namespace: DB_NS, labels: { 'peat-route': 'true' } },
  spec: { type: 'ExternalName', externalName: FRONT_DOOR },
})
/** A database's pooled name (gateway/pooled.ts): a second ExternalName Service to the same front door, which tells it apart by the name. */
export const pooledNameService = (name: string) => ({
  apiVersion: 'v1', kind: 'Service',
  metadata: { name: `${name}${POOLED_SUFFIX}`, namespace: DB_NS, labels: { 'peat-route': 'true', 'peat-pooled': 'true' } },
  spec: { type: 'ExternalName', externalName: FRONT_DOOR },
})
/** With an issuer, the pooled names' certificate asked for (once, as the database's own is): the gateways take it from its Secret (control/pooling.ts). Without one this layer signs it when a gateway asks, and there is nothing to make. */
export async function ensurePooledCertificate(name: string): Promise<void> {
  if (!certIssuer()) return
  ok(await kube('POST', `/apis/cert-manager.io/v1/namespaces/${CNS}/certificates`, certificate(pooledTlsSecret(name), pooledDnsNames(name), 'peat-pooled-cert')), `create certificate ${pooledTlsSecret(name)}`, [409])
}
/** A database's names made: its own, and the pooled one where the platform offers the pooled address (a replica has none: its lookup is its primary's, which it has only once the primary was readied). */
export async function applyNames(name: string, replica = false): Promise<void> {
  await apply(`/api/v1/namespaces/${DB_NS}/services`, name, nameService(name))
  if (!replica && poolingOffered() && await hasPooledAddress(name)) {
    await apply(`/api/v1/namespaces/${DB_NS}/services`, `${name}${POOLED_SUFFIX}`, pooledNameService(name))
    await ensurePooledCertificate(name)
  }
}
/**
 * Every database has its pooled name: the acting layer, every minute (a database made before the pooled address, or a name that was removed). Names whose database is gone, or that opted out
 * (`spec.pooled: false`), are removed, and with them, on a platform whose certificates come from an issuer, their Certificates and Secrets. With the pooler switched off (`gateways.pooler.enabled: false`, or an issuer
 * whose certificate `keys.caSecret` does not give) every pooled name is removed and none is made; what was written into the databases before is left (guide/upgrading.md).
 */
export async function reconcilePooledNames(): Promise<void> {
  if (!isLeader || !(poolingOffered() || poolingSwitchedOff())) return
  const have = ok(await kube('GET', `/api/v1/namespaces/${DB_NS}/services?labelSelector=${encodeURIComponent('peat-pooled=true')}`), 'list the pooled names').json.items as any[]
  const all = new Set((await listDbs()).map((d) => d.name))
  const optedOut = new Set((await recordObjects()).filter((o) => o.spec?.pooled === false).map((o) => String(o.metadata?.name)))
  // a database with no pooled address: a replica, one whose name cannot have one, one whose pooled name is another database's own name, and one that opted out
  const names = new Set(poolingOffered() ? (await listDbs()).filter((d) => d.port && !d.closed && d.mode !== 'replica' && mayBePooled(d.name) && !all.has(pooledName(d.name)) && !optedOut.has(d.name)).map((d) => d.name) : [])
  const present = new Set(have.map((x) => String(x.metadata.name)))
  for (const n of names) if (!present.has(`${n}${POOLED_SUFFIX}`)) await apply(`/api/v1/namespaces/${DB_NS}/services`, `${n}${POOLED_SUFFIX}`, pooledNameService(n)).catch((e) => console.log(`pooled name of ${n}: ${e}`))
  // a pooled name's certificate (an issuer's) is asked for with its name, and is taken away, with its Secret (cert-manager leaves it), when no database has the name any more
  if (certIssuer()) {
    for (const n of names) await ensurePooledCertificate(n).catch((e) => console.log(`pooled certificate of ${n}: ${e}`))
    const certs = ok(await kube('GET', `/apis/cert-manager.io/v1/namespaces/${CNS}/certificates?labelSelector=${encodeURIComponent('peat-pooled-cert=true')}`), 'list the pooled certificates').json.items as any[]
    for (const c of certs) {
      if ([...names].some((n) => pooledTlsSecret(n) === c.metadata.name)) continue
      // the Certificate and its Secret have one name (`certificate`)
      await kube('DELETE', `/apis/cert-manager.io/v1/namespaces/${CNS}/certificates/${c.metadata.name}`).catch(() => undefined)
      await kube('DELETE', `/api/v1/namespaces/${CNS}/secrets/${c.metadata.name}`).catch(() => undefined)
    }
  }
  for (const x of have) {
    const n = String(x.metadata.name).slice(0, -POOLED_SUFFIX.length)
    if (names.has(n)) continue
    // a name that is a database's own is never taken away: it only loses the label that made it a pooled name
    if (all.has(String(x.metadata.name))) await apply(`/api/v1/namespaces/${DB_NS}/services`, String(x.metadata.name), nameService(String(x.metadata.name))).catch(() => undefined)
    else await kube('DELETE', `/api/v1/namespaces/${DB_NS}/services/${x.metadata.name}`).catch(() => undefined)
  }
}

/**
 * The step a compute is started in, in the Database's status (never in its spec: the owner's file applied again never fights it), for a person to read and for the
 * next start's pick. `held` (the last awake period's) is left as it is: the size loop clears it once this compute is Ready (`noteHeld`), so a start that fails, or a pod no machine places, does not lose it. Written once the new compute's template is.
 * A write that fails is said and costs nothing: the compute runs the step it was made with, and the next start reads what the status held before.
 */
export async function recordStep(d: Db, size: StartPlan, carryHeld = false): Promise<void> {
  // a rollover goes on with the awake period (it is not a start after a sleep): what the old compute's period had held now belongs to the new compute's, so that a sleep soon after does not forget it and wake the database in the step it grew out of
  await patchDbStatus(d.namespace, d.name, { step: { ...size.record, next: null, ...(carryHeld ? { heldAt: size.record.at } : {}) } }).then(
    () => console.log(`database: ${d.namespace}/${d.name}: started in the memory step ${size.record.bottom} to ${size.record.top}: buffer ${size.record.sharedBuffers}, ${size.record.maxConnections} connections, cache ${size.record.cache} (${size.record.because})`),
    (e) => console.log(`database ${d.namespace}/${d.name}: its step was not written to its status: ${e}`),
  )
}
/** A start refused because the database is closed (its object, read past every cache, says so). */
export class ClosedDb extends Error {}
/** A start refused because there is no such database any more (the same read): what was held of it a moment ago makes nothing. */
export class GoneDb extends Error {}
/** A start refused because the record it was handed names a timeline the database has left since it was read (a reset, a restore in place, a recovery under its name): the caller reads again. */
export class StaleDb extends Error {}
/**
 * Make the database's compute exist: the spec Secret current, the Service, and the Deployment at one replica (made if it is not there).
 * Returns the pod's name when a pod already exists, else the Deployment's. A closed database is refused, and one that is deleted, except for the
 * platform's own starts (`evenClosed`: a move's copy and its target, which has no Database, a reset's or a restore's, and a safekeeper
 * replacement's first start of a timeline never written).
 */
export async function startCompute(d: Db, opts: { evenClosed?: boolean; moveTarget?: boolean; maxStep?: number } = {}): Promise<string> {
  // a stop under way (its door, stopThroughDoor) runs to its end first, so the start makes a fresh compute, never takes the one that is ending
  for (let i = 0; i < 120; i++) {
    const o = ok(await kube('GET', dbObjectPath(d.namespace, d.name)), `read ${d.name}`, [404]).json
    if (!isStopping(o)) break
    await new Promise((res) => setTimeout(res, 250))
  }
  const existing = await livePod(d.name)
  const dep = await kube('GET', depPath(d.name))
  if (existing && dep.status === 200 && dep.json.spec.replicas === 1) return existing.metadata.name
  const fresh = opts.evenClosed ? null : await freshDb(d)
  if (!opts.evenClosed && !fresh) throw new GoneDb(`${d.name} is deleted: nothing is started for it`)
  if (fresh?.closed) throw new ClosedDb(`${d.name} is closed: it is opened before anything connects`)
  // the same read says whether the record handed here is still the database's: a compute is never made for a timeline the database has left
  if (fresh && fresh.timeline !== d.timeline) throw new StaleDb(`${d.name} was read before its timeline changed (${d.timeline}, now ${fresh.timeline}): it is read again and started on the one it names now`)
  // created once and left to cert-manager to renew: `apply` replaces on a conflict, and a replace of a custom resource needs its resourceVersion (found 2026-11-19, the first wake: 422), so an existing one is not touched
  await ensureCertificate(d.name)
  // the spec is written new for a pod made from a new template (a wake from sleep, a first start); at one replica with no live pod the pod is made from the template as it
  // stands, so the stored spec, the one that template was made for, is only kept current (as a replacement does): a cache size changed since must not meet the older volume
  // (the memory and the buffer it is written for are the ones the template below is made with, read once)
  const size = await sizeFor(d, { maxStep: opts.maxStep })
  if (dep.status === 200 && dep.json.spec.replicas !== 0) await refreshSpec(d)
  else await writeSpec(d, startOf(size))
  // a replica's wake position, read before its pod starts (its probe holds it not Ready until it has replayed that far)
  const wake = d.mode === 'replica' ? await commitLsnOf(d).catch(() => null) : null
  if (d.mode === 'replica') ok(await kube('PATCH', `/api/v1/namespaces/${CNS}/secrets/compute-${d.name}`, { stringData: { 'wake-lsn': wake ?? '0/0' } }, 'application/merge-patch+json'), `write ${d.name}'s wake position`)
  if (dep.status === 200 && dep.json.spec.replicas === 0) {
    // a wake from sleep: the compute takes the platform's current pod template, its image for its version (an upgrade changes the image; an awake compute keeps its own until it
    // sleeps, or the restart hours) and with it its volumes and sizes, so that the spec just written (the local cache's file on the `cache` volume) is read by a pod that has what it
    // names. No pod of it runs at zero replicas, so a changed template replaces nothing. A move's target keeps what marks it (its label, the script's mount).
    // The Deployment was read at the top of this start, and a slow start (a reset, a restore or a recovery running meanwhile, or another wake) may find it at one replica by now: the patch is made
    // only while it is still at zero (`test`), else a template that differs (its step's mark is of this start's time) would replace the pod another start made, and the new pod would read the spec this
    // start wrote, which may name a timeline the database has left.
    const moveTarget = opts.moveTarget ?? dep.json.spec?.template?.metadata?.labels?.[MOVE_TARGET_LABEL] === 'target'
    const woken = await kube('PATCH', depPath(d.name), [{ op: 'test', path: '/spec/replicas', value: 0 }, { op: 'replace', path: '/spec/template', value: computePodTemplate(d, size, moveTarget) }, { op: 'replace', path: '/spec/replicas', value: 1 }], 'application/json-patch+json')
    if (woken.status < 300) await recordStep(d, size)
    else {
      // refused: the compute is another start's if the Deployment is not at zero now (any other refusal is an error, as it was)
      const now = await kube('GET', depPath(d.name))
      if (now.status !== 200 || now.json.spec?.replicas === 0) ok(woken, `scale compute-${d.name} up`)
      console.log(`start ${d.name}: another start made the compute first (the Deployment is at ${now.json.spec?.replicas} replicas): its pod template and step are left as they are`)
    }
  }
  else if (dep.status === 200) {
    // at one replica with no live pod (a pod being replaced): as before, only the image is brought current, and where it may run (a changed machine label or taint: the pod
    // made again could not be placed otherwise); the template's other parts wait for a wake from sleep
    const image = computeImageFor(d.pg, COMPUTE_IMAGES)
    const stale = dep.json.spec?.template?.spec?.containers?.[0]?.image !== image
    ok(await kube('PATCH', depPath(d.name), [...(stale ? [{ op: 'replace', path: '/spec/template/spec/containers/0/image', value: image }] : []), ...computePlacementOps(dep.json), { op: 'replace', path: '/spec/replicas', value: 1 }], 'application/json-patch+json'), `scale compute-${d.name} up`)
  }
  else {
    ok(await kube('POST', `/apis/apps/v1/namespaces/${CNS}/deployments`, {
      apiVersion: 'apps/v1', kind: 'Deployment',
      // `peat-pg` is the database's Postgres version: a move of every Deployment to a new compute image selects by it (`-l peat-compute-deploy,peat-pg!=19`), so that one version's image is never set on the other's databases
      metadata: { name: `compute-${d.name}`, namespace: CNS, labels: { 'peat-compute-deploy': 'true', 'peat-pg': String(d.pg), compute: d.name } },
      spec: { replicas: 1, revisionHistoryLimit: 0, selector: { matchLabels: { app: 'peat-compute', compute: d.name } }, strategy: { type: 'RollingUpdate', rollingUpdate: { maxSurge: 1, maxUnavailable: 1 } }, template: computePodTemplate(d, size, opts.moveTarget) },
    }), `create deployment compute-${d.name}`)
    await recordStep(d, size)
  }
  await stillTheTimeline(d)
  markAwake(d, true)
  if (d.mode === 'replica') void replicaCatchup(d, wake).catch((e) => console.log(`replica ${d.name}: the catch-up look: ${e}`))
  return `compute-${d.name}`
}
/**
 * The start's last look, once its compute is up: the database is read again, past every cache. The read before the start (the closed check above) is seconds old by now when the start was slow
 * (a spec built while a pageserver is away, a machine with no room), and a reset, a restore in place or a recovery may have moved the database to another timeline meanwhile, its own stop
 * and its own look at the compute already over. What this start wrote then names the timeline the database left, and what its compute writes would be lost at its next start. So: the stored
 * spec still names the database's timeline (this start found the compute up and only kept it so): nothing to do. Else the compute is stopped and the start is refused (`StaleDb`); the next
 * one reads the database as it is. The timeline alone is compared: a move and a reset start a compute on purpose while the database reads closed. A name with no Database (a move's target) is not looked at.
 */
async function stillTheTimeline(d: Db): Promise<void> {
  const read = ok(await kube('GET', dbObjectPath(d.namespace, d.name)), `read ${d.name} again`, [404])
  const now = read.status === 200 ? recordOf(read.json) : null
  if (!now || now.timeline === d.timeline) return
  if (now.pg === d.pg && (await storedTimeline(d.name)) === now.timeline) return
  await stopCompute(d.name)
  throw new StaleDb(`${d.name} moved to timeline ${now.timeline} while its compute was being started on ${d.timeline}: that compute is stopped, and the next start is on the timeline it names now`)
}
/**
 * A start that says whether the machines had room (the wake path's route, `POST /db/<name>/start`). The look is bounded by the request's own clock: the gateway calls this with a 10 s limit, so the look ends at
 * `START_LOOK_S` after the request began (default 6) and never later, and a `startCompute` that was itself slow leaves no look at all: the start then answers as it always did. Refused only when the pod was
 * Unschedulable at every look for at least `REFUSE_AFTER_LOOKS` in a row, up to the end of the look, and no compute pod is on its way out anywhere (a stopping compute frees its memory within seconds, and the
 * wake the old code held 120 s for would have been placed): otherwise the start goes on and the gateway holds its callers as before. A refusal puts the compute back to sleep (a Pending pod left alone would be replaced as
 * "stuck" every `STUCK_S`, and keeps asking for room) after reading the pod once more, so that two gateways waking one database cannot stop a pod the other saw placed. The next client asks again. The decision is `startVerdict`.
 */
const START_LOOK_S = Number(process.env['START_LOOK_S'] ?? '6')
const START_HARD_S = Number(process.env['START_HARD_S'] ?? '8') // nothing inside the look runs past this, measured from the request: the gateway gives up at 10 s
const STOP_RESERVE_MS = 1500 // a refusal is begun only with this much of the hard limit left
const REFUSE_AFTER_LOOKS = Number(process.env['REFUSE_AFTER_LOOKS'] ?? '3')
const LOOK_EVERY_MS = 500
const STEP_DOWN_AFTER_LOOKS = Number(process.env['STEP_DOWN_AFTER_LOOKS'] ?? '2')
class LookOver extends Error {}
/** The compute is already started when the look begins, so the look may only ever improve the answer: any error in it (an API 5xx or 429 through `ok()`, a read that outlives the hard limit) is answered as the old success. */
export async function startPlaced(d: Db, requestAt: number): Promise<{ pod: string } | { refused: string }> {
  const name = await startCompute(d)
  try {
    return await look(d, name, requestAt)
  } catch (e) {
    if (!(e instanceof LookOver)) { bump('start_look_failed_total'); console.log(`start ${d.name}: the look failed (${e}); answered as started`) }
    return { pod: name }
  }
}
async function look(d: Db, name: string, requestAt: number): Promise<{ pod: string } | { refused: string }> {
  const lookEnds = requestAt + START_LOOK_S * 1000
  const hardEnds = requestAt + START_HARD_S * 1000
  const bounded = async <T>(work: Promise<T>): Promise<T> => {
    const r = await within(hardEnds - Date.now(), work)
    if (!r.done) throw new LookOver()
    return r.value
  }
  const allComputes = async (): Promise<any[]> => (await bounded(kube('GET', `/api/v1/namespaces/${CNS}/pods?labelSelector=app%3Dpeat-compute`)).then((r) => ok(r, 'list pods'))).json.items as any[]
  let refusedLooks = 0
  while (Date.now() < lookEnds) {
    // its own pods; the others matter only to a pod the scheduler has refused (whether one of them is on its way out), and listing them at every look
    // of every start of a wake storm is N pods listed N times
    const own = await bounded(podsOf(d.name))
    const unschedulable = startVerdict({ mine: own, pods: own, refusedLooks: 0, lookEnded: false, refuseAfter: REFUSE_AFTER_LOOKS }).refusedLooks > 0
    const pods = unschedulable ? await allComputes() : own
    const mine = pods.filter((p) => p.metadata?.labels?.compute === d.name)
    const v = startVerdict({ mine, pods, refusedLooks, lookEnded: Date.now() + LOOK_EVERY_MS >= lookEnds, refuseAfter: REFUSE_AFTER_LOOKS })
    refusedLooks = v.refusedLooks
    if (v.kind === 'placed') return { pod: name }
    // a wake is not refused for the step: a pod the scheduler could not place for want of memory (not for a taint, an affinity rule or CPU, which a smaller step cannot mend) at STEP_DOWN_AFTER_LOOKS looks in a row (and no compute is on its way out, whose memory would free) is started again one step down, and
    // again, down to the first, while the time of the wake lasts; a step whose request is no smaller would be refused as well. What is left is refused as it was, at the end of the look.
    const early = startVerdict({ mine, pods, refusedLooks: v.refusedLooks - 1, lookEnded: true, refuseAfter: STEP_DOWN_AFTER_LOOKS })
    if (early.kind === 'refused' && /insufficient memory/i.test(early.reason) && hardEnds - Date.now() >= 3 * STOP_RESERVE_MS) {
      const lower = await bounded(lowerStep(d, mine))
      if (lower !== null) {
        console.log(`start ${d.name}: no machine has room for its memory step (${early.reason}); started again one step down, asking ${lower.request}`)
        await bounded(patchDbStatus(d.namespace, d.name, { step: { cap: lower.cap } }).catch(() => {}))
        await bounded(stopCompute(d.name, true, false))
        await bounded(startCompute(d, { maxStep: lower.cap }))
        bump('start_stepped_down_total')
        refusedLooks = 0
        continue
      }
    }
    if (v.kind === 'refused') {
      if (hardEnds - Date.now() < STOP_RESERVE_MS) return { pod: name }
      const latest = await allComputes()
      const latestMine = latest.filter((p) => p.metadata?.labels?.compute === d.name)
      const again = startVerdict({ mine: latestMine, pods: latest, refusedLooks: REFUSE_AFTER_LOOKS, lookEnded: true, refuseAfter: REFUSE_AFTER_LOOKS })
      if (again.kind !== 'refused') return { pod: name }
      if (hardEnds - Date.now() < STOP_RESERVE_MS) return { pod: name }
      await bounded(stopCompute(d.name))
      bump('start_refused_total')
      console.log(`start ${d.name}: refused, no machine has room (${v.reason}); put back to sleep`)
      return { refused: v.reason }
    }
    await new Promise((res) => setTimeout(res, LOOK_EVERY_MS))
  }
  return { pod: name } // not decided: the start goes on and the gateway holds its callers as before
}
/**
 * The step below the one a compute pod started in, when starting in it would ask its machine for less: `{ cap }` (the highest step the next start may take) and the request that step asks, or null when there is no step below
 * (the first) or its request is no smaller, so that trying it would be refused as well.
 */
export async function lowerStep(d: Db, mine: any[], requireSmaller = true): Promise<{ cap: number; request: string } | null> {
  const pod = mine.filter((p) => !p?.metadata?.deletionTimestamp).sort((x, y) => (x.metadata?.creationTimestamp < y.metadata?.creationTimestamp ? 1 : -1))[0]
  const index = stepIndexOf(markOf(pod), STEP_SETTINGS)
  if (index <= 0) return null
  const lower = await sizeFor(d, { maxStep: index - 1 })
  const has = quantityBytes(pod?.spec?.containers?.find((c: any) => c.name === 'compute')?.resources?.requests?.memory)
  const asks = quantityBytes(lower.memory.request)
  return asks !== undefined && (!requireSmaller || (has !== undefined && asks < has)) ? { cap: index - 1, request: lower.memory.request } : null
}
export const rootOf = (d: Db): string => d.parent.split('/')[0] === '' ? d.name : d.parent // a branch's login is its root's; parent holds the root's name for a branch of a branch too (see makeBranch)

/** Stops the database's compute. Answers whether it is known to be gone: false only for a caller that waits (`waitGone`) whose wait ended with a pod still there (see computeGone). */
export async function stopCompute(name: string, waitGone = false, markAsleep = true): Promise<boolean> {
  // scale to zero first (so nothing makes the pod again), then delete what is left (a pod on a machine that is gone would otherwise sit `Terminating` for as long as the machine is off)
  const sc = await kube('PATCH', depPath(name), { spec: { replicas: 0 } }, 'application/merge-patch+json')
  if (sc.status >= 300 && sc.status !== 404) ok(sc, `scale compute-${name} down`)
  const r = ok(await kube('GET', `/api/v1/namespaces/${CNS}/pods?labelSelector=${encodeURIComponent(computeSelector(name))}`), 'list pods')
  for (const p of r.json.items as any[]) await kube('DELETE', `/api/v1/namespaces/${CNS}/pods/${p.metadata.name}`, { gracePeriodSeconds: 5 })
  // asleep once the compute has ended: when the caller waits for its pod to go, then; else now (the caller says when, markAsleep false)
  const asleep = () => void getDb(name).then((d) => { if (d) markAwake(d, false) }, () => {})
  if (markAsleep && !waitGone) asleep()
  // a sleeping database has no compute Service: every Service is a rule on every machine's kube-proxy, and 2,000 of them (a route and a compute Service for each of 1,001 databases) made a Service's endpoint change
  // take 45 to 60 s to reach a client (seen 2026-11-19, the compute-worker cut: the pod and the gateway's own address answered at +13 to +27 s, the Service at +44 to +62 s). It is made again by the next start.
  // waitGone: the caller is about to delete the compute's timeline. A compute that is still shutting down keeps its walproposer reconnecting to the safekeepers, which answer "timeline not found" (3 ERROR lines on the
  // safekeepers per deleted compute, found 2026-11-18: an earlier version deleted the timeline right after asking the pod to go). So wait until the pod is gone (at most 20 s) before the timeline is deleted.
  if (!waitGone) return true
  const gone = await computeGone(name)
  if (markAsleep) asleep()
  return gone
}
/** How long a stop waits for the compute's pods to be gone: 40 looks, half a second apart (a test shortens it). */
export const goneWait = { looks: 40, everyMs: 500 }
/**
 * Waits until the database's compute pods are gone (at most 20 s), and answers whether they are. A pod on a machine that is off stays `Terminating` for as long as the machine is: one on a
 * machine this control layer has found dead counts as gone (else a reset or a restore in place would shut the database, stop its woken compute and wait out the 20 s on every pass until a
 * person removed the pod). A pod still there on a machine that answers ends the wait with it there: what that means is the caller's (a delete goes on; a reset or a restore in place does not
 * switch the timeline under it).
 */
async function computeGone(name: string): Promise<boolean> {
  for (let i = 0; i < goneWait.looks; i++) {
    const pods = ok(await kube('GET', `/api/v1/namespaces/${CNS}/pods?labelSelector=${encodeURIComponent(computeSelector(name))}`), 'list pods').json.items as any[]
    // a pod told to go on a machine this control layer has found dead (its kubelet answers no probe: `nodeStates`, the watch's) is gone: nothing will ever say so, and the compute reconciler
    // already treats such a pod as gone and replaces it
    const left = pods.filter((p) => !(p.metadata?.deletionTimestamp && p.spec?.nodeName && nodeStates.get(p.spec.nodeName)?.dead))
    if (left.length === 0) return true
    await new Promise((res) => setTimeout(res, goneWait.everyMs))
  }
  return false
}

/**
 * A stop of a database a client may connect to (a person's stop, a gateway's sleep, a restart onto a new image), through a door, as a move's and a
 * close's: first the database is marked stopping (status.stopping), which takes its compute out of the addresses the gateways dial and shows it asleep in
 * the rows they read; then STOP_SETTLE_MS, longer than the gateways' and this layer's caches of the addresses (1 s each, and the records' 1 s), so no
 * gateway still holds the address of a compute about to end; only then is it stopped. A connection meanwhile is never handed to it: its gateway finds no
 * address, reads the database asleep, and wakes it, and the start waits for the door to close (startCompute), so it meets a fresh compute. The mark goes
 * once the pod is on its way out (no address lists a pod that is); status.awake turns false once the pod is gone.
 */
const STOP_SETTLE_MS = Number(process.env['STOP_SETTLE_MS'] ?? '4000')
/**
 * A stopping mark older than this is a door its stopper left open (the control layer pod running the stop died): no longer read as one, so its
 * compute is back in the addresses within this. A door's own mark lives about STOP_SETTLE_MS and the stop's few calls.
 */
const STOPPING_STALE_MS = 15_000
export const isStopping = (o: any) => { const at = Date.parse(String(o?.status?.stopping ?? '')); return Number.isFinite(at) && Date.now() - at < STOPPING_STALE_MS }
export async function stopThroughDoor(name: string): Promise<void> {
  const shut = await shutTheDoor(name)
  if (shut === 'joined') return
  if (shut) await stopBehindTheDoor(shut)
  else await stopCompute(name)
}
/**
 * The door shut: the database marked stopping, with a token of this stop's own (status.stoppingBy), so that only this stop takes the mark back. A
 * door already shut by another stop (a person's and a gateway's at once, or another pod's) is joined: this one waits for that stop to end and
 * stops nothing itself, so no second stop ends a compute a caller woke after the first. Null when there is no such database.
 */
export async function shutTheDoor(name: string, opts: { waitIfJoined?: boolean } = {}): Promise<{ d: Db; token: string } | 'joined' | null> {
  const d = await getDb(name)
  if (!d) return null
  const token = `${ME}/${randomBytes(4).toString('hex')}`
  // the mark is set only on the object as it was read (its resourceVersion a precondition): of two stops in the same moment, one marks and the
  // other is refused (409), reads the object again, and joins the mark it then finds
  for (let attempt = 0; attempt < 5; attempt++) {
    const fresh = ok(await kube('GET', dbObjectPath(d.namespace, name)), `read ${name}`, [404])
    if (fresh.status === 404) return null
    if (isStopping(fresh.json)) {
      console.log(`stop ${name}: a stop is under way: joined`)
      if (opts.waitIfJoined !== false) await joinTheStop(d)
      return 'joined'
    }
    const marked = await kube('PATCH', `${dbObjectPath(d.namespace, name)}/status`, { metadata: { resourceVersion: fresh.json.metadata.resourceVersion }, status: { stopping: new Date().toISOString(), stoppingBy: token } }, 'application/merge-patch+json')
    if (marked.status === 409) continue
    ok(marked, `mark ${name} stopping`)
    noteDbWrite(marked); forgetAddrs()
    return { d, token }
  }
  throw new Error(`stop ${name}: the object kept changing as it was marked stopping`)
}
/** A stop that met another's mark: waits for that stop to end (the mark gone) and its compute to go. */
async function joinTheStop(d: Db): Promise<void> {
  for (let i = 0; i < 4 * (STOPPING_STALE_MS / 1000); i++) {
    const o = ok(await kube('GET', dbObjectPath(d.namespace, d.name)), `read ${d.name}`, [404])
    if (o.status === 404 || !isStopping(o.json)) break
    await new Promise((res) => setTimeout(res, 250))
  }
  await computeGone(d.name)
}
/**
 * Behind a shut door: the settle, the stop, the mark taken back (only this stop's own) once the pod is on its way out, and asleep once it is gone,
 * unless a fresh compute was started meanwhile (its Deployment is back at one).
 */
export async function stopBehindTheDoor({ d, token }: { d: Db; token: string }): Promise<void> {
  const name = d.name
  try {
    // the door is shut, so no client is on the compute: it saves the list of pages its cache holds meanwhile (lfc.ts), and the stop waits for the settle as before
    const saved = saveBeforeStop(name).then((what) => console.log(`stop ${name}: the cache's list: ${what}`), () => {})
    await new Promise((res) => setTimeout(res, STOP_SETTLE_MS))
    await saved
    // the mark stamped again just before the stop (still this stop's own): an API server slow through the settle cannot let the stale rule
    // (STOPPING_STALE_MS) open the door before the compute is stopped
    const now = await kube('GET', dbObjectPath(d.namespace, name)).catch(() => null)
    if (now?.status === 200 && now.json.status?.stoppingBy === token) await patchDbStatus(d.namespace, name, { stopping: new Date().toISOString() })
    await stopCompute(name, false, false)
  } finally {
    const o = await kube('GET', dbObjectPath(d.namespace, name)).catch(() => null)
    if (o?.status === 200 && o.json.status?.stoppingBy === token) await patchDbStatus(d.namespace, name, { stopping: null, stoppingBy: null }).catch((e) => console.log(`stop ${name}: clear the stopping mark: ${e}`))
    forgetAddrs(); forgetClusters()
  }
  await computeGone(name)
  const dep = await kube('GET', depPath(name)).catch(() => null)
  if (dep?.status === 200 && dep.json.spec?.replicas === 1) return
  markAwake(d, false)
}
