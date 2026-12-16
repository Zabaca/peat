// The operator's pod: one acting at a time (a Lease in its own namespace, taken and renewed by compare-and-swap, as the control layer's
// is: lease.ts), a pass of reconcile.ts every RECONCILE_EVERY_S seconds (10 by default), and /healthz and /metrics on 8081. Told to stop
// (SIGTERM), it starts no pass and writes nothing more, gives the Lease up and exits (fence.ts). A pod that does not surely hold its Lease
// writes nothing either: the Lease is renewed while a pass runs, and the writes of a pod whose renewal did not go through are refused.
import { randomBytes } from 'node:crypto'
import { inCluster } from '../kube'
import { reconcile } from './reconcile'
import { Fenced, fence, fenced, stopOnTerm, term } from './fence'
import { RENEW_EVERY_S, operatorLease } from './lease'
import { bunStoreProbe } from './prereqs'
import { GROUP } from '../names'
import { RELEASE_IMAGES_ENV, parseReleaseImages, type ReleaseImages } from './platform'
import { metricsText } from './metrics'

const login = inCluster()
const NS = process.env['OPERATOR_NAMESPACE'] || login.namespace
const ME = process.env['POD_NAME'] ?? `operator-${randomBytes(3).toString('hex')}`
const EVERY_S = Number(process.env['RECONCILE_EVERY_S'] ?? '10')
// the image map of this operator's release, from its install file: one that cannot be read stops the operator, never runs it on tags
let releaseImages: ReleaseImages | undefined
try { releaseImages = process.env[RELEASE_IMAGES_ENV] ? parseReleaseImages(process.env[RELEASE_IMAGES_ENV]!) : undefined }
catch (e) { console.log(`${RELEASE_IMAGES_ENV}: ${String(e)}`); process.exit(1) }
if (releaseImages) console.log(`image map of release ${releaseImages.release}: the pieces a Platform of that release does not pin run by digest`)
const mine = operatorLease(NS, ME)
// every write of the operator, to the API server and to the storage, asks first whether this pod was told to stop and whether it surely holds the Lease
const mayWrite = () => fence(mine.held)
const k = fenced(login, mayWrite)

let leading = false
let passes = 0, failures = 0, lastOk = 0
let phase = ''

Bun.serve({
  port: 8081,
  fetch(req) {
    const path = new URL(req.url).pathname
    if (path === '/healthz') return new Response(JSON.stringify({ ok: true, leading, lastOkAgoS: lastOk ? Math.round((Date.now() - lastOk) / 1000) : null }), { headers: { 'content-type': 'application/json' } })
    if (path === '/metrics') return new Response(metricsText({ leading, passes, failures, phase }), { headers: { 'content-type': 'text/plain' } })
    return new Response('not found', { status: 404 })
  },
})
console.log(`peat operator ${ME} in ${NS}: one pass every ${EVERY_S} s while it holds the lease`)

// A pass as soon as a Database asks for the exec a move needs, or takes it back (its status.move.pods), or is made and has no login
// published yet, not at the next pass: a watch of the Databases wakes the loop. Each one's ask is remembered, so only a change wakes it.
let wake: (() => void) | undefined
let pending = false
const wakeUp = () => { if (wake) wake(); else pending = true }
const asks = new Map<string, string>()
async function watchMoves(): Promise<never> {
  for (;;) {
    try {
      await k.watch!(`/apis/${GROUP}/v1alpha1/databases?watch=1&timeoutSeconds=300`, (e) => {
        const o = e.object ?? {}
        const id = `${o.metadata?.namespace}/${o.metadata?.name}`
        // a database made (its record written) whose login the operator has not published yet asks too: a client reads it the moment it is Ready
        const needsLogin = Boolean(o.status?.record) && !o.status?.loginSecret && !o.metadata?.deletionTimestamp
        const ask = e.type === 'DELETED' ? '' : JSON.stringify([o.status?.move?.pods ?? null, o.status?.move?.state ?? null, o.status?.phase ?? null, Boolean(o.metadata?.deletionTimestamp), needsLogin])
        const before = asks.get(id) ?? ''
        if (ask === before) return
        if (e.type === 'DELETED') asks.delete(id); else asks.set(id, ask)
        const asked = (a: string) => a !== '' && (JSON.parse(a)[0] !== null || JSON.parse(a)[4] === true)
        if (asked(ask) || asked(before)) wakeUp()
      })
    } catch (e) { console.log(`watch of the Databases: ${String(e).slice(0, 200)}`) }
    await new Promise((res) => setTimeout(res, 1000))
  }
}
void watchMoves()

// the pass in hand (the Lease, then the reconcile), which a SIGTERM waits for a moment
let inFlight: Promise<void> | undefined
async function pass(): Promise<void> {
  const was: boolean = leading
  // the Lease is the one write that is not fenced: it is what makes this pod the acting one (and it is given up on the way out)
  leading = await mine.take(login)
  if (leading !== was) console.log(`lease: ${ME} ${leading ? 'acts now' : 'no longer acts'}`)
  if (!leading) return
  // renewed while the pass runs: a long pass must not be what lets the Lease go
  const renew = setInterval(() => { void mine.take(login).then((got) => { leading = got }).catch(() => undefined) }, RENEW_EVERY_S * 1000)
  try {
    const r = await reconcile(k, { releaseImages, storeProbe: bunStoreProbe, mayWrite })
    passes++
    lastOk = Date.now()
    phase = r.phase
    if (r.applied || r.pruned || r.phase !== 'Ready') console.log(`pass: ${r.platform ?? '(none)'} ${r.phase}: ${r.message}${r.pruned ? ` (${r.pruned} removed)` : ''}`)
  } finally { clearInterval(renew) }
}

// told to stop (a scale to zero, a rollout, a drain): no new pass, no more writes, the Lease given up, and out: not left to the pod's 30 s of grace
stopOnTerm({ inFlight: () => inFlight, wake: () => { if (wake) wake() }, release: () => mine.release(login) })

while (!term.stopping) {
  inFlight = pass()
  try { await inFlight } catch (e) {
    // a pass stopped by the fence is not a failure of the pass: it was told to stop, or its Lease was not renewed in time, and the next pass starts from the cluster as it is
    if (e instanceof Fenced) console.log(`pass abandoned: ${e.message}`)
    else { failures++; console.log(`pass failed: ${e}`) }
  }
  inFlight = undefined
  if (term.stopping) break
  // an ask that came during the pass is answered by the next one at once
  if (pending) pending = false
  else await new Promise<void>((res) => { const t = setTimeout(res, EVERY_S * 1000); wake = () => { clearTimeout(t); res() } })
  wake = undefined
}
// stopOnTerm exits the process once the pass in hand has ended and the Lease is given up
await new Promise(() => {})
