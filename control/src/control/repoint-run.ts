import { type Db, dbObjectPath } from '../records'
import { deleteAfter } from '../databases'
import { hold } from '../records'
import { NS } from './config'
import { hex32, kube, ok } from './cluster'
import { createBranchTimeline, DELETE_HOLD, Refused } from './calls'
import { depPath } from './compute'
import { getDb, patchDbStatus, RECORDS, saveDb } from './db-records'
import { startCompute, stopThroughDoor } from './database'

export const repointsRunning = new Set<string>()

export type RepointRequest =
  | { kind: 'reset'; request: string; source: string }
  | { kind: 'restore'; request: string; source: string; at: string }

type Mark = {
  kind: 'reset' | 'restore'
  request: string
  source: string
  at: string
  oldTimeline: string
  newTimeline: string
  oldRecord: string
  awake: string
  phase: 'preparing' | 'switching' | 'switched' | 'retained'
  startedAt: string
}

const path = (name: string) => `/api/v1/namespaces/${NS}/configmaps/repoint-${name}`
const decode = (data: Record<string, string>): Mark => ({ ...data }) as Mark
const encode = (mark: Mark) => ({ ...mark })
const state = (kind: RepointRequest['kind']) => kind === 'reset' ? 'Resetting' : 'Restoring'

async function markFor(name: string, old: Db, request: RepointRequest, awake: boolean, object: { status?: { repoint?: { state?: string; request?: string }; answered?: Record<string, string | undefined> } }): Promise<Mark> {
  const wanted: Mark = {
    kind: request.kind,
    request: request.request,
    source: request.source,
    at: request.kind === 'restore' ? request.at : '',
    oldTimeline: old.timeline,
    newTimeline: hex32(),
    oldRecord: JSON.stringify(old),
    awake: String(awake),
    phase: 'preparing',
    startedAt: new Date().toISOString(),
  }
  const made = await kube('POST', `/api/v1/namespaces/${NS}/configmaps`, {
    apiVersion: 'v1', kind: 'ConfigMap',
    metadata: { name: `repoint-${name}`, namespace: NS },
    data: encode(wanted),
  })
  if (made.status === 409) {
    const found = decode(ok(await kube('GET', path(name)), `read the ${request.kind} mark`).json.data ?? {})
    const completed = ['done', 'refused'].includes(String(object.status?.repoint?.state)) && object.status?.repoint?.request === found.request && object.status?.answered?.[found.kind] === found.request
    if (completed) {
      await forgetMark(name)
      return markFor(name, old, request, awake, object)
    }
    if (found.kind !== wanted.kind || found.request !== wanted.request) throw new Error(`another ${found.kind} request (${found.request}) is under way`)
    return found
  }
  ok(made, `mark the ${request.kind}`)
  return wanted
}

async function updateMark(name: string, mark: Mark, phase: Mark['phase']) {
  mark.phase = phase
  ok(await kube('PATCH', path(name), { data: { phase } }, 'application/merge-patch+json'), `advance the ${mark.kind}`)
}

async function forgetMark(name: string) {
  ok(await kube('DELETE', path(name)), `finish the timeline switch for ${name}`, [404])
}

/**
 * Resets or restores an existing Database without changing its Kubernetes name, route, port or login.
 * A durable mark owns the replacement timeline id and the exact point after which the switch is safe to retry.
 */
export async function runRepoint(ns: string, name: string, request: RepointRequest): Promise<void> {
  const object = ok(await kube('GET', dbObjectPath(ns, name)), `read ${name}`).json
  const current = (await getDb(name))
  if (!current) throw new Error(`no record for ${name}`)
  const awake = object.status?.awake === true
  const mark = await markFor(name, current, request, awake, object)
  let published = false

  try {
    const old = JSON.parse(mark.oldRecord) as Db
    if (current.timeline !== mark.oldTimeline && current.timeline !== mark.newTimeline) throw new Error(`${name}'s timeline changed while ${mark.kind} ${mark.request} was under way`)
    if (current.timeline === mark.newTimeline && mark.phase !== 'retained') mark.phase = 'switched'

    if (mark.phase === 'preparing') {
      await patchDbStatus(ns, name, {
        phase: state(mark.kind),
        message: `${mark.kind === 'reset' ? 'resetting from the parent' : `restoring to ${mark.at}`}: preparing the replacement timeline`,
        repoint: { kind: mark.kind, request: mark.request, state: 'preparing', source: mark.source, ...(mark.at ? { at: mark.at } : {}), fromTimeline: mark.oldTimeline, toTimeline: mark.newTimeline, message: 'preparing the replacement timeline' },
      })
      const source = await getDb(mark.source)
      if (!source) throw new Refused(`source database ${mark.source} no longer exists`)
      const point = await createBranchTimeline(source, mark.newTimeline, mark.at || undefined)
      ok(await kube('PATCH', path(name), { data: { ...(point.lsn ? { lsn: point.lsn } : {}), kindAt: point.kind ?? '' } }, 'application/merge-patch+json'), `record the ${mark.kind} point`)
      await updateMark(name, mark, 'switching')
    }

    if (mark.phase !== 'switched') {
      await patchDbStatus(ns, name, {
        phase: state(mark.kind),
        message: `${mark.kind === 'reset' ? 'resetting from the parent' : `restoring to ${mark.at}`}: quiescing compute and switching timelines`,
        repoint: { kind: mark.kind, request: mark.request, state: 'switching', source: mark.source, ...(mark.at ? { at: mark.at } : {}), fromTimeline: mark.oldTimeline, toTimeline: mark.newTimeline, message: 'the replacement is ready; switching timelines' },
      })
      await stopThroughDoor(name)
      const next: Db = { ...old, timeline: mark.newTimeline, created: old.created, closed: false }
      await saveDb(next, {
        phase: state(mark.kind),
        awake: false,
        repoint: { kind: mark.kind, request: mark.request, state: 'switching', source: mark.source, ...(mark.at ? { at: mark.at } : {}), fromTimeline: mark.oldTimeline, toTimeline: mark.newTimeline, message: 'the database now names the replacement timeline' },
      })
      await updateMark(name, mark, 'switched')
    }

    const next = await getDb(name)
    if (!next || next.timeline !== mark.newTimeline) throw new Error(`${name} did not retain replacement timeline ${mark.newTimeline}`)
    if (mark.phase === 'switched') {
      await hold(RECORDS, { ...old, root: false }, deleteAfter(DELETE_HOLD))
      await updateMark(name, mark, 'retained')
    }
    if (mark.awake === 'true' && object.spec?.closed !== true) await startCompute(next, { evenClosed: true })

    const deployment = await kube('GET', depPath(name)).catch(() => null)
    const awakeNow = deployment?.status === 200 && deployment.json.spec?.replicas === 1
    await saveDb(next, {
      phase: object.spec?.closed === true ? 'Closed' : 'Ready',
      awake: awakeNow,
      message: mark.kind === 'reset' ? `reset from ${mark.source}'s head; the old timeline is retained by the platform's delete policy` : `restored to ${mark.at}; the old timeline is retained by the platform's delete policy`,
      answered: { ...(object.status?.answered ?? {}), [mark.kind]: mark.request },
      repoint: { kind: mark.kind, request: mark.request, state: 'done', source: mark.source, ...(mark.at ? { at: mark.at } : {}), fromTimeline: mark.oldTimeline, toTimeline: mark.newTimeline, message: 'the existing database is now on the replacement timeline' },
    })
    published = true
    await forgetMark(name)
  } catch (e) {
    if (published) {
      await forgetMark(name).catch((remove) => console.log(`repoint ${name}: the completed operation's mark will need to be removed on retry: ${remove}`))
      return
    }
    if (e instanceof Refused && mark.phase === 'preparing') {
      await patchDbStatus(ns, name, {
        phase: object.spec?.closed === true ? 'Closed' : 'Ready',
        message: `${mark.kind} refused: ${e.message}`,
        answered: { ...(object.status?.answered ?? {}), [mark.kind]: mark.request },
        repoint: { kind: mark.kind, request: mark.request, state: 'refused', source: mark.source, ...(mark.at ? { at: mark.at } : {}), fromTimeline: mark.oldTimeline, toTimeline: mark.newTimeline, message: e.message },
      }).catch((patch) => console.log(`repoint ${name}: record refusal: ${patch}`))
      await forgetMark(name).catch((remove) => console.log(`repoint ${name}: remove refused mark: ${remove}`))
      return
    }
    await patchDbStatus(ns, name, {
      phase: state(mark.kind),
      message: `${mark.kind} is recoverable and will be retried: ${String(e).slice(0, 300)}`,
      repoint: { kind: mark.kind, request: mark.request, state: 'recoverable-failure', source: mark.source, ...(mark.at ? { at: mark.at } : {}), fromTimeline: mark.oldTimeline, toTimeline: mark.newTimeline, message: String(e).slice(0, 500) },
    }).catch((patch) => console.log(`repoint ${name}: record failure: ${patch}`))
    throw e
  }
}
