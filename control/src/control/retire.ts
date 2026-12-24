// Part of the control layer's program (src/control.ts says what the program is): an operator's retirement of a safekeeper (`POST /sk/<id>/decommission`).
import { decommissionDecision, CONTROLLER_ASK_MS, controllerWait, refusalWhileMoving, lostMarkStands, totalLossEvidence } from '../storage-spec'
import { NS } from './config'
import { kube, ok, scoped, storcon } from './cluster'
import { podReady } from './compute'
import { readTimelines, retirementGate, skJob, skJobHistory } from './safekeepers'

const answers = (h: any) => fetch(`http://${h.host}:${h.http_port}/v1/status`, { headers: scoped('safekeeperdata'), signal: AbortSignal.timeout(3000) }).then((r) => r.ok).catch(() => false)
/** What Kubernetes says of a member when this pod hears nothing from it. A pod that cannot be read ends the call: it is not taken for one that is gone. */
async function evidenceOf(id: number) {
  const mark = await kube('GET', `/api/v1/namespaces/${NS}/configmaps/sk-lost-${id}`)
  const pod = ok(await kube('GET', `/api/v1/namespaces/${NS}/pods/safekeeper-w${id}-0`), `read the pod of safekeeper ${id}`, [404])
  const lostMark = mark.status === 200 && lostMarkStands(mark.json?.data?.at, pod.status === 200 ? pod.json : null, Date.now())
  // its readiness is the same `/v1/status` call this pod makes, asked by its own machine: a Ready member that is silent here is one this pod does not reach, never a lost one
  const ready = pod.status === 200 && podReady(pod.json)
  const node = pod.status === 200 ? pod.json?.spec?.nodeName : null
  let podRunningOnReadyNode = false
  if (node && pod.json?.status?.phase === 'Running') {
    const n = await kube('GET', `/api/v1/nodes/${node}`)
    podRunningOnReadyNode = n.status === 200 && (n.json?.status?.conditions ?? []).some((c: any) => c.type === 'Ready' && c.status === 'True')
  }
  return { id, lostMark: lostMark && !ready, ready, podRunningOnReadyNode: podRunningOnReadyNode && !ready }
}

/** Marked lost moments ago, with no replacement job recorded for it yet: the job starts within seconds, and a refusal meanwhile is a wait. */
async function replacementDue(id: number): Promise<boolean> {
  if (skJobHistory.some((j) => j.lost === id)) return false
  const mark = await kube('GET', `/api/v1/namespaces/${NS}/configmaps/sk-lost-${id}`)
  return mark.status === 200 && Date.now() - Date.parse(mark.json?.metadata?.creationTimestamp ?? '') < 120_000
}

/** `settle` is the wait before the members that were silent are asked again. */
export async function decommissionMember(id: number, force: boolean, settle: () => Promise<unknown> = () => new Promise((r) => setTimeout(r, 60_000))): Promise<{ status: number; body: Record<string, unknown> }> {
  const json = (body: Record<string, unknown>, status = 200) => ({ status, body })
  // a controller that is not back is a quick refusal that says what it waits for (the ask would hang a minute and answer 500); nothing is changed
  const back = controllerWait(await storcon('GET', '/control/v1/safekeeper', undefined, CONTROLLER_ASK_MS).catch(() => null))
  if (!back.allow) return json({ error: `safekeeper ${id} is not decommissioned: ${back.why}`, waitingFor: back.waitingFor, retryAfterS: back.retryAfterS }, 409)
  const list = back.list
  const sk = list.find((x) => x.id === id)
  if (!sk) return json({ error: `no safekeeper ${id}` }, 404)
  const highestId = Math.max(...list.map((x) => x.id as number))
  const live = list.filter((x) => x.id !== id && !/^decom/i.test(String(x.scheduling_policy)))
  let othersAnswering = (await Promise.all(live.map(answers))).filter(Boolean).length
  const answersItself = await answers(sk)
  // a member whose machine is gone is retired only once its replacement runs (`retirementWait`): the other way the control layer seeds its new members on the machine that is gone. A member that answers, one whose Node is there and one with no pod are never held here.
  if (!answersItself) {
    const wait = await retirementGate(id)
    if (!wait.allow) return json({ error: `safekeeper ${id} is not decommissioned: ${wait.why}`, waitingFor: wait.waitingFor, retryAfterS: wait.retryAfterS }, 409)
  }
  // Nobody answering says nothing of any disk (a box reboot, or a cut between this pod and the members, silences every one): without force this one must itself have refused to start on an empty disk,
  // and each other carry that mark too or have its pod Running, not Ready, on a Ready node and still be silent after a minute
  let ownLost = false, lossEvidenced = false
  let ready: number[] = []
  if (!answersItself && othersAnswering === 0) {
    const [own, ...others] = await Promise.all([id, ...live.map((x) => x.id as number)].map(evidenceOf))
    ownLost = own!.lostMark
    ready = [own!, ...others].filter((m) => m.ready).map((m) => m.id)
    if (ownLost && others.every((m) => m.lostMark || m.podRunningOnReadyNode)) {
      let again: boolean[] = live.map(() => false)
      if (others.some((m) => !m.lostMark)) { await settle(); again = await Promise.all(live.map(answers)); othersAnswering = again.filter(Boolean).length }
      lossEvidenced = totalLossEvidence(others.map((m, k) => ({ ...m, silentAfterWait: !again[k] })))
    }
  }
  // read before the count: a count taken while the job moves timelines is one that is still falling
  const moving = skJob?.lost === id
  const starting = !moving && !answersItself && (await replacementDue(id))
  // the closing count is read only when it can decide (it is slow at many databases): not for a member that answers, nor when nobody does
  const count = answersItself || othersAnswering === 0 ? null : await readTimelines(id, sk.host, highestId, true).then((c) => ({ todo: c.todo.length, unknown: c.unknown, close: c.close })).catch(() => null)
  // a member only known to have lost its Node (`sk-nodegone-<id>`) may have its disk: that is never evidence of a loss (`decommissionDecision`)
  const nodeGone = await kube('GET', `/api/v1/namespaces/${NS}/configmaps/sk-nodegone-${id}`)
  const verdict = decommissionDecision({ answers: answersItself, othersAnswering, ownLost, ready, lossEvidenced, count, moving: moving || starting, force, goneMachine: nodeGone.status === 200 ? String(nodeGone.json?.data?.machine ?? 'its machine') : undefined })
  if (!verdict.allow) {
    const said = refusalWhileMoving({ id, why: verdict.why, answers: answersItself, moving, starting })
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
