import { describe, expect, test } from 'bun:test'
import { decommissionDecision, refusalWhileMoving, lostEverywhere, machineGone, otherReplacementOpen, staleNewMember, recoverDecision, recoveryWaitingFor, topUpPlan, type MemberProbe, type ReplacementMark } from '../src/storage-spec'
import { controlSource } from './control-source'

/**
 * Lost members retired by a person in any order and at any moment: the set is brought back to its size by the control layer, and a recovery asked too early says what it waits for. The decisions are pure and judged here
 * with literal rows; the calls run against a cluster (kind), so what is pinned for them is what the source shows.
 */
const control = controlSource()

describe('replacements of several lost members do not wait for a person between them', () => {
  test('a settled mark (its job ended, its member made, nothing left to move) holds no other member back', () => {
    const marks: ReplacementMark[] = [{ id: 1, at: 100, moveTo: '', settled: true }]
    expect(otherReplacementOpen(marks, 2)).toBeNull()
    expect(otherReplacementOpen([{ id: 1, at: 100, moveTo: '' }], 2)).toBe(1) // an unsettled one still does: two jobs would share one new id
    expect(otherReplacementOpen([{ id: 1, at: 100, moveTo: '', settled: true }, { id: 2, at: 200, moveTo: '' }], 3)).toBe(2)
  })

  test('a job settles its mark only when it ended with nothing failed and members it could not ask about', () => {
    const job = control.slice(control.indexOf('async function replaceSafekeeper'), control.indexOf('async function loop('))
    expect(job).toContain("{ data: { settled: 'true' } }")
    expect(job).toMatch(/if \(job\.failed === 0\) await kube\('PATCH'[^\n]*settled: 'true'/)
    // a rerun is a job again
    expect(job).toContain("{ data: { settled: 'false' } }")
    expect(control).toContain("settled: m.data?.settled === 'true'")
  })
})

describe('a member retired while its replacement runs does not break the job', () => {
  const job = control.slice(control.indexOf('async function replaceSafekeeper'), control.indexOf('async function loop('))
  test('the record of the replacement tolerates the mark being gone (the retirement deletes it), which was "record the replacement: 404"', () => {
    expect(job).toContain("'record the replacement', [404])")
  })
  test('the job stops at a retired member before it makes anything, at each pass, and before it closes', () => {
    expect(job.match(/await retiredNow\(lost\)/g)?.length).toBe(3)
    expect(job).toContain('nothing was made for it')
    expect(job).toContain('the new member ${job.newId} stands')
  })
})

describe('the set is brought back to its size', () => {
  test('one member left of three: two are made, on machines that hold none, ids after the highest ever used', () => {
    const plan = topUpPlan({ target: 3, have: 1, topId: 6, free: ['m2', 'm3'], keeper: null, spreadNone: false })
    expect(plan).toEqual({ make: [{ id: 7, node: 'm2' }, { id: 8, node: 'm3' }], short: 0 })
  })
  test('none short: nothing is made; a bigger set than the size is never cut', () => {
    expect(topUpPlan({ target: 3, have: 3, topId: 9, free: ['m1'], keeper: null, spreadNone: false }).make).toEqual([])
    expect(topUpPlan({ target: 3, have: 4, topId: 9, free: ['m1'], keeper: null, spreadNone: false }).make).toEqual([])
  })
  test('with a ready keeper machine and no member on one, the last member goes there (two on the platform, one off it)', () => {
    expect(topUpPlan({ target: 3, have: 1, topId: 3, free: ['m2', 'm3'], keeper: 'keep', spreadNone: false }).make).toEqual([{ id: 4, node: 'm2' }, { id: 5, node: 'keep' }])
    expect(topUpPlan({ target: 3, have: 2, topId: 3, free: ['m3'], keeper: 'keep', spreadNone: false }).make).toEqual([{ id: 4, node: 'keep' }])
  })
  test('too few free machines: what can be placed is made and the rest is counted short (never two on one machine)', () => {
    expect(topUpPlan({ target: 3, have: 1, topId: 3, free: ['m2'], keeper: null, spreadNone: false })).toEqual({ make: [{ id: 4, node: 'm2' }], short: 1 })
    expect(topUpPlan({ target: 3, have: 0, topId: 3, free: [], keeper: null, spreadNone: false })).toEqual({ make: [], short: 3 })
  })
  test('on a one-machine platform (spread none) the members share its machines', () => {
    expect(topUpPlan({ target: 3, have: 0, topId: 3, free: ['only'], keeper: null, spreadNone: true }).make.map((x) => x.node)).toEqual(['only', 'only', 'only'])
  })
  test('the control layer runs it at the end of each safekeeper pass, never beside a job or an unsettled replacement or a half made seeding', () => {
    const watch = control.slice(control.indexOf('async function skWatch'), control.indexOf('const gauges: Record'))
    expect(watch).toContain('await topUpSafekeepers(list.json as any[], replacementMarks)')
    const topUp = control.slice(control.indexOf('async function topUpSafekeepers'), control.indexOf('/** What a recovery that was asked too early'))
    expect(topUp).toContain('skJob || topUpBusy || marks.some((m) => !m.settled)')
    expect(topUp).toContain('seedCompletion(group, names, listedIds).length > 0')
    expect(topUp).toContain('if (made.length === 0) return') // none exists: the seeding's
    expect(topUp).toContain('registerSafekeeper(id)') // a member made and not registered is registered
    expect(topUp).not.toContain("'Decomissioned'") // it makes members, it never retires one
  })
})

describe('a recovery asked too early says what it waits for', () => {
  const probe = (id: number, p: MemberProbe['probe'], active = true): MemberProbe => ({ id, active, probe: p })
  test('lost members not yet retired are named, with the call that retires them', () => {
    const waiting = recoveryWaitingFor({ target: 3, members: [{ id: 1, active: true, answers: false, lostMark: true }, { id: 2, active: true, answers: false, lostMark: false }, { id: 4, active: true, answers: true, lostMark: false }], starting: [] })
    expect(waiting).toContain('safekeeper 1, 2 do not answer')
    expect(waiting).toContain('POST /sk/<id>/decommission')
    expect(waiting).toContain('in any order')
  })
  test('members being made, and the control layer\'s own next pass, are named', () => {
    expect(recoveryWaitingFor({ target: 3, members: [{ id: 4, active: true, answers: true, lostMark: false }], starting: [5] })).toContain('safekeeper 5 is being made')
    expect(recoveryWaitingFor({ target: 3, members: [{ id: 4, active: true, answers: true, lostMark: false }], starting: [] })).toContain('makes the missing members itself on its next pass (every 5 s; each then takes some seconds to start) (1 of 3 exist)')
  })
  test('the refusals carry it', () => {
    const waitingFor = 'safekeeper 5 is being made'
    const short = recoverDecision({ mode: 'primary', probes: [probe(4, 'unknown'), probe(6, 'unknown')], replacementOpen: null, waitingFor })
    expect(short.allow).toBe(false)
    expect(short.why).toContain('Waiting for: safekeeper 5 is being made')
    expect(recoverDecision({ mode: 'primary', probes: [probe(1, 'silent'), probe(4, 'unknown')], replacementOpen: null, waitingFor }).why).toContain('Waiting for:')
    expect(recoverDecision({ mode: 'primary', probes: [probe(4, 'unknown'), probe(5, 'unknown'), probe(6, 'unknown')], replacementOpen: 'the replacement of safekeeper 1 is not closed', waitingFor }).why).toContain('Waiting for:')
    expect(recoverDecision({ mode: 'primary', probes: [probe(4, 'unknown'), probe(5, 'unknown'), probe(6, 'unknown')], replacementOpen: null, waitingFor }).allow).toBe(true)
  })
})

describe('a member pinned to a machine whose Node is gone is lost and replaced with no hand edit', () => {
  const now = 1_000_000
  test('only a Node that has been absent (a 404) for the whole bound counts as gone', () => {
    expect(machineGone({ nodeStatus: 404, now, afterS: 60 })).toEqual({ gone: false, absentSince: now }) // first look: the run begins
    expect(machineGone({ nodeStatus: 404, absentSince: now - 30_000, now, afterS: 60 })).toEqual({ gone: false, absentSince: now - 30_000 })
    expect(machineGone({ nodeStatus: 404, absentSince: now - 61_000, now, afterS: 60 }).gone).toBe(true)
  })
  test('a machine that is unreachable, rebooting, NotReady or only without its label is still a Node: never gone, and a Node that returns ends the run', () => {
    expect(machineGone({ nodeStatus: 200, absentSince: now - 600_000, now, afterS: 60 })).toEqual({ gone: false })
    expect(machineGone({ nodeStatus: 500, absentSince: now - 600_000, now, afterS: 60 }).gone).toBe(false) // a failed read says nothing
    expect(machineGone({ nodeStatus: null, absentSince: now - 600_000, now, afterS: 60 }).gone).toBe(false) // a read that did not come back keeps the run, and decides nothing
  })
  test('the control layer reads the Node by name (a removed label leaves it there), marks it in a mark of its own (never the lost-disk mark), and the loop replaces it', () => {
    const fn = control.slice(control.indexOf('async function nodeGone'), control.indexOf('/** The machine a safekeeper\'s pod is on'))
    expect(fn).toContain('/api/v1/nodes/${encodeURIComponent(machine)}')
    expect(fn).not.toContain('labelSelector')
    expect(fn).toContain('peat-sk-nodegone')
    expect(fn).not.toContain('peat-sk-lost') // the lost-disk mark is evidence that a disk is gone: a deleted Node is not
    expect(fn).toContain('machineGone(')
    expect(control).toContain('await markMembersOnGoneMachines(list.json as any[])')
    // the pod of a machine that went is removed with it: the StatefulSet's own pin is read then
    expect(control).toContain("nodeSelector?.['kubernetes.io/hostname']")
  })
})

describe('review findings: a member that never becomes Ready, and the id a replacement takes', () => {
  test('a member made and never registered is removed when its machine is gone or it is too old, never a Ready one or a seeding\'s', () => {
    const base = { ready: false, seeded: false, machineGone: false, ageS: 30, boundS: 600 }
    expect(staleNewMember(base)).toBe(false) // starting: left alone
    expect(staleNewMember({ ...base, machineGone: true })).toBe(true)
    expect(staleNewMember({ ...base, ageS: 601 })).toBe(true)
    expect(staleNewMember({ ...base, ready: true, machineGone: true, ageS: 9999 })).toBe(false)
    expect(staleNewMember({ ...base, seeded: true, machineGone: true, ageS: 9999 })).toBe(false)
  })
  test('the top-up removes such a member only from the StatefulSets that are not listed (they hold no timeline), and the job takes its id and machines over the listed members and those', () => {
    const topUp = control.slice(control.indexOf('async function topUpSafekeepers'), control.indexOf('/** What a recovery that was asked too early'))
    expect(topUp).toContain('made.filter((x) => !listedIds.includes(x))')
    expect(topUp).toContain("kube('DELETE', `/apis/apps/v1/namespaces/${NS}/statefulsets/safekeeper-w${id}`)")
    const job = control.slice(control.indexOf('async function replaceSafekeeper'), control.indexOf('async function loop('))
    expect(job.indexOf('skJob = job')).toBeLessThan(job.indexOf('all = await withUnlisted(all)')) // set first, so that a top-up in the same pass waits
    expect(job).toContain('job.newId = Math.max(...all')
  })
  test('a mark made for a machine that came back is taken away unless its replacement began', () => {
    const fn = control.slice(control.indexOf('async function markMembersOnGoneMachines'), control.indexOf('/** The machine a safekeeper\'s pod is on'))
    expect(fn).toContain('sk-nodegone-${sk.id}')
    expect(fn).toContain('sk-replacement-${sk.id}')
  })
})

describe('a Node that is gone is not evidence that a disk is lost', () => {
  const none = { answers: false, othersAnswering: 0, lossEvidenced: false, count: null, force: false }
  test('spread none, the only Node deleted: the three are refused without force, with the plain reason, and allowed with it', () => {
    const refused = decommissionDecision({ ...none, goneMachine: 'machine-1' })
    expect(refused.allow).toBe(false)
    expect(refused.why).toContain('the disks on machine-1 may still hold the newest writes')
    expect(refused.why).toContain('bring the machine back')
    expect(refused.why).toContain('force=1')
    expect(decommissionDecision({ ...none, goneMachine: 'machine-1', force: true }).allow).toBe(true)
  })
  test('another machine present, where new empty members answer: the timelines nobody answered about stay unknown, so the refusal stands', () => {
    // 'lostEverywhere' counts only a lost-disk mark or a retirement, never a gone Node
    expect(lostEverywhere([1, 2, 3], new Set<number>())).toBe(false)
    const v = decommissionDecision({ ...none, othersAnswering: 3, goneMachine: 'machine-1', count: { todo: 0, unknown: 4, close: false } })
    expect(v.allow).toBe(false)
    expect(v.why).toContain('may still hold the newest writes')
  })
  test('even when every other member is shown lost, a Node-gone member is not retired without force', () => {
    expect(decommissionDecision({ ...none, lossEvidenced: true, goneMachine: 'machine-1' }).allow).toBe(false)
    expect(decommissionDecision({ ...none, lossEvidenced: true }).allow).toBe(true) // the empty-disk case, as before
  })
  test('one of three gone with a quorum left: its replacement moves the timelines and closes it by itself; retired by a person before that, the usual refusal says the timelines still list it', () => {
    expect(decommissionDecision({ ...none, othersAnswering: 2, goneMachine: 'machine-3', count: { todo: 5, unknown: 0, close: false } }).why).toContain('5 timelines still list it')
    expect(decommissionDecision({ ...none, othersAnswering: 2, goneMachine: 'machine-3', count: { todo: 0, unknown: 0, close: true } }).allow).toBe(true)
  })
  test('the recovery says it too, and the control layer marks, clears and stops timing in the places it must', () => {
    expect(recoveryWaitingFor({ target: 3, members: [{ id: 1, active: true, answers: false, lostMark: false, nodeGone: 'machine-1' }], starting: [] })).toContain('machine-1 has no Node: its disk may still hold the newest writes')
    expect(control).toContain('if (!isLeader) nodeAbsent.clear()')
    expect(control).toContain("{ name: `sk-nodegone-${sk.id}`") // its own mark
    expect(control).toContain("sk-nodegone-${id}`)") // removed with the member's retirement
    expect(control).toContain('goneMachine: nodeGone.status === 200')
    expect(control).toContain('is lost (${reason})')
  })
})

describe('a decommission refused while the replacement still moves timelines', () => {
  const why = '5 timelines still list it and 0 were not answered about'
  test('says the job runs and is a wait, with what it waits for', () => {
    const said = refusalWhileMoving({ id: 2, why, answers: false, moving: true })
    expect(said.why).toStartWith(why)
    expect(said.why).toContain('still moving timelines')
    expect(said).toMatchObject({ waitingFor: 'the replacement of safekeeper 2 to end', retryAfterS: 30 })
  })
  test('is left as it is once no job runs for it, and for a member that answers', () => {
    expect(refusalWhileMoving({ id: 2, why, answers: false, moving: false })).toEqual({ why })
    expect(refusalWhileMoving({ id: 2, why: 'it answers', answers: true, moving: true })).toEqual({ why: 'it answers' })
  })
  test('the route asks whether the job is this member\'s before it counts, and says it in the refusal', () => {
    const route = control.slice(control.indexOf('const decom = path.match('))
    expect(route.indexOf('const moving = skJob?.lost === id')).toBeGreaterThan(0)
    expect(route.indexOf('const moving = skJob?.lost === id')).toBeLessThan(route.indexOf('await readTimelines('))
    expect(route).toContain('refusalWhileMoving({ id, why: verdict.why, answers: answersItself, moving })')
  })
})
