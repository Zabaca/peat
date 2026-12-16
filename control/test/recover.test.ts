import { describe, expect, test } from 'bun:test'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { ancestorFor, bytesPast, CONTROLLER_ASK_AGAIN_S, controllerWait, NO_REPLACEMENT_MACHINE, retirementWait, olderTimelineFor, ownMemberProbe, readReachesAt, recoverDecision, RECOVER_ASK_AGAIN_S, recoverStep, recoveryLoss, recoveryPoint, recoveryScope, timelineOwnMembers, unfinishedRepoint, type MemberProbe, type RecoveryMark, type TimelineProbe } from '../src/storage-spec'
import { controlImports, controlSource } from './control-source'

/**
 * A database recovered under its own name after every safekeeper lost its data (`POST /db/<name>/recover`): the decisions are pure and judged here with literal rows; the calls (the storage controller, the pageserver,
 * the records) run only against a cluster and are for the hand test, so what is pinned for them is what the source shows (their order, and that nothing is deleted).
 */
const control = controlSource()
const probe = (id: number, p: TimelineProbe, active = true): MemberProbe => ({ id, active, probe: p })
const three = [probe(7, 'unknown'), probe(8, 'unknown'), probe(9, 'unknown')]
const base = { mode: 'primary', probes: three, replacementOpen: null }

describe('when a database may be recovered', () => {
  test('only when no member knows the timeline, every member answered, and three Active ones are there', () => {
    expect(recoverDecision(base)).toMatchObject({ allow: true })
  })

  test('it refuses when it is not needed: a member that knows the timeline means the database starts as it is', () => {
    const needed = recoverDecision({ ...base, probes: [probe(7, 'knows'), probe(8, 'unknown'), probe(9, 'unknown')] })
    expect(needed.allow).toBe(false)
    expect(needed.why).toContain('safekeeper 7 still knows')
    // a Paused member that knows it counts too
    expect(recoverDecision({ ...base, probes: [...three, probe(4, 'knows', false)] }).allow).toBe(false)
  })

  test('a member that does not answer may hold the timeline, so nothing is recovered while one is silent', () => {
    expect(recoverDecision({ ...base, probes: [probe(7, 'silent'), probe(8, 'unknown'), probe(9, 'unknown')] }).why).toContain('does not answer')
    expect(recoverDecision({ ...base, probes: [...three, probe(4, 'silent', false)] }).allow).toBe(false)
  })

  test('a retired member whose pod is still being removed is a wait with a time to ask again; a member that may hold the timeline is not', () => {
    const going = [...three, { ...probe(1, 'silent', false), retired: true }, { ...probe(2, 'silent', false), retired: true }]
    const d = recoverDecision({ ...base, probes: going })
    expect(d).toMatchObject({ allow: false, retryAfterS: RECOVER_ASK_AGAIN_S })
    expect(d.why).toMatch(/safekeeper 1, 2 was retired and its pod is not gone yet/)
    // one silent member that is not a retired one keeps the refusal and asks for no wait
    const held = recoverDecision({ ...base, probes: [...going, probe(4, 'silent', false)] })
    expect(held.allow).toBe(false); expect(held.retryAfterS).toBeUndefined(); expect(held.why).toContain('does not answer')
    // once the pods are gone (a retired member whose pod is gone is `unknown`), the same probes allow it
    expect(recoverDecision({ ...base, probes: [...three, { ...probe(1, 'unknown', false), retired: true }] }).allow).toBe(true)
  })
  test('too few Active members, and a replacement that is open, are waits too', () => {
    expect(recoverDecision({ ...base, probes: [probe(7, 'unknown'), probe(8, 'unknown')] }).retryAfterS).toBe(RECOVER_ASK_AGAIN_S)
    expect(recoverDecision({ ...base, replacementOpen: 'safekeeper 2' }).retryAfterS).toBe(RECOVER_ASK_AGAIN_S)
    expect(recoverDecision({ ...base, mode: 'replica' }).retryAfterS).toBeUndefined()
  })

  test('a new timeline needs three Active members that answer (the seeding after a total loss makes them)', () => {
    expect(recoverDecision({ ...base, probes: [probe(7, 'unknown'), probe(8, 'unknown')] }).why).toContain('2 Active')
    expect(recoverDecision({ ...base, probes: [probe(7, 'unknown'), probe(8, 'unknown'), probe(9, 'unknown', false)] }).allow).toBe(false)
    expect(recoverDecision({ ...base, probes: [] }).allow).toBe(false)
  })

  test('a replica follows its primary, and an open replacement could give the new timeline a dead member', () => {
    expect(recoverDecision({ ...base, mode: 'replica' }).why).toContain('replica')
    expect(recoverDecision({ ...base, replacementOpen: 'the replacement of safekeeper 3 is not closed' }).why).toContain('replacement is open')
  })
})

describe('where the new timeline branches off', () => {
  test('the pageserver`s last uploaded record, never what it holds only in memory', () => {
    expect(recoveryPoint({ remote_consistent_lsn: '0/1000000', remote_consistent_lsn_visible: '0/1000000', last_record_lsn: '0/1100000' })).toEqual({ ok: true, lsn: '0/1000000', heldBytes: 0x100000 })
  })

  test('an idle timeline reads 0/0 in remote_consistent_lsn: the visible one is used, and either alone when the other is missing', () => {
    expect(recoveryPoint({ remote_consistent_lsn: '0/0', remote_consistent_lsn_visible: '1/2000', last_record_lsn: '1/2000' })).toEqual({ ok: true, lsn: '1/2000', heldBytes: 0 })
    expect(recoveryPoint({ remote_consistent_lsn: '1/4000', last_record_lsn: '1/4000' })).toMatchObject({ ok: true, lsn: '1/4000' })
  })

  test('positions are compared as numbers, not as text: 9/0 is behind 10/0', () => {
    expect(recoveryPoint({ remote_consistent_lsn_visible: '9/0', last_record_lsn: '10/0' })).toEqual({ ok: true, lsn: '9/0', heldBytes: 0x100000000 * 7 })
  })

  test('nothing uploaded, or unreadable: refused, never a guess', () => {
    expect(recoveryPoint({ remote_consistent_lsn: '0/0', remote_consistent_lsn_visible: '0/0', last_record_lsn: '0/5000' }).ok).toBe(false)
    expect(recoveryPoint({}).ok).toBe(false)
    expect(recoveryPoint({ remote_consistent_lsn: 'garbage', last_record_lsn: '0/5000' }).ok).toBe(false)
  })

  test('not behind the timeline`s own branch point (the pageserver refuses a branch there)', () => {
    expect(recoveryPoint({ remote_consistent_lsn: '0/1000', last_record_lsn: '0/9000', ancestor_lsn: '0/2000' }).ok).toBe(false)
    expect(recoveryPoint({ remote_consistent_lsn: '0/2000', last_record_lsn: '0/9000', ancestor_lsn: '0/2000' }).ok).toBe(true)
  })
})

describe('what a recovery says it loses', () => {
  const nothingHeld = { lsn: '0/58DFF80', heldBytes: 0 }

  test('with nothing held past the upload the amount is still unknown, never 0: a pageserver that lost its disk cannot know', () => {
    const loss = recoveryLoss(nothingHeld, '2026-12-16T14:41:55Z', false)
    expect(loss.amount).toBe('unknown')
    expect(loss).not.toHaveProperty('atLeastBytes')
    expect(JSON.stringify(loss)).not.toMatch(/"(unuploadedBytes|heldBytes)"|\b0 bytes/)
    expect(loss.note).toContain('the last commit at 2026-12-16T14:41:55Z')
    expect(loss.note).toContain('Everything written after that is lost')
    expect(loss.note).toContain('cannot be known')
  })

  test('a real number is kept where it is real: what the pageserver still held past its upload, as a floor', () => {
    const loss = recoveryLoss({ lsn: '0/1000000', heldBytes: 0x100000 }, '2026-12-16T14:41:55Z', false)
    expect(loss).toMatchObject({ amount: 'unknown', atLeastBytes: 0x100000 })
    expect(loss.note).toContain('At least 1048576 bytes')
    // only a dry run suggests waiting for the next upload: a real call has already chosen
    expect(loss.note).not.toContain('asking again')
    expect(recoveryLoss({ lsn: '0/1000000', heldBytes: 0x100000 }, null, true).note).toContain('asking again after the pageserver')
  })

  test('without a moment the position is named and the answer says the store could not tell it', () => {
    const loss = recoveryLoss(nothingHeld, null, false)
    expect(loss.note).toContain('log position 0/58DFF80 (the store could not tell the moment of it)')
    expect(loss.note).toContain('Everything written after that is lost')
  })

  test('the moment is the pageserver`s date as it gave it, or nothing', () => {
    expect(readReachesAt('2026-12-16T14:41:55.372Z')).toBe('2026-12-16T14:41:55.372Z')
    expect(readReachesAt(null)).toBeNull()
    expect(readReachesAt('')).toBeNull()
    expect(readReachesAt('not a date')).toBeNull()
    expect(readReachesAt({ error: 'x' })).toBeNull()
  })

  test('the route puts the moment and the loss in the dry and the real answer, and no count that reads as nothing', () => {
    const fnSrc = control.slice(control.indexOf('async function recoverDatabase'), control.indexOf('// ---- what the gateway copy reads'))
    expect(fnSrc).toContain('get_timestamp_of_lsn')
    expect(fnSrc).toContain('const preview = { database: name, from: d.timeline, to: newTimeline, lsn, reachesAt, loss,')
    // the dry answer and the real one both carry the preview
    expect(fnSrc).toContain('body: { dry: true, ...preview }')
    expect(fnSrc).toContain('body: { ...preview, resumed:')
    expect(control).not.toContain('unuploadedBytes')
    // a failed ask for the moment never holds the recovery up
    expect(fnSrc).toMatch(/get_timestamp_of_lsn[^\n]*\.catch\(\(\) => null\)/)
  })
})

describe('a call that needs the storage controller before it is back', () => {
  test('a list that did not come is a refusal that changes nothing, says what it waits for and when to ask again', () => {
    for (const answer of [null, { status: 503, json: {} }, { status: 200, json: { raw: '<html>' } }]) {
      const v = controllerWait(answer)
      expect(v.allow).toBe(false)
      if (v.allow) continue
      expect(v.retryAfterS).toBe(CONTROLLER_ASK_AGAIN_S)
      expect(v.waitingFor).toBe('the storage controller to answer')
      expect(v.why).toContain('nothing was changed')
      expect(v.why).toContain(`Ask again in about ${CONTROLLER_ASK_AGAIN_S} s`)
    }
    expect(controllerWait(null)).toMatchObject({ allow: false })
    const none = controllerWait(null)
    expect(!none.allow && none.why).toContain('the connection was refused, or nothing came within 5 s')
    const seen = controllerWait({ status: 503, json: {} })
    expect(!seen.allow && seen.why).toContain('it answered 503')
  })

  test('a list that came is given back to the call', () => {
    expect(controllerWait({ status: 200, json: [{ id: 1 }] })).toEqual({ allow: true, list: [{ id: 1 }] })
  })

  test('the retirement asks the list with the short wait and refuses with 409 and retryAfterS before it reads or changes anything', () => {
    const at = control.indexOf("const decom = path.match(/^\\/sk\\/(\\d+)\\/decommission$/)")
    expect(at).toBeGreaterThan(0)
    const route = control.slice(at, control.indexOf("return json({ decommissioned: id })", at))
    expect(route).toContain("storcon('GET', '/control/v1/safekeeper', undefined, CONTROLLER_ASK_MS)")
    expect(route).toContain('retryAfterS: back.retryAfterS }, 409)')
    expect(route.indexOf('controllerWait(')).toBeLessThan(route.indexOf("kube('DELETE'"))
    expect(route).toContain("kube('DELETE'")
    expect(route.indexOf('controllerWait(')).toBeLessThan(route.indexOf('scheduling_policy'))
  })

  test('the recovery has the same refusal in place of a 60 second hang and a 503', () => {
    const fnSrc = control.slice(control.indexOf('async function recoverDatabase'), control.indexOf('// ---- what the gateway copy reads'))
    expect(fnSrc).toContain("storcon('GET', '/control/v1/safekeeper', undefined, CONTROLLER_ASK_MS)")
    expect(fnSrc).toContain('retryAfterS: back.retryAfterS')
    expect(fnSrc).not.toContain('the storage controller did not answer')
  })
})

describe('a retirement before the replacement runs', () => {
  const base = { id: 4, machineGone: true, replacement: null as { newId: number; ready: boolean } | null }

  test('a member whose machine is gone is refused until its replacement is Ready, saying what it waits for, whatever force says', () => {
    const none = retirementWait(base)
    expect(none).toMatchObject({ allow: false, retryAfterS: CONTROLLER_ASK_AGAIN_S })
    expect(!none.allow && none.waitingFor).toContain('the control layer to make the replacement of safekeeper 4')
    expect(!none.allow && none.why).toContain('nothing was changed')
    const making = retirementWait({ ...base, replacement: { newId: 7, ready: false } })
    expect(!making.allow && making.waitingFor).toBe('the replacement of safekeeper 4, member 7, to be Ready')
    expect(retirementWait({ ...base, replacement: { newId: 7, ready: true } })).toEqual({ allow: true })
  })

  test('with no machine to take the replacement the answer says to label one', () => {
    const v = retirementWait({ ...base, lastJobNote: `Error: ${NO_REPLACEMENT_MACHINE}: waiting` })
    expect(!v.allow && v.waitingFor).toContain('kubectl label node <machine> peat.zabaca.com/machine=true')
    // a replacement that exists is waited for, whatever an older job said
    const made = retirementWait({ ...base, replacement: { newId: 7, ready: false }, lastJobNote: NO_REPLACEMENT_MACHINE })
    expect(!made.allow && made.waitingFor).toContain('member 7')
  })

  test('it never holds a member whose machine is there: a disk that died (sk-lost), a machine that came back, a lost cluster`s old members (no pod, so no machine)', () => {
    expect(retirementWait({ ...base, machineGone: false })).toEqual({ allow: true })
    expect(retirementWait({ ...base, machineGone: false, replacement: { newId: 7, ready: false } })).toEqual({ allow: true })
  })

  test('the route reads it after it knows the member does not answer and before it changes anything, force or not', () => {
    const at = control.indexOf("const decom = path.match(")
    const route = control.slice(at, control.indexOf("return json({ decommissioned: id })", at))
    expect(route).toContain('if (!answersItself) {')
    const gate = route.indexOf('retirementGate(')
    expect(gate).toBeGreaterThan(route.indexOf('const answersItself'))
    expect(gate).toBeLessThan(route.indexOf("force: url.searchParams.get('force')"))
    expect(gate).toBeLessThan(route.indexOf("scheduling_policy: 'Decomissioned'"))
    expect(gate).toBeLessThan(route.indexOf("kube('DELETE'"))
    // a member with no pod has no machine: never held
    expect(route).toContain('retirementGate(id)')
    expect(route).not.toContain('skMachine(id)')
    expect(route).toContain('retryAfterS: wait.retryAfterS }, 409)')
  })
})

describe('a recovery that resumes from its mark', () => {
  test('what the pageserver holds is counted from the mark`s position, and no later upload is promised', () => {
    expect(bytesPast('0/2000', '0/1000')).toBe(0x1000)
    expect(bytesPast('0/1000', '0/2000')).toBe(0)
    expect(bytesPast(undefined, '0/2000')).toBe(0)
    const resumed = recoveryLoss({ lsn: '0/1000', heldBytes: 0x1000 }, null, false)
    expect(resumed.atLeastBytes).toBe(0x1000)
    expect(resumed.note).not.toContain('asking again')
    const fnSrc = control.slice(control.indexOf('async function recoverDatabase'), control.indexOf('// ---- what the gateway copy reads'))
    expect(fnSrc).toContain('recoveryLoss({ lsn, heldBytes }, reachesAt, dry && mark.status !== 200)')
    expect(fnSrc).toContain('bytesPast(info.last_record_lsn, lsn)')
  })
})

describe('what moves and what is left', () => {
  const rec = (name: string, tenant: string, timeline: string, mode = 'primary') => ({ name, tenant, timeline, mode })
  const records = [rec('app', 't1', 'a'), rec('app-replica', 't1', 'a', 'replica'), rec('app-child', 't1', 'c'), rec('app-sib', 't1', 'd'), rec('other', 't2', 'a'), rec('child-replica', 't1', 'c', 'replica')]

  test('the database and its replicas move together; the tenant`s other databases (its child branches among them) keep their own timelines and need their own calls', () => {
    expect(recoveryScope(records, records[0]!)).toEqual({ repoint: ['app', 'app-replica'], others: ['app-child', 'app-sib'] })
    expect(recoveryScope(records, records[2]!)).toEqual({ repoint: ['app-child', 'child-replica'], others: ['app', 'app-sib'] })
  })

  test('a database of another tenant with the same timeline id is never touched, and a replica listed first still moves after its primary', () => {
    expect(recoveryScope(records, records[0]!).repoint).not.toContain('other')
    expect(recoveryScope([records[1]!, records[0]!], records[0]!).repoint).toEqual(['app', 'app-replica'])
  })

  test('a rerun after a stop half way adopts the new timeline it finds and never makes it twice', () => {
    expect(recoverStep('absent')).toEqual({ do: 'create' })
    expect(recoverStep('ours')).toEqual({ do: 'adopt' })
    expect(recoverStep('foreign').do).toBe('refuse')
  })
})

describe('the route in the control layer', () => {
  const fn = control.slice(control.indexOf('async function recoverDatabase'), control.indexOf('// ---- what the gateway copy reads'))

  test('it is an operator route: no caller class lists it, so only the pod`s own loopback reaches it', () => {
    const routes = control.slice(control.indexOf('const CALLER_ROUTES'), control.indexOf('let callerCache'))
    expect(routes).not.toContain('recover')
    expect(control).toContain('const rec = path.match(/^\\/db\\/([a-z][a-z0-9-]{0,30})\\/recover$/)')
  })

  test('it asks the decision before it changes anything, and a dry run changes nothing', () => {
    expect(fn.indexOf('recoverDecision(')).toBeGreaterThan(0)
    // (the one stop before the decision is the finishing of a call that stopped half way, which a dry run does not reach)
    const stopped = fn.indexOf('for (const n of scope.repoint) await stopCompute(')
    expect(stopped).toBeGreaterThan(0)
    expect(fn.indexOf('recoverDecision(')).toBeLessThan(stopped)
    expect(fn.indexOf('if (dry) return { status: 200, body: { dry: true, ...preview')).toBeLessThan(stopped)
    expect(fn.indexOf('if (dry) return { status: 200, body: { dry: true, finishing')).toBeLessThan(fn.indexOf('await stopCompute(n, true); const r'))
  })

  test('the new timeline is a branch of the old one at the uploaded record, and the records move only after it exists', () => {
    expect(fn).toContain('ancestor_timeline_id: d.timeline, ancestor_start_lsn: lsn')
    expect(fn.indexOf("'create the recovered timeline'")).toBeGreaterThan(0)
    expect(fn.indexOf("'create the recovered timeline'")).toBeLessThan(fn.indexOf('saveDb({ ...r, timeline: newTimeline })'))
    // the record keeps its name, port and login (the route, the certificate and the Service are keyed by them): only the timeline changes
    expect(fn).toContain('saveDb({ ...r, timeline: newTimeline })')
  })

  test('it deletes nothing: no delete call, no database delete, no store client', () => {
    expect(fn).not.toMatch(/\bdel\(|'DELETE'|deleteDb|s3\(\)/)
  })

  test('its decisions come from the shared definitions the control layer already imports from', () => {
    expect(controlImports('./storage-spec')).toEqual(expect.arrayContaining(['ancestorFor', 'olderTimelineFor', 'ownMemberProbe', 'recoverDecision', 'recoverStep', 'recoveryPoint', 'recoveryScope', 'timelineOwnMembers', 'unfinishedRepoint', 'MemberProbe', 'RecoveryMark']))
  })

  test('a real call is for the acting control layer only (409 naming the lease holder, as a move does), a dry run is not', () => {
    const at = control.indexOf('const rec = path.match')
    const route = control.slice(at, at + 900)
    expect(route).toContain("if (!isLeader && url.searchParams.get('dry') !== '1')")
    expect(route).toContain('peat-control-leader')
    expect(route).toContain('holderIdentity')
    expect(route.indexOf('isLeader')).toBeLessThan(route.indexOf('recoverDatabase('))
  })

  test('a mark made by another call decides the timeline and the position, so one recovery never makes two timelines', () => {
    expect(fn).toContain('if (made.status === 409)')
    expect(fn.indexOf('if (made.status === 409)')).toBeLessThan(fn.indexOf("'create the recovered timeline'"))
  })

  test('a stop half way is finished before anything is decided, and the timeline`s own members are asked as well as the listed ones', () => {
    expect(fn.indexOf('unfinishedRepoint(')).toBeGreaterThan(0)
    expect(fn.indexOf('unfinishedRepoint(')).toBeLessThan(fn.indexOf('recoverDecision('))
    expect(fn.indexOf('timelineOwnMembers(')).toBeGreaterThan(0)
    expect(fn.indexOf('timelineOwnMembers(')).toBeLessThan(fn.indexOf('recoverDecision('))
    expect(fn).toContain('ownMemberProbe(')
  })

  test('a branch or restore through the name from before the recovery point is taken from the timeline the recovery kept', () => {
    const branch = control.slice(control.indexOf('async function makeBranch'), control.indexOf('async function makeReplica'))
    expect(branch).toContain('ancestorFor(recoveries, parent.timeline, at)')
    expect(branch).toContain('olderTimelineFor(recoveries, ancestor, j.kind)')
    expect(branch).toContain('ancestor_timeline_id: ancestor')
    expect(branch).not.toContain('ancestor_timeline_id: parent.timeline')
  })
})

describe('the timeline`s own members', () => {
  const spec = ['safekeeper-w3-0.safekeeper.peat.svc.cluster.local:5454', 'safekeeper-w5-0.safekeeper.peat.svc.cluster.local:5454', 'safekeeper-w6-0.safekeeper.peat.svc.cluster.local:5454']
  test('those the list of members that are not decommissioned does not hold are asked too', () => {
    expect(timelineOwnMembers(spec, ['safekeeper-w7-0.safekeeper.peat.svc.cluster.local', 'safekeeper-w8-0.safekeeper.peat.svc.cluster.local'])).toEqual([
      { id: 3, host: 'safekeeper-w3-0.safekeeper.peat.svc.cluster.local' }, { id: 5, host: 'safekeeper-w5-0.safekeeper.peat.svc.cluster.local' }, { id: 6, host: 'safekeeper-w6-0.safekeeper.peat.svc.cluster.local' },
    ])
  })
  test('a member already listed is not asked twice, a host that is not a safekeeper`s is ignored, and an empty spec asks nobody', () => {
    expect(timelineOwnMembers([...spec, 'elsewhere.example:5454'], ['safekeeper-w3-0.safekeeper.peat.svc.cluster.local', 'safekeeper-w5-0.safekeeper.peat.svc.cluster.local:7676']).map((m) => m.id)).toEqual([6])
    expect(timelineOwnMembers([], [])).toEqual([])
  })
  test('one that answers decides, one with a pod that is silent blocks, one whose pod is gone cannot be asked (every old member after a total loss)', () => {
    expect(ownMemberProbe({ status: 200, podExists: true })).toBe('knows')
    expect(ownMemberProbe({ status: 404, podExists: true })).toBe('unknown')
    expect(ownMemberProbe({ status: 500, podExists: true })).toBe('silent')
    expect(ownMemberProbe({ status: null, podExists: true })).toBe('silent')
    expect(ownMemberProbe({ status: null, podExists: false })).toBe('unknown')
    // and the decision refuses on the first two kinds
    const base = { mode: 'primary', replacementOpen: null }
    const three = [probe(7, 'unknown'), probe(8, 'unknown'), probe(9, 'unknown')]
    expect(recoverDecision({ ...base, probes: [...three, { id: 3, active: false, probe: ownMemberProbe({ status: 200, podExists: true }) }] }).allow).toBe(false)
    expect(recoverDecision({ ...base, probes: [...three, { id: 3, active: false, probe: ownMemberProbe({ status: null, podExists: true }) }] }).allow).toBe(false)
    expect(recoverDecision({ ...base, probes: [...three, { id: 3, active: false, probe: ownMemberProbe({ status: null, podExists: false }) }] }).allow).toBe(true)
  })
})

describe('a recovery that stopped half way, and a restore from before it', () => {
  const mark = (to: string, from: string, lsn: string, tenant = 't1'): RecoveryMark => ({ name: `recovered-${from}`, tenant, from, to, lsn, state: 'started' })
  const rec = (name: string, timeline: string, mode = 'primary', tenant = 't1') => ({ name, tenant, timeline, mode })

  test('the primary already on the new timeline and a replica still on the old one: the mark finishes it', () => {
    const records = [rec('app', 'new'), rec('app-replica', 'old', 'replica'), rec('app-child', 'child')]
    expect(unfinishedRepoint([mark('new', 'old', '0/1000')], records, records[0]!)).toEqual({ mark: mark('new', 'old', '0/1000'), names: ['app-replica'] })
    // asked about the replica that was left behind, its own timeline is the old one: nothing names it as a `to`
    expect(unfinishedRepoint([mark('new', 'old', '0/1000')], records, records[1]!)).toBeNull()
  })
  test('nothing is finished when every record is already on the new timeline, for another tenant`s mark, or with no mark', () => {
    const done = [rec('app', 'new'), rec('app-replica', 'new', 'replica')]
    expect(unfinishedRepoint([mark('new', 'old', '0/1000')], done, done[0]!)).toBeNull()
    expect(unfinishedRepoint([mark('new', 'old', '0/1000', 't2')], [rec('app', 'new'), rec('r', 'old', 'replica')], rec('app', 'new'))).toBeNull()
    expect(unfinishedRepoint([], done, done[0]!)).toBeNull()
  })

  test('a position before the recovery point is taken from the old timeline, at or after it from the new one, and back along two recoveries', () => {
    const marks = [mark('c', 'b', '0/3000'), mark('b', 'a', '0/2000')]
    expect(ancestorFor(marks, 'c', '0/3000')).toBe('c')
    expect(ancestorFor(marks, 'c', '0/4000')).toBe('c')
    expect(ancestorFor(marks, 'c', '0/2800')).toBe('b')
    expect(ancestorFor(marks, 'c', '0/2000')).toBe('b')
    expect(ancestorFor(marks, 'c', '0/1000')).toBe('a')
    expect(ancestorFor([], 'c', '0/1000')).toBe('c')
    expect(ancestorFor(marks, 'c', 'garbage')).toBe('c')
    expect(ancestorFor(marks, 'x', '0/1000')).toBe('x')
  })
  test('a moment before a timeline`s records (past, or nodata) is looked for on the older timeline; any other answer is not', () => {
    const marks = [mark('c', 'b', '0/3000')]
    expect(olderTimelineFor(marks, 'c', 'past')).toBe('b')
    expect(olderTimelineFor(marks, 'c', 'nodata')).toBe('b')
    expect(olderTimelineFor(marks, 'c', 'future')).toBeNull()
    expect(olderTimelineFor(marks, 'c', 'present')).toBeNull()
    expect(olderTimelineFor(marks, 'b', 'past')).toBeNull()
  })
})
