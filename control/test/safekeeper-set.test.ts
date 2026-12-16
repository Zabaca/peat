import { describe, expect, test } from 'bun:test'
import { otherReplacementOpen, recoverDecision, recoveryWaitingFor, topUpPlan, type MemberProbe, type ReplacementMark } from '../src/storage-spec'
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
    expect(recoveryWaitingFor({ target: 3, members: [{ id: 4, active: true, answers: true, lostMark: false }], starting: [] })).toContain('makes the missing members itself (1 of 3 exist)')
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
