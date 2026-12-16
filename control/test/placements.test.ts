import { describe, expect, test } from 'bun:test'
import type { Platform } from '../src/api/v1alpha1'
import { choosePlacements, specOf, type Placements } from '../src/operator/platform'

// Where each pinned piece goes, from a Platform and what the operator read (the labelled machines, its record of an earlier choice):
// a spec in, placements out. The two-machine shape is a platform of two labelled machines, a keeper machine and a controller machine
// outside them.

const spec = (extra: Record<string, unknown> = {}) => {
  const p = { apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Platform', metadata: { name: 'peat' }, spec: { release: 'release-x', objectStore: { endpoint: 'https://s3.example.com', bucket: 'b', credentialsSecret: 's' }, ...extra } } as unknown as Platform
  const checked = specOf(p)
  if ('errors' in checked) throw new Error(checked.errors.join('; '))
  return checked.spec
}
const choose = (extra: Record<string, unknown>, machines: string[], kept: Partial<Placements> = {}, gone: string[] = []) => choosePlacements(spec(extra), machines, kept, {}, gone)
const placed = (r: ReturnType<typeof choosePlacements>): Placements => { if ('errors' in r) throw new Error(r.errors.join('; ')); return r.placements }
const errors = (r: ReturnType<typeof choosePlacements>): string[] => { if (!('errors' in r)) throw new Error('chosen, not refused'); return r.errors }

const KEEPER = { safekeepers: { outside: { machines: ['mac'] } } }
const OUTSIDE = { controller: { outside: { machine: 'cp' } } }

describe('the controller outside the platform\'s machines', () => {
  test('two platform machines, a keeper machine and a controller machine outside: the pageservers on the two, the keepers on the two and the keeper machine, the controller on its own machine', () => {
    const p = placed(choose({ ...KEEPER, ...OUTSIDE }, ['m1', 'm2']))
    expect(p.pageservers.map((x) => x.node)).toEqual(['m1', 'm2'])
    expect(p.controller).toBe('cp')
    expect(p.safekeepers.map((x) => x.node)).toEqual(['m1', 'm2', 'mac'])
  })
  test('without it, two machines are refused as before: the controller has no machine of its own beside the pageservers', () => {
    expect(errors(choose(KEEPER, ['m1', 'm2'])).join(' ')).toContain('the controller needs a machine with no pageserver')
  })
  test('the machine the spec names wins over the kept one: a move is one apply (the controller keeps nothing on its machine)', () => {
    const kept: Partial<Placements> = { controller: 'm3', pageservers: [{ id: 1, node: 'm1' }, { id: 2, node: 'm2' }] }
    expect(placed(choose(OUTSIDE, ['m1', 'm2', 'm3'], kept)).controller).toBe('cp')
    expect(placed(choose({ controller: { machine: 'm3' } }, ['m1', 'm2', 'm3'], { ...kept, controller: 'cp' })).controller).toBe('m3')
    // nothing named: what was kept stays (as it always did)
    expect(placed(choose({}, ['m1', 'm2', 'm3', 'm4'], { ...kept, controller: 'm4' })).controller).toBe('m4')
  })
  test('the machine outside is never one of the platform\'s: one that carries the label is refused, and so is a pageserver\'s', () => {
    expect(errors(choose({ controller: { outside: { machine: 'm3' } } }, ['m1', 'm2', 'm3'])).join(' ')).toContain('controller.outside.machine: m3 carries the label')
    expect(errors(choose({ controller: { outside: { machine: 'm1' } }, pageservers: { machines: ['m1', 'm2'] } }, ['m1', 'm2', 'm3'])).join(' ')).toContain('m1 is a pageserver\'s machine')
  })
  test('naming the controller\'s machine in both places is refused', () => {
    const p = { apiVersion: 'peat.zabaca.com/v1alpha1', kind: 'Platform', metadata: { name: 'peat' }, spec: { release: 'release-x', objectStore: { endpoint: 'https://s3.example.com', bucket: 'b', credentialsSecret: 's' }, controller: { machine: 'm3', outside: { machine: 'cp' } } } } as unknown as Platform
    const r = specOf(p)
    expect('errors' in r && r.errors.join(' ')).toContain('in machine or in outside, not both')
  })
  test('a kept controller placement on a machine that has left, with none named, is chosen again; a kept one that is still labelled stays', () => {
    const kept: Partial<Placements> = { controller: 'm3', pageservers: [{ id: 1, node: 'm1' }, { id: 2, node: 'm2' }], safekeepers: [{ id: 1, node: 'm1' }, { id: 2, node: 'm2' }, { id: 3, node: 'm3' }] }
    expect(placed(choose({}, ['m1', 'm2', 'm3'], kept)).controller).toBe('m3')
    expect(placed(choose({}, ['m1', 'm2', 'm4'], kept)).controller).toBe('m4')
    // no machine is free for it: refused with the rule, never a Pending pod
    expect(errors(choose(KEEPER, ['m1', 'm2'], kept)).join(' ')).toContain('the controller needs a machine with no pageserver')
  })
  test('a kept controller placement that was the keeper machine is no longer kept (the controller never ran there: it selects the platform\'s label)', () => {
    const kept: Partial<Placements> = { controller: 'mac', pageservers: [{ id: 1, node: 'm1' }, { id: 2, node: 'm2' }] }
    expect(placed(choose(KEEPER, ['m1', 'm2', 'm3'], kept)).controller).toBe('m3')
  })
})

describe('a kept placement whose machine has left the platform', () => {
  const kept: Partial<Placements> = { pageservers: [{ id: 1, node: 'm1' }, { id: 2, node: 'm2' }], safekeepers: [{ id: 12, node: 'm1' }, { id: 13, node: 'm2' }, { id: 14, node: 'm3' }], controller: 'm3' }
  test('keeper slot 3 goes to the keeper machine, keeping its id; the other slots and the pageservers are as they were', () => {
    const p = placed(choose({ ...KEEPER, ...OUTSIDE }, ['m1', 'm2'], kept))
    expect(p.safekeepers).toEqual([{ id: 12, node: 'm1' }, { id: 13, node: 'm2' }, { id: 14, node: 'mac' }])
    expect(p.pageservers).toEqual(kept.pageservers!)
    expect(p.controller).toBe('cp')
  })
  test('with a free platform machine, the slot goes to it before the keeper machine (a first choice\'s order); with none, the keeper machine comes last', () => {
    const p = placed(choose({ ...KEEPER, ...OUTSIDE }, ['m1', 'm2', 'm4'], kept))
    expect(p.safekeepers.map((x) => x.node)).toEqual(['m1', 'm2', 'm4'])
  })
  test('the keeper machine on a platform that has none is not made up: the slot is refused, as a first choice with two machines is', () => {
    expect(errors(choose(OUTSIDE, ['m1', 'm2'], kept)).join(' ')).toContain('3 safekeepers need 3 machines')
  })
  test('a kept slot already on the keeper machine stays there, and no other slot is put on it', () => {
    const onMac: Partial<Placements> = { ...kept, safekeepers: [{ id: 12, node: 'm1' }, { id: 13, node: 'm2' }, { id: 14, node: 'mac' }] }
    expect(placed(choose({ ...KEEPER, ...OUTSIDE }, ['m1', 'm2'], onMac)).safekeepers).toEqual(onMac.safekeepers!)
  })
  test('named machines of the spec replace a kept one that has left, and a kept one still there wins over the name (as before)', () => {
    const named = { ...KEEPER, ...OUTSIDE, safekeepers: { machines: ['m1', 'm2', 'mac'], outside: { machines: ['mac'] } } }
    expect(placed(choose(named, ['m1', 'm2'], kept)).safekeepers.map((x) => x.node)).toEqual(['m1', 'm2', 'mac'])
    expect(placed(choose(named, ['m1', 'm2', 'm3'], { ...kept, safekeepers: [{ id: 12, node: 'm2' }, { id: 13, node: 'm1' }, { id: 14, node: 'm3' }] })).safekeepers.map((x) => x.node)).toEqual(['m2', 'm1', 'm3'])
  })
  test('a pageserver\'s kept machine that has left the label but is still in the cluster is refused, and the refusal says what to do if it is lost', () => {
    const r = choose({ ...KEEPER, ...OUTSIDE }, ['m1', 'm3'], kept)
    expect(errors(r).join(' ')).toContain('m2 does not carry the label')
    expect(errors(r).join(' ')).toContain('kubectl delete node m2')
  })
  test('a platform on its first choice, with machines enough, is as before', () => {
    const p = placed(choose({}, ['m1', 'm2', 'm3']))
    expect(p.controller).toBe('m3')
    expect(p.safekeepers.map((x) => x.node)).toEqual(['m1', 'm2', 'm3'])
  })
})

describe('the control layer on named machines outside the platform\'s', () => {
  test('they are no platform machines: the pageservers, the keepers and the controller are placed as without them, and no pinned piece is ever put on one', () => {
    const base = placed(choose({ ...KEEPER, ...OUTSIDE }, ['m1', 'm2']))
    const named = placed(choose({ ...KEEPER, ...OUTSIDE, control: { outside: { machines: ['cp', 'vm'] } } }, ['m1', 'm2']))
    expect(named).toEqual(base)
    // the controller's machine and the keeper's may be among them: they hold the pieces they hold, and the control layer besides
    expect(placed(choose({ ...KEEPER, ...OUTSIDE, control: { outside: { machines: ['cp', 'mac'] } } }, ['m1', 'm2']))).toEqual(base)
  })
  test('one that carries the label is refused: it would be one of the platform\'s machines, which the control layer runs on by default', () => {
    const r = errors(choose({ control: { outside: { machines: ['cp', 'm3'] } } }, ['m1', 'm2', 'm3'])).join(' ')
    expect(r).toContain('control.outside.machines: m3 carries the label')
    expect(r).not.toContain('cp carries')
  })
})

describe('a pageserver\'s machine gone from the cluster', () => {
  const two = { pageservers: [{ id: 1, node: 'm1' }, { id: 2, node: 'm2' }], controller: 'm3' }
  test('with spread none the pageserver goes to the first labelled machine, its zone the name of the machine it was registered under', () => {
    const p = placed(choose({ spread: 'none' }, ['m2', 'm3'], { pageservers: [{ id: 1, node: 'm1' }], controller: 'm1' }, ['m1']))
    expect(p.pageservers).toEqual([{ id: 1, node: 'm2', zone: 'm1' }])
    expect(p.controller).toBe('m2')
  })
  test('with spread machines it goes to a free machine, never the controller\'s, and the other pageserver stays', () => {
    const p = placed(choose({}, ['m2', 'm3', 'm4'], two, ['m1']))
    expect(p.pageservers).toEqual([{ id: 1, node: 'm4', zone: 'm1' }, { id: 2, node: 'm2' }])
    expect(p.controller).toBe('m3')
  })
  test('with no free machine it is refused with the rule, never put on the controller\'s or the other pageserver\'s', () => {
    expect(errors(choose({}, ['m2', 'm3'], two, ['m1'])).join(' ')).toContain('the controller may not run beside a pageserver (m3)')
  })
  test('a zone already recorded stays through any number of moves', () => {
    const p = placed(choose({ spread: 'none' }, ['m3'], { pageservers: [{ id: 1, node: 'm2', zone: 'm1' }] }, ['m2']))
    expect(p.pageservers).toEqual([{ id: 1, node: 'm3', zone: 'm1' }])
  })
  test('a machine that is not gone moves nothing, whatever the labelled machines are', () => {
    const p = placed(choose({}, ['m1', 'm2', 'm3', 'm4'], two, []))
    expect(p.pageservers).toEqual(two.pageservers)
  })
  test('named machines replace the gone one; a kept one that is not gone wins over its name', () => {
    const named = { pageservers: { count: 2, machines: ['m1', 'm4'] } }
    expect(placed(choose(named, ['m1', 'm2', 'm3', 'm4'], two, ['m2'])).pageservers).toEqual([{ id: 1, node: 'm1' }, { id: 2, node: 'm4', zone: 'm2' }])
    expect(placed(choose(named, ['m1', 'm2', 'm3', 'm4'], two, [])).pageservers).toEqual(two.pageservers)
  })
  test('a pageserver placed for the first time gets a zone of its own, or the Platform\'s; a legacy placement keeps none', () => {
    expect(placed(choose({}, ['m1', 'm2', 'm3'])).pageservers.map((x) => x.zone)).toEqual(['pageserver-1', 'pageserver-2'])
    expect(placed(choose({ pageservers: { count: 2, zones: ['a', 'b'] } }, ['m1', 'm2', 'm3'])).pageservers.map((x) => x.zone)).toEqual(['a', 'b'])
    expect(placed(choose({}, ['m1', 'm2', 'm3'], two)).pageservers).toEqual(two.pageservers)
    // one added to a platform whose placements have no zone: its own, the others unchanged
    expect(placed(choose({ pageservers: { count: 3 } }, ['m1', 'm2', 'm3', 'm4'], two)).pageservers).toEqual([...two.pageservers, { id: 3, node: 'm4', zone: 'pageserver-3' }])
  })
  test('zones are as many as the pageservers and none twice', () => {
    expect(() => spec({ pageservers: { count: 2, zones: ['a'] } })).toThrow('names 1 zones for 2 pageservers')
    expect(() => spec({ pageservers: { count: 2, zones: ['a', 'a'] } })).toThrow('named twice')
  })
})
