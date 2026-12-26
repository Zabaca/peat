import { describe, expect, test } from 'bun:test'
import { FINALIZER, databaseAction, type DbObject, type PlatformRecord } from '../src/databases'
import { beginMaking, type Deps } from '../src/records'
import { check, withDefaults } from '../src/api/schema'
import { databaseSpec } from '../src/api/v1alpha1'
import { crds } from '../src/api/crds'
import { THROWAWAY_TENANT } from '../src/storage-spec'

// A database for tests: the pure rules and what the API is told. What the control layer does with them is in control-layer.test.ts.
const tenant = 'a'.repeat(32), timeline = 'b'.repeat(32)
const db = (name: string, spec: DbObject['spec'], o: { made?: boolean; gone?: boolean; marked?: boolean } = {}): DbObject => ({
  metadata: { name, namespace: 'shop', creationTimestamp: '2026-12-01T00:00:00Z', finalizers: [FINALIZER], ...(o.gone ? { deletionTimestamp: '2026-12-02T00:00:00Z' } : {}) },
  spec, ...(o.made ? { status: { tenant, timeline, pgVersion: 19, phase: 'Ready', record: o.marked ? { throwaway: true } : {} } } : {}),
})
const record = (throwaway: boolean, over: Partial<PlatformRecord> = {}): PlatformRecord => ({ namespace: 'shop', tenant, timeline, ...(throwaway ? { throwaway } : {}), ...over })
const act = (o: DbObject, records: Record<string, PlatformRecord> = {}, all: DbObject[] = [o]) => databaseAction(o, all, { replacementOpen: null, records: new Map(Object.entries(records)) })

describe('a throwaway database: the rules', () => {
  test('is made with a short history and never with a cleanup that is off', () => {
    expect(act(db('t', { throwaway: true }))).toEqual({ do: 'make', kind: 'root', throwaway: true })
    expect(act(db('orders', {}))).toEqual({ do: 'make', kind: 'root' })
    expect(Object.keys(THROWAWAY_TENANT)).not.toContain('gc_horizon')
    expect(THROWAWAY_TENANT.gc_period).not.toMatch(/^0/)
  })

  test('its data goes at once only when its spec and the platform\'s own record of this database both say so; whatever else they say, it is held', () => {
    const gone = (spec: DbObject['spec'], r: PlatformRecord | undefined, marked = false) => act(db('t', spec, { made: true, gone: true, marked }), r ? { t: r } : {})
    const held = { do: 'delete', holdData: true } as const
    expect(gone({ throwaway: true }, record(true))).toEqual({ do: 'delete', holdData: false })
    for (const [why, got] of [
      ['the record does not say it', gone({ throwaway: true }, record(false), true)],
      ['the spec does not say it', gone({}, record(true), true)],
      ['there is no record, only the object\'s own status', gone({ throwaway: true }, undefined, true)],
      ['the record is of another namespace', gone({ throwaway: true }, record(true, { namespace: 'other' }), true)],
      ['the record is of another tenant', gone({ throwaway: true }, record(true, { tenant: 'c'.repeat(32) }), true)],
      ['the record is of another timeline', gone({ throwaway: true }, record(true, { timeline: 'c'.repeat(32) }), true)],
      ['neither says it', gone({}, record(false))],
    ] as const) expect(got, why).toEqual(held)
  })

  test('a branch is throwaway exactly when its parent is, and says so', () => {
    const real = db('orders', {}, { made: true }), thrown = db('t', { throwaway: true }, { made: true, marked: true })
    const records = { orders: record(false), t: record(true) }
    const a = db('b', { parent: 'orders', throwaway: true }), b = db('b', { parent: 't' }), c = db('b', { parent: 't', throwaway: true })
    expect(act(a, records, [real, a])).toMatchObject({ do: 'refuse', why: expect.stringContaining('orders is not a throwaway database') })
    expect(act(b, records, [thrown, b])).toMatchObject({ do: 'refuse', why: expect.stringContaining('must say so') })
    expect(act(c, records, [thrown, c])).toEqual({ do: 'make', kind: 'branch', from: 't', throwaway: true })
  })

  test('a claim carries the kind, and a claim of the other kind is not taken over', async () => {
    let claim: any
    const deps = { ns: 'peat', kube: async (m: string, _p: string, b: any) => {
      if (m === 'GET') return { status: 200, json: claim }
      if (claim) return { status: 409, json: {} }
      claim = b; return { status: 201, json: b }
    } } as unknown as Deps
    const make = (throwaway?: boolean) => beginMaking(deps, 't', 'shop', { tenant, timeline }, { root: true, mode: 'primary', parent: '', from: '', ...(throwaway ? { throwaway } : {}) })
    expect(await make(true)).toEqual({ tenant, timeline })
    expect(await make(true)).toEqual({ tenant, timeline })
    expect(await make()).toEqual({ otherKind: true })
  })

  test('the API: it takes the field, writes no default into anybody\'s spec, never lets it change, and shows it', () => {
    expect(check(databaseSpec, { throwaway: true })).toEqual([])
    expect(withDefaults(databaseSpec, {} as any)).not.toHaveProperty('throwaway')
    const database = crds()[1] as any, version = database.spec.versions[0]
    const rules = version.schema.openAPIV3Schema.properties.spec['x-kubernetes-validations'].map((r: any) => r.message) as string[]
    for (const words of ['throwaway cannot change', 'has no replicas', 'is not rolled warm']) expect(rules.some((r) => r.includes(words)), words).toBe(true)
    expect(version.additionalPrinterColumns.map((c: any) => c.jsonPath)).toContain('.status.record.throwaway')
  })
})
