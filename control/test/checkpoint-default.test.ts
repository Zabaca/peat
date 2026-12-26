import { describe, expect, test } from 'bun:test'
import { DEFAULT_CHECKPOINT_S } from '../src/storage-spec'
import { controlImports, controlSource } from './control-source'

/**
 * A database made now has its tenant's checkpoint_timeout at 60 s (Neon's own default is 600 s): the most a total loss of the safekeepers costs. The calls run against a cluster, so what is pinned is what the source shows;
 * the numbers are measured on kind (README, "When every safekeeper is lost").
 */
const control = controlSource()

describe('the default checkpoint of a new database', () => {
  test('is 60 s, inside the range an explicit setting may take', () => {
    expect(DEFAULT_CHECKPOINT_S).toBe(60)
    expect(DEFAULT_CHECKPOINT_S).toBeGreaterThanOrEqual(10) // /db/<name>/history takes 10 to 600
    expect(DEFAULT_CHECKPOINT_S).toBeLessThanOrEqual(600)
  })
  test('is given only when the tenant is made: the one place a tenant is created', () => {
    expect(control.match(/storcon\('POST', '\/v1\/tenant',/g)?.length).toBe(1)
    expect(control).toContain("placement_policy: { Attached: SECONDARIES }, checkpoint_timeout: `${DEFAULT_CHECKPOINT_S}s`, ...(throwaway ? THROWAWAY_TENANT : {}) }), 'create tenant', [409])")
    expect(controlImports('./storage-spec')).toContain('DEFAULT_CHECKPOINT_S')
  })
  test('an explicit setting wins, an existing tenant is never changed, and a recovery leaves the tenant\'s config alone', () => {
    // the history route PATCHes the named field of one tenant; nothing else writes `checkpoint_timeout` (the drills' guard is its own file)
    expect(control.match(/checkpoint_timeout: `/g)?.length).toBe(2) // the tenant's creation and the history route
    const recover = control.slice(control.indexOf('async function recoverDatabase'), control.indexOf('// ---- a running compute\'s memory'))
    expect(recover).not.toContain('tenant/config')
    expect(recover).not.toContain("'POST', '/v1/tenant'")
    expect(recover).toContain("`/v1/tenant/${d.tenant}/timeline`") // the new timeline is made on the same tenant, which keeps its config
  })
})
