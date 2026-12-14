import { describe, expect, test } from 'bun:test'
import { DEFAULT_LFC_SETTINGS, databaseOfSecret, endpointOf, frameList, isTimelineId, isTenantToken, LFC_FOLDER, LFC_PATH, LFC_PREWARM_CHUNKS, LFC_STATE_MAX_BYTES, lfcConfLine, lfcObjectKey, lfcSecretName, lfcSettingsOf, lfcSpecLines, nameOfEndpoint, prewarmVerdict, sameBytes, tokenClaims, unframeList } from '../src/lfc'

// The cache's hot set across a sleep (src/lfc.ts): what is decided without the cluster. The control layer's own parts of it are tested in control-layer.test.ts, which loads the program once for all its tests.

describe('the settings, the spec lines and the path', () => {
  test('on by default: five minutes between saves and two minutes for a prewarm; a bad value is the default and a floor keeps a timer sane', () => {
    expect(lfcSettingsOf({})).toEqual(DEFAULT_LFC_SETTINGS)
    expect(DEFAULT_LFC_SETTINGS).toEqual({ enabled: true, saveEveryS: 300, prewarmMaxMs: 120_000 })
    expect(lfcSettingsOf({ LFC_STATE_ENABLED: 'false' }).enabled).toBe(false)
    expect(lfcSettingsOf({ LFC_STATE_SAVE_EVERY: '90s', LFC_STATE_PREWARM_MAX: '30s' })).toEqual({ enabled: true, saveEveryS: 90, prewarmMaxMs: 30_000 })
    expect(lfcSettingsOf({ LFC_STATE_SAVE_EVERY: 'soon', LFC_STATE_PREWARM_MAX: '' })).toEqual(DEFAULT_LFC_SETTINGS)
    expect(lfcSettingsOf({ LFC_STATE_SAVE_EVERY: '1s', LFC_STATE_PREWARM_MAX: '0s' })).toEqual({ enabled: true, saveEveryS: 10, prewarmMaxMs: 1000 })
  })
  test('a compute with a cache is told where to save, what to read at start and how often; a standby, a compute with no cache and a platform with it off are told nothing', () => {
    const on = { cacheMb: 1024, standbyOfPrimary: false, controlAddr: 'peat-control.peat.svc:8080', token: 'tok' }
    expect(lfcSpecLines(DEFAULT_LFC_SETTINGS, on)).toEqual({ endpoint_storage_addr: 'peat-control.peat.svc:8080', endpoint_storage_token: 'tok', autoprewarm: true, offload_lfc_interval_seconds: 300 })
    expect(lfcSpecLines(DEFAULT_LFC_SETTINGS, { ...on, standbyOfPrimary: true })).toEqual({})
    expect(lfcSpecLines(DEFAULT_LFC_SETTINGS, { ...on, cacheMb: 0 })).toEqual({})
    expect(lfcSpecLines(DEFAULT_LFC_SETTINGS, { ...on, token: null })).toEqual({})
    expect(lfcSpecLines({ ...DEFAULT_LFC_SETTINGS, enabled: false }, on)).toEqual({})
    expect(lfcConfLine(DEFAULT_LFC_SETTINGS, on)).toEqual([`neon.file_cache_prewarm_limit=${LFC_PREWARM_CHUNKS}`])
    expect(lfcConfLine(DEFAULT_LFC_SETTINGS, { ...on, standbyOfPrimary: true })).toEqual([])
    expect(lfcConfLine({ ...DEFAULT_LFC_SETTINGS, enabled: false }, on)).toEqual([])
  })
  test('the size bound: the hottest chunks a list holds fit it, and a list an earlier release kept as a Secret (base64 and all, 1 MiB) is within it', () => {
    // 36 bytes a chunk (a 20-byte tag and 128 page bits) before compression
    expect(LFC_PREWARM_CHUNKS * 36).toBeLessThan(LFC_STATE_MAX_BYTES)
    expect(Math.ceil((LFC_STATE_MAX_BYTES * 4) / 3)).toBeLessThan(1024 * 1024)
  })
  test('a database\'s list is one object under a folder of the safekeepers\' prefix, keyed by the name alone, with the timeline in its first line', () => {
    expect(lfcObjectKey('safekeeper', 'orders')).toBe(`safekeeper/${LFC_FOLDER}/orders`)
    // the folder is not a tenant's (32 hex characters), so it is no timeline's folder that the safekeepers read or the WAL trim lists
    expect(LFC_FOLDER).not.toMatch(/^[0-9a-f]{32}$/)
    const tl = 'b'.repeat(32), list = Uint8Array.from([0, 10, 255, 10, 7])
    const framed = frameList(tl, list)
    expect(framed.length).toBe(33 + list.length)
    expect(unframeList(framed)).toEqual({ timeline: tl, state: list })
    // a list whose own bytes hold a newline is read back whole: the timeline is the fixed first 32 bytes
    expect(unframeList(frameList(tl, Uint8Array.from([10, 10, 10])))?.state).toEqual(Uint8Array.from([10, 10, 10]))
    for (const bad of [new Uint8Array(0), new Uint8Array(33).fill(97), Buffer.from(`${'g'.repeat(32)}\nxyz`), Buffer.from(`${tl}xxxyz`), Buffer.from(`${tl}\n`)]) expect(unframeList(bad), String(bad.length)).toBeNull()
    expect(isTimelineId(tl)).toBe(true)
    for (const bad of ['', 'b'.repeat(31), 'b'.repeat(33), 'B'.repeat(32), `${'b'.repeat(31)}\n`]) expect(isTimelineId(bad), bad).toBe(false)
    // the Secret an earlier release kept is named by the database, and the database is read back from the name
    expect(databaseOfSecret(lfcSecretName('orders'))).toBe('orders')
    for (const other of ['lfc-', 'compute-orders', 'orders', 'xlfc-orders']) expect(databaseOfSecret(other), other).toBeNull()
    expect(sameBytes(framed, frameList(tl, list))).toBe(true)
    expect(sameBytes(framed, frameList('c'.repeat(32), list))).toBe(false)
    expect(sameBytes(framed, framed.subarray(0, framed.length - 1))).toBe(false)
  })
  test('the path is the three ids compute_ctl joins, and only a database of this platform\'s endpoint names', () => {
    const t = 'a'.repeat(32), tl = 'b'.repeat(32)
    expect(LFC_PATH.exec(`/${t}/${tl}/peat-orders/lfc_state`)?.slice(1)).toEqual([t, tl, 'peat-orders'])
    for (const bad of [`/${t}/${tl}/orders/lfc_state`, `/${t}/${tl}/peat-orders/other`, `/${t}/${tl}/peat-Orders/lfc_state`, `/${t}/${tl}/peat-orders/lfc_state/x`, `/${t.slice(1)}/${tl}/peat-orders/lfc_state`, `/${t}/${tl}/peat-../lfc_state`]) expect(LFC_PATH.test(bad), bad).toBe(false)
    expect(nameOfEndpoint(endpointOf('orders'))).toBe('orders')
    // the longest database name (31 characters) is not cut by the 40-character endpoint id
    const longest = 'a'.repeat(31)
    expect(nameOfEndpoint(endpointOf(longest))).toBe(longest)
    expect(LFC_PATH.test(`/${t}/${tl}/${endpointOf(longest)}/lfc_state`)).toBe(true)
  })
  test('a prewarm is left while it runs inside its time, cancelled past it, and looked at no more once it is over', () => {
    expect(prewarmVerdict('prewarming', undefined, 1000, 120_000)).toBe('wait')
    expect(prewarmVerdict('prewarming', 1000, 100_000, 120_000)).toBe('wait')
    expect(prewarmVerdict('prewarming', 1000, 121_000, 120_000)).toBe('cancel')
    expect(prewarmVerdict('not_prewarmed', undefined, 1000, 120_000)).toBe('not-started')
    expect(prewarmVerdict(undefined, undefined, 1000, 120_000)).toBe('not-started')
    for (const s of ['completed', 'skipped', 'failed', 'cancelled']) expect(prewarmVerdict(s, 1000, 5000, 120_000), s).toBe('over')
  })
  test('a tenant token is one scoped `tenant` for that tenant, however well it is signed', () => {
    const body = (c: object) => `h.${Buffer.from(JSON.stringify(c)).toString('base64url')}.${Buffer.from('sig').toString('base64url')}`
    const yes = () => true, no = () => false
    expect(isTenantToken(tokenClaims(`Bearer ${body({ scope: 'tenant', tenant_id: 'T' })}`, yes), 'T')).toBe(true)
    expect(isTenantToken(tokenClaims(`Bearer ${body({ scope: 'tenant', tenant_id: 'T' })}`, yes), 'U')).toBe(false)
    expect(isTenantToken(tokenClaims(`Bearer ${body({ scope: 'admin', tenant_id: 'T' })}`, yes), 'T')).toBe(false)
    expect(tokenClaims(`Bearer ${body({ scope: 'tenant', tenant_id: 'T' })}`, no)).toBeNull()
    expect(tokenClaims(null, yes)).toBeNull()
    expect(tokenClaims('Bearer a.b', yes)).toBeNull()
    expect(tokenClaims('Bearer a.b.c', yes)).toBeNull()
  })
})

