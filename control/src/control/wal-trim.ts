// Part of the control layer's program (src/control.ts says what the program is): the WAL in the object store, trimmed by position.
import { S3_PREFIX } from './config'
import { s3 } from './store'
import { attachedNode, pageserverHost, safekeepersOf, scoped } from './cluster'
import { isThrowaway } from '../databases'
import { type Db, readRecords } from '../records'
import { dbObjects, recordOf, RECORDS } from './db-records'
import { bump } from './watch'
import { isLeader } from './leader'

// ---- WAL in the object store is trimmed by position
// A safekeeper uploads each completed 16 MiB WAL segment (and partial ones) and, in Neon's open code, nothing ever deletes them but the timeline's deletion. What may still be read from them was read in the source
// (safekeeper/src/wal_storage.rs): a reader whose position is BELOW the safekeeper's local start reads the segment from the object store (a pageserver or a lagging peer asking for old WAL); a timeline evicted from a
// safekeeper is brought back from its last partial segment; `pull_timeline` and `copy_timeline` copy segments at the timeline's tail. The safekeeper's own local removal horizon is the least of what the pageserver has
// persisted (`remote_consistent_lsn`), what the peers have (`peer_horizon_lsn`) and what was backed up (`backup_lsn`): nothing below that is wanted by the pageserver or a peer. So this job deletes, per timeline, the
// full-segment objects wholly below the LEAST of every safekeeper's remote_consistent_lsn and peer_horizon_lsn and the attached pageserver's own remote_consistent_lsn, keeping the whole segment that holds that
// position (the margin) and never the partial segments; and only when all three safekeepers and the attached pageserver answered, and the same floor (or a lower one) was read at the previous look (two looks, a
// cycle apart: a number that is not stable is not acted on). Acting control layer only.
// Cadence (a 30 s cycle over 150 timelines would be about 13 million listings a month, which a store charges for): once an HOUR, every timeline, and a timeline's folder is LISTED only when its floor has moved since it was
// last trimmed. Reading the safekeepers' and the pageserver's positions is HTTP to our own pods and costs nothing; the listing is the store's request. 0 (unset): the job does not run by itself.
export const WAL_TRIM_EVERY_S = Number(process.env['WAL_TRIM_EVERY_S'] ?? '3600')
/** A throwaway database is one that writes much and keeps little, so its log is trimmed on a shorter cycle of its own, where the others' cycle is longer than this. */
export const WAL_TRIM_THROWAWAY_S = 600
const WAL_TRIM_BATCH = Number(process.env['WAL_TRIM_BATCH'] ?? '100000')
const WAL_SEG = 16 * 1024 * 1024
const lsnOf = (t: string): bigint => { const [a, b] = t.split('/'); return (BigInt('0x' + a!) << 32n) | BigInt('0x' + b!) }
const segnoOfName = (n: string): bigint => (BigInt('0x' + n.slice(8, 16)) * 256n) + BigInt('0x' + n.slice(16, 24))
export const walFloors = new Map<string, bigint>() // "tenant/timeline" -> the floor read at the previous look
export const trimmedAt = new Map<string, bigint>() // "tenant/timeline" -> the floor at which its folder was last listed and trimmed
interface TrimReport { timeline: string; floor?: string; floorSegment?: string; objects: number; bytes: number; deleted: number; deletedBytes: number; skipped?: string }
export async function trimTimeline(tenant: string, timeline: string, dry: boolean): Promise<TrimReport> {
  const key = `${tenant}/${timeline}`
  const rep: TrimReport = { timeline: key, objects: 0, bytes: 0, deleted: 0, deletedBytes: 0 }
  const lsns: bigint[] = []
  let members: string[]
  try { members = (await safekeepersOf(tenant, timeline)).members.map((m) => m.split(':')[0]!) } catch (e) { rep.skipped = `no safekeeper answered for the members: ${e}`; return rep }
  for (const host of members) {
    const r = await fetch(`http://${host}:7676/v1/tenant/${tenant}/timeline/${timeline}`, { headers: scoped('safekeeperdata'), signal: AbortSignal.timeout(4000) }).catch(() => null)
    if (!r || !r.ok) { rep.skipped = `${host} did not answer`; return rep }
    const j = (await r.json()) as any
    if (!j.remote_consistent_lsn || !j.peer_horizon_lsn) { rep.skipped = `${host} reports no positions`; return rep }
    lsns.push(lsnOf(j.remote_consistent_lsn), lsnOf(j.peer_horizon_lsn))
  }
  let node: number
  try { node = await attachedNode(tenant) } catch (e) { rep.skipped = `the controller does not know the attachment: ${e}`; return rep }
  const pr = await fetch(`http://${pageserverHost(node)}:9898/v1/tenant/${tenant}/timeline/${timeline}`, { headers: scoped('pageserverapi'), signal: AbortSignal.timeout(4000) }).catch(() => null)
  if (!pr || !pr.ok) { rep.skipped = `the attached pageserver (node ${node}) did not answer`; return rep }
  const pj = (await pr.json()) as any
  // `remote_consistent_lsn` reads 0/0 for a timeline that has not uploaded since the pageserver started (an idle one); `remote_consistent_lsn_visible` is the same fact without that gap
  const psRemote = pj.remote_consistent_lsn_visible ?? pj.remote_consistent_lsn
  if (!psRemote || psRemote === '0/0') { rep.skipped = 'the pageserver reports no remote_consistent_lsn'; return rep }
  lsns.push(lsnOf(psRemote))
  let floor = lsns.reduce((a, b) => (a < b ? a : b))
  const before = walFloors.get(key)
  walFloors.set(key, floor)
  if (before === undefined && !dry) { rep.skipped = 'first look: acted on at the next'; return rep }
  if (before !== undefined && before < floor) floor = before
  const floorSeg = floor / BigInt(WAL_SEG)
  // listing is the store's request and costs: only when the floor has moved since this timeline was last trimmed (a dry look always reads)
  if (!dry && trimmedAt.get(key) === floor) { rep.skipped = 'the floor has not moved since the last trim: nothing listed'; return rep }
  rep.floor = `${(floor >> 32n).toString(16).toUpperCase()}/${(floor & 0xffffffffn).toString(16).toUpperCase()}`
  rep.floorSegment = floorSeg.toString()
  const prefix = `${S3_PREFIX}/${key}/`
  let token: string | undefined
  const doomed: string[] = []
  do {
    const page = await s3().list({ prefix, maxKeys: 1000, ...(token ? { continuationToken: token } : {}) })
    for (const o of (page.contents ?? []) as { key: string; size: number }[]) {
      rep.objects++; rep.bytes += o.size
      const name = o.key.slice(prefix.length)
      if (/^[0-9A-F]{24}$/.test(name) && segnoOfName(name) < floorSeg) { doomed.push(o.key); rep.deleted++; rep.deletedBytes += o.size }
    }
    token = page.isTruncated ? page.nextContinuationToken : undefined
  } while (token)
  if (!dry) for (const k of doomed) await s3().delete(k)
  if (!dry) trimmedAt.set(key, floor)
  if (dry) { rep.deleted = 0 }
  bump('wal_trim_objects_deleted_total', dry ? 0 : rep.deleted); bump('wal_trim_bytes_deleted_total', dry ? 0 : rep.deletedBytes)
  return rep
}
/** Where each of the two cycles goes on from (the others', the throwaway ones'). */
const walCursor: [number, number] = [0, 0]
/** One look at the databases' logs: the throwaway ones (`throwaway`), or the others. A timeline is one cycle's or the other's, never both's, so its two looks stay a cycle apart. */
export async function walTrimCycle(throwaway = false) {
  if (!isLeader || WAL_TRIM_EVERY_S <= 0) return
  const apart = WAL_TRIM_EVERY_S > WAL_TRIM_THROWAWAY_S
  if (throwaway && !apart) return
  const seen = new Set<string>(), pairs: [string, string][] = []
  // a throwaway one by the same two records as its delete (the object's spec and the platform's record), not by the status's word
  const records = apart ? await readRecords(RECORDS) : new Map<string, { db: Db }>()
  for (const o of await dbObjects()) {
    const d = recordOf(o)
    if (!d || d.mode !== 'primary' || seen.has(`${d.tenant}/${d.timeline}`) || (apart && isThrowaway(o, records.get(d.name)?.db) !== throwaway)) continue
    seen.add(`${d.tenant}/${d.timeline}`)
    pairs.push([d.tenant, d.timeline])
  }
  for (let n = 0; n < Math.min(WAL_TRIM_BATCH, pairs.length); n++) {
    const [t, tl] = pairs[(walCursor[Number(throwaway)]! + n) % pairs.length]!
    const r = await trimTimeline(t, tl, false).catch((e) => ({ skipped: String(e) } as any))
    if (r.skipped) bump('wal_trim_skipped_total')
  }
  walCursor[Number(throwaway)] = (walCursor[Number(throwaway)]! + WAL_TRIM_BATCH) % Math.max(1, pairs.length)
}
