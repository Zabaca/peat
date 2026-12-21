// Part of the control layer's program (src/control.ts says what the program is): the copy of its records in the store (src/records-copy.ts says what it holds and what keeps it from
// destroying what it protects). This file is the wiring: the safekeepers' bucket with the key this pod holds for it, the platform namespace, the platform's auth key to seal logins with,
// the acting pod's loop, and the numbers `/metrics` gives. Nothing here can fail a database operation: the loop catches everything, and a failed copy is a state and a metric.
import { readFileSync } from 'node:fs'
import { RecordsCopy, sealingKey, type CopyDeps, type SealingKey } from '../records-copy'
import { kube } from './cluster'
import { NS, S3_PREFIX } from './config'
import { isLeader } from './leader'
import { objectStore } from './store'

const KEY_DIR = process.env['KEY_DIR'] ?? '/keys'
let key: SealingKey | null | undefined
/** The key logins are sealed with, from the platform's auth private key; null when it cannot be read (a control layer without it does nothing at all, cluster.ts). */
function sealing(): SealingKey | null {
  if (key !== undefined) return key
  try { key = sealingKey(readFileSync(`${KEY_DIR}/auth_private_key.pem`, 'utf8')) } catch { key = null }
  return key
}
export const copyDeps = (): CopyDeps => ({ kube, ns: NS, store: objectStore, folder: `${S3_PREFIX}/control-records`, key: sealing(), now: () => new Date(), log: (l) => console.log(l) })

export const recordsCopy = new RecordsCopy(copyDeps())
/** The loop of the acting pod: every pass is caught inside `cycle`. */
export async function recordsCopyCycle(): Promise<void> { if (isLeader) await recordsCopy.cycle() }

/** The lines `/metrics` gives for the copy: from the pod that acts only, since the others write nothing. */
export function recordsCopyMetrics(now = Date.now()): string[] {
  const s = recordsCopy.status
  if (!isLeader) return []
  return [
    `peat_control_records_copy_ok ${s.state === 'ok' ? 1 : 0}`,
    // the states that need a person: the copy is not being written for a reason that waits (another cluster's copy in the store, an unreadable one, an empty cluster over a full copy)
    `peat_control_records_copy_blocked ${['foreign', 'unreadable', 'held-back'].includes(s.state) ? 1 : 0}`,
    `peat_control_records_copy_failures_total ${s.failures}`,
    `peat_control_records_copy_age_seconds ${s.lastWrittenAt === null ? -1 : Math.round((now - s.lastWrittenAt) / 1000)}`,
    `peat_control_records_copy_records ${s.records}`,
    `peat_control_records_copy_logins_left_out ${s.loginsLeftOut}`,
  ]
}
