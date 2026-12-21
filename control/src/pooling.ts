// What the pooled address's two programs share, the control layer's (control/pooling.ts) and the gateway's (gateway/pooled.ts, gateway/pgbouncer.ts): the name's suffix and the one role the pooler logs in as.
// A database whose name ends in `-pooled` is refused when it is made (databases.ts). One that was made before that keeps its direct name and has no pooled address: the front door tries a label
// as a database's own name first, and takes it for a pooled name only when no database has it.

/** What a pooled name adds to its database's name. */
export const POOLED_SUFFIX = '-pooled'
const DB = /^[a-z][a-z0-9-]{0,30}$/

/** The database a pooled name's first label (`<database>-pooled`) means, or null when the label is not one. */
export function pooledDatabase(label: string): string | null {
  if (!label.endsWith(POOLED_SUFFIX)) return null
  const database = label.slice(0, -POOLED_SUFFIX.length)
  return DB.test(database) ? database : null
}
/** The pooled name of a database. */
export const pooledName = (database: string): string => `${database}${POOLED_SUFFIX}`
/** The name of PgBouncer's admin console: a database of this name cannot be one of its entries. */
export const POOLER_ADMIN_DB = 'pgbouncer'
/** Whether a name could have a pooled address at all: it does not end in `-pooled` (a database made before the refusal keeps its direct name only), and is not the admin console's. A database whose pooled name another database has as its own has none either (control/pooling.ts). */
export const mayBePooled = (database: string): boolean => !database.endsWith(POOLED_SUFFIX) && database !== POOLER_ADMIN_DB

/**
 * Whether a platform offers the pooled address: the setting is on (`gateways.pooler.enabled`) and the pooler has an authority to check the computes' certificates against, which the
 * platform's own authority is, and an issuer's is only when `keys.caSecret` gives its certificate (the operator's pass and the pieces it renders both ask this one question).
 */
export const poolerOffered = (s: { gateways: { pooler: { enabled: boolean } }; certificates: { issuer?: unknown }; keys: { caSecret?: string } }): boolean =>
  s.gateways.pooler.enabled && (!s.certificates.issuer || Boolean(s.keys.caSecret))

/** The schema and function the pooler calls in each database to look a verifier up (made there by the control layer, in control/pooling.ts). */
export const POOLER_SCHEMA = 'peat_pool'
export const POOLER_LOOKUP = `${POOLER_SCHEMA}.lookup`
/** The user the pooler logs in to one database as: one for each, with a password of its own, so that what one database learns opens no other (a database name has no `_`, so the names differ). */
export const poolerRoleOf = (database: string): string => `${POOLER_SCHEMA}_${database.replace(/-/g, '_')}`
/** A user name a pooled client may not log in as: the pooler's own. */
export const isPoolerUser = (user: string): boolean => user === 'peat_admin' || user.startsWith(`${POOLER_SCHEMA}_`) || user === POOLER_SCHEMA

/** The header the control layer's pause and resume calls to a gateway's pooler carry the key in. */
export const POOL_KEY_HEADER = 'x-peat-pool-key'
