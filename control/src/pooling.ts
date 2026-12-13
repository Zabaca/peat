// What the pooled address's two programs share, the control layer's (control/pooling.ts) and the gateway's (gateway/pooled.ts, gateway/pgbouncer.ts): the name's suffix and the one role the pooler logs in as.
// A database whose name ends in `-pooled` is refused when it is made (databases.ts), so a first label that ends in it is a pooled name and nothing else.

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

/** The user the pooler logs in to each database as, to look a verifier up, and the schema and function it may call there. */
export const POOLER_ROLE = 'peat_pool'
export const POOLER_LOOKUP = `${POOLER_ROLE}.lookup`
