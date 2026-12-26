#!/usr/bin/env bun
// The `peat` command: a platform's databases, through the user's own Kubernetes login (their kubeconfig), so the cluster's permissions
// decide who may do what and nothing listens outside the cluster. Every action is a change to a Database object (or, for the platform, to
// its Platform object), read back until the control layer has answered it.
//
//   peat list [-n <namespace> | -A]                        the databases (all namespaces with -A)
//   peat show <db>                                         one database: where to connect, its version, whether it is awake
//   peat make <db> [--pg 18|19] [--throwaway]              a new empty database (the platform's default version when none is named); --throwaway: one for tests, whose data may be lost (minutes of history, gone at once on delete)
//   peat branch <from> <db> [--throwaway]                  a copy-on-write branch of <from> as it is now (of a throwaway database: --throwaway, which it must say)
//   peat restore <from> <db> --at <time | log position>    <from> as it was at a moment, as a new database (<from> is untouched)
//   peat restore <db> --in-place --at <time | log position> [--keep-as <name>] --yes   the existing database back to a moment of its own history (what was written after it is discarded, unless --keep-as keeps it as a database of that name)
//   peat restore <db> --in-place --from <copy> [--at <time | log position>] --yes      the way back: the database put to a copy that an earlier --keep-as kept, as it stands or at a moment of its history
//   peat reset <db> --parent --yes                         a child put back to its parent's current state (what was written to the child is discarded)
//   peat replica <of> <db>                                 a read replica of <of>
//   peat stop <db>                                         put it to sleep now (the next connection wakes it)
//   peat rollover <db> [--unlogged]                        replace its running compute by a warm one now, at any hour (no restart: the cache is carried, only a moment's writes wait); --unlogged goes ahead with unlogged tables that hold rows, which come up empty
//   peat resize <db> --memory <size> [--request <size>]    the memory its compute may use (and asks for): a running compute takes it without a restart
//   peat resize <db> --min <size> --max <size>             its size left to its use, between the two (it grows under load and shrinks when quiet)
//   peat close <db> | peat open <db>                       refuse every connection until it is opened
//   peat move <db> --pg <version> [--rehearse | --verify counts|full]  move it to a newer Postgres version under its own name, address and login (a rehearsal copies and compares every row, and switches nothing; --verify full has the move compare every row too)
//   peat move <db> --retry | --back                        try a failed move again; go back to the last move's version while its old copy is kept
//   peat delete <db> --yes                                 delete it: its compute at once, its data after the platform's hold (a throwaway database's data at once, for good)
//   peat url <db> [--pooled]                               its connection URL (from its login Secret); --pooled: the pooled address's (no state between transactions)
//   peat ca [<db>]                                         the authority's certificate, for sslmode=verify-full (the one <db>'s status names)
//   peat status                                            the platform: its phase, its release, every piece
//   peat retry [<platform>]                                go on with a halted upgrade from the step that halted
//
// Options: -n/--namespace (default: the kubeconfig context's), -A (a database looked up by name in every namespace: refused when more than
// one holds that name), --kubeconfig (a list joined by ':' is read as kubectl reads it), --context, --no-wait, --timeout <seconds> (180).
import { API_VERSION } from '../api/v1alpha1'
import { DB_NAME } from '../databases'
import { UNLOGGED_WORD } from '../rollover'
import { fromKubeconfig, ok, type Kube } from '../kube'
import { DATABASES_SHOULD_WORK, DATABASES_SUPPORTED, DATABASES_WARNED, ROUTE_PORTS_LOW } from '../route-ports'

export interface Out { line(s: string): void }
export class Refused extends Error {}

/** `--at 2026-12-01T09:30:00Z` (in the past) or a log position `16/B374D848`. */
export function parseAt(v: string | undefined, now = Date.now()): string {
  if (!v) throw new Refused('--at needs a time such as 2026-12-01T09:30:00Z, or a log position such as 16/B374D848')
  if (/^[0-9A-Fa-f]+\/[0-9A-Fa-f]+$/.test(v)) return v.toUpperCase()
  const t = Date.parse(v)
  if (Number.isNaN(t)) throw new Refused(`--at needs a time such as 2026-12-01T09:30:00Z, or a log position, not ${JSON.stringify(v)}`)
  if (t > now) throw new Refused(`--at ${v} is in the future`)
  return new Date(t).toISOString()
}
/** A database's name as the command takes it: a drill's name is refused for making and changing one (a person's database is never taken for a
 * drill's), but taken by a delete (`drill`), so a drill's database a failed drill left is removed without the drills' own clean-up. */
export function checkName(name: string | undefined, what = 'the database', drill = false): string {
  if (!name || !DB_NAME.test(name)) throw new Refused(`${what}'s name is 1 to 31 lowercase letters, digits or hyphens, starting with a letter: ${JSON.stringify(name ?? '')}`)
  if (name.startsWith('drill') && !drill) throw new Refused(`${name}: names beginning "drill" belong to the platform's drills`)
  return name
}
export function parsePg(v: string | undefined): 18 | 19 {
  if (v !== '18' && v !== '19') throw new Refused(`--pg needs 18 or 19, not ${JSON.stringify(v ?? '')}`)
  return Number(v) as 18 | 19
}

/** Arguments: positional words and options (`--x v`, `-n v`, `--flag`). */
/**
 * Arguments: positional words and options (`--x v`, `--x=v`, `-n v`, `-nprod` as kubectl reads it, `--flag`). An option the command does
 * not know is refused, never ignored: a mistyped `--namespcae prod` must not act on the context's namespace. An empty namespace is refused.
 */
export function parseArgs(argv: string[]): { words: string[]; opts: Record<string, string | true> } {
  const words: string[] = [], opts: Record<string, string | true> = {}
  const takes = new Set(['n', 'namespace', 'kubeconfig', 'context', 'timeout', 'pg', 'at', 'verify', 'memory', 'request', 'min', 'max', 'from', 'keep-as'])
  const flags = new Set(['A', 'all-namespaces', 'no-wait', 'yes', 'rehearse', 'retry', 'back', 'unlogged', 'pooled', 'in-place', 'parent', 'throwaway', 'help', 'h'])
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]!
    // -n<value> run together, as kubectl takes it
    const short = /^-n(.+)$/.exec(a)
    if (short && !a.startsWith('--')) { opts['n'] = short[1]!.replace(/^=/, ''); continue }
    const m = /^--?([a-zA-Z][\w-]*)(?:=(.*))?$/.exec(a)
    if (!m) { words.push(a); continue }
    const k = m[1]!
    if (!takes.has(k) && !flags.has(k)) throw new Refused(`unknown option ${a} (peat help lists them)`)
    if (m[2] !== undefined) { if (!takes.has(k)) throw new Refused(`${a.split('=')[0]} takes no value`); opts[k] = m[2] }
    else if (takes.has(k)) { const v = argv[++i]; if (v === undefined) throw new Refused(`${a} needs a value`); opts[k] = v }
    else opts[k] = true
  }
  if (opts['n'] !== undefined) opts['namespace'] = opts['n']
  if (opts['namespace'] === '') throw new Refused('-n needs a namespace, not an empty one')
  return { words, opts }
}

/** How long after the operator's last check (`status.checkedAt`, moved every minute) a status is said to be old. */
const STALE_STATUS_MS = 180_000
const dbPath = (ns: string, name?: string) => `/apis/${API_VERSION}/namespaces/${ns}/databases${name ? `/${name}` : ''}`

/**
 * The Database of this name: in the namespace given (-n, else the kubeconfig context's), as make and list use; with `anyNamespace` (-A)
 * the one of that name in any namespace the login may list, refused when more than one namespace holds it.
 */
async function findDb(k: Kube, name: string, ns: string, anyNamespace = false): Promise<any> {
  if (!anyNamespace) {
    const r = await k.request('GET', dbPath(ns, name))
    if (r.status === 404) throw new Refused(`no database ${name} in ${ns} (-n names another namespace; -A looks in every one)`)
    return ok(r, `read ${name}`).json
  }
  const found = (ok(await k.request('GET', `/apis/${API_VERSION}/databases`), 'list the databases').json.items as any[]).filter((d) => d.metadata.name === name)
  if (found.length === 0) throw new Refused(`no database ${name} in any namespace`)
  if (found.length > 1) throw new Refused(`${name} is in more than one namespace (${found.map((d) => d.metadata.namespace).sort().join(', ')}): name one with -n`)
  return found[0]
}

async function waitFor(k: Kube, ns: string, name: string, done: (o: any) => boolean, opts: { timeoutS: number; everyMs: number; out: Out; what: string }): Promise<any> {
  const until = Date.now() + opts.timeoutS * 1000
  let last = ''
  for (;;) {
    const r = await k.request('GET', dbPath(ns, name))
    const o = r.status === 200 ? r.json : null
    if (o && done(o)) return o
    if (o?.status?.phase === 'Failed') throw new Refused(`${name}: ${o.status.message}`)
    const msg = o?.status?.message ?? ''
    if (msg && msg !== last) { opts.out.line(`  ${msg}`); last = msg }
    if (Date.now() > until) throw new Refused(`${name} was not ${opts.what} in ${opts.timeoutS} s${msg ? `: ${msg}` : ''}`)
    await new Promise((res) => setTimeout(res, opts.everyMs))
  }
}

const describe = (o: any): string => {
  const s = o.status ?? {}
  return [
    `${o.metadata.namespace}/${o.metadata.name}: ${s.phase ?? 'Creating'}${s.awake ? ', awake' : ''}${s.pgVersion ? `, Postgres ${s.pgVersion}` : ''}`,
    ...(s.host ? [`  connect to ${s.host}:${s.port ?? 5432}`] : []),
    ...(s.serviceHost && s.serviceHost !== s.host ? [`  inside the cluster: ${s.serviceHost}:${s.port ?? 5432}`] : []),
    ...(s.loginSecret ? [`  login: Secret ${s.loginSecret}${s.caConfigMap ? `; authority's certificate: ConfigMap ${s.caConfigMap} (sslmode=verify-full)` : ''}`] : []),
    ...(o.spec?.parent ? [`  made from ${o.spec.parent}${o.spec.at ? ` at ${o.spec.at}` : ''}`] : []),
    ...(o.spec?.replicaOf ? [`  a replica of ${o.spec.replicaOf}`] : []),
    ...(s.record?.throwaway ? ['  throwaway: a database for tests, with minutes of history; deleting it removes its data at once'] : []),
    ...(s.message ? [`  ${s.message}`] : []),
    // what an awake database runs in, and what becomes of it when it needs more than the step's top
    ...(s.awake && s.step?.top ? [`  memory step ${s.step.bottom} to ${s.step.top}: buffer ${s.step.sharedBuffers}, ${s.step.maxConnections} connections${s.memory?.limit ? `; its memory now ${s.memory.limit}` : ''}`] : []),
    ...(s.awake && s.step?.next ? [`  ${s.step.next}`] : []),
    ...(s.move?.state ? [`  ${s.move.rehearsal ? 'rehearsal' : 'move'} to Postgres ${s.move.to}: ${s.move.state}${s.move.seconds ? ` (copied in ${s.move.seconds} s)` : ''}${s.move.oldDatabase && s.move.state === 'done' ? `; the old copy ${s.move.oldDatabase} is kept until ${s.move.deleteOldAfter}` : ''}`] : []),
  ].join('\n')
}

/** Runs one command. Returns the exit code: 0 done, 1 refused or failed, 2 a wrong command line. */
export async function run(argv: string[], deps: { kube?: Kube; out?: Out; everyMs?: number; now?: () => number } = {}): Promise<number> {
  const out = deps.out ?? { line: (s) => console.log(s) }
  let parsed
  try { parsed = parseArgs(argv) } catch (e) { out.line(String((e as Error).message)); return 2 }
  const { words, opts } = parsed
  const [verb, a, b] = words
  const usage = () => { out.line('usage: peat <list|show|make|branch|restore|reset|replica|stop|rollover|close|open|move|delete|url|ca|status|retry> ... (peat help)'); return 2 }
  if (verb === 'help' || opts['help'] || opts['h']) { for (const l of HELP) out.line(l); return 0 }
  if (!verb) return usage()
  const timeoutS = Number(opts['timeout'] ?? 180)
  if (!Number.isFinite(timeoutS) || timeoutS <= 0) { out.line(`peat: --timeout needs a number of seconds, not ${JSON.stringify(opts['timeout'])}`); return 2 }
  let k: Kube
  // a kubeconfig that cannot be read is said in a line (outside a try, the error's stack and the bundled source would be printed)
  try { k = deps.kube ?? fromKubeconfig({ path: typeof opts['kubeconfig'] === 'string' ? opts['kubeconfig'] : undefined, context: typeof opts['context'] === 'string' ? opts['context'] : undefined, namespace: typeof opts['namespace'] === 'string' ? opts['namespace'] : undefined }) }
  catch (e) { out.line(`peat: ${(e as Error).message}`); return 1 }
  const ns = (typeof opts['namespace'] === 'string' ? opts['namespace'] : undefined)
  const here = ns ?? k.namespace
  const any = Boolean(opts['A'] || opts['all-namespaces']) && !ns
  const find = (name: string) => findDb(k, name, here, any)
  // where the command acts, named on every line that removes or shuts something, and on an error reaching the cluster
  const where = k.where ? ` (${k.where})` : ''
  const wait = !opts['no-wait']
  const w = { timeoutS, everyMs: deps.everyMs ?? 1000, out }
  const patch = async (o: any, body: unknown) => ok(await k.request('PATCH', dbPath(o.metadata.namespace, o.metadata.name), body, 'application/merge-patch+json'), `change ${o.metadata.name}`).json
  const make = async (name: string, spec: Record<string, unknown>, inNs: string, what: string) => {
    const r = await k.request('POST', dbPath(inNs), { apiVersion: API_VERSION, kind: 'Database', metadata: { name, namespace: inNs }, spec })
    if (r.status === 409) throw new Refused(`${name} exists in ${inNs}`)
    ok(r, `make ${name}`)
    out.line(`${inNs}/${name}: ${what}`)
    if (!wait) return 0
    out.line(describe(await waitFor(k, inNs, name, (o) => Boolean(o.status?.tenant) && o.status?.phase === 'Ready' && Boolean(o.status?.loginSecret), { ...w, what: 'made, with its login published' })))
    return 0
  }
  try {
    // never ignored: a person who says it of a restore or a replica is told there is no such one, not given a normal database
    if (opts['throwaway'] && verb !== 'make' && verb !== 'branch') throw new Refused('--throwaway goes with make and branch alone: it is said when a database is made, and never changed')
    switch (verb) {
      case 'list': {
        // -A lists every namespace, unless -n names one (as the other verbs take it)
        const r = ok(await k.request('GET', any ? `/apis/${API_VERSION}/databases` : dbPath(here)), 'list the databases')
        const items = r.json.items as any[]
        if (!items.length) { out.line('no databases'); return 0 }
        for (const o of items) out.line(`${o.metadata.namespace}/${o.metadata.name}  ${o.status?.phase ?? 'Creating'}  ${o.status?.pgVersion ? `pg${o.status.pgVersion}` : ''}  ${o.status?.awake ? 'awake' : 'asleep'}  ${o.status?.host ?? o.status?.serviceHost ?? ''}`.replace(/\s+$/, '') + (o.status?.record?.throwaway ? '  throwaway' : ''))
        return 0
      }
      case 'show': out.line(describe(await find(checkName(a)))); return 0
      case 'make': return await make(checkName(a), { ...(opts['pg'] !== undefined ? { pgVersion: parsePg(String(opts['pg'])) } : {}), ...(opts['throwaway'] ? { throwaway: true } : {}) }, here, 'making a new database')
      case 'branch': case 'replica': {
        const parent = await find(checkName(a, 'the parent'))
        return await make(checkName(b), verb === 'branch' ? { parent: a, ...(opts['throwaway'] ? { throwaway: true } : {}) } : { replicaOf: a }, parent.metadata.namespace, verb === 'branch' ? `making a branch of ${a}` : `making a replica of ${a}`)
      }
      case 'restore': {
        if (opts['in-place']) {
          if (b) throw new Refused('peat restore <db> --in-place --at <time | log position> [--keep-as <name>] --yes   (or --from <kept copy> [--at ...] to go back to a copy an earlier restore kept)')
          const target = await find(checkName(a))
          // --from names a copy an earlier restore of this database kept (--keep-as): it is restored as it stands, or at a moment of its history
          const from = opts['from'] === undefined ? undefined : checkName(typeof opts['from'] === 'string' ? opts['from'] : undefined, 'the copy named by --from')
          const keepAs = opts['keep-as'] === undefined ? undefined : checkName(typeof opts['keep-as'] === 'string' ? opts['keep-as'] : undefined, 'the name given to --keep-as')
          if (keepAs === a) throw new Refused(`--keep-as ${keepAs} is the database's own name: name the copy of what the restore replaces something else`)
          const at = from && opts['at'] === undefined ? undefined : parseAt(typeof opts['at'] === 'string' ? opts['at'] : undefined, (deps.now ?? Date.now)())
          const to = at ?? `${from} as it stands`
          // it discards data from the owner's view, as a delete does: asked for the same way, saying what is kept
          if (!opts['yes']) {
            out.line(`restoring ${target.metadata.namespace}/${a}${where} in place puts it back to ${to} and discards what was written to it since: ${keepAs
              ? `what it holds now is kept as a new database, ${keepAs}, asleep (peat restore ${a} --in-place --from ${keepAs} --yes brings it back; peat delete ${keepAs} --yes when it is not wanted)`
              : `those writes stay in storage, but no peat command reaches them again (add --keep-as <name> to keep them as a database that a later restore --from <name> brings back; peat restore ${from ?? a} <new name> --at ${at ?? '<moment>'} makes the same moment a new database and leaves this one as it is)`}: add --yes`)
            return 1
          }
          const request = new Date((deps.now ?? Date.now)()).toISOString()
          // a merge patch keeps the fields of the request before it that this one leaves out (an earlier moment, an earlier name): null takes them away
          await patch(target, { spec: { requests: { restore: { id: request, source: from ?? target.metadata.name, at: at ?? null, preserveAs: keepAs ?? null } } } })
          if (!wait) { out.line(`${target.metadata.namespace}/${target.metadata.name}${where}: restore asked; peat show ${a} follows it`); return 0 }
          const x = await waitFor(k, target.metadata.namespace, target.metadata.name, (y) => y.status?.answered?.restore === request, { ...w, timeoutS: Math.max(w.timeoutS, 1800), what: 'restored' })
          const result = x.status?.repoint ?? {}
          out.line(`${target.metadata.namespace}/${target.metadata.name}${where}: ${result.state === 'done' ? `restored to ${to}${result.preservedAs ? `; what it replaced is kept as ${result.preservedAs} (peat restore ${a} --in-place --from ${result.preservedAs} --yes goes back)` : keepAs ? `; no copy was made, ${keepAs} was taken before the switch ended (the timeline it left is held as a reset's is)` : ''}` : `restore refused: ${result.message ?? x.status?.message ?? ''}`}`)
          return result.state === 'done' ? 0 : 1
        }
        // a new database discards nothing: these two belong to the restore in place
        if (opts['from'] !== undefined || opts['keep-as'] !== undefined) throw new Refused('--from and --keep-as are for peat restore <db> --in-place')
        const parent = await find(checkName(a, 'the parent'))
        const at = parseAt(typeof opts['at'] === 'string' ? opts['at'] : undefined, (deps.now ?? Date.now)())
        return await make(checkName(b), { parent: a, at }, parent.metadata.namespace, `making ${a} as it was at ${at}, as a new database`)
      }
      case 'reset': {
        if (!opts['parent']) throw new Refused('peat reset <db> --parent --yes resets a child to its parent\'s current state')
        const target = await find(checkName(a))
        // it discards data from the owner's view, as a delete does: asked for the same way, saying what is kept and for how long
        if (!opts['yes']) { out.line(`resetting ${target.metadata.namespace}/${a}${where} puts it back to the current state of its parent${target.spec?.parent ? ` ${target.spec.parent}` : ''} and discards what was written to ${a} itself: what it holds now is kept in storage for the platform's delete hold (7 days unless the platform sets another), then removed: add --yes`); return 1 }
        const request = new Date((deps.now ?? Date.now)()).toISOString()
        await patch(target, { spec: { requests: { reset: request } } })
        if (!wait) { out.line(`${target.metadata.namespace}/${target.metadata.name}${where}: reset asked; peat show ${a} follows it`); return 0 }
        const x = await waitFor(k, target.metadata.namespace, target.metadata.name, (y) => y.status?.answered?.reset === request, { ...w, timeoutS: Math.max(w.timeoutS, 1800), what: 'reset' })
        const result = x.status?.repoint ?? {}
        out.line(`${target.metadata.namespace}/${target.metadata.name}${where}: ${result.state === 'done' ? `reset from its parent ${result.source}` : `reset refused: ${result.message ?? x.status?.message ?? ''}`}`)
        return result.state === 'done' ? 0 : 1
      }
      case 'stop': {
        const o = await find(checkName(a))
        const request = new Date((deps.now ?? Date.now)()).toISOString()
        await patch(o, { spec: { requests: { stop: request } } })
        // answered and asleep: a status written again from the record marks the requests it finds answered, whatever the compute is doing
        // (or answered with a fresh compute a connection woke once the stop had ended: the stop's own word for it)
        const woke = (x: any) => x.status?.message === 'stopped, then woken again by a connection'
        const x = wait ? await waitFor(k, o.metadata.namespace, o.metadata.name, (y) => y.status?.answered?.stop === request && (y.status?.awake === false || woke(y)), { ...w, what: 'asleep' }) : null
        out.line(`${o.metadata.namespace}/${o.metadata.name}: ${x && woke(x) ? 'stopped, then woken again by a connection' : 'asleep; the next connection wakes it'}`)
        return 0
      }
      case 'rollover': {
        const o = await find(checkName(a))
        if (o.status?.record?.throwaway) throw new Refused(`${o.metadata.name} is a throwaway database: it is not rolled warm. Put it to sleep (peat stop ${o.metadata.name}) and it wakes on what is new`)
        // a database with unlogged tables that hold rows is rolled only with --unlogged: their rows are in no log and come up empty (the control layer says so when it does not go ahead)
        const request = `${new Date((deps.now ?? Date.now)()).toISOString()}${opts['unlogged'] ? UNLOGGED_WORD : ''}`
        await patch(o, { spec: { requests: { rollover: request } } })
        out.line(`${o.metadata.namespace}/${o.metadata.name}: asked for a rollover`)
        if (!wait) return 0
        // answered once it starts; then read until it ends (done, put back or put off), what it says on the way
        const until = Date.now() + w.timeoutS * 1000
        let last = ''
        for (;;) {
          const r = await k.request('GET', dbPath(o.metadata.namespace, o.metadata.name))
          const x = r.status === 200 ? r.json : null
          const ro = x?.status?.rollover
          const mine = x?.status?.answered?.rollover === request
          const msg = ro?.message ?? ''
          if (msg && msg !== last && (mine || ro?.phase === 'waiting' || ro?.phase === 'stopped')) { out.line(`  ${msg}`); last = msg }
          if (mine && ro?.phase === 'done') { out.line(`${o.metadata.namespace}/${o.metadata.name}: rolled over${ro.gapMs !== undefined ? `; writes waited about ${Math.round(ro.gapMs / 100) / 10} s` : ''}${ro.sessionsCut !== undefined ? `; ${ro.sessionsCut} session(s) were open` : ''}`); return 0 }
          if (mine && (ro?.phase === 'failed' || ro?.phase === 'waiting')) throw new Refused(`${o.metadata.name}: the rollover did not happen: ${ro.message}${/was stopped|asked to stop/.test(String(ro.message)) ? '' : '; the compute it has serves as before'}`)
          if (Date.now() > until) throw new Refused(`${o.metadata.name}: no rollover in ${w.timeoutS} s${msg ? `: ${msg}` : ''}`)
          await new Promise((res) => setTimeout(res, w.everyMs))
        }
      }
      case 'resize': {
        const o = await find(checkName(a))
        const size = (v: unknown, what: string): string | undefined => {
          if (v === undefined) return undefined
          if (typeof v !== 'string' || !/^[0-9]+(\.[0-9]+)?(Ki|Mi|Gi|Ti|k|M|G|T)?$/.test(v)) throw new Refused(`${what} is a size, like 4Gi or 512Mi`)
          return v
        }
        const limit = size(opts['memory'], '--memory'), request = size(opts['request'], '--request')
        const min = size(opts['min'], '--min'), max = size(opts['max'], '--max')
        if (min || max) {
          // its size left to its use: both bounds, and no fixed limit beside them
          if (min && /^0+(\.0+)?[A-Za-z]*$/.test(min)) throw new Refused('--min is the least it may use: more than nothing')
          if (!min || !max || limit) throw new Refused('peat resize <db> --min <size> --max <size> [--request <size>] leaves its size to its use; --memory sets a fixed one')
          await patch(o, { spec: { autoscale: { min, max }, ...(request ? { memory: { request } } : {}) } })
          out.line(`${o.metadata.namespace}/${o.metadata.name}: its size follows its use, between ${min} and ${max}${o.status?.awake === true ? '' : '; it starts at the least when it next wakes'}`)
          return 0
        }
        if (!limit && !request) throw new Refused('peat resize <db> --memory <size> [--request <size>], or --min <size> --max <size>')
        // a fixed size ends a size left to its use
        const changed = await patch(o, { spec: { memory: { ...(limit ? { limit } : {}), ...(request ? { request } : {}) }, ...(limit ? { autoscale: null } : {}) } })
        const generation = Number(changed?.metadata?.generation ?? 0)
        const id = `${o.metadata.namespace}/${o.metadata.name}`
        if (o.status?.awake !== true) { out.line(`${id}: asleep; it takes the new size when it next starts`); return 0 }
        // awake: done once its compute reports the size, or says why it cannot have it yet
        const bytes = (q: unknown) => { const m = /^([0-9.]+)(Ki|Mi|Gi|Ti|k|M|G|T)?$/.exec(String(q ?? '')); return m ? Number(m[1]) * ({ '': 1, k: 1e3, M: 1e6, G: 1e9, T: 1e12, Ki: 2 ** 10, Mi: 2 ** 20, Gi: 2 ** 30, Ti: 2 ** 40 } as Record<string, number>)[m[2] ?? '']! : NaN }
        const has = (x: any) => (!limit || bytes(x.status?.memory?.limit) === bytes(limit)) && (!request || bytes(x.status?.memory?.request) === bytes(request))
        const stuck = (x: any) => typeof x.status?.resize === 'string' && x.status.resize !== '' && x.status.resize !== 'its new size is being applied'
        // an answer counts once the control layer has judged this change (status.sizedAt), not an earlier one's leftover
        const judged = (y: any) => Number(y.status?.sizedAt ?? -1) >= generation
        const x = wait ? await waitFor(k, o.metadata.namespace, o.metadata.name, (y) => (judged(y) && ((has(y) && !y.status?.resize) || stuck(y))) || y.status?.awake === false, { ...w, what: 'resized' }) : null
        if (!x) out.line(`${id}: asked`)
        else if (stuck(x)) out.line(`${id}: ${x.status.resize}`)
        else if (x.status?.awake === false) out.line(`${id}: asleep; it takes the new size when it next starts`)
        else out.line(`${id}: resized without a restart: it may use ${x.status.memory.limit} and asks for ${x.status.memory.request}`)
        return 0
      }
      case 'close': case 'open': {
        const o = await find(checkName(a))
        await patch(o, { spec: { closed: verb === 'close' } })
        if (wait) await waitFor(k, o.metadata.namespace, o.metadata.name, (x) => (verb === 'close' ? x.status?.phase === 'Closed' : x.status?.phase === 'Ready'), { ...w, what: verb === 'close' ? 'closed' : 'open' })
        out.line(`${o.metadata.namespace}/${o.metadata.name}${where}: ${verb === 'close' ? 'closed: every connection is refused until it is opened' : 'open'}`)
        return 0
      }
      case 'move': {
        const o = await find(checkName(a))
        const at = new Date((deps.now ?? Date.now)()).toISOString()
        const moveDone = (x: any) => ['done', 'failed', 'refused', 'back'].includes(String(x.status?.move?.state))
        const said = (x: any) => { const mv = x.status?.move ?? {}; return `${o.metadata.namespace}/${o.metadata.name}${where}: ${mv.state ?? 'asked'}: ${mv.message ?? x.status?.message ?? ''}` }
        const follow = async (asked: (x: any) => boolean, what: string) => {
          if (!wait) { out.line(`${o.metadata.namespace}/${o.metadata.name}${where}: ${what} asked; peat show ${a} follows it`); return 0 }
          const x = await waitFor(k, o.metadata.namespace, o.metadata.name, (y) => asked(y) && moveDone(y), { ...w, timeoutS: Math.max(w.timeoutS, 1800), what: `${what} finished` })
          out.line(said(x))
          return ['done', 'back'].includes(String(x.status?.move?.state)) ? 0 : 1
        }
        if (opts['back']) {
          // a move under way runs to its end first: the way back is taken up then (or refused, if the move left nothing to go back from)
          const under = o.status?.move ?? {}
          if (under.state && !moveDone(o) && under.state !== 'going-back') out.line(`${o.metadata.namespace}/${o.metadata.name}${where}: a ${under.rehearsal ? 'rehearsal of the move' : 'move'} to Postgres ${under.to ?? '?'} is under way (${under.state}): the way back is taken up when it ends${wait ? '; waiting for it' : ''}`)
          await patch(o, { spec: { requests: { moveBack: at } } })
          // a refusal is answered at once, whatever the move's state (a move under way, one done): its reason printed, not the move's
          const refusedNow = (y: any) => y.status?.answered?.moveBack === at && String(y.status?.move?.backRefused ?? '').startsWith(`${at}: `)
          if (!wait) return await follow(() => true, 'the way back')
          const x = await waitFor(k, o.metadata.namespace, o.metadata.name, (y) => refusedNow(y) || (y.status?.answered?.moveBack === at && y.status?.phase !== 'Moving' && moveDone(y)), { ...w, timeoutS: Math.max(w.timeoutS, 1800), what: 'the way back finished' })
          if (refusedNow(x)) { out.line(`${o.metadata.namespace}/${o.metadata.name}${where}: the way back was refused: ${String(x.status.move.backRefused).slice(at.length + 2)}`); return 1 }
          out.line(said(x))
          return x.status?.move?.state === 'back' ? 0 : 1
        }
        if (opts['retry']) {
          await patch(o, { spec: { requests: { retryMove: at } } })
          return await follow((y) => y.status?.move?.request === at, 'a retry of the move')
        }
        const pg = parsePg(typeof opts['pg'] === 'string' ? opts['pg'] : undefined)
        if (opts['rehearse']) {
          const request = `${pg}@${at}`
          await patch(o, { spec: { requests: { rehearseMove: request } } })
          return await follow((y) => y.status?.move?.request === request, `a rehearsal of the move to Postgres ${pg}`)
        }
        if (Number(o.status?.pgVersion ?? 0) >= pg) throw new Refused(`${a} runs Postgres ${o.status?.pgVersion}: a move goes to a newer version`)
        const verify = opts['verify'] === undefined ? undefined : String(opts['verify'])
        if (verify !== undefined && verify !== 'counts' && verify !== 'full') throw new Refused(`--verify is counts (every table's row count, the default) or full (every row), not ${JSON.stringify(verify)}`)
        // the spec already names the version (a move that went back, or failed): raising it again changes nothing, so the move is asked
        // again as a retry, which a person would ask with --retry; one under way is followed
        if (Number(o.spec?.pgVersion ?? 0) === pg) {
          const mv = o.status?.move ?? {}
          if (mv.state && !moveDone(o) && !mv.rehearsal) return await follow((y) => y.status?.move?.to === pg && !y.status?.move?.rehearsal, `the move to Postgres ${pg}, under way`)
          await patch(o, { spec: { ...(verify ? { moveVerify: verify } : {}), requests: { retryMove: at } } })
          return await follow((y) => y.status?.move?.request === at, `the move to Postgres ${pg} again (a retry: the spec names it already)`)
        }
        await patch(o, { spec: { pgVersion: pg, ...(verify ? { moveVerify: verify } : {}) } })
        return await follow((y) => y.status?.move?.to === pg && !y.status?.move?.rehearsal, `the move to Postgres ${pg}`)
      }
      case 'delete': {
        const o = await find(checkName(a, 'the database', true))
        // a throwaway database's data is not held, and this command says which it is before the only word that can stop it: both marks, as the platform asks
        const atOnce = o.spec?.throwaway === true && o.status?.record?.throwaway === true
        if (!opts['yes']) { out.line(`deleting ${o.metadata.namespace}/${a}${where} removes its compute now and ${atOnce ? 'its data with it, for good (a throwaway database)' : "its data after the platform's hold"}: add --yes`); return 1 }
        ok(await k.request('DELETE', dbPath(o.metadata.namespace, a!)), `delete ${a}`, [404])
        out.line(`${o.metadata.namespace}/${a}${where}: deleted (${atOnce ? 'its compute and its data go now, for good: a throwaway database' : "its compute goes now, its data after the platform's hold"})`)
        return 0
      }
      case 'url': {
        const o = await find(checkName(a))
        const secret = o.status?.loginSecret
        if (!secret) throw new Refused(`${a} has no login yet: ${o.status?.message ?? 'it is being made'}`)
        const s = ok(await k.request('GET', `/api/v1/namespaces/${o.metadata.namespace}/secrets/${secret}`), `read ${secret}`).json
        const field = opts['pooled'] ? 'pooledUrl' : 'url'
        const url = Buffer.from(String(s.data?.[field] ?? ''), 'base64').toString()
        if (!url && opts['pooled']) throw new Refused(`${a}'s login has no pooled address: the platform offers none (gateways.pooler.enabled is false, or its certificates come from an issuer and keys.caSecret does not give the issuer's certificate), or the login is not yet updated`)
        out.line(url)
        return 0
      }
      case 'ca': {
        // the ConfigMap a database's status names, in its namespace; with no database, the platform's name for it in this namespace
        const o = a ? await find(checkName(a)) : null
        const inNs = o?.metadata.namespace ?? here, name = o?.status?.caConfigMap ?? 'peat-ca'
        if (o && !o.status?.caConfigMap) throw new Refused(`${a}'s status names no authority's certificate: it is being made, the platform publishes none (an issuer named without keys.caSecret), or a ConfigMap peat-ca not of its making is there, holding another certificate${o.status?.message ? `. Its status says: ${o.status.message}` : ''}`)
        const r = await k.request('GET', `/api/v1/namespaces/${inNs}/configmaps/${name}`)
        if (r.status === 404) throw new Refused(`no authority's certificate ${name} in ${inNs}: it is published in each namespace that holds a database`)
        out.line(String(ok(r, `read ${name}`).json.data?.['ca.crt'] ?? '').trimEnd())
        return 0
      }
      case 'status': {
        const items = ok(await k.request('GET', `/apis/${API_VERSION}/platforms`), 'read the platform').json.items as any[]
        if (!items.length) { out.line('no Platform in this cluster'); return 1 }
        for (const p of items) {
          const s = p.status ?? {}
          out.line(`${p.metadata.name}: ${s.phase ?? 'not read yet'}, release ${p.spec?.release}${s.release && s.release !== p.spec?.release ? ` (running ${s.release})` : ''}; survives ${s.survives ?? '?'}`)
          if (s.message) out.line(`  ${s.message}`)
          // every database, replica and branch takes a gateway port of its own: said long before there are too many for the platform, and before there is no port left
          const ports = s.routePorts as { used: number; total: number } | undefined
          if (ports) {
            out.line(`  gateway ports: ${ports.used} of ${ports.total} taken (one for each database, replica and branch; a platform is supported with ${DATABASES_SUPPORTED} of them)`)
            if (ports.used > DATABASES_SHOULD_WORK) out.line(`  more than ${DATABASES_SHOULD_WORK}: the operator can stop at this size; delete what is not used`)
            else if (ports.used > DATABASES_SUPPORTED) out.line(`  more than a platform is supported with: see guide/monitoring.md, "How many databases"`)
            else if (ports.used >= DATABASES_WARNED) out.line(`  near what a platform is supported with`)
            if (ports.used >= ports.total * ROUTE_PORTS_LOW) out.line(`  the ports are running out: ${ports.total - ports.used} left, and with none no database can be made`)
          }
          // a status the operator no longer writes is the last it wrote: a pass that ends moves this time within a minute
          const quiet = Date.now() - Date.parse(String(s.checkedAt ?? ''))
          if (Number.isFinite(quiet) && quiet > STALE_STATUS_MS) out.line(`  last checked ${s.checkedAt} (${Math.round(quiet / 60_000)} min ago): no pass of the operator has ended since: it is not running, cannot reach the cluster, or its passes keep failing (its log says which), so what is said here is what it last wrote`)
          for (const x of (s.pieces ?? []) as any[]) out.line(`  ${x.kind} ${x.namespace}/${x.name}: ${x.ready ? 'ready' : 'not ready'}, ${x.release}${x.message ? ` (${x.message})` : ''}`)
          if (s.upgrade?.halted) out.line(`  halted at ${s.upgrade.halted.step}: ${s.upgrade.halted.reason} (peat retry goes on; setting the earlier release back takes back what moved)`)
        }
        return 0
      }
      case 'retry': {
        const items = ok(await k.request('GET', `/apis/${API_VERSION}/platforms`), 'read the platform').json.items as any[]
        if (!items.length) { out.line('no Platform in this cluster'); return 1 }
        // the one Platform, or the one named: never the first of several
        const p = a ? items.find((x) => x.metadata.name === a) : items.length === 1 ? items[0] : null
        if (!p) throw new Refused(a ? `no Platform ${a}` : `more than one Platform (${items.map((x) => x.metadata.name).sort().join(', ')}): name one`)
        const request = new Date((deps.now ?? Date.now)()).toISOString()
        ok(await k.request('PATCH', `/apis/${API_VERSION}/platforms/${p.metadata.name}`, { spec: { requests: { retry: request } } }, 'application/merge-patch+json'), 'ask for a retry')
        out.line(`${p.metadata.name}${where}: a retry asked (${request})`)
        return 0
      }
      default: return usage()
    }
  } catch (e) {
    out.line(e instanceof Refused ? `peat: ${e.message}` : `peat${where}: ${e}`)
    return 1
  }
}

/** `peat help`: the commands and options, as the header of this file gives them. */
const HELP = [
  'peat: a platform\'s databases, through your own Kubernetes login',
  '  peat list [-n <namespace> | -A]', '  peat show <db>', '  peat make <db> [--pg 18|19] [--throwaway]', '  peat branch <from> <db> [--throwaway]', '  peat restore <from> <db> --at <time | log position>', '  peat restore <db> --in-place --at <time | log position> [--keep-as <name>] --yes', '  peat restore <db> --in-place --from <kept copy> [--at <time | log position>] --yes', '  peat reset <db> --parent --yes',
  '  peat replica <of> <db>', '  peat stop <db>', '  peat rollover <db> [--unlogged]', '  peat resize <db> --memory <size> [--request <size>] | --min <size> --max <size>', '  peat close <db> | peat open <db>', '  peat move <db> --pg 19 [--rehearse | --verify full] | --retry | --back', '  peat delete <db> --yes', '  peat url <db>', '  peat ca [<db>]', '  peat status', '  peat retry [<platform>]',
  'options: -n/--namespace (default: the kubeconfig context\'s), -A (look a database up in every namespace), --kubeconfig, --context, --no-wait, --timeout <seconds>',
]

if (import.meta.main) process.exit(await run(process.argv.slice(2)))
