import { readFileSync } from 'node:fs'
import { join } from 'node:path'

// The control layer's program as the tests that read its text see it: the files of src/control/ in the order the program reads, then
// src/control.ts, which answers the calls and starts the loops.
const src = (p: string) => readFileSync(join(import.meta.dir, '../src', p), 'utf8')
export const CONTROL_FILES = [...['config', 'cluster', 'db-records', 'compute', 'database', 'watch', 'store', 'wal-trim', 'safekeepers', 'leader', 'calls', 'move-run', 'repoint-run', 'databases-run', 'gateway-view', 'hooks', 'lfc', 'rollover', 'lookup', 'pooling', 'records-copy', 'retire'].map((f) => `control/${f}.ts`), 'control.ts']
/** The program's text as one, each declaration as it reads inside its file (the `export` that lets another of its files use it left out). */
export const controlSource = (): string => CONTROL_FILES.map(src).join('\n').replace(/^export (?=(?:async function|function|const|let|class|interface|type) )/gm, '')
/** What the program's files import from a shared module of the folder, by the path it has from src/ (`./names`), each name once. */
export const controlImports = (spec: string): string[] => {
  const names = new Set<string>()
  for (const f of CONTROL_FILES) for (const m of src(f).matchAll(/^import \{ (.*) \} from '([^']+)'/gm)) if (m[2]!.replace(/^\.\.\//, './') === spec && !(f === 'control.ts' && m[2]!.startsWith('./control/'))) for (const n of m[1]!.split(', ')) names.add(n.replace(/^type /, ''))
  return [...names]
}
