// The settings page of the guide (guide/settings.md), written from the object kinds themselves, so the page and `kubectl explain` say
// the same. `bun src/api/reference.ts` writes it; test/reference.test.ts fails when the file is not what this makes.
import { writeFileSync } from 'node:fs'
import { join } from 'node:path'
import type { Schema } from './schema'
import { databaseSpec, platformSpec } from './v1alpha1'

export const REFERENCE_FILE = join(import.meta.dir, '../../../guide/settings.md')

const KIND: Record<string, string> = { string: 'text', integer: 'number', number: 'number', boolean: 'true or false', object: 'group', array: 'list' }
/** Markdown that shows a description as written: its angle brackets are text, not tags. */
const text = (s: string) => s.replace(/</g, '&lt;').replace(/>/g, '&gt;')

function field(name: string, s: Schema, required: boolean, depth: number): string[] {
  const kind = s.enum ? s.enum.map((e) => `\`${e}\``).join(' or ') : s.type === 'array' && s.items?.type ? `list of ${KIND[s.items.type] ?? s.items.type}s` : (KIND[s.type ?? ''] ?? 'any')
  const leaf = !s.properties && !s.items?.properties
  const def = leaf && s.default !== undefined && !(Array.isArray(s.default) && s.default.length === 0) ? ` Default: \`${typeof s.default === 'string' ? s.default : JSON.stringify(s.default)}\`.` : ''
  const lines = [`${'  '.repeat(depth)}- **\`${name}\`** (${kind}${required ? ', required' : ''}): ${text(s.description ?? '')}${def}`]
  const inner = s.properties ? s : s.items?.properties ? s.items : undefined
  for (const [k, v] of Object.entries(inner?.properties ?? {})) lines.push(...field(k, v, (inner?.required ?? []).includes(k), depth + 1))
  return lines
}

function kind(title: string, intro: string, s: Schema): string[] {
  const out = [`## ${title}`, '', intro, '']
  for (const [k, v] of Object.entries(s.properties ?? {})) out.push(...field(k, v, (s.required ?? []).includes(k), 0))
  return [...out, '']
}

export function reference(): string {
  return [
    '# Every setting',
    '',
    'Every field of the two objects Peat reads, with its meaning and its default. This page is written from the same definitions as the',
    'objects themselves, so `kubectl explain platform.spec` and `kubectl explain database.spec` print the same text in your cluster.',
    '',
    'A duration is a number and a unit: `30m`, `12h`, `7d`.',
    '',
    ...kind('Platform', text(platformSpec.description ?? '') + ' Everything goes under `spec`.', platformSpec),
    ...kind('Database', text(databaseSpec.description ?? '') + ' Everything goes under `spec`.', databaseSpec),
  ].join('\n')
}

if (import.meta.main) writeFileSync(REFERENCE_FILE, reference())
