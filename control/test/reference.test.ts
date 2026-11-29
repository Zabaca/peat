import { expect, test } from 'bun:test'
import { readFileSync } from 'node:fs'
import { REFERENCE_FILE, reference } from '../src/api/reference'

test("the guide's settings page is what the object kinds say (bun src/api/reference.ts writes it)", () => {
  expect(readFileSync(REFERENCE_FILE, 'utf8')).toBe(reference())
})

test('every field of both kinds has a description', () => {
  expect(reference()).not.toMatch(/\): $/m)
})
