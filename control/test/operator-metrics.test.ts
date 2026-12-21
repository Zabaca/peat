import { join } from 'node:path'
import { readFileSync } from 'node:fs'
import { expect, test } from 'bun:test'
import { PHASES, metricsText } from '../src/operator/metrics'
import { platformStatus } from '../src/api/v1alpha1'

test('the pod that acts says which phase the Platform is in, one series a phase', () => {
  const text = metricsText({ leading: true, passes: 3, failures: 1, phase: 'Halted' })
  expect(text).toContain('peat_operator_leading 1\npeat_operator_passes_total 3\npeat_operator_pass_failures_total 1\n')
  expect(text).toContain('peat_platform_phase{phase="Halted"} 1\n')
  expect(text.match(/peat_platform_phase\{phase="[A-Za-z]+"\} 0\n/g)).toHaveLength(PHASES.length - 1)
})

test('a pod that does not act, or has read no Platform, says no phase', () => {
  expect(metricsText({ leading: false, passes: 0, failures: 0, phase: 'Ready' })).not.toContain('peat_platform_phase')
  expect(metricsText({ leading: true, passes: 1, failures: 0, phase: '' })).not.toContain('peat_platform_phase')
  expect(metricsText({ leading: true, passes: 1, failures: 0, phase: 'none' })).not.toContain('="none"')
})

test('the phases are the ones the Platform kind names', () => {
  expect([...PHASES] as string[]).toEqual(platformStatus.properties!.phase!.enum as string[])
})

// ---- the monitoring examples: what a user applies and imports must at least be well formed, and read numbers that exist
const example = (f: string) => readFileSync(join(import.meta.dir, '../examples/monitoring', f), 'utf8')
const docs = (f: string) => example(f).split(/^---$/m).map((d) => Bun.YAML.parse(d) as any).filter(Boolean)

test('the monitors name each piece by its pod label and its metrics port', () => {
  const monitors = docs('podmonitors.yaml')
  expect(monitors.map((m) => `${m.metadata.namespace}/${m.metadata.name}`)).toEqual(['peat/peat-storage', 'peat/peat-control', 'peat-gateway/peat-gateway', 'peat-system/peat-operator'])
  for (const m of monitors) expect(m.kind).toBe('PodMonitor')
  expect(monitors[0].spec.podMetricsEndpoints.map((e: any) => e.portNumber)).toEqual([9898, 7676, 1234])
})

test('every alert has an expression, a severity and words for a person; the platform ones read the phase the operator serves', () => {
  const [rule] = docs('alerts.yaml')
  const alerts = rule.spec.groups.flatMap((g: any) => g.rules)
  expect(alerts.length).toBeGreaterThan(15)
  for (const a of alerts) {
    expect(a.expr.length).toBeGreaterThan(10)
    expect(['warning', 'critical']).toContain(a.labels.severity)
    expect(a.annotations.summary.startsWith('Peat: ')).toBe(true)
    expect(a.annotations.description.length).toBeGreaterThan(40)
  }
  const phases = alerts.flatMap((a: any) => [...a.expr.matchAll(/peat_platform_phase\{phase="(\w+)"\}/g)].map((m: any) => m[1]))
  expect(phases.sort()).toEqual(['Failed', 'Halted'])
  for (const p of phases) expect(PHASES as readonly string[]).toContain(p)
})

test('the alert for data files that do not reach the bucket reads the pageserver\'s own counters of bytes begun and bytes finished', () => {
  const [rule] = docs('alerts.yaml')
  const alert = rule.spec.groups.flatMap((g: any) => g.rules).find((a: any) => a.alert === 'PeatLayersNotReachingBucket')
  expect(alert.expr).toContain('pageserver_remote_timeline_client_bytes_started{file_kind="layer",op_kind="upload"}')
  expect(alert.expr).toContain('pageserver_remote_timeline_client_bytes_finished{file_kind="layer",op_kind="upload"}')
  expect(alert.for).toBe('30m')
  // the counters are in the pageserver's source under these names
  const metrics = readFileSync(join(import.meta.dir, '../../pageserver/src/metrics.rs'), 'utf8')
  expect(metrics).toContain('"pageserver_remote_timeline_client_bytes_started"')
  expect(metrics).toContain('"pageserver_remote_timeline_client_bytes_finished"')
})

test('the dashboard is one Grafana dashboard whose every panel has a query and a note', () => {
  const d = JSON.parse(example('dashboard.json'))
  const panels = d.panels.filter((p: any) => p.type !== 'row')
  expect(panels.length).toBeGreaterThan(15)
  for (const p of panels) {
    expect(p.targets.length).toBeGreaterThan(0)
    expect(p.description.length).toBeGreaterThan(20)
    expect(p.datasource.uid).toBe('${datasource}')
  }
})
