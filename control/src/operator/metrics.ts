// The operator's own numbers, as its /metrics serves them (Prometheus's text format). Pure, so a test reads them.

/** The Platform's phases, each a series of its own (1 for the one it is in), so a rule can name one: `peat_platform_phase{phase="Halted"} == 1`. */
export const PHASES = ['Installing', 'Ready', 'Upgrading', 'Paused', 'Halted', 'Stopping', 'Stopped', 'Starting', 'Suspended', 'Failed'] as const
export const metricsText = (m: { leading: boolean; passes: number; failures: number; phase: string }): string =>
  `peat_operator_leading ${m.leading ? 1 : 0}\npeat_operator_passes_total ${m.passes}\npeat_operator_pass_failures_total ${m.failures}\n`
  // only the pod that holds the lease has read the Platform; the other says nothing, so a sum over pods is the platform's
  + (m.leading && m.phase ? PHASES.map((p) => `peat_platform_phase{phase="${p}"} ${p === m.phase ? 1 : 0}\n`).join('') : '')
