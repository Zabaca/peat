// The names every piece of the platform shares: its namespaces, the label that marks its machines, the taint the control layer puts on a
// machine it has declared dead, and the API group of its object kinds (also the prefix of its labels and annotations, each defined where it
// is read). One meaning, one place: the Platform kind's defaults are these (a test holds the two together).
//
// Each has a neutral default. An install changes them through its Platform object (the operator passes them to the pieces it runs as
// environment values, read here by `fromEnv`), so a cluster that already uses these namespaces or labels for something else can choose others.
// The pieces' own object names (`storage-controller`, `pageserver-w<id>`, `safekeeper-w<id>`, `peat-control`, `peat-gateway`, `pg-front`)
// are fixed: the control layer, the gateways and the storage find each other by them.

/** The API group of Peat's object kinds (Platform, Database) and the prefix of its labels, annotations and taints. */
export const GROUP = 'peat.zabaca.com'
/** The label the acting control layer pod carries when the control layer runs on named machines (`control.outside`); the Service of the control layer selects by it. */
export const ACTING_LABEL = `${GROUP}/acting`
export const VERSION = 'v1alpha1'

export interface Label { key: string; value: string }
export interface Taint { key: string; value: string; effect: 'NoSchedule' | 'PreferNoSchedule' | 'NoExecute' }
export interface Toleration { key?: string; operator?: 'Equal' | 'Exists'; value?: string; effect?: string; tolerationSeconds?: number }
/**
 * How long a pod of the platform waits when Kubernetes loses sight of its machine (an `unreachable` or `not-ready` taint, which a link that drops makes
 * for every machine behind it) before the cluster removes it. `unlimited`: for as long as the taint lasts, which is right where the pod has nowhere else
 * to run (one machine): the machine's own kubelet never stopped it, and it is the removal that would end every database on it. `short`: the pods that are
 * made again on another machine leave after 5 s, so that a lost machine is replaced at once; the pinned ones keep the 300 s Kubernetes gives every pod.
 */
export type Patience = 'unlimited' | 'short'

export interface Names {
  /** The storage, the control layer and its records, the leases. */
  namespace: string
  /** The databases' computes, their specs and certificates. */
  computeNamespace: string
  /** The gateways and the one front door. */
  gatewayNamespace: string
  /** Each database's name inside the cluster: an ExternalName Service that leads to the front door. */
  dbNamespace: string
  /** The label every platform machine carries: the control layer probes, taints and places pods on these machines and no other. */
  machineLabel: Label
  /** The taint the platform's machines carry, which its pods tolerate (none: the machines are shared with other work). */
  machineTaint: Taint | null
  /** The taint the control layer puts on a platform machine it has declared dead, and takes off when it answers again. */
  deadTaint: Taint
  /** How long a pod waits for a machine that is lost from sight (`Patience`). */
  unreachablePatience: Patience
}

export const DEFAULT_NAMES: Names = {
  namespace: 'peat',
  computeNamespace: 'peat-compute',
  gatewayNamespace: 'peat-gateway',
  dbNamespace: 'peat-db',
  machineLabel: { key: `${GROUP}/machine`, value: 'true' },
  machineTaint: null,
  deadTaint: { key: `${GROUP}/dead`, value: 'true', effect: 'NoSchedule' },
  unreachablePatience: 'short',
}

/** `key=value` as a label; a missing `=` is refused, never guessed. */
export function parseLabel(text: string): Label {
  const at = text.indexOf('=')
  if (at <= 0) throw new Error(`a label is key=value, not ${JSON.stringify(text)}`)
  return { key: text.slice(0, at), value: text.slice(at + 1) }
}

/** `key=value:Effect` as a taint; an empty string is none. */
export function parseTaint(text: string): Taint | null {
  if (text === '') return null
  const m = /^([^=:]+)=([^:]*):(NoSchedule|PreferNoSchedule|NoExecute)$/.exec(text)
  if (!m) throw new Error(`a taint is key=value:Effect, not ${JSON.stringify(text)}`)
  return { key: m[1]!, value: m[2]!, effect: m[3] as Taint['effect'] }
}

export const formatLabel = (l: Label): string => `${l.key}=${l.value}`
export const formatTaint = (t: Taint | null): string => (t ? `${t.key}=${t.value ?? ''}:${t.effect}` : '')

/** The names as a piece's environment gives them (the operator sets these; each one unset is the default). */
export function fromEnv(env: Record<string, string | undefined> = process.env): Names {
  return {
    namespace: env['NAMESPACE'] || DEFAULT_NAMES.namespace,
    computeNamespace: env['COMPUTE_NAMESPACE'] || DEFAULT_NAMES.computeNamespace,
    gatewayNamespace: env['GATEWAY_NAMESPACE'] || DEFAULT_NAMES.gatewayNamespace,
    dbNamespace: env['DB_NAMESPACE'] || DEFAULT_NAMES.dbNamespace,
    machineLabel: env['MACHINE_LABEL'] ? parseLabel(env['MACHINE_LABEL']) : DEFAULT_NAMES.machineLabel,
    machineTaint: env['MACHINE_TAINT'] !== undefined ? parseTaint(env['MACHINE_TAINT']) : DEFAULT_NAMES.machineTaint,
    deadTaint: env['DEAD_TAINT'] ? (parseTaint(env['DEAD_TAINT']) ?? DEFAULT_NAMES.deadTaint) : DEFAULT_NAMES.deadTaint,
    unreachablePatience: parsePatience(env['UNREACHABLE_PATIENCE']),
  }
}

/** `unlimited` or `short`; unset is `short`, any other word is refused, never guessed. */
export function parsePatience(text: string | undefined): Patience {
  if (text === undefined || text === '') return DEFAULT_NAMES.unreachablePatience
  if (text === 'unlimited' || text === 'short') return text
  throw new Error(`the patience for a lost machine is unlimited or short, not ${JSON.stringify(text)}`)
}

/** The environment that gives a piece these names: what the operator puts on every piece it runs. */
export function toEnv(n: Names): { name: string; value: string }[] {
  return [
    { name: 'NAMESPACE', value: n.namespace },
    { name: 'COMPUTE_NAMESPACE', value: n.computeNamespace },
    { name: 'GATEWAY_NAMESPACE', value: n.gatewayNamespace },
    { name: 'DB_NAMESPACE', value: n.dbNamespace },
    { name: 'MACHINE_LABEL', value: formatLabel(n.machineLabel) },
    { name: 'MACHINE_TAINT', value: formatTaint(n.machineTaint) },
    { name: 'DEAD_TAINT', value: formatTaint(n.deadTaint) },
    // written only under unlimited: short is what an unset value reads, and a platform that stays short hands its pieces the environment it always did (no template of it changes)
    ...(n.unreachablePatience === 'unlimited' ? [{ name: 'UNREACHABLE_PATIENCE', value: n.unreachablePatience }] : []),
  ]
}

/** The two NoExecute tolerations of a machine Kubernetes cannot see or that is not ready: for `seconds`, or with none for as long as the taint lasts. */
export const lostMachine = (seconds?: number): Toleration[] => ['node.kubernetes.io/unreachable', 'node.kubernetes.io/not-ready'].map((key) => ({ key, operator: 'Exists', effect: 'NoExecute', ...(seconds === undefined ? {} : { tolerationSeconds: seconds }) }))
/** How long a pod that is made again on another machine waits for a lost one when the patience is short. */
export const LEAVE_AFTER_S = 5
/** What a pod keeps its place for under `unlimited` and carries by nothing else: the two tolerations with no seconds. Nothing under `short`. Every pod placed on the platform's machines or by name outside them carries it. */
export const stayOnLostMachine = (n: Names): Toleration[] => (n.unreachablePatience === 'unlimited' ? lostMachine() : [])
/** What a pod that is made again on another machine carries under `short`: the same two, for 5 s. Nothing under `unlimited` (`stayOnLostMachine` is on it already, and a toleration is not made twice). */
export const leaveLostMachine = (n: Names): Toleration[] => (n.unreachablePatience === 'unlimited' ? [] : lostMachine(LEAVE_AFTER_S))
/** The part of the settings stamp the patience makes: nothing under `short`, so a platform that stays short keeps the stamp it had and no compute is rolled for it. */
export const patienceSettings = (n: Names): Record<string, string> => (n.unreachablePatience === 'unlimited' ? { lostMachine: 'unlimited' } : {})

/** What every pod placed on the platform's machines carries: the label selected, when the machines are tainted the taint tolerated, and under `unlimited` the lost machine tolerated for good. */
export function placement(n: Names): { nodeSelector: Record<string, string>; tolerations: Toleration[] } {
  return {
    nodeSelector: { [n.machineLabel.key]: n.machineLabel.value },
    tolerations: [...(n.machineTaint ? [{ key: n.machineTaint.key, operator: 'Equal' as const, value: n.machineTaint.value, effect: n.machineTaint.effect }] : []), ...stayOnLostMachine(n)],
  }
}
/**
 * Where a compute may run: the platform's placement, and off a lost machine in 5 s under `short` (Kubernetes adds a 300 s toleration of an unreachable or
 * not-ready machine to every pod, which would keep a compute on a dead machine for five minutes before it is replaced), or not at all under `unlimited`.
 */
export const computePlacement = (n: Names): { nodeSelector: Record<string, string>; tolerations: Toleration[] } => {
  const p = placement(n)
  return { nodeSelector: p.nodeSelector, tolerations: [...p.tolerations, ...leaveLostMachine(n)] }
}

/** The control layer's Service, which the storage controller's hook, the safekeepers, the gateways and the computes call. */
/** Each gateway's share of the places for a compute's closing connections (operator/render.ts `closeLimitOf`): the key in the operator's ConfigMap, and where a gateway mounts it. */
export const CLOSE_LIMIT_MOUNT = '/etc/peat-gateway'
export const CLOSE_LIMIT_KEY = 'compute-close-limit'
export const controlUrl = (n: Names): string => `http://peat-control.${n.namespace}.svc:8080`
/** The one front door: a Service in the gateways' namespace that leads to every gateway pod. */
export const frontDoor = (n: Names): string => `pg-front.${n.gatewayNamespace}.svc.cluster.local`
/** The control layer's account, as the API server names it (the admission rules judge its requests). */
export const controlUser = (n: Names): string => `system:serviceaccount:${n.namespace}:peat-control`
