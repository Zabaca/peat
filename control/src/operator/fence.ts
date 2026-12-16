// What stops the operator's writes: the pod told to stop (SIGTERM), and a pod that no longer surely holds its Lease (lease.ts). Reads go on (a pass
// that is told to stop is abandoned at its next write, and what it made is finished by the next pass of whichever pod acts: a pass that stops half
// way is finished by the next, reconcile.ts), so a stopped operator is never one mid-way through a change of its own.
//
// The check is made before a request is sent, and the API server has no token that refuses a write from a pod that lost its Lease, so it narrows the
// window and does not close it: a write sent just before the Lease ran out may land after (its request waits up to 30 s), and so may one sent just
// after a pause between the check and the send (the process stopped, or starved, at that moment). Each is one server-side apply of the one desired
// state, or a delete bound to the object's uid, and the next pass of the pod that acts corrects it.
import type { Kube } from '../kube'

export class Fenced extends Error {}
export const term = { stopping: false }

/** Throws, naming why, when this pod may not write now. */
export function fence(held: () => boolean, stopping: () => boolean = () => term.stopping): void {
  if (stopping()) throw new Fenced('the operator was told to stop: this pass writes nothing more')
  if (!held()) throw new Fenced("the operator's lease was not renewed in time: another pod may act now, so this pass writes nothing more")
}

/** The same API client with every request that is not a GET fenced. */
export function fenced(kube: Kube, check: () => void): Kube {
  return { ...kube, request: async (method, path, body, contentType) => { if (method !== 'GET') check(); return kube.request(method, path, body, contentType) } }
}

/**
 * On SIGTERM or SIGINT the pod starts no new pass and writes nothing more; the pass in hand is given `waitMs` to end (it ends at its next write: the
 * fence throws, and a pass that was only reading finishes); then the Lease is given up (within `releaseMs`) so that the next pod acts at once, and the
 * process exits. `wake` ends the wait between passes. `proc`, `exit` and the times are the process's own but for a test.
 */
export function stopOnTerm(o: { inFlight: () => Promise<unknown> | undefined; wake: () => void; release: () => Promise<unknown>; proc?: { once(sig: 'SIGTERM' | 'SIGINT', f: () => void): unknown }; exit?: (code: number) => void; waitMs?: number; releaseMs?: number; log?: (s: string) => void }): void {
  const { proc = process, exit = (c: number) => process.exit(c), waitMs = 8000, releaseMs = 3000, log = console.log } = o
  const stop = (sig: string) => () => {
    if (term.stopping) return
    term.stopping = true
    log(`${sig}: no new pass and no more writes; ending`)
    o.wake()
    void (async () => {
      const timer = (ms: number) => new Promise((res) => setTimeout(res, ms))
      await Promise.race([Promise.resolve(o.inFlight()).catch(() => undefined), timer(waitMs)])
      await Promise.race([o.release().catch(() => false), timer(releaseMs)])
      exit(0)
    })()
  }
  proc.once('SIGTERM', stop('SIGTERM'))
  proc.once('SIGINT', stop('SIGINT'))
}
