/**
 * Runtime reconfiguration — changing a running proxy without a restart.
 *
 * # ⚠ What this is for, and what it must never become
 *
 * The case it exists for is an operator watching something go wrong who cannot
 * wait for a release: a backend failing over QUIC, a route that has to come out
 * of service, an engine combination that needs measuring under load without
 * discarding the warm state a restart would take with it.
 *
 * The case it must never become is a second source of truth. Every override
 * here is **ephemeral** — held in memory, gone on restart. The manifest stays
 * authoritative, and the worst outcome of a mistake is a pod that heals itself
 * when it next rolls. A change that survived a restart would be configuration
 * with no review, no history and no diff.
 *
 * # ⚠ Why it is not gated on the environment name
 *
 * The obvious guard is `if (env !== 'prod')`. It is the wrong one: an
 * environment name is a label, not a boundary, and the day a prod use case
 * appears the answer should not be a code change. This is gated on REACHABILITY
 * — it is served only on a surface that hosts the `config` endpoint, which is
 * absent from every default list and from `BACKEND_ENDPOINTS`, so a deployment
 * has to put it somewhere on purpose. Anyone who can reach it can change how
 * every request is served; that is a statement about the network, and the
 * network is where it should be enforced.
 *
 * # What can be changed
 *
 * Only settings that are safe to change mid-flight and mean the same thing on
 * every pod. Backends, auth and TLS are deliberately ABSENT: changing where
 * traffic goes, or who may send it, is the kind of decision that should leave a
 * trace in a repository.
 */

import type { UpstreamAltSvc } from './alt-svc.js';

/** One change, as asked for. */
export interface ReconfigureRequest {
  /** Stop upgrading these backends to HTTP/3, now. */
  http3OptOut?: readonly string[];
  /** Allow HTTP/3 again. They must re-advertise before anything changes. */
  http3Allow?: readonly string[];
}

/** What changed, and what is in force now. */
export interface ReconfigureResult {
  applied: readonly string[];
  /** Overrides currently in effect, so a reader can see the drift they caused. */
  overrides: Readonly<Record<string, readonly string[]>>;
}

export interface ReconfigureTarget {
  upstreamAltSvc?: UpstreamAltSvc;
  /**
   * The native forwarder's OWN discovery state, when one is running. ⚠ Two
   * forwarders, two states: an override applied to only the JavaScript one
   * would leave native routes upgrading a backend the operator just opted out.
   */
  nativeForwarder?: { optOut(backend: string): void; allow(backend: string): void };
  /** Names the proxy is willing to act on — anything else is refused. */
  knownBackends: readonly string[];
  log?: (message: string) => void;
}

/**
 * The set of overrides applied since startup.
 *
 * ⚠ Tracked separately from the thing it changed. `UpstreamAltSvc` knows a
 * backend is opted out; it does not know whether that came from configuration
 * or from somebody typing at 3am, and only one of those is drift worth
 * reporting.
 */
export class Overrides {
  private readonly optedOut = new Set<string>();

  record(backend: string): void {
    this.optedOut.add(backend);
  }

  clear(backend: string): void {
    this.optedOut.delete(backend);
  }

  snapshot(): Readonly<Record<string, readonly string[]>> {
    return { http3OptOut: [...this.optedOut].sort() };
  }
}

/**
 * Apply a change.
 *
 * ⚠ Unknown backend names are REFUSED rather than ignored. A typo that silently
 * did nothing is the worst possible outcome here: the operator believes the
 * backend is out of service, watches the graph, and sees it keep failing.
 */
export function reconfigure(
  request: ReconfigureRequest,
  target: ReconfigureTarget,
  overrides: Overrides,
): ReconfigureResult | { error: string } {
  // ⚠ Validated, not trusted: the body is whatever an operator typed. A string
  // where a list belongs used to be SPREAD into characters (each one an
  // "unknown backend"), and a `null` body threw — a 500 for a typo.
  if (typeof request !== 'object' || request === null || Array.isArray(request)) {
    return { error: 'body must be a JSON object' };
  }
  for (const [key, value] of [['http3OptOut', request.http3OptOut], ['http3Allow', request.http3Allow]] as const) {
    if (value !== undefined && (!Array.isArray(value) || value.some((v) => typeof v !== 'string'))) {
      return { error: `${key} must be an array of backend names` };
    }
  }
  const known = new Set(target.knownBackends);
  const unknown = [...(request.http3OptOut ?? []), ...(request.http3Allow ?? [])]
    .filter((name) => !known.has(name));
  if (unknown.length > 0) {
    return { error: `unknown backend(s): ${unknown.join(', ')}` };
  }

  const applied: string[] = [];
  for (const backend of request.http3OptOut ?? []) {
    target.upstreamAltSvc?.optOut(backend);
    target.nativeForwarder?.optOut(backend);
    overrides.record(backend);
    applied.push(`http3OptOut:${backend}`);
    // ⚠ Logged at WARN, not info. The running proxy now differs from its
    // manifest, and the line explaining why is the only record that exists.
    target.log?.(`reconfigure: ${backend} opted OUT of HTTP/3 upstream (override, lost on restart)`);
  }
  for (const backend of request.http3Allow ?? []) {
    target.upstreamAltSvc?.allow(backend);
    target.nativeForwarder?.allow(backend);
    overrides.clear(backend);
    applied.push(`http3Allow:${backend}`);
    target.log?.(`reconfigure: ${backend} allowed to use HTTP/3 upstream again (override cleared)`);
  }

  return { applied, overrides: overrides.snapshot() };
}
