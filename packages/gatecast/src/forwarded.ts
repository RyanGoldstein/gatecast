/**
 * Telling a backend where a request came from — both spellings.
 *
 * # The two standards
 *
 * `X-Forwarded-For` / `-Proto` / `-Host` are the de-facto originals: widely
 * understood, never specified, and three headers that can disagree with each
 * other because nothing binds them together.
 *
 * `Forwarded` (RFC 7239, 2014) is the specified one. It carries the same facts
 * as **one** header whose elements stay associated per hop, which is the point:
 * with the `X-` trio you can tell that *a* hop used https and *a* hop was
 * 192.0.2.1, but not that they were the same hop.
 *
 * # ⚠ Why both, by default
 *
 * Emitting only `Forwarded` would be correct and would break backends that read
 * the `X-` headers — which is most of them, including the APM and Prometheus
 * receivers this proxy sits in front of. Emitting only the `X-` trio leaves the
 * specified header unimplemented a decade after it was published. Both is the
 * honest default; the switch exists so a deployment that knows its backends can
 * narrow it.
 */

import type { IncomingMessage } from 'node:http';

/** Which spellings to emit. */
export type ForwardedMode = 'both' | 'standard' | 'legacy' | 'none';

export const DEFAULT_FORWARDED_MODE: ForwardedMode = 'both';

/**
 * Format one node for RFC 7239.
 *
 * ⚠ IPv6 must be bracketed AND quoted. `for=2001:db8::1` is not merely ugly,
 * it is unparseable — the colons make it an invalid token, so a receiver is
 * entitled to reject the whole header and lose every hop in it, including the
 * ones that were well-formed.
 */
export function forwardedNode(address: string | undefined): string {
  if (address === undefined || address.length === 0) {
    // RFC 7239 §6.3: the obfuscated identifier for "a node we will not name".
    // Better than omitting `for=`, which would silently shorten the chain.
    return 'unknown';
  }

  // Node reports IPv4-mapped IPv6 as `::ffff:10.0.0.1`. Unwrapping keeps the
  // common case readable and matches what the `X-` header has always carried.
  const unmapped = address.startsWith('::ffff:') && address.includes('.')
    ? address.slice('::ffff:'.length)
    : address;

  const isIpv6 = unmapped.includes(':');
  return isIpv6 ? `"[${unmapped}]"` : unmapped;
}

/** Quote a value if RFC 7230 would not accept it as a bare token. */
function quoted(value: string): string {
  // Token characters, per RFC 7230 §3.2.6. Anything else — a colon, a bracket,
  // a space — has to be a quoted-string or the element is malformed.
  return /^[A-Za-z0-9!#$%&'*+\-.^_`|~]+$/.test(value)
    ? value
    : `"${value.replace(/\\/g, '\\\\').replace(/"/g, '\\"')}"`;
}

export interface ForwardedFacts {
  /** The peer this proxy accepted the connection from. */
  clientAddress: string | undefined;
  /** `http` or `https`, as the CLIENT reached this proxy. */
  proto: string;
  /** The `Host` the client asked for, before any rewrite. */
  host: string | undefined;
}

/**
 * Read the facts from the inbound request, before any header rewriting.
 *
 * ⚠ Must be called BEFORE the Host header is changed for the backend. The whole
 * value of `host=` is that it records what the CLIENT asked for; reading it
 * after the rewrite would record what we are about to send, which the backend
 * already knows.
 */
export function forwardedFacts(req: IncomingMessage): ForwardedFacts {
  return {
    clientAddress: req.socket.remoteAddress ?? undefined,
    proto: 'encrypted' in req.socket ? 'https' : 'http',
    host: Array.isArray(req.headers.host) ? req.headers.host[0] : req.headers.host,
  };
}

/**
 * Add this hop's forwarding headers, appending to any chain already present.
 *
 * ⚠ APPENDS rather than replaces, for both spellings. The chain is the record
 * of every proxy a request passed through; overwriting it makes this proxy look
 * like the origin and hides whatever is in front of it — which is exactly what
 * an operator is trying to see when they look at these headers at all.
 *
 * ⚠ It also does NOT strip an inbound chain. That may look like the same
 * argument as the principal header, but it is the opposite case: a principal is
 * an ASSERTION we must not let a caller make, while a forwarding chain is a
 * RECORD whose earlier entries are untrustworthy by nature and known to be. A
 * backend that trusts the far end of an `X-Forwarded-For` has a bug this proxy
 * cannot fix by truncating it — and truncating would break every legitimate
 * multi-proxy deployment to do it.
 */
export function applyForwardedHeaders(
  headers: Record<string, string | string[] | undefined>,
  facts: ForwardedFacts,
  mode: ForwardedMode = DEFAULT_FORWARDED_MODE,
): void {
  if (mode === 'none') return;

  if (mode === 'both' || mode === 'legacy') {
    const address = facts.clientAddress ?? '';
    const existingFor = headers['x-forwarded-for'];
    headers['x-forwarded-for'] = existingFor ? `${String(existingFor)}, ${address}` : address;

    // ⚠ Only if absent. These describe the ORIGINAL client's connection, so a
    // value already present came from a proxy closer to that client and is
    // more accurate than ours.
    if (headers['x-forwarded-proto'] === undefined) {
      headers['x-forwarded-proto'] = facts.proto;
    }
    if (headers['x-forwarded-host'] === undefined && facts.host !== undefined) {
      headers['x-forwarded-host'] = facts.host;
    }
  }

  if (mode === 'both' || mode === 'standard') {
    const element = [
      `for=${forwardedNode(facts.clientAddress)}`,
      `proto=${facts.proto}`,
      ...(facts.host !== undefined ? [`host=${quoted(facts.host)}`] : []),
    ].join(';');

    const existing = headers.forwarded;
    // ⚠ Comma-separated, in order, oldest first — RFC 7239 §4. A receiver
    // reading the LAST element to find the nearest proxy depends on that order.
    headers.forwarded = existing ? `${String(existing)}, ${element}` : element;
  }
}
