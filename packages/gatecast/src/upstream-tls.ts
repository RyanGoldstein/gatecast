/**
 * How the proxy presents itself to a backend over TLS.
 *
 * # Two different things people mean by "forward the client certificate"
 *
 *  1. **The proxy authenticates as ITSELF** — it holds its own certificate and
 *     key, and the backend verifies the proxy. This is mTLS between two
 *     services and says nothing about who the original caller was.
 *  2. **The backend learns about the CALLER's certificate** — the proxy
 *     terminated the caller's TLS, so the certificate cannot be replayed
 *     upstream; what can be sent is what the proxy VERIFIED about it.
 *
 * They are independent and often both wanted. They are configured separately
 * here because conflating them produces the worst outcome: a backend that
 * believes it is seeing the caller's certificate when it is seeing the proxy's.
 *
 * # ⚠ Why the caller's certificate is not re-presented
 *
 * It cannot be. A client certificate proves possession of a PRIVATE KEY during
 * a handshake with a specific peer. The proxy does not have that key, so it
 * cannot prove anything on the caller's behalf — it can only assert what it
 * checked. Any design that appears to "pass the certificate through" is really
 * asserting an identity over a channel the backend must already trust, which is
 * what {@link ForwardedClientCert} does explicitly.
 */

import type { SecureContextOptions } from 'node:tls';

import { readPem } from './tls.js';

/** A certificate the proxy presents to backends. */
export interface UpstreamClientCert {
  /** PEM certificate chain, or a path to one. */
  cert: string;
  /** PEM private key, or a path to one. */
  key: string;
  /**
   * CAs the proxy will accept from BACKENDS.
   *
   * ⚠ Separate from the inbound `clientCa`. That one says who may issue
   * certificates to callers; this says who may issue them to upstreams. They
   * are usually different issuers, and using one for both is how a private
   * mesh CA ends up trusted for public traffic.
   */
  ca?: string | string[];
}

/** What the backend is told about the caller's certificate. */
export interface ForwardedClientCert {
  /**
   * Header carrying the caller's certificate subject.
   *
   * ⚠ Meaningful ONLY because the proxy verified the chain — `socket.authorized`
   * — before setting it. It is an assertion by the proxy, not evidence from the
   * caller, so a backend must trust this hop or ignore the header. The proxy
   * strips any inbound value first, exactly as it does for the principal.
   */
  subjectHeader?: string;
  /** Header carrying the issuer. */
  issuerHeader?: string;
  /** Header carrying the SHA-256 fingerprint — the stable identifier. */
  fingerprintHeader?: string;
}

/** Everything about talking to a backend over TLS. */
export interface UpstreamTlsOptions {
  clientCert?: UpstreamClientCert;
  forward?: ForwardedClientCert;
}

/**
 * TLS options for an outgoing request, or `undefined` when there is nothing to
 * add.
 */
export function upstreamSecureContext(
  options: UpstreamTlsOptions | undefined,
): SecureContextOptions | undefined {
  const clientCert = options?.clientCert;
  if (clientCert === undefined) return undefined;
  return {
    cert: readPem(clientCert.cert),
    key: readPem(clientCert.key),
    ca: clientCert.ca
      ? (Array.isArray(clientCert.ca) ? clientCert.ca : [clientCert.ca]).map(readPem)
      : undefined,
  };
}

/** What the proxy verified about a caller's certificate. */
export interface VerifiedClientCert {
  subject: string;
  issuer: string;
  fingerprint: string;
}

/**
 * Strip any inbound values, then assert what the proxy verified.
 *
 * ⚠ ALWAYS strips, including when there is no certificate. Same argument as the
 * principal header: the unauthenticated request is the dangerous one, because
 * there is no verified value to overwrite a forged one.
 */
export function applyForwardedClientCert(
  headers: Record<string, string | string[] | undefined>,
  verified: VerifiedClientCert | undefined,
  forward: ForwardedClientCert | undefined,
): void {
  if (forward === undefined) return;

  const fields: Array<[string | undefined, string | undefined]> = [
    [forward.subjectHeader, verified?.subject],
    [forward.issuerHeader, verified?.issuer],
    [forward.fingerprintHeader, verified?.fingerprint],
  ];

  for (const [name, value] of fields) {
    if (name === undefined) continue;
    const key = name.toLowerCase();
    delete headers[key];
    // ⚠ A subject and issuer come from a certificate the caller supplied, so
    // they are attacker-influenced text. A CR or LF would inject a header into
    // the upstream request; refused rather than sanitised, because a value we
    // rewrote is not the value we verified.
    if (value !== undefined && !/[\r\n]/.test(value)) headers[key] = value;
  }
}
