import { X509Certificate } from 'node:crypto';
import type { TLSSocket } from 'node:tls';
import type { IncomingMessage } from 'node:http';
import type { AuthPlugin, AuthPluginContext, AuthResult } from '../types.js';

/**
 * Configuration for the `MtlsConfig` consumer.
 *
 * Mutual TLS — identity from the verified client certificate.
 */
export interface MtlsConfig {
  /** Header carrying a forwarded client certificate, when TLS terminates upstream. (was `MTLS_HEADER`) */
  header?: string;
  /** Permitted certificate subjects. Empty means any verified cert. (was `allowedSubjects`) */
  allowedSubjects?: readonly string[];
  /** Permitted issuers. (was `allowedIssuers`) */
  allowedIssuers?: readonly string[];
  /** Which certificate field becomes the principal id. (was `MTLS_PRINCIPAL_FROM`) */
  principalFrom?: string;
}


/**
 * Client-certificate authentication (mTLS).
 *
 * The certificate reaches the proxy one of two ways, and they have very
 * different trust properties:
 *
 * 1. **From the TLS socket** — the proxy terminated TLS itself and asked for a
 *    client certificate. The chain was verified by Node against the configured
 *    CA, so `socket.authorized` is the answer and nothing can forge it.
 * 2. **From a header** — something upstream terminated TLS and forwarded the
 *    certificate (AWS ALB sends `x-amzn-mtls-clientcert`; Envoy sends
 *    `x-forwarded-client-cert`). **A header is client-supplied unless something
 *    stops the client supplying it.**
 *
 * ⚠ **A forwarded certificate is only honoured on a surface declared
 * `trusted`.** Otherwise anyone on the internet could set
 * `x-amzn-mtls-clientcert` to a certificate they generated and be authenticated
 * as whoever it names. That is not a hypothetical: it is the default outcome of
 * reading the header without the check, and it turns mTLS into the weakest
 * possible authentication rather than the strongest.
 *
 * ⚠ **An AWS NLB cannot do mTLS at all.** Per AWS's own documentation, Network
 * Load Balancers do not support mutual TLS; the guidance is to use a TCP
 * listener and terminate on the target. So with the current the host application topology
 * the header path has no source — mTLS requires the proxy to terminate TLS
 * itself. The header path exists for an ALB or a service mesh, not for today's
 * NLB.
 *
 * Configuration:
 *   MTLS_HEADER            — header carrying a forwarded certificate. Unset
 *                            (default) means socket-only, which is the safe
 *                            default: no header is read at all.
 *   MTLS_PRINCIPAL_FROM    — `cn` (default), `san`, or `fingerprint`.
 *   MTLS_ALLOWED_SUBJECTS  — comma-separated CNs permitted. Empty allows any
 *                            certificate that VERIFIED, which is already a real
 *                            constraint when the proxy terminates TLS.
 *   MTLS_ALLOWED_ISSUERS   — comma-separated issuer CNs permitted.
 */

const DEFAULT_PRINCIPAL_SOURCE = 'cn';

function list(value: string | undefined): string[] {
  return (value ?? '')
    .split(',')
    .map((entry) => entry.trim())
    .filter((entry) => entry.length > 0);
}

/**
 * Pull a field out of an X.509 subject/issuer string (`CN=a,O=b`).
 *
 * Exported for the Rust conformance suite. Three stacks produce these strings
 * with three different separators, so the splitting is not incidental — a DN
 * rendered `/CN=a/O=b` that yielded no CN would fall back to the fingerprint and
 * make an allowlist match nothing, which is a silent lockout rather than an
 * error. Two implementations of that deserve to be compared.
 */
export function field(distinguishedName: string | undefined, key: string): string | undefined {
  if (!distinguishedName) return undefined;
  for (const part of distinguishedName.split(/[,\n/]/)) {
    const [name, ...rest] = part.split('=');
    if (name?.trim().toUpperCase() === key) {
      const value = rest.join('=').trim();
      if (value.length > 0) return value;
    }
  }
  return undefined;
}

function header(req: IncomingMessage, name: string): string | undefined {
  const value = req.headers[name.toLowerCase()];
  const single = Array.isArray(value) ? value[0] : value;
  return typeof single === 'string' && single.length > 0 ? single : undefined;
}

interface Identity {
  subject: string | undefined;
  issuer: string | undefined;
  fingerprint: string;
  subjectAltName: string | undefined;
  /** How it arrived, recorded on the principal so an audit can tell them apart. */
  source: 'socket' | 'header';
}

/** Parse a forwarded certificate. ALB URL-encodes the PEM. */
function fromHeader(raw: string): Identity | undefined {
  const pem = raw.includes('%') ? decodeURIComponent(raw) : raw;
  try {
    const cert = new X509Certificate(pem);
    return {
      subject: cert.subject,
      issuer: cert.issuer,
      fingerprint: cert.fingerprint256,
      subjectAltName: cert.subjectAltName,
      source: 'header',
    };
  } catch {
    return undefined;
  }
}

function fromSocket(req: IncomingMessage): Identity | undefined {
  const socket = req.socket as TLSSocket;
  if (typeof socket.getPeerCertificate !== 'function') return undefined;

  // The chain must have VERIFIED. A server configured with
  // `requestCert: true, rejectUnauthorized: false` — which is how you accept a
  // connection in order to decide about it — will happily hand over a
  // self-signed certificate here, and `authorized` is the only thing that says
  // whether it chains to a trusted CA.
  if (socket.authorized !== true) return undefined;

  const cert = socket.getPeerCertificate();
  if (!cert || Object.keys(cert).length === 0 || !cert.fingerprint256) return undefined;

  return {
    subject: typeof cert.subject === 'object'
      ? Object.entries(cert.subject).map(([k, v]) => `${k}=${String(v)}`).join(',')
      : String(cert.subject ?? ''),
    issuer: typeof cert.issuer === 'object'
      ? Object.entries(cert.issuer).map(([k, v]) => `${k}=${String(v)}`).join(',')
      : String(cert.issuer ?? ''),
    fingerprint: cert.fingerprint256,
    subjectAltName: cert.subjectaltname,
    source: 'socket',
  };
}

const plugin: AuthPlugin<MtlsConfig> = {
  name: 'mtls',
  description: 'Client certificate (mTLS), from the TLS socket or a trusted forwarding header',

  authenticate(req: IncomingMessage, ctx: AuthPluginContext<MtlsConfig>): AuthResult | null {
    // The socket is always safe to read: the TLS stack verified it.
    let identity = fromSocket(req);

    if (!identity) {
      const headerName = ctx.config.header;
      if (headerName) {
        // The check that makes the header path safe. A surface is `trusted`
        // only when a deployment declares it bound somewhere the public cannot
        // reach — which is the same thing that makes a forwarded header
        // meaningful.
        if (ctx.connection.trusted !== true) {
          ctx.log.warn(
            `ignoring ${headerName} on untrusted surface "${ctx.connection.surface}" — ` +
              'a forwarded client certificate is only trustworthy when the client ' +
              'cannot set the header itself',
          );
          ctx.noteRefusal?.('certificate_untrusted');
          return null;
        }
        const raw = header(req, headerName);
        if (raw) identity = fromHeader(raw);
      }
    }

    if (!identity) {
      ctx.noteRefusal?.('certificate_missing');
      return null;
    }

    const commonName = field(identity.subject, 'CN');
    const issuerName = field(identity.issuer, 'CN');

    const allowedSubjects = ctx.config.allowedSubjects ?? [];
    if (allowedSubjects.length > 0 && (!commonName || !allowedSubjects.includes(commonName))) {
      ctx.log.warn(`client certificate CN "${commonName ?? '<none>'}" is not in allowedSubjects`);
      ctx.noteRefusal?.('certificate_denied');
      return null;
    }

    const allowedIssuers = ctx.config.allowedIssuers ?? [];
    if (allowedIssuers.length > 0 && (!issuerName || !allowedIssuers.includes(issuerName))) {
      ctx.log.warn(`client certificate issuer "${issuerName ?? '<none>'}" is not in allowedIssuers`);
      ctx.noteRefusal?.('certificate_denied');
      return null;
    }

    const source = ctx.config.principalFrom ?? DEFAULT_PRINCIPAL_SOURCE;
    let id: string | undefined;
    switch (source) {
      case 'fingerprint': id = identity.fingerprint; break;
      case 'san': id = identity.subjectAltName ?? commonName; break;
      default: id = commonName; break;
    }
    // The fingerprint always exists, so a certificate without the requested
    // field still yields a stable identity rather than an anonymous pass.
    if (!id) id = identity.fingerprint;

    return {
      id,
      claims: {
        cn: commonName,
        issuer: issuerName,
        fingerprint: identity.fingerprint,
        subjectAltName: identity.subjectAltName,
        // Recorded so an audit can tell a socket-verified certificate from one
        // that arrived as a header — they are not equally strong.
        certificateSource: identity.source,
      },
    };
  },
};

export default plugin;
