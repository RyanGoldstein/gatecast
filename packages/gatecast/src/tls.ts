import { readFileSync } from 'node:fs';
import { createServer as createHttpServer } from 'node:http';
import { createServer as createHttpsServer } from 'node:https';
import type { Server } from 'node:http';
import type { RequestListener } from 'node:http';
import { X509Certificate, createHash } from 'node:crypto';
import type { Server as TlsServer, SecureContextOptions } from 'node:tls';
import { attachHttp2 } from './http2.js';

/**
 * Optional TLS termination in the proxy.
 *
 * Both modes are supported deliberately, because they suit different
 * deployments and a migration needs to cross between them one environment at a
 * time:
 *
 * - **Terminated upstream** (the default, and what the host application does today): the NLB
 *   holds an ACM certificate and the pod receives plaintext. Nothing to
 *   configure; the certificate renews itself; TLS is somebody else's problem.
 * - **Terminated here**: the pod holds the certificate. Costs a certificate
 *   lifecycle, and buys the two things an NLB cannot do —
 *   **mTLS** (AWS: *"Network Load Balancers do not support mutual TLS
 *   authentication"*) and **HTTP/3 on the same port as HTTPS** (a QUIC listener
 *   is pass-through, so it cannot share a port with a TLS listener).
 *
 * Configuration is a switch, not a fork: unset `TLS_CERT`/`TLS_KEY` and the
 * behaviour is byte-identical to before this existed.
 */

export interface TlsOptions {
  /** PEM certificate chain, or a path to one. */
  cert: string;
  /** PEM private key, or a path to one. */
  key: string;
  /**
   * CAs that may issue client certificates. Setting this is what turns on mTLS
   * — the server asks for a certificate, and Node verifies the chain.
   */
  clientCa?: string | string[];
  /**
   * What this listener does about client certificates.
   *
   * | | asks for one | refuses without a valid one |
   * |---|---|---|
   * | `'none'` | no | — |
   * | `'optional'` | yes | no — the auth layer decides |
   * | `'required'` | yes | yes, at the TLS handshake |
   *
   * Defaults to `'optional'` when `clientCa` is set, `'none'` otherwise.
   *
   * ⚠ `'required'` applies to the whole LISTENER, not to a route. Every
   * request on this port must then present a valid certificate — including
   * health checks, and including routes that are public by design. A
   * deployment with a mix wants `'optional'` here and `auth: 'mtls'` on the
   * routes that need it, which refuses per route and can say why; a handshake
   * failure cannot, because there is no HTTP response to put a reason in.
   *
   * ⚠ Either way the acceptable CA names from `clientCa` are advertised in the
   * TLS CertificateRequest, which is what lets a client pick the right
   * certificate instead of prompting for all of them. Verified against
   * `openssl s_client`: `Acceptable client certificate CA names: CN=...`.
   */
  clientCert?: 'none' | 'optional' | 'required';

  /**
   * Ask clients for a certificate.
   *
   * @deprecated Use {@link TlsOptions.clientCert}. Kept because it is the
   * lower-level half of a two-boolean encoding whose combination carried the
   * meaning — `clientCert` names the three states those booleans could express.
   */
  requestClientCert?: boolean;
  /**
   * Refuse the CONNECTION when a client certificate is absent or does not
   * verify. **Defaults to `false`, and that default is load-bearing.**
   *
   * Rejecting at the TLS handshake means the `mtls` auth plugin never runs, and
   * `{ methods: ['mtls'], required: false }` — authenticate if a certificate is
   * offered, admit the caller either way — becomes impossible to express. Node
   * still records whether the chain verified, and the plugin reads exactly that
   * via `socket.authorized`, so nothing is trusted that should not be.
   *
   * Set it to `true` only to close the door at the transport, before any
   * application code runs.
   */
  rejectUnauthorized?: boolean;
  /**
   * ALPN protocols to advertise. Default: `h2`, `http/1.1` — both served
   * (`http2.ts`). With `http2: false` the default is `http/1.1`, and asking for
   * `h2` is refused at start: a client that negotiates what is not served —
   * every browser — fails (ERR_HTTP2_PROTOCOL_ERROR).
   *
   * HTTP/3 is NOT here — it is negotiated over QUIC on its own listener, and
   * advertised to clients through `Alt-Svc` rather than ALPN on the TCP socket.
   */
  alpnProtocols?: string[];
}

/**
 * Read PEM material that may be inline or a file path.
 *
 * Both, because both are how it actually arrives: a Kubernetes Secret mounts as
 * a FILE, while an env var or a test supplies the PEM inline. Guessing wrong
 * either way produces an opaque TLS error at first connection rather than at
 * startup.
 */
export function readPem(value: string): string {
  if (value.includes('-----BEGIN')) return value;
  try {
    return readFileSync(value, 'utf-8');
  } catch (err) {
    throw new Error(
      `TLS material "${value}" is neither inline PEM nor a readable file: ` +
        `${err instanceof Error ? err.message : String(err)}`,
    );
  }
}

/**
 * Validate explicit TLS options.
 *
 * Reads no environment: the host application resolves `TLS_*` (or a secret
 * store, or a mounted file) and passes the result. The one rule kept here is
 * the pairing check, because a deployment that meant to terminate TLS and
 * silently starts in plaintext is not noticed until a client complains about
 * the scheme.
 */
export function resolveTls(options?: TlsOptions): TlsOptions | undefined {
  if (!options) return undefined;
  const { cert, key } = options;
  if (!cert || !key) {
    if (cert || key) {
      throw new Error('TLS cert and key must be set together; found only one');
    }
    return undefined;
  }
  return {
    ...options,
    requestClientCert: options.requestClientCert ?? options.clientCa !== undefined,
    rejectUnauthorized: options.rejectUnauthorized ?? false,
  };
}

/**
 * Create an HTTP or HTTPS server from the same request listener.
 *
 * One call site for both modes, so nothing downstream has to know which is in
 * use — `req.socket` carries `encrypted` when it is TLS, which is what the
 * existing `x-forwarded-proto` inference already keys on.
 */
/** Every configured value that is a path rather than inline PEM. */
function materialPaths(tls: TlsOptions): string[] {
  const clientCa = tls.clientCa
    ? (Array.isArray(tls.clientCa) ? tls.clientCa : [tls.clientCa])
    : [];
  return [tls.cert, tls.key, ...clientCa].filter((value) => !value.includes('-----BEGIN'));
}


/**
 * Whether the handshake asks for a client certificate.
 *
 * ⚠ `clientCert` wins over the deprecated booleans when both are set: it is the
 * more specific spelling, and silently honouring the older one would make the
 * newer setting look broken.
 */
export function requestsClientCert(tls: TlsOptions): boolean {
  if (tls.clientCert !== undefined) return tls.clientCert !== 'none';
  return tls.requestClientCert ?? tls.clientCa !== undefined;
}

/**
 * Whether a connection is refused at the handshake without a valid certificate.
 *
 * ⚠ Default `false`, and that default is load-bearing — see
 * `rejectUnauthorized`. Refusing here means the `mtls` plugin never runs, so
 * "authenticate if a certificate is offered, admit either way" becomes
 * inexpressible.
 */
export function requiresClientCert(tls: TlsOptions): boolean {
  if (tls.clientCert !== undefined) return tls.clientCert === 'required';
  return tls.rejectUnauthorized ?? false;
}

/**
 * Build the TLS context. Shared by the initial listener and every reload, so
 * the two cannot drift — a reload that quietly dropped `requestCert` would turn
 * mTLS off at the first certificate renewal.
 */
export function secureContext(tls: TlsOptions): SecureContextOptions & {
  requestCert: boolean;
  rejectUnauthorized: boolean;
  ALPNProtocols: string[];
} {
  return {
    cert: readPem(tls.cert),
    key: readPem(tls.key),
    ca: tls.clientCa
      ? (Array.isArray(tls.clientCa) ? tls.clientCa : [tls.clientCa]).map(readPem)
      : undefined,
    requestCert: requestsClientCert(tls),
    // See `rejectUnauthorized` above: refusing here would take the decision
    // away from the auth layer, where optional mTLS lives.
    rejectUnauthorized: requiresClientCert(tls),
    ALPNProtocols: tlsAlpn(tls),
  };
}

/** What the listener advertises: `h2` and `http/1.1` unless told otherwise. */
export function tlsAlpn(tls: TlsOptions): string[] {
  return tls.alpnProtocols ?? ['h2', 'http/1.1'];
}

/**
 * The TLS options for a listener with or without HTTP/2 — applied once, where
 * the options are resolved, so a certificate reload advertises the same ALPN.
 * Advertising `h2` without serving it makes every HTTP/2 client (every
 * browser) negotiate it and then fail, so that combination is refused.
 */
export function tlsForHttp2(tls: TlsOptions | undefined, http2: boolean): TlsOptions | undefined {
  if (!tls || http2) return tls;
  const alpn = tls.alpnProtocols ?? ['http/1.1'];
  if (alpn.includes('h2')) {
    throw new Error('tls.alpnProtocols: "h2" is advertised but http2 is false — leave it out, or turn http2 on');
  }
  return { ...tls, alpnProtocols: alpn };
}

/** HTTP/1.1 limits on a request head (`docs/LIMITS.md` §4). */
export interface ListenerLimits {
  /** Longest wait for a request's headers (slowloris). 0: Node's default (60 s). */
  headersMs?: number;
  /** Largest request head. Default Node's, 16 KiB; larger is 431. */
  maxHeaderBytes?: number;
}

function nodeLimits(limits: ListenerLimits): { headersTimeout?: number; requestTimeout?: number; connectionsCheckingInterval?: number; maxHeaderSize?: number } {
  const out: ReturnType<typeof nodeLimits> = {};
  if (limits.headersMs !== undefined && limits.headersMs > 0) {
    out.headersTimeout = limits.headersMs;
    // Node refuses a header timeout above the whole-request timeout (300 s).
    if (limits.headersMs > 300_000) out.requestTimeout = limits.headersMs;
    // Node checks the timeouts on this sweep (30 s by default), which would
    // make a 10 s limit act at up to 40 s.
    out.connectionsCheckingInterval = Math.min(1_000, limits.headersMs);
  }
  if (limits.maxHeaderBytes !== undefined) out.maxHeaderSize = limits.maxHeaderBytes;
  return out;
}

/**
 * The listener: HTTP/1.1, plus HTTP/2 unless `http2` is false — by ALPN over
 * TLS, and over plaintext only with `h2c` (prior knowledge, `http2.ts`).
 */
export function createListener(handler: RequestListener, tls?: TlsOptions, http2 = true, limits: ListenerLimits = {}, h2c = false): Server {
  const node = nodeLimits(limits);
  const server = tls
    ? (createHttpsServer({ ...secureContext(tls), ...node }, handler) as unknown as Server)
    : createHttpServer(node, handler);
  if (http2 && (tls !== undefined || h2c)) attachHttp2(server, handler);
  return server;
}

/** Contents of every watched file, or undefined if any is unreadable right now. */
function fingerprint(paths: readonly string[]): string | undefined {
  const hash = createHash('sha256');
  for (const path of paths) {
    try {
      hash.update(readFileSync(path));
    } catch {
      // Mid-update, or briefly absent during a volume swap. Returning undefined
      // means "no opinion" — the caller keeps the context it has rather than
      // treating a transient read failure as a change.
      return undefined;
    }
  }
  return hash.digest('hex');
}

/** How often to look. Certificates change on the order of weeks. */
export const TLS_RELOAD_INTERVAL_MS = 300_000;

/**
 * Pick up rotated certificates WITHOUT a restart.
 *
 * The problem this solves is not obvious from the outside: Node reads the
 * certificate, key and CA once, when the server is constructed, and holds the
 * parsed context in memory. cert-manager rewriting the Secret, or ops-ca
 * republishing `ca-bundle.pem`, changes the files on disk and nothing else —
 * the process goes on serving the material it started with until it restarts.
 * Left alone, that ends as an expired certificate on a pod nobody has touched
 * in 60 days, or a rotated root that the proxy declines to trust.
 *
 * `setSecureContext` swaps the context for NEW connections and leaves existing
 * ones on the context they negotiated, which is what makes this zero-downtime
 * rather than a graceful restart with extra steps.
 *
 * POLLING, not `fs.watch`, and deliberately: a Kubernetes Secret volume updates
 * by swapping a `..data` symlink, which file-level watches routinely miss, and
 * the S3 CSI mount is FUSE, where inotify does not arrive at all. Comparing
 * content works on both, and on a plain file.
 */
export function watchTlsMaterial(
  server: Server,
  tls: TlsOptions,
  options: { intervalMs?: number; log?: (message: string) => void } = {},
): () => void {
  const target = server as unknown as TlsServer;
  if (typeof target.setSecureContext !== 'function') return () => {};
  return watchTlsFiles(tls, () => target.setSecureContext(secureContext(tls)), options);
}

/**
 * Call `apply` whenever the certificate files change — how a listener that is
 * not a Node TLS server takes a renewal (the QUIC listener: its
 * `setCertificate`). `apply` throwing keeps the previous material and retries
 * on the next tick, as for TCP. `label` names the listener in the log.
 */
export function watchTlsFiles(
  tls: TlsOptions,
  apply: () => void,
  options: { intervalMs?: number; log?: (message: string) => void; label?: string } = {},
): () => void {
  const paths = materialPaths(tls);
  const log = options.log ?? (() => {});
  const label = options.label ? `tls (${options.label})` : 'tls';
  // Inline PEM cannot change underneath us, so there is nothing to watch.
  if (paths.length === 0) return () => {};

  let current = fingerprint(paths);

  const timer = setInterval(() => {
    const next = fingerprint(paths);
    if (next === undefined || next === current) return;
    try {
      apply();
      current = next;
      log(`${label}: reloaded certificate material — ${describeCertificate(readPem(tls.cert))}`);
    } catch (err) {
      // Most likely a half-written pair: a new cert alongside the old key fails
      // to load. Do NOT record the fingerprint — the next tick retries, and
      // meanwhile the server keeps serving the context that works.
      log(`${label}: reload FAILED, keeping the previous certificate — ${
        err instanceof Error ? err.message : String(err)
      }`);
    }
  }, options.intervalMs ?? TLS_RELOAD_INTERVAL_MS);

  // Never hold the process open for this.
  timer.unref?.();
  return () => clearInterval(timer);
}

/**
 * Identify the certificate actually loaded, for the startup summary.
 *
 * Which certificate is serving is invisible otherwise, and three mistakes look
 * identical from inside the process until a client complains:
 *
 *   - a Let's Encrypt STAGING certificate left in place. It chains to a test
 *     root no browser trusts, so it fails for real users while looking, from
 *     here, exactly like a working certificate. Naming the issuer is what makes
 *     it obvious — a staging issuer says so in its own CN.
 *   - a self-signed certificate from a local experiment reaching a deployment.
 *   - a certificate that has expired, or is about to.
 *
 * Never throws: this is a log line, and a startup that is otherwise fine must
 * not die because a description could not be produced. The listener has already
 * rejected unreadable material by the time this runs.
 */
export function describeCertificate(pem: string, now: number = Date.now()): string {
  let cert: X509Certificate;
  try {
    cert = new X509Certificate(pem);
  } catch (err) {
    return `cert: UNREADABLE (${err instanceof Error ? err.message : String(err)})`;
  }

  const name = (dn: string): string =>
    /(?:^|\n)CN=(.*)$/m.exec(dn)?.[1]?.trim() ?? dn.replace(/\n/g, ' ').trim();

  const expiry = Date.parse(cert.validTo);
  const parts = [`cert: ${name(cert.subject)}`];

  // Subject === issuer is self-signed: fine in a test, a red flag in a
  // deployment, and not something the handshake will tell you about.
  parts.push(
    cert.subject === cert.issuer
      ? 'SELF-SIGNED'
      : `issued by "${name(cert.issuer)}"`,
  );

  if (Number.isFinite(expiry)) {
    const days = Math.floor((expiry - now) / 86_400_000);
    parts.push(
      days < 0
        ? `EXPIRED ${-days}d ago (${cert.validTo})`
        : `expires ${cert.validTo} (${days}d)`,
    );
  }

  return parts.join('; ');
}

/** One line for the startup policy summary. */
export function describeTls(tls: TlsOptions | undefined): string {
  if (!tls) return '  tls: terminated upstream (the proxy serves plaintext)';
  const requestCert = requestsClientCert(tls);
  const parts = [`alpn: ${tlsAlpn(tls).join(', ')}`];
  if (requestCert) {
    parts.push(
      requiresClientCert(tls)
        ? 'client certs: REQUIRED at the handshake'
        : 'client certs: requested, decided by the auth layer',
    );
  } else {
    parts.push('client certs: not requested');
  }
  // Read again rather than threading the PEM through: this runs once, at
  // startup, and keeping `TlsOptions` holding the configured value (path or
  // inline) is what lets the summary report what was configured AND what it
  // resolved to.
  let identity: string;
  try {
    identity = describeCertificate(readPem(tls.cert));
  } catch (err) {
    identity = `cert: UNREADABLE (${err instanceof Error ? err.message : String(err)})`;
  }
  parts.push(identity);

  return `  tls: terminated HERE — ${parts.join('; ')}`;
}
