/**
 * Talking to backends: classification of what went wrong, the HTTP/1.1
 * forwarder, and backend resolution.
 *
 * ⚠ Split out of `proxy.ts` so the stages in `stages.ts` can use these without
 * a runtime import cycle: `proxy.ts` (the handler) imports the stages, and the
 * stages import this. Nothing here knows about hooks, routes or the pipeline.
 */

import { IncomingMessage, request as httpRequest } from 'node:http';
import { request as httpsRequest } from 'node:https';
import type { SecureContextOptions, TLSSocket } from 'node:tls';
import { HttpHeaders } from './http.js';
import { BackendEntry, ProxyConfig, resolveBackendUrl } from './config.js';
import { debug } from './debug.js';
import { getInstruments, recordRefusal } from './telemetry.js';
import type { VerifiedClientCert } from './upstream-tls.js';

/**
 * What the TLS layer verified about the caller's certificate, if anything.
 *
 * ⚠ `authorized` is the whole check. A listener running
 * `requestCert: true, rejectUnauthorized: false` — which is how optional mTLS
 * works — hands over a self-signed certificate quite happily, and only
 * `authorized` says whether it chained to a trusted CA.
 */
export function verifiedClientCert(req: IncomingMessage):
  VerifiedClientCert | undefined {
  const socket = req.socket as TLSSocket;
  if (typeof socket.getPeerCertificate !== 'function') return undefined;
  if (socket.authorized !== true) return undefined;
  const cert = socket.getPeerCertificate();
  if (!cert || !cert.fingerprint256) return undefined;
  const flatten = (value: unknown): string =>
    typeof value === 'object' && value !== null
      ? Object.entries(value).map(([k, v]) => `${k}=${String(v)}`).join(',')
      : String(value ?? '');
  return {
    subject: flatten(cert.subject),
    issuer: flatten(cert.issuer),
    fingerprint: cert.fingerprint256,
  };
}

/**
 * Distinguish "no backend was reachable" from "a backend answered badly".
 *
 * These are different incidents and callers should treat them differently, but
 * everything used to collapse into a single 502 with the raw message, so an
 * upstream that had gone away looked identical to one that was broken.
 *
 * The discriminator is `err.code`, which Node already sets on socket errors:
 * ECONNREFUSED against a Kubernetes ClusterIP specifically means the Service has
 * ZERO ready endpoints — kube-proxy installs a REJECT rule — because a running
 * but unhealthy pod still completes the TCP handshake and then misbehaves at the
 * HTTP layer. So a refusal is a strong signal that the backend is absent
 * (rescheduling, migrating an RWO volume, scaled to zero) rather than sick.
 *
 * `retryable` says only that a retry COULD succeed; it deliberately does not
 * retry here. A timeout is excluded on purpose: retrying a hung backend adds load
 * to something already failing.
 */
export type UpstreamErrorClass = 'unavailable' | 'dns' | 'timeout' | 'reset' | 'tls' | 'unknown';

export interface ClassifiedUpstreamError {
  errorClass: UpstreamErrorClass;
  statusCode: number;
  retryable: boolean;
  code?: string;
}

export function classifyUpstreamError(err: unknown): ClassifiedUpstreamError {
  // Our own deadline (`timeouts.backendHeadersMs`): the backend never answered.
  if (err instanceof BackendTimeoutError) return { errorClass: 'timeout', statusCode: 504, retryable: false, code: 'ETIMEDOUT' };
  const code = (err as { code?: string } | undefined)?.code;
  switch (code) {
    // No listener behind the address. On a ClusterIP: no ready endpoints.
    case 'ECONNREFUSED':
      return { errorClass: 'unavailable', statusCode: 503, retryable: true, code };
    // Name resolution failed — CoreDNS trouble, or the Service does not exist yet.
    case 'ENOTFOUND':
    case 'EAI_AGAIN':
      return { errorClass: 'dns', statusCode: 503, retryable: true, code };
    // Reachable but never answered. 504, and NOT retryable — see above.
    case 'ETIMEDOUT':
    case 'ESOCKETTIMEDOUT':
    case 'UND_ERR_CONNECT_TIMEOUT':
      return { errorClass: 'timeout', statusCode: 504, retryable: false, code };
    // Died mid-exchange. Not safe to replay blind: the request may not be idempotent.
    case 'ECONNRESET':
    case 'EPIPE':
      return { errorClass: 'reset', statusCode: 502, retryable: false, code };
    // ⚠ The backend's certificate was refused — untrusted CA, name mismatch,
    // expired — or the handshake itself failed. A DISTINCT incident from the
    // backend being absent, and the one a certificate rotation causes. Not
    // retryable: the next attempt fails the same way. Same class in Rust.
    case 'ERR_TLS_CERT_ALTNAME_INVALID':
    case 'UNABLE_TO_VERIFY_LEAF_SIGNATURE':
    case 'UNABLE_TO_GET_ISSUER_CERT_LOCALLY':
    case 'SELF_SIGNED_CERT_IN_CHAIN':
    case 'DEPTH_ZERO_SELF_SIGNED_CERT':
    case 'CERT_HAS_EXPIRED':
    case 'ERR_SSL_WRONG_VERSION_NUMBER':
    case 'EPROTO':
      return { errorClass: 'tls', statusCode: 502, retryable: false, code };
    default:
      return { errorClass: 'unknown', statusCode: 502, retryable: false, code };
  }
}

/**
 * `Retry-After` for a retryable upstream failure, in seconds.
 *
 * Deliberately short. A pod migrating between nodes with a ReadWriteOnce volume
 * was measured at ~60-70s end to end (2026-08-20), but a single long wait cannot
 * adapt: if the backend returns sooner the client sits idle, and if it takes
 * longer one wait was never going to be enough. A small value invites the client
 * to re-probe and apply its own backoff, and `Retry-After` is a minimum, not a
 * promise.
 */
export const RETRY_AFTER_SECONDS = 5;

/**
 * Node gives a repeated header as an array. `Alt-Svc` may legitimately appear
 * more than once, and the first is the one that applies.
 */
export function firstHeader(value: string | string[] | undefined): string | undefined {
  return Array.isArray(value) ? value[0] : value;
}


export function collectBody(stream: NodeJS.ReadableStream): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    stream.on('data', (chunk: Buffer) => chunks.push(chunk));
    stream.on('end', () => resolve(Buffer.concat(chunks)));
    stream.on('error', reject);
  });
}

export function createLazyBody(stream: IncomingMessage) {
  let buffer: Buffer | null = null;
  let called = false;

  const body = async (): Promise<Buffer> => {
    called = true;
    if (buffer === null) {
      buffer = await collectBody(stream);
    }
    return buffer;
  };

  return { body, wasCalled: () => called, getBuffer: () => buffer };
}

/**
 * Parse all backend URLs from config into a pre-parsed Map.
 */
export function parseBackendUrls(config: ProxyConfig): Map<string, URL> {
  const parsed = new Map<string, URL>();
  for (const [name, url] of Object.entries(config.backends)) {
    parsed.set(name, new URL(url));
  }
  return parsed;
}

/**
 * Forward an HTTP request to a backend and return the response.
 */
export class BackendTimeoutError extends Error {
  readonly statusCode = 504;
  constructor(public readonly timeoutMs: number) {
    super(`backend did not respond within ${timeoutMs}ms`);
    this.name = 'BackendTimeoutError';
  }
}

export function forwardRequest(
  backendUrl: URL,
  method: string,
  path: string,
  headers: HttpHeaders,
  body: Buffer | null,
  /**
   * Abandon the request after this many milliseconds. The socket is DESTROYED,
   * not merely ignored — a timeout that leaves the request running turns a slow
   * backend into a resource leak, which is precisely what the caller was trying
   * to bound.
   */
  timeoutMs?: number,
  /**
   * The proxy's own client certificate, for a backend that requires mTLS.
   *
   * ⚠ Ignored for a plaintext backend rather than an error: a deployment may
   * configure one certificate for several backends, only some of which use
   * TLS, and refusing would make the common case unconfigurable.
   */
  upstreamTls?: SecureContextOptions,
  /**
   * Stream the request body from here instead of sending `body`.
   *
   * ⚠ The streaming half of the forwarder: when no module read the body, the
   * client's request is PIPED upstream and never held in memory. The two
   * halves share one function so a change to how the connection is made — a
   * client certificate, a timeout — cannot land in one and not the other.
   */
  pipeFrom?: NodeJS.ReadableStream,
): Promise<IncomingMessage> {
  const isHttps = backendUrl.protocol === 'https:';
  const makeRequest = isHttps ? httpsRequest : httpRequest;

  return new Promise((resolve, reject) => {
    const proxyReq = makeRequest(
      {
        hostname: backendUrl.hostname,
        port: backendUrl.port || (isHttps ? 443 : 80),
        path,
        method,
        headers,
        ...(isHttps && upstreamTls ? upstreamTls : {}),
      },
      (res) => {
        if (timer) clearTimeout(timer);
        resolve(res);
      },
    );

    let timer: ReturnType<typeof setTimeout> | undefined;
    if (timeoutMs !== undefined && timeoutMs > 0) {
      timer = setTimeout(() => {
        proxyReq.destroy(new BackendTimeoutError(timeoutMs));
      }, timeoutMs);
      timer.unref();
    }

    proxyReq.on('error', (err) => {
      if (timer) clearTimeout(timer);
      reject(err);
    });

    if (pipeFrom !== undefined) {
      // `pipe` ends the upstream request when the client's body ends.
      pipeFrom.pipe(proxyReq);
      return;
    }
    if (body && body.length > 0) {
      proxyReq.write(body);
    }
    proxyReq.end();
  });
}

const answeredBy = new WeakMap<IncomingMessage, string>();

/**
 * Remember which backend answered a client's request: the backend's host and,
 * when it differs, the address of the connection that answered — behind a
 * Kubernetes Service that is the pod, which the Service name hides. Read back
 * by the `completed` debug line (`upstreamOf`).
 */
export function noteUpstream(req: IncomingMessage, backendUrl: URL, res: IncomingMessage): void {
  const socket = res.socket;
  const peer = socket?.remoteAddress ? `${socket.remoteAddress.includes(':') ? `[${socket.remoteAddress}]` : socket.remoteAddress}:${socket.remotePort}` : undefined;
  answeredBy.set(req, peer && peer !== backendUrl.host ? `${backendUrl.host} (${peer})` : backendUrl.host);
}

/** The backend that answered `req`, as `noteUpstream` recorded it. */
export function upstreamOf(req: IncomingMessage): string | undefined {
  return answeredBy.get(req);
}

/**
 * Resolve a backend specifier (named string or inline BackendEntry) to a URL.
 * Named strings are looked up in the pre-parsed Map; inline entries are resolved on-the-fly.
 */
export async function resolveBackend(
  backend: string | BackendEntry,
  parsedBackends: Map<string, URL>,
): Promise<{ url: URL; name: string } | null> {
  if (typeof backend === 'string') {
    const url = parsedBackends.get(backend);
    return url ? { url, name: backend } : null;
  }
  // Inline BackendEntry — resolve to URL
  const resolved = await resolveBackendUrl('(inline)', backend);
  return { url: new URL(resolved), name: '(inline)' };
}
/**
 * The response for a failure that reached the client as an error the PROXY
 * produced — no backend answered, or something in the request path threw.
 *
 * ⚠ ONE place, used by the `forward` stage for upstream failures and by the
 * handler's last-resort catch for everything else. Before the pipeline these
 * were the same code in one `catch`; keeping them identical matters because
 * the error class and `Retry-After` are what a caller's retry logic keys on,
 * and a 503 that carried `Retry-After` from one exit and not the other would
 * be retried inconsistently.
 *
 * Records the `errors` instrument as a side effect, ONCE per failure —
 * callers must not count again.
 */
export function failureResponse(err: unknown): { status: number; headers: HttpHeaders; body: Buffer } {
  const classified = classifyUpstreamError(err);
  // An error carrying an explicit statusCode came from a hook deciding the
  // response, not from the socket — honour it and don't reclassify.
  // Our own backend deadline carries 504 too, but is a timeout, not a hook's choice.
  const explicit = err instanceof BackendTimeoutError ? undefined : (err as { statusCode?: number } | undefined)?.statusCode;
  const status = explicit ?? classified.statusCode;
  const errorClass = explicit ? 'hook' : classified.errorClass;
  getInstruments().errors.add(1, {
    source: 'proxy',
    // `code`/`class` were previously dropped, which made a backend that had
    // gone away indistinguishable from one returning errors in the metrics.
    code: classified.code ?? 'none',
    class: errorClass,
  });
  if (err instanceof BackendTimeoutError) recordRefusal('backend_timeout');
  const message = err instanceof Error ? err.message : 'Internal proxy error';
  debug('[proxy] upstream failure class=%s code=%s -> %d', classified.errorClass, classified.code, status);
  const headers: HttpHeaders = { 'Content-Type': 'application/json' };
  if (!explicit && classified.retryable) {
    headers['Retry-After'] = String(RETRY_AFTER_SECONDS);
  }
  return { status, headers, body: Buffer.from(JSON.stringify({ error: message, class: errorClass })) };
}
