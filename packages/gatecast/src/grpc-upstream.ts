/**
 * Native gRPC to a backend, over HTTP/2 — for a route that serves a gRPC
 * backend to REST clients (`transcode: { expose: 'rest' }`, docs/TRANSCODING.md).
 * One HTTP/2 session per backend origin (plaintext with prior knowledge for
 * `http:`, TLS with ALPN for `https:`), reused across requests; the answer's
 * trailers (`grpc-status`) are returned with it. ⇄ Rust
 * `gatecast_proxy::grpc_upstream`.
 */
import { connect, constants, type ClientHttp2Session, type SecureClientSessionOptions } from 'node:http2';
import type { SecureContextOptions } from 'node:tls';
import type { HttpHeaders } from './http.js';

const sessions = new Map<string, ClientHttp2Session>();

/** Request fields that mean nothing on an HTTP/2 stream, or that this sets itself. */
const DROPPED = new Set(['host', 'connection', 'keep-alive', 'proxy-connection', 'transfer-encoding', 'upgrade', 'http2-settings', 'content-length', 'te', 'content-type']);

function sessionFor(origin: string, tls: SecureContextOptions | undefined): ClientHttp2Session {
  const open = sessions.get(origin);
  if (open && !open.closed && !open.destroyed) return open;
  // The route's `upstreamTls` (a private CA, a client certificate), as the HTTP/1.1 forwarder uses it.
  const options: SecureClientSessionOptions = tls ? { ...tls } : {};
  const session = connect(origin, options);
  // A session that fails ends; the request on it rejects, and the next opens a new one.
  session.on('error', () => {});
  session.on('close', () => { if (sessions.get(origin) === session) sessions.delete(origin); });
  // Never keeps the process alive on its own account.
  session.unref();
  sessions.set(origin, session);
  return session;
}

/** Close every upstream session (server shutdown): in-flight calls finish, nothing new starts. */
export function closeGrpcSessions(): void {
  for (const session of sessions.values()) session.close();
  sessions.clear();
}

export interface GrpcAnswer {
  status: number;
  headers: Record<string, string>;
  body: Buffer;
  trailers: Record<string, string>;
}

/** POST one framed message to `path` on `url`'s origin. Rejects with `statusCode` 502 or 504. */
export function forwardGrpc(url: URL, path: string, headers: HttpHeaders, body: Buffer, timeoutMs: number | undefined, tls?: SecureContextOptions): Promise<GrpcAnswer> {
  const request: Record<string, string | string[]> = {
    ':method': 'POST', ':path': path, ':authority': url.host, ':scheme': url.protocol.replace(/:$/, ''),
  };
  for (const [name, value] of Object.entries(headers)) {
    const lower = name.toLowerCase();
    if (value === undefined || lower.startsWith(':') || DROPPED.has(lower)) continue;
    request[lower] = value;
  }
  request['content-type'] = 'application/grpc';
  request.te = 'trailers';
  return new Promise((resolve, reject) => {
    let session: ClientHttp2Session;
    try {
      session = sessionFor(url.origin, tls);
    } catch (err) {
      reject(Object.assign(err instanceof Error ? err : new Error(String(err)), { statusCode: 502 }));
      return;
    }
    const stream = session.request(request);
    const answer: GrpcAnswer = { status: 502, headers: {}, body: Buffer.alloc(0), trailers: {} };
    const chunks: Buffer[] = [];
    const timer = timeoutMs === undefined ? undefined : setTimeout(() => {
      stream.close(constants.NGHTTP2_CANCEL);
      reject(Object.assign(new Error(`backend did not respond within ${timeoutMs}ms`), { statusCode: 504 }));
    }, timeoutMs);
    const flat = (from: Record<string, unknown>, into: Record<string, string>) => {
      for (const [name, value] of Object.entries(from)) {
        if (name.startsWith(':') || value === undefined) continue;
        into[name] = Array.isArray(value) ? value.join(', ') : String(value);
      }
    };
    stream.on('response', (h) => { answer.status = Number(h[':status']); flat(h, answer.headers); });
    stream.on('trailers', (t) => flat(t, answer.trailers));
    stream.on('data', (chunk: Buffer) => chunks.push(chunk));
    stream.on('end', () => {
      clearTimeout(timer);
      answer.body = Buffer.concat(chunks);
      resolve(answer);
    });
    stream.on('error', (err) => {
      clearTimeout(timer);
      reject(Object.assign(err, { statusCode: 502 }));
    });
    stream.end(body);
  });
}
