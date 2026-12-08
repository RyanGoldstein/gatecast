/**
 * HTTP/2 on the TypeScript listener, beside HTTP/1.1 on the same port.
 *
 * The listener stays the `http`/`https` server the rest of the gateway knows —
 * `listen`, `upgrade` (WebSockets), drain, certificate reload and the HTTP/3
 * bridge all keep working on it unchanged. HTTP/2 connections are handed to a
 * companion `http2` server as they arrive:
 *
 * - **TLS:** by ALPN. A socket that negotiated `h2` goes to HTTP/2; anything
 *   else (`http/1.1`, no ALPN, the HTTP/3 bridge's in-memory sockets) stays.
 * - **Plaintext:** by the first bytes. HTTP/2 with prior knowledge — what gRPC
 *   clients send — opens with a fixed preface no HTTP/1.1 request can start
 *   with, so the two cannot be confused. The HTTP/1.1 `Upgrade: h2c` dance is
 *   not supported (RFC 9113 dropped it).
 *
 * Requests arrive through Node's compatibility API, so handlers see the same
 * `req`/`res` shapes. Three differences are smoothed here, once, rather than in
 * every stage:
 * - `req.headers` has no pseudo-headers (`:method`, `:path`, …) — forwarded to
 *   an HTTP/1.1 backend they are invalid header names — and gains `host` from
 *   `:authority`, so host routing and forwarding work as on HTTP/1.1;
 * - connection-specific response headers (`Connection`, `Keep-Alive`,
 *   `Transfer-Encoding`, …) are dropped: HTTP/2 forbids them and Node throws;
 * - drain sends each session a GOAWAY, so in-flight streams finish and clients
 *   reconnect elsewhere, as idle HTTP/1.1 connections are closed.
 *
 * WebSockets stay on HTTP/1.1: extended CONNECT (RFC 8441) is not advertised,
 * so browsers open an HTTP/1.1 connection for them.
 */
import {
  createServer as createHttp2Server,
  type Http2Server,
  type Http2ServerRequest,
  type Http2ServerResponse,
  type Http2Session,
} from 'node:http2';
import type { IncomingHttpHeaders, IncomingMessage, RequestListener, Server } from 'node:http';
import type { Socket } from 'node:net';
import { Server as TlsServer, type TLSSocket } from 'node:tls';
import { duplexPair, type Duplex } from 'node:stream';
import { randomBytes } from 'node:crypto';

/** What every HTTP/2 connection starts with (RFC 9113 §3.4). */
export const HTTP2_PREFACE = Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n', 'latin1');

/** Response headers HTTP/2 forbids (RFC 9113 §8.2.2). */
const CONNECTION_SPECIFIC = new Set(['connection', 'keep-alive', 'proxy-connection', 'transfer-encoding', 'upgrade', 'http2-settings']);

/** How long a plaintext connection may stay silent before its protocol is known. */
const SNIFF_TIMEOUT_MS = 30_000;

/** Give a compatibility request the header shape HTTP/1.1 handlers expect. */
function normalizeRequest(req: Http2ServerRequest): void {
  const raw = req.headers;
  const headers: IncomingHttpHeaders = {};
  for (const [name, value] of Object.entries(raw)) {
    if (!name.startsWith(':')) headers[name] = value;
  }
  const authority = raw[':authority'];
  if (headers.host === undefined && typeof authority === 'string') headers.host = authority;
  // An own property shadows the prototype getter; Node's compatibility layer
  // reads the method, path and authority from its own copy, so those still work.
  Object.defineProperty(req, 'headers', { value: headers, writable: true, configurable: true, enumerable: true });
}

/** Drop the headers HTTP/2 forbids instead of throwing on them. */
function guardResponse(res: Http2ServerResponse): void {
  const setHeader = res.setHeader.bind(res);
  res.setHeader = ((name: string, value: number | string | readonly string[]) =>
    CONNECTION_SPECIFIC.has(name.toLowerCase()) ? res : setHeader(name, value)) as typeof res.setHeader;
  const writeHead = res.writeHead.bind(res) as (...args: unknown[]) => Http2ServerResponse;
  res.writeHead = ((status: number, ...rest: unknown[]) => {
    const args = rest.map((arg) => (arg && typeof arg === 'object' ? withoutConnectionHeaders(arg) : arg));
    return writeHead(status, ...args);
  }) as typeof res.writeHead;
}

function withoutConnectionHeaders(headers: object): object {
  if (Array.isArray(headers)) {
    // Raw [name, value, name, value, …] or [[name, value], …].
    if (headers.length > 0 && Array.isArray(headers[0])) {
      return (headers as [string, unknown][]).filter(([name]) => !CONNECTION_SPECIFIC.has(String(name).toLowerCase()));
    }
    const kept: unknown[] = [];
    for (let i = 0; i < headers.length; i += 2) {
      if (!CONNECTION_SPECIFIC.has(String(headers[i]).toLowerCase())) kept.push(headers[i], headers[i + 1]);
    }
    return kept;
  }
  return Object.fromEntries(Object.entries(headers).filter(([name]) => !CONNECTION_SPECIFIC.has(name.toLowerCase())));
}

/** Hand a plaintext socket to HTTP/2 or HTTP/1.1 by its first bytes. */
export function sniff(socket: Socket, http1: (socket: Socket) => void, http2: (socket: Socket) => void): void {
  let seen = Buffer.alloc(0);
  const decide = (to: (socket: Socket) => void): void => {
    socket.off('data', onData);
    socket.off('end', onEnd);
    // The receiving server attaches its own 'error' handler as it takes the socket.
    socket.off('error', onError);
    socket.setTimeout(0);
    socket.pause();
    if (seen.length > 0) socket.unshift(seen);
    to(socket);
    // The receiving server attaches its own reader; resume if it did not pause.
    process.nextTick(() => socket.resume());
  };
  const onData = (chunk: Buffer): void => {
    seen = Buffer.concat([seen, chunk]);
    const n = Math.min(seen.length, HTTP2_PREFACE.length);
    if (!seen.subarray(0, n).equals(HTTP2_PREFACE.subarray(0, n))) decide(http1);
    else if (seen.length >= HTTP2_PREFACE.length) decide(http2);
  };
  // Ended before deciding: HTTP/1.1 answers whatever arrived (or nothing).
  const onEnd = (): void => decide(http1);
  // ⚠ Until a server takes the socket, nothing else listens for its errors —
  // and an 'error' with no listener ends the PROCESS. A connection reset
  // before its first byte (a load balancer's TCP health check, a client that
  // gave up) did exactly that in production (fd-proxy 3.2.0, 2026-12-08).
  const onError = (): void => {
    socket.off('data', onData);
    socket.off('end', onEnd);
    socket.destroy();
  };
  socket.on('data', onData);
  socket.on('end', onEnd);
  socket.on('error', onError);
  socket.setTimeout(SNIFF_TIMEOUT_MS, () => socket.destroy());
}

/**
 * Serve HTTP/2 on `server` too. `handler` is the same request listener the
 * HTTP/1.1 side runs.
 */
export function attachHttp2(server: Server, handler: RequestListener): Http2Server {
  // WebSockets over HTTP/2 (RFC 8441) are served by `server`'s own upgrade handling.
  const companion = createHttp2Companion(handler, server);

  if (server instanceof TlsServer) {
    const [http1] = server.listeners('secureConnection') as ((socket: TLSSocket) => void)[];
    server.removeAllListeners('secureConnection');
    server.on('secureConnection', (socket: TLSSocket) => {
      if (socket.alpnProtocol === 'h2') companion.accept(socket);
      else http1.call(server, socket);
    });
  } else {
    const [http1] = server.listeners('connection') as ((socket: Socket) => void)[];
    server.removeAllListeners('connection');
    server.on('connection', (socket: Socket) => sniff(socket, (s) => http1.call(server, s), companion.accept));
  }

  // Drain: GOAWAY to every session alongside the HTTP/1.1 close, and destroy
  // what is left when the drain gives up.
  const close = server.close.bind(server);
  server.close = ((callback?: (err?: Error) => void) => {
    companion.goAway();
    return close(callback);
  }) as typeof server.close;
  const closeAll = server.closeAllConnections.bind(server);
  server.closeAllConnections = () => {
    companion.destroyAll();
    closeAll();
  };
  return companion.server;
}

/** An HTTP/2 server that takes connections handed to it (`accept`), and its sessions. */
export interface Http2Companion {
  readonly server: Http2Server;
  /** Serve this socket (plaintext with prior knowledge, or TLS that negotiated `h2`) as HTTP/2. */
  accept(socket: Socket): void;
  /** GOAWAY to every session: in-flight streams finish, clients reconnect elsewhere. */
  goAway(): void;
  /** Destroy every session. */
  destroyAll(): void;
}

/**
 * The HTTP/2 side of a listener: requests normalised to the HTTP/1.1 shapes
 * (see above) and handed to `handler`. `attachHttp2` puts one beside a Node
 * server; `createServer`'s `ports` put one behind every port that serves `2`.
 */
export function createHttp2Companion(handler: RequestListener, upgrades?: Server): Http2Companion {
  // Extended CONNECT is offered only when there is an HTTP/1.1 server whose
  // `upgrade` handling serves the WebSocket (`bridgeWebSocket`).
  const http2 = createHttp2Server({ settings: { enableConnectProtocol: upgrades !== undefined } }, (req, res) => {
    normalizeRequest(req);
    guardResponse(res);
    void (handler as unknown as (req: Http2ServerRequest, res: Http2ServerResponse) => unknown)(req, res);
  });
  // Node's compatibility layer emits CONNECT as `connect`, not `request` (and
  // answers 405 when nothing listens): an extended CONNECT for a WebSocket is
  // bridged, any other CONNECT keeps that 405.
  if (upgrades) {
    http2.on('connect', (req: Http2ServerRequest, res: Http2ServerResponse) => {
      if (req.headers[':protocol'] === 'websocket') return bridgeWebSocket(upgrades, req);
      res.writeHead(405, { 'content-type': 'application/json' });
      res.end('{"error":"Method not allowed"}');
    });
  }
  const sessions = new Set<Http2Session>();
  http2.on('session', (session: Http2Session) => {
    sessions.add(session);
    session.once('close', () => sessions.delete(session));
  });
  // A session that errors closes itself; never let it reach the process.
  http2.on('sessionError', () => {});
  return {
    server: http2,
    accept: (socket) => { http2.emit('connection', socket); },
    goAway: () => { for (const session of sessions) session.close(); },
    destroyAll: () => { for (const session of sessions) session.destroy(); },
  };
}

/** Request fields the bridge sets itself, never copies from the CONNECT. */
const BRIDGE_OWNS = new Set([...CONNECTION_SPECIFIC, 'host', 'sec-websocket-key', 'sec-websocket-version', 'content-length']);
/** The longest HTTP/1.1 response head the bridge reads back. */
const MAX_BRIDGE_HEAD = 64 * 1024;

/**
 * RFC 8441: a WebSocket over HTTP/2 (extended CONNECT, `:protocol:
 * websocket`) becomes an HTTP/1.1 `Upgrade` over a private in-memory
 * connection into `server` — so routing, the path filter, auth, origin
 * checks, limits and messaging are the HTTP/1.1 code, unchanged. On `101` the
 * stream answers `200` and bytes are relayed both ways; any other answer is
 * sent as it is. The in-memory socket carries the HTTP/2 client's address and
 * TLS state. ⇄ Rust: the request is reshaped where it enters (`h2_websocket`).
 */
function bridgeWebSocket(server: Server, req: Http2ServerRequest): void {
  const stream = req.stream;
  const raw = req.headers;
  const lines = [`GET ${String(raw[':path'] ?? '/')} HTTP/1.1`, `Host: ${String(raw[':authority'] ?? raw.host ?? 'localhost')}`];
  for (const [name, value] of Object.entries(raw)) {
    if (name.startsWith(':') || BRIDGE_OWNS.has(name) || value === undefined) continue;
    for (const v of Array.isArray(value) ? value : [value]) {
      if (/[\r\n]/.test(String(v))) continue;
      lines.push(`${name}: ${String(v)}`);
    }
  }
  lines.push('Connection: Upgrade', 'Upgrade: websocket', 'Sec-WebSocket-Version: 13', `Sec-WebSocket-Key: ${randomBytes(16).toString('base64')}`);

  const [inner, outer] = duplexPair();
  const session = req.socket as unknown as { remoteAddress?: string; remotePort?: number; remoteFamily?: string; encrypted?: boolean } | undefined;
  Object.assign(inner as Duplex & Record<string, unknown>, {
    remoteAddress: session?.remoteAddress,
    remotePort: session?.remotePort,
    remoteFamily: session?.remoteFamily,
    encrypted: session?.encrypted === true,
    localAddress: '127.0.0.1',
    localPort: 0,
    // What Node's HTTP server and `ws` call on a socket; meaningless in memory.
    setTimeout(this: Duplex, _ms: number, cb?: () => void) { if (cb) this.once('timeout', cb); return this; },
    setNoDelay(this: Duplex) { return this; },
    setKeepAlive(this: Duplex) { return this; },
    ref(this: Duplex) { return this; },
    unref(this: Duplex) { return this; },
    address: () => ({ address: '127.0.0.1', family: 'IPv4', port: 0 }),
  });
  const close = () => { inner.destroy(); outer.destroy(); if (!stream.destroyed) stream.close(); };
  stream.on('close', close);
  stream.on('error', close);
  outer.on('error', close);

  let head = Buffer.alloc(0);
  const onHead = (chunk: Buffer) => {
    head = Buffer.concat([head, chunk]);
    const end = head.indexOf('\r\n\r\n');
    if (end < 0) {
      if (head.length > MAX_BRIDGE_HEAD) close();
      return;
    }
    outer.off('data', onHead);
    const [statusLine, ...headerLines] = head.subarray(0, end).toString('latin1').split('\r\n');
    const status = Number(statusLine.split(' ')[1]) || 502;
    const headers: Record<string, string | string[]> = {};
    for (const line of headerLines) {
      const at = line.indexOf(':');
      if (at <= 0) continue;
      const name = line.slice(0, at).trim().toLowerCase();
      const value = line.slice(at + 1).trim();
      if (CONNECTION_SPECIFIC.has(name) || name === 'sec-websocket-accept' || name === 'content-length') continue;
      const prior = headers[name];
      headers[name] = prior === undefined ? value : [...(Array.isArray(prior) ? prior : [prior]), value];
    }
    const rest = head.subarray(end + 4);
    if (stream.destroyed) return close();
    // 101: the WebSocket is open; on HTTP/2 that is 200, then the bytes.
    stream.respond({ ':status': status === 101 ? 200 : status, ...headers });
    if (rest.length > 0) stream.write(rest);
    outer.pipe(stream);
    if (status === 101) stream.pipe(outer);
    else outer.on('end', () => stream.end());
  };
  outer.on('data', onHead);
  server.emit(server instanceof TlsServer ? 'secureConnection' : 'connection', inner);
  outer.write(lines.join('\r\n') + '\r\n\r\n');
}

/** A request that arrived over HTTP/2 (`req.httpVersion` is `2.0`). */
export function isHttp2(req: IncomingMessage | Http2ServerRequest): boolean {
  return req.httpVersionMajor === 2;
}
