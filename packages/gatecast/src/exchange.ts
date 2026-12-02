/**
 * Requests handed over by the in-process native listener, as DATA.
 *
 * The Rust listener owns the socket; what it will not serve itself (a route
 * with JavaScript hooks, messaging, a route no Rust route matched) reaches
 * JavaScript as an `Exchange` (⇄ `gatecast-napi/src/exchange.rs`): the request
 * head, every connection fact — client address, protocol, TLS version, cipher,
 * ALPN, SNI, the client's certificate chain and whether it verified — and the
 * body to pull. Nothing is written back out as HTTP and parsed again.
 *
 * Here it becomes what the pipeline already takes: a real `IncomingMessage`
 * whose `socket` answers `remoteAddress`, `encrypted`, `authorized`,
 * `getPeerCertificate()` … from those facts, and a response object that sends
 * the status, headers, body and trailers back as data. The server's own
 * `request` and `upgrade` listeners then run unchanged — so routing, auth
 * (`internal` sees the REAL client address; `mtls` the real certificate),
 * hooks, messaging and telemetry are the code TCP uses.
 *
 * An upgrade is bytes by nature: Node's `ws` writes its `101` head and the
 * frames onto a socket, so an upgrade's socket is a byte pipe to the client.
 */
import { Duplex, Writable } from 'node:stream';
import { IncomingMessage, type OutgoingHttpHeaders, type Server } from 'node:http';
import { X509Certificate } from 'node:crypto';

/** The native types (`@gatecast/native`), as this module uses them. */
export interface NativeExchangeTls {
  version?: string | null;
  cipher?: string | null;
  alpnProtocol?: string | null;
  servername?: string | null;
  peerChain: Buffer[];
  authorized: boolean;
}
export interface NativeExchangeConnection {
  remoteAddress?: string | null;
  remotePort?: number | null;
  localAddress?: string | null;
  localPort?: number | null;
  protocol: string;
  tls?: NativeExchangeTls | null;
}
export interface NativeExchangeHead {
  method: string;
  target: string;
  headers: { name: string; value: string }[];
  connection: NativeExchangeConnection;
  upgrade: boolean;
}
export interface NativeExchange {
  readonly head: NativeExchangeHead;
  next(): Promise<Buffer | null>;
  respond(status: number, headers: { name: string; value: string }[]): void;
  write(chunk: Buffer): Promise<void>;
  trailers(pairs: { name: string; value: string }[]): void;
  end(): void;
  abort(): void;
  pipeRead(): Promise<Buffer | null>;
  pipeWrite(chunk: Buffer): Promise<void>;
  pipeEnd(): Promise<void>;
}

/** `CN=a\nO=b` → `{ CN: 'a', O: 'b' }`; a repeated key becomes an array — Node's shape. */
function dn(text: string): Record<string, string | string[]> {
  const out: Record<string, string | string[]> = {};
  for (const line of text.split('\n')) {
    const at = line.indexOf('=');
    if (at <= 0) continue;
    const key = line.slice(0, at);
    const value = line.slice(at + 1);
    const prior = out[key];
    out[key] = prior === undefined ? value : Array.isArray(prior) ? [...prior, value] : [prior, value];
  }
  return out;
}

/** A DER certificate in the shape `TLSSocket.getPeerCertificate()` returns. */
export function peerCertificate(der: Buffer, issuer?: Record<string, unknown>): Record<string, unknown> {
  const cert = new X509Certificate(der);
  return {
    subject: dn(cert.subject),
    issuer: dn(cert.issuer),
    subjectaltname: cert.subjectAltName,
    valid_from: cert.validFrom,
    valid_to: cert.validTo,
    serialNumber: cert.serialNumber,
    fingerprint: cert.fingerprint,
    fingerprint256: cert.fingerprint256,
    fingerprint512: cert.fingerprint512,
    raw: der,
    ...(issuer ? { issuerCertificate: issuer } : {}),
  };
}

/**
 * The connection a handed-over request arrived on, as a socket. Reads come
 * from the facts; for an upgrade it is also the byte pipe to the client.
 */
export class ExchangeSocket extends Duplex {
  readonly remoteAddress?: string;
  readonly remotePort?: number;
  readonly localAddress?: string;
  readonly localPort?: number;
  readonly remoteFamily?: string;
  /** Present only over TLS, as on a `TLSSocket` — `'encrypted' in socket` is how
   *  the pipeline tells (so `declare`: no own property unless assigned). */
  declare readonly encrypted?: true;
  readonly authorized: boolean;
  declare readonly authorizationError?: string;
  readonly alpnProtocol: string | false;
  readonly servername?: string;
  /** `1.1`, `2`, `3` — what the client spoke to the native listener. */
  readonly protocol: string;
  private reading = false;

  constructor(private readonly facts: NativeExchangeConnection, private readonly bytes?: NativeExchange) {
    super({ allowHalfOpen: true });
    this.remoteAddress = facts.remoteAddress ?? undefined;
    this.remotePort = facts.remotePort ?? undefined;
    this.localAddress = facts.localAddress ?? undefined;
    this.localPort = facts.localPort ?? undefined;
    this.remoteFamily = this.remoteAddress?.includes(':') ? 'IPv6' : this.remoteAddress ? 'IPv4' : undefined;
    this.protocol = facts.protocol;
    const tls = facts.tls ?? undefined;
    if (tls) (this as { encrypted?: true }).encrypted = true;
    this.authorized = tls?.authorized === true;
    if (tls && !this.authorized && tls.peerChain.length > 0) (this as { authorizationError?: string }).authorizationError = 'UNABLE_TO_VERIFY_LEAF_SIGNATURE';
    this.alpnProtocol = tls?.alpnProtocol ?? false;
    this.servername = tls?.servername ?? undefined;
  }

  getPeerCertificate(detailed = false): Record<string, unknown> {
    const chain = this.facts.tls?.peerChain ?? [];
    if (chain.length === 0) return {};
    if (!detailed) return peerCertificate(chain[0]);
    // Leaf first; each links its issuer, as Node's detailed form does.
    let issuer: Record<string, unknown> | undefined;
    for (let i = chain.length - 1; i >= 0; i--) issuer = peerCertificate(chain[i], issuer);
    return issuer!;
  }

  getProtocol(): string | null {
    return this.facts.tls?.version ?? null;
  }

  getCipher(): { name: string; standardName: string; version: string } | undefined {
    const tls = this.facts.tls;
    if (!tls?.cipher) return undefined;
    return { name: tls.cipher, standardName: tls.cipher, version: tls.version ?? '' };
  }

  address(): { address: string; family: string; port: number } {
    return { address: this.localAddress ?? '', family: this.localAddress?.includes(':') ? 'IPv6' : 'IPv4', port: this.localPort ?? 0 };
  }

  // What Node's HTTP server and `ws` call on a socket.
  setTimeout(_ms: number, cb?: () => void): this { if (cb) this.once('timeout', cb); return this; }
  setNoDelay(): this { return this; }
  setKeepAlive(): this { return this; }
  ref(): this { return this; }
  unref(): this { return this; }

  override _read(): void {
    if (!this.bytes || this.reading) return;
    this.reading = true;
    this.bytes.pipeRead().then((chunk) => {
      this.reading = false;
      if (this.push(chunk ?? null) && chunk) this._read();
    }, (err: unknown) => this.destroy(err instanceof Error ? err : new Error(String(err))));
  }

  override _write(chunk: Buffer, _encoding: BufferEncoding, done: (err?: Error | null) => void): void {
    if (!this.bytes) { done(); return; }
    this.bytes.pipeWrite(chunk).then(() => done(), (err: unknown) => done(err instanceof Error ? err : new Error(String(err))));
  }

  override _final(done: (err?: Error | null) => void): void {
    if (!this.bytes) { done(); return; }
    this.bytes.pipeEnd().then(() => done(), () => done());
  }

  // ⚠ Destroyed without ending: Rust is told now. Otherwise the client's
  // connection stays open until this object is garbage-collected (seconds).
  override _destroy(err: Error | null, done: (err?: Error | null) => void): void {
    if (!this.bytes || this.writableFinished) { done(err); return; }
    this.bytes.pipeEnd().then(() => done(err), () => done(err));
  }
}

/** Header pairs into a request, with Node's own rules for repeats. */
function request(exchange: NativeExchange, socket: ExchangeSocket): IncomingMessage {
  const head = exchange.head;
  const req = new IncomingMessage(socket as never);
  req.method = head.method;
  req.url = head.target;
  const [major, minor] = head.connection.protocol === '1.0' ? [1, 0] : head.connection.protocol === '1.1' ? [1, 1] : [Number(head.connection.protocol), 0];
  req.httpVersionMajor = major;
  req.httpVersionMinor = minor;
  req.httpVersion = `${major}.${minor}`;
  const raw: string[] = [];
  for (const { name, value } of head.headers) raw.push(name, value);
  // ⚠ Node's own merge (set-cookie as an array, single-valued headers kept
  // once, the rest joined) — the pipeline must see what `http` would build.
  (req as unknown as { _addHeaderLines(lines: string[], n: number): void })._addHeaderLines(raw, raw.length);
  // The body, pulled from Rust as the consumer reads: the backpressure.
  let pulling = false;
  req._read = () => {
    if (pulling) return;
    pulling = true;
    exchange.next().then((chunk) => {
      pulling = false;
      // ⚠ `?? null`: the end arrives as undefined, and only null ends a stream.
      // ⚠ Pull again while there is room: IncomingMessage does not ask for
      // more after a push the way a plain Readable does.
      if (req.push(chunk ?? null) && chunk) req._read(0);
    }, (err: unknown) => req.destroy(err instanceof Error ? err : new Error(String(err))));
  };
  return req;
}

/** Response headers HTTP framing owns; the native listener frames the reply itself. */
const FRAMING = new Set(['connection', 'keep-alive', 'transfer-encoding', 'proxy-connection', 'upgrade']);

/** What the pipeline writes a response to: sent back to Rust as data. */
export class ExchangeResponse extends Writable {
  statusCode = 200;
  statusMessage = '';
  headersSent = false;
  sendDate = false;
  private readonly fields = new Map<string, { name: string; value: number | string | readonly string[] }>();

  constructor(private readonly exchange: NativeExchange, readonly req: IncomingMessage, readonly socket: ExchangeSocket) {
    super();
    // ⚠ The client going away must reach handlers that watch for it (SSE).
    this.once('finish', () => this.emit('close'));
  }

  get finished(): boolean { return this.writableEnded; }

  setHeader(name: string, value: number | string | readonly string[]): this {
    this.fields.set(name.toLowerCase(), { name, value });
    return this;
  }
  getHeader(name: string): number | string | readonly string[] | undefined { return this.fields.get(name.toLowerCase())?.value; }
  getHeaders(): OutgoingHttpHeaders {
    return Object.fromEntries([...this.fields].map(([k, v]) => [k, v.value])) as OutgoingHttpHeaders;
  }
  getHeaderNames(): string[] { return [...this.fields.keys()]; }
  hasHeader(name: string): boolean { return this.fields.has(name.toLowerCase()); }
  removeHeader(name: string): void { this.fields.delete(name.toLowerCase()); }

  writeHead(status: number, message?: string | OutgoingHttpHeaders | unknown[], headers?: OutgoingHttpHeaders | unknown[]): this {
    const fields = typeof message === 'string' ? headers : message;
    if (typeof message === 'string') this.statusMessage = message;
    this.statusCode = status;
    if (Array.isArray(fields)) {
      for (let i = 0; i < fields.length; i += 2) this.setHeader(String(fields[i]), String(fields[i + 1]));
    } else if (fields) {
      for (const [name, value] of Object.entries(fields)) if (value !== undefined) this.setHeader(name, value as string);
    }
    this.sendHead();
    return this;
  }

  flushHeaders(): void { this.sendHead(); }

  addTrailers(trailers: Record<string, string | string[]>): void {
    this.exchange.trailers(pairs(Object.entries(trailers)));
  }

  private sendHead(): void {
    if (this.headersSent) return;
    this.headersSent = true;
    const kept = [...this.fields.values()].filter(({ name }) => !FRAMING.has(name.toLowerCase()));
    this.exchange.respond(this.statusCode, pairs(kept.map(({ name, value }) => [name, value])));
  }

  override _write(chunk: Buffer | string, encoding: BufferEncoding, done: (err?: Error | null) => void): void {
    this.sendHead();
    const bytes = typeof chunk === 'string' ? Buffer.from(chunk, encoding) : chunk;
    // An empty chunk carries nothing, and a response with no body (204, 304,
    // HEAD) may already be closed on the Rust side: writing it would fail.
    if (bytes.length === 0) { done(); return; }
    this.exchange.write(bytes).then(() => done(), (err: unknown) => done(err instanceof Error ? err : new Error(String(err))));
  }

  override _final(done: (err?: Error | null) => void): void {
    this.sendHead();
    this.exchange.end();
    done();
  }

  override _destroy(err: Error | null, done: (err?: Error | null) => void): void {
    if (!this.writableFinished) this.exchange.abort();
    done(err);
  }
}

function pairs(entries: [string, unknown][]): { name: string; value: string }[] {
  const out: { name: string; value: string }[] = [];
  for (const [name, value] of entries) {
    if (value === undefined) continue;
    for (const one of Array.isArray(value) ? value : [value]) out.push({ name, value: String(one) });
  }
  return out;
}

/**
 * Serve one handed-over request on `server` — through its own `request` or
 * `upgrade` listeners, exactly as a request it accepted itself.
 */
export function serveExchange(server: Server, exchange: NativeExchange): void {
  const head = exchange.head;
  if (head.upgrade) {
    const socket = new ExchangeSocket(head.connection, exchange);
    const req = request(exchange, socket);
    if (server.listenerCount('upgrade') === 0) {
      socket.end('HTTP/1.1 501 Not Implemented\r\nConnection: close\r\nContent-Length: 0\r\n\r\n');
      return;
    }
    server.emit('upgrade', req, socket, Buffer.alloc(0));
    return;
  }
  const socket = new ExchangeSocket(head.connection);
  const req = request(exchange, socket);
  const res = new ExchangeResponse(exchange, req, socket);
  server.emit('request', req, res);
}
