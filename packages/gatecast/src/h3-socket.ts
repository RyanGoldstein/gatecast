import { Duplex } from 'node:stream';
import type { Server } from 'node:http';
import { Server as TlsServer } from 'node:tls';

/**
 * An HTTP/3 request's private connection, as a socket Node's HTTP server can
 * serve.
 *
 * The addon's QUIC listener turns each HTTP/3 request (or RFC 9220 WebSocket)
 * into an HTTP/1.1 exchange over an in-memory pipe and hands its far end here.
 * Wrapped in this `Duplex` and emitted into the main server
 * (`serveHttp3Pipe`), it is parsed by Node's own HTTP stack —
 * so routes, path policy, auth, hooks and `upgrade` handling run exactly as for
 * TCP. Two facts make that true rather than approximately true:
 *
 * - `remoteAddress` is the QUIC client's, given by Rust as an argument. Nothing
 *   reads a header for it, and one socket carries exactly one client.
 * - `encrypted` is set: HTTP/3 is always TLS, and code inferring the scheme
 *   (`x-forwarded-proto`, `encrypted` in auth metadata) must see https.
 *
 * Rust twin: `gatecast_proxy::h3_bridge`; the pipe is `gatecast_napi::http3::Http3Pipe`.
 */
export interface Http3Pipe {
  read(): Promise<Buffer | null>;
  write(chunk: Buffer): Promise<void>;
  end(): Promise<void>;
}

export class Http3PipeSocket extends Duplex {
  readonly remoteAddress: string;
  readonly remotePort: number;
  readonly remoteFamily: string;
  readonly encrypted = true;
  readonly localAddress = '127.0.0.1';
  readonly localPort = 0;
  private reading = false;

  constructor(private readonly http3Pipe: Http3Pipe, remoteAddress: string, remotePort: number) {
    super({ allowHalfOpen: true });
    this.remoteAddress = remoteAddress;
    this.remotePort = remotePort;
    this.remoteFamily = remoteAddress.includes(':') ? 'IPv6' : 'IPv4';
  }

  override _read(): void {
    if (this.reading) return;
    this.reading = true;
    this.http3Pipe.read().then(
      (chunk) => {
        this.reading = false;
        this.push(chunk);
      },
      (err: unknown) => {
        this.reading = false;
        this.destroy(err instanceof Error ? err : new Error(String(err)));
      },
    );
  }

  override _write(chunk: Buffer, _encoding: BufferEncoding, done: (err?: Error | null) => void): void {
    // ⚠ The callback waits for Rust to take the chunk: the backpressure.
    this.http3Pipe.write(chunk).then(() => done(), (err: unknown) => done(err instanceof Error ? err : new Error(String(err))));
  }

  override _final(done: (err?: Error | null) => void): void {
    this.http3Pipe.end().then(() => done(), () => done());
  }

  // What Node's HTTP server and `ws` call on a socket; meaningless in memory.
  setTimeout(_ms: number, cb?: () => void): this { if (cb) this.once('timeout', cb); return this; }
  setNoDelay(): this { return this; }
  setKeepAlive(): this { return this; }
  ref(): this { return this; }
  unref(): this { return this; }
  address(): { address: string; family: string; port: number } {
    return { address: this.localAddress, family: 'IPv4', port: this.localPort };
  }
}

/**
 * `network.protocol.version` (OpenTelemetry semantic conventions) for a
 * request: `3` when it came through an HTTP/3 pipe — which reaches Node as
 * HTTP/1.1 — else what the parser saw (`2` for HTTP/2, `1.1`, `1.0`). Read
 * from the socket, so a client cannot claim it.
 */
export function protocolVersion(req: { socket?: unknown; httpVersion?: string; httpVersionMajor?: number }): string {
  if (req.socket instanceof Http3PipeSocket) return '3';
  // Handed over by the native listener's QUIC (exchange.ts sets 3.0).
  if (req.httpVersionMajor === 3) return '3';
  if (req.httpVersionMajor === 2) return '2';
  return req.httpVersion ?? '1.1';
}

/**
 * Serve one HTTP/3 pipe on `server`, as the QUIC client at `remoteAddress`.
 *
 * ⚠ An `https` server serves HTTP on `secureConnection`; its `connection`
 * listener expects a TLS handshake and would wait forever for one. The pipe is
 * already past TLS (QUIC terminated it), so it enters where TLS hands off. No
 * client certificate travels with it: `getPeerCertificate` is absent, so the
 * `mtls` method finds no identity rather than a forged one.
 */
export function serveHttp3Pipe(server: Server, pipe: Http3Pipe, remoteAddress: string, remotePort: number): void {
  const socket = new Http3PipeSocket(pipe, remoteAddress, remotePort);
  server.emit(server instanceof TlsServer ? 'secureConnection' : 'connection', socket);
}
