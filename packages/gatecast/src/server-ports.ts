/**
 * `createServer`'s `ports`: which HTTP versions each port serves. HTTP/1.1
 * and HTTP/2 share a TCP listener; HTTP/3 has a UDP (QUIC) listener, which may
 * use the same port number.
 *
 *   ports: { 443: ['1.1', '2', '3'], 8080: ['1.1'] }
 *   ports: [{ port: 80, versions: ['1.1'], tls: false }, { port: 443, versions: ['1.1', '2', '3'] }]
 *
 * One Node `http.Server` — the one `createServer` returns, which the app and
 * gatecast are attached to — serves every request, and never listens itself.
 * In front of it:
 *
 * - **TCP**, one listener per port, TLS or not. Over TLS, ALPN offers that
 *   port's versions and decides; without TLS, a port serving both is told
 *   apart by the HTTP/2 preface (prior knowledge, what gRPC sends — browsers
 *   never speak HTTP/2 without TLS). HTTP/1.1 connections go to the server as
 *   its own `connection`; HTTP/2 ones to one companion HTTP/2 server
 *   (`http2.ts`) that hands each request to the server as `request`.
 * - **UDP**, the native addon's QUIC listener: each HTTP/3 request (and RFC
 *   9220 WebSocket) arrives as an in-memory HTTP/1.1 connection carrying the
 *   QUIC client's address (`h3-socket.ts`). `protocolVersion(req)` says `3`.
 *
 * So routes, auth, gatecast and the app see every version the same way.
 * Browsers find HTTP/3 through `Alt-Svc`, which the TLS ports' responses carry.
 */
import { createServer as createNetServer, type Server as NetServer, type Socket } from 'node:net';
import { createServer as createTlsServer, type TLSSocket } from 'node:tls';
import type { Server } from 'node:http';
import type { ServerOptions as HttpsServerOptions } from 'node:https';
import { createHttp2Companion, sniff, type Http2Companion } from './http2.js';
import { serveHttp3Pipe, type Http3Pipe } from './h3-socket.js';
import { nativeBindings } from './native.js';

export type HttpVersion = '1.1' | '2' | '3';

export interface PortSpec {
  port: number;
  /** The HTTP versions this port serves: `1.1` and `2` over TCP, `3` over UDP. */
  versions: readonly HttpVersion[];
  /** TLS on this port's TCP listener. Default: when `https` is given. HTTP/3 is always TLS. */
  tls?: boolean;
  /** The address the TCP listener binds. Default: every address. Not for HTTP/3, whose listener binds every address. */
  host?: string;
  /**
   * HTTP/3 only: the port `Alt-Svc` advertises, when clients reach this one
   * through another (a load balancer publishing 443 for a pod's 8443).
   * Default: `port`.
   */
  advertise?: number;
}

export type PortsOption = Readonly<Record<number, readonly HttpVersion[]>> | readonly PortSpec[];

/** One bound listener (`server.gatecast.addresses()`). */
export interface ListenerAddress {
  transport: 'tcp' | 'udp';
  port: number;
  host?: string;
  versions: HttpVersion[];
  tls: boolean;
}

const VERSIONS: readonly HttpVersion[] = ['1.1', '2', '3'];

/** The `ports` option, checked: every rule here fails at `createServer`, never at `listen`. */
export function resolvePorts(ports: PortsOption, https: HttpsServerOptions | undefined): PortSpec[] {
  const specs: PortSpec[] = Array.isArray(ports)
    ? (ports as PortSpec[]).map((p) => ({ ...p }))
    : Object.entries(ports as Record<string, HttpVersion[]>).map(([port, versions]) => ({ port: Number(port), versions }));
  if (specs.length === 0) throw new Error('createServer: `ports` names no port');
  const seen = new Set<string>();
  for (const spec of specs) {
    const where = `createServer: ports ${spec.port}`;
    if (!Number.isInteger(spec.port) || spec.port < 0 || spec.port > 65535) throw new Error(`${where}: not a port number`);
    if (!Array.isArray(spec.versions) || spec.versions.length === 0) throw new Error(`${where}: name at least one HTTP version (${VERSIONS.join(', ')})`);
    for (const v of spec.versions) {
      if (!VERSIONS.includes(v)) throw new Error(`${where}: unknown HTTP version ${JSON.stringify(v)} (${VERSIONS.join(', ')})`);
    }
    spec.tls ??= https !== undefined;
    if (spec.tls && !https) throw new Error(`${where}: tls needs the \`https\` option (key and cert)`);
    if (spec.versions.includes('3')) {
      // ⚠ Fails here, as asked for: a server that silently lacks the HTTP/3 it
      // was told to serve looks healthy and is not.
      if (!https) throw new Error(`${where}: HTTP/3 needs the \`https\` option — there is no QUIC without TLS`);
      if (spec.tls === false) throw new Error(`${where}: HTTP/3 is always TLS; tls: false cannot serve it`);
      if (spec.host !== undefined) throw new Error(`${where}: host is for TCP; the HTTP/3 listener binds every address — list HTTP/3 on its own entry without host`);
      pem(https.cert, `${where}: https.cert`);
      pem(https.key, `${where}: https.key`);
      if (nativeBindings()?.Http3Listener === undefined) {
        throw new Error(`${where}: HTTP/3 needs gatecast's native addon (@gatecast/native), which is not available on ${process.platform}-${process.arch}`);
      }
    }
    if (spec.advertise !== undefined && !spec.versions.includes('3')) throw new Error(`${where}: advertise is for an HTTP/3 port`);
    for (const transport of ['tcp', 'udp'] as const) {
      // Port 0 is "any free port": never the same twice.
      if (spec.port === 0 || !spec.versions.some((v) => (v === '3') === (transport === 'udp'))) continue;
      const key = `${transport}/${spec.host ?? '*'}/${spec.port}`;
      if (seen.has(key)) throw new Error(`${where}: listed twice for ${transport.toUpperCase()}`);
      seen.add(key);
    }
  }
  return specs;
}

/** One PEM for QUIC: inline (string or Buffer); not an array, not a file path. */
function pem(value: unknown, what: string): string {
  const text = Buffer.isBuffer(value) ? value.toString('utf8') : value;
  if (typeof text !== 'string' || !text.includes('-----BEGIN')) {
    throw new Error(`${what}: HTTP/3 takes one PEM, as a string or Buffer`);
  }
  return text;
}

/**
 * The `Alt-Svc` each TLS TCP port's responses carry, by its bound port: the
 * HTTP/3 port with the same configured number, else the first; its
 * `advertise`, else the port it bound.
 */
function altSvcFor(tcp: readonly { spec: PortSpec; bound: number }[], udp: readonly { spec: PortSpec; bound: number }[]): Map<number, string> {
  const out = new Map<number, string>();
  if (udp.length === 0) return out;
  for (const { spec, bound } of tcp) {
    if (!spec.tls) continue;
    const target = udp.find((u) => u.spec.port === spec.port) ?? udp[0];
    out.set(bound, `h3=":${target.spec.advertise ?? target.bound}"; ma=86400`);
  }
  return out;
}

export interface PortListeners {
  listen(callback?: () => void): void;
  close(callback?: (err?: Error) => void): void;
  closeAllConnections(): void;
  addresses(): ListenerAddress[];
}

/**
 * Put the listeners in front of `server`. Nothing is bound until `listen`.
 * `server` must be a plain `http.Server` (TLS is the fronts').
 */
export function servePorts(server: Server, specs: readonly PortSpec[], https: HttpsServerOptions | undefined, drain: { preStopMs?: number; drainTimeoutMs?: number } = {}): PortListeners {
  // Node's own, before `createServer` puts the fronts' in their place.
  const closeIdle = server.closeIdleConnections.bind(server);
  const closeAll = server.closeAllConnections.bind(server);
  let companion: Http2Companion | undefined;
  // `server` again for WebSockets over HTTP/2: its own upgrade handling serves them.
  const http2 = (): Http2Companion => (companion ??= createHttp2Companion((req, res) => { server.emit('request', req, res); }, server));
  const http1 = (socket: Socket): void => { server.emit('connection', socket); };

  // Alt-Svc on every response of a TLS port with HTTP/3 beside it. Ahead of
  // gatecast's own interception, so its answers carry it too; the app may
  // still set its own.
  let altSvc = new Map<number, string>();
  if (specs.some((s) => s.versions.includes('3'))) {
    const emit = server.emit.bind(server) as (event: string | symbol, ...args: unknown[]) => boolean;
    server.emit = ((event: string | symbol, ...args: unknown[]) => {
      if (event === 'request') {
        const [req, res] = args as [{ socket?: { localPort?: number } }, { setHeader(n: string, v: string): void; headersSent?: boolean }];
        const value = altSvc.get(req.socket?.localPort ?? -1);
        if (value && !res.headersSent) res.setHeader('alt-svc', value);
      }
      return emit(event, ...args);
    }) as typeof server.emit;
  }

  const tcp: { spec: PortSpec; server: NetServer }[] = [];
  for (const spec of specs) {
    const one = spec.versions.includes('1.1');
    const two = spec.versions.includes('2');
    if (!one && !two) continue;
    if (spec.tls) {
      const front = createTlsServer({ ...https, ALPNProtocols: [...(two ? ['h2'] : []), ...(one ? ['http/1.1'] : [])] } as never);
      front.on('secureConnection', (socket: TLSSocket) => {
        if (socket.alpnProtocol === 'h2') http2().accept(socket);
        else if (one) http1(socket);
        // Only HTTP/2 here, and the client did not negotiate it.
        else socket.destroy();
      });
      front.on('tlsClientError', () => {});
      tcp.push({ spec, server: front });
    } else {
      const front = createNetServer((socket) => {
        if (one && two) sniff(socket, http1, http2().accept);
        else if (two) http2().accept(socket);
        else http1(socket);
      });
      tcp.push({ spec, server: front });
    }
  }

  const udpSpecs = specs.filter((s) => s.versions.includes('3'));
  const udp: { spec: PortSpec; listener: { readonly port: number; stop(): void } }[] = [];
  let listening = false;

  return {
    listen(callback) {
      if (listening) throw new Error('createServer: already listening');
      listening = true;
      let pending = tcp.length;
      const done = (): void => {
        altSvc = altSvcFor(
          tcp.map(({ spec, server: front }) => ({ spec, bound: (front.address() as { port: number }).port })),
          udp.map(({ spec, listener }) => ({ spec, bound: listener.port })),
        );
        server.emit('listening');
        callback?.();
      };
      try {
        for (const spec of udpSpecs) {
          const bindings = nativeBindings()!.Http3Listener!;
          udp.push({
            spec,
            listener: bindings.start(
              { port: spec.port, cert: pem(https!.cert, 'https.cert'), key: pem(https!.key, 'https.key'), ...drain },
              (pipe: Http3Pipe, remoteAddress: string, remotePort: number) => serveHttp3Pipe(server, pipe, remoteAddress, remotePort),
            ),
          });
        }
      } catch (err) {
        for (const u of udp) u.listener.stop();
        server.emit('error', err);
        return;
      }
      if (pending === 0) { process.nextTick(done); return; }
      for (const { spec, server: front } of tcp) {
        front.once('error', (err) => server.emit('error', err));
        front.listen(spec.port, spec.host, () => {
          pending -= 1;
          if (pending === 0) done();
        });
      }
    },

    close(callback) {
      companion?.goAway();
      for (const u of udp.splice(0)) u.listener.stop();
      closeIdle();
      let pending = tcp.length;
      const done = (): void => {
        listening = false;
        server.emit('close');
        callback?.();
      };
      if (pending === 0) { process.nextTick(done); return; }
      for (const { server: front } of tcp) {
        front.close(() => {
          pending -= 1;
          if (pending === 0) done();
        });
      }
    },

    closeAllConnections() {
      companion?.destroyAll();
      closeAll();
    },

    addresses() {
      const out: ListenerAddress[] = [];
      for (const { spec, server: front } of tcp) {
        const address = front.address();
        out.push({
          transport: 'tcp',
          port: address && typeof address === 'object' ? address.port : spec.port,
          ...(spec.host ? { host: spec.host } : {}),
          versions: spec.versions.filter((v) => v !== '3'),
          tls: spec.tls === true,
        });
      }
      for (const { spec, listener } of udp) {
        out.push({ transport: 'udp', port: listener.port, ...(spec.host ? { host: spec.host } : {}), versions: ['3'], tls: true });
      }
      return out;
    },
  };
}
