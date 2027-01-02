import { resolveSrv } from 'node:dns/promises';
import { logPrefix, logInfo } from './log.js';
import { readEnv, readIntEnv } from './env.js';

export interface BackendEntry {
  /** Full URL — use directly, skip SRV lookup */
  url?: string;
  /** Kubernetes service name (resolved via DNS) */
  service?: string;
  /** Explicit port — overrides SRV discovery */
  port?: number;
  /** Protocol, defaults to "http" */
  protocol?: string;
}

export interface ProxyConfig {
  /** Port the proxy listens on. Default: 3000 */
  port: number;
  /** Named backend URLs (resolved), e.g. { default: "http://localhost:4000" } */
  backends: Record<string, string>;
  /**
   * Backends that are functions in this process (`ServerOptions.functions`),
   * by name. Client messages naming one call it instead of a URL.
   */
  functions?: Map<string, import('./functions.js').BackendFunction>;
  /** Optional path prefix to strip before forwarding. e.g. "/proxy" */
  stripPrefix: string;
  /**
   * The AWS credentials a route's `signAws` signs with (`ServerOptions.
   * awsCredentials`). Absent: such a route answers 502.
   */
  awsCredentials?: import('./aws/sigv4.js').AwsCredentialSource;
  /**
   * The `Alt-Svc` value advertising an HTTP/3 listener, or absent.
   *
   * ⚠ A ready-made header value rather than the parts, because the decision of
   * WHETHER to advertise belongs to whoever knows the QUIC listener actually
   * started. Advertising a port nothing is listening on sends clients to a
   * dead socket and costs them a failed connection attempt before they fall
   * back — so this is set only when HTTP/3 is on AND runnable.
   */
  altSvc?: string;
  /**
   * What the proxy has learned about its BACKENDS' HTTP/3 support.
   *
   * Absent means discovery is off. Shared across requests by design — the whole
   * point is that what one response taught us applies to the next.
   */
  upstreamAltSvc?: import('./alt-svc.js').UpstreamAltSvc;
  /**
   * The native HTTP/3 client, when one could be built.
   *
   * ⚠ Absent means the upgrade never happens however many backends advertise
   * it — discovery still records what it learned, so the question "which
   * backends WOULD upgrade" stays answerable on a host with no addon.
   */
  /**
   * How the verified principal is reported to backends.
   *
   * Absent means the default header name with claims omitted — the header is
   * always stripped and conditionally set either way; this only chooses names.
   */
  principalHeader?: import('./principal-header.js').PrincipalHeaderOptions;
  /**
   * How the proxy presents itself to backends over TLS, and what it tells them
   * about the caller's certificate. See `upstream-tls.ts` — the two are
   * separate settings because conflating them produces a backend that believes
   * it is seeing the caller's certificate when it is seeing the proxy's.
   */
  upstreamTls?: import('./upstream-tls.js').UpstreamTlsOptions;
  /** Removed from the `Cookie` header of every forwarded request: the session handoff's cookie (docs/SESSION.md). */
  sessionCookie?: string;
  /** Longest wait for a backend's response headers (`timeouts.backendHeadersMs`); 0 or unset: forever. */
  backendTimeoutMs?: number;
  /** How often an idle SSE stream gets a keep-alive comment (`timeouts.sseKeepAliveMs`); 0: never. */
  sseKeepAliveMs?: number;
  /** Largest WebSocket message accepted (`websocket.maxMessageBytes`). */
  wsMaxMessageBytes?: number;
  /** `limits.rate` (`docs/LIMITS.md` §2); undefined: none. */
  limiter?: import('./rate-limit-core.js').Limiter;
  /** `limits.connections` and `limits.subscriptionsPerConnection` (§3). */
  connectionCaps?: import('./rate-limit-core.js').ConnectionCaps;
  /** The client's address behind trusted proxies (`clientAddress`). */
  clientAddressOf?: (req: import('node:http').IncomingMessage) => string | undefined;
  /**
   * Which forwarding headers to emit — `both` by default.
   *
   * ⚠ `both` because emitting only `Forwarded` (RFC 7239) would be correct and
   * would break the backends that read the `X-` trio, which is most of them.
   */
  forwarded?: import('./forwarded.js').ForwardedMode;
  http3Client?: {
    request(
      authority: string,
      method: string,
      url: string,
      headers: Record<string, string>,
      body: Buffer | null,
    ): Promise<{ status: number; headers: Record<string, string>; body: Buffer }>;
  };
}

export interface ConfigOverrides {
  port?: number;
  backends?: Record<string, string>;

  /**
   * Backends needing resolution — a name to a URL string or a `BackendEntry`
   * (which may name a Kubernetes service for SRV lookup), or the JSON form of
   * that map. Used when `backends` is absent.
   *
   * This library reads no environment: whatever was in `BACKENDS` is read and
   * passed by the host application.
   */
  rawBackends?: string | Record<string, string | BackendEntry>;
  stripPrefix?: string;
}

/**
 * Normalise a backend map, accepting either a URL string or a `BackendEntry`
 * per name. Also accepts the JSON form the host application may be holding.
 */
export function parseBackends(
  raw: string | Record<string, string | BackendEntry>,
): Record<string, BackendEntry> {
  if (!raw || (typeof raw === 'object' && Object.keys(raw).length === 0)) {
    throw new Error('backends are required');
  }

  const parsed: Record<string, string | BackendEntry> =
    typeof raw === 'string' ? (JSON.parse(raw) as Record<string, string | BackendEntry>) : raw;
  const backends: Record<string, BackendEntry> = {};
  for (const [name, value] of Object.entries(parsed)) {
    backends[name] = typeof value === 'string' ? { url: value } : value;
  }

  if (Object.keys(backends).length === 0) {
    throw new Error('BACKENDS must contain at least one entry');
  }

  return backends;
}

/**
 * Resolve a single BackendEntry to a URL string.
 * Priority: explicit port > SRV-discovered port > protocol default (80, or 443 for https).
 */
export async function resolveBackendUrl(name: string, entry: BackendEntry): Promise<string> {
  if (entry.url) return entry.url;

  if (!entry.service) {
    throw new Error(`Backend "${name}" must have either 'url' or 'service'`);
  }

  const protocol = entry.protocol ?? 'http';
  let port = entry.port;

  if (port === undefined) {
    try {
      const records = await resolveSrv(`_${protocol}._tcp.${entry.service}`);
      if (records.length > 0) {
        port = records[0].port;
        logInfo(`${logPrefix()}: SRV lookup for "${name}" (${entry.service}): port ${port}`);
      }
    } catch {
      // SRV lookup failed — fall through to protocol default
    }
  }

  if (port === undefined) {
    port = protocol === 'https' ? 443 : 80;
  }

  return `${protocol}://${entry.service}:${port}`;
}

export async function loadConfig(overrides?: ConfigOverrides): Promise<ProxyConfig> {
  let backends: Record<string, string>;

  if (overrides?.backends) {
    backends = overrides.backends;
  } else {
    if (overrides?.rawBackends === undefined) {
      throw new Error('loadConfig needs either `backends` or `rawBackends`');
    }
    const rawBackends = parseBackends(overrides.rawBackends);
    backends = {};
    for (const [name, entry] of Object.entries(rawBackends)) {
      backends[name] = await resolveBackendUrl(name, entry);
    }
  }

  return {
    port: overrides?.port ?? 3000,
    backends,
    stripPrefix: overrides?.stripPrefix ?? '',
  };
}
