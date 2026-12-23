import { createRequire } from 'node:module';
import { readEnv } from './env.js';
import { debugEnabled } from './debug.js';

/**
 * Loading the optional native addon.
 *
 * `@gatecast/native` is an **optional** dependency: it ships
 * prebuilt binaries per platform, and any host without a matching one — or
 * without the package at all — must keep working on the JavaScript path. That
 * makes this module's job mostly about failing safely, and saying so exactly
 * once rather than on every call.
 *
 * Nothing here loads Rust code yet. The addon does not exist; what exists is the
 * contract it has to satisfy and the machinery that decides whether to trust it,
 * both of which have to be right *before* a binary shows up — a loader written
 * afterwards is written to whatever the binary happens to do.
 */

/**
 * The ABI the native addon must implement.
 *
 * Only Class A stages appear here. They are pure functions over strings and
 * buffers, which is what makes them safe to call synchronously across the
 * boundary and what makes them verifiable against the JavaScript implementation
 * by the conformance suite. Class B stages own sockets and state; those arrive
 * with the Rust data plane and will not look like this.
 */
export interface NativeBindings {
  /**
   * Must match `package.json`'s MAJOR version.
   *
   * A binary built against a different major has, by definition, been through a
   * breaking change to these signatures. Loading it would produce corruption
   * rather than an error, so the check is a refusal, not a warning.
   *
   * A FUNCTION rather than a property, which is not cosmetic: napi-rs v2 emits
   * the declaration and the JS glue for a `#[napi] const` but never registers
   * the value, so it arrives `undefined` and every addon would be rejected as
   * invalid. Discovered by building one.
   */
  abiVersion(): number;
  /** The Rust side's debug lines on or off (addons from 0.2.5; older ones lack it). */
  setDebug?(on: boolean): void;

  /**
   * The QUIC listener, when the loaded addon provides one.
   *
   * ⚠ OPTIONAL on the type, because an older addon on a host will not have it.
   * Treating it as always-present would turn "this build predates HTTP/3" into
   * a TypeError at startup instead of the capability simply being unavailable,
   * which is what the rest of the degrade path already handles.
   */
  Http3Listener?: {
    /**
     * Each HTTP/3 request (and RFC 9220 WebSocket) is handed to `onConnection`
     * as a private pipe plus the QUIC client's address — see `h3-socket.ts`.
     */
    start(
      options: {
        port: number;
        cert: string;
        key: string;
        preStopMs?: number;
        drainTimeoutMs?: number;
        /** Behind an AWS NLB: the target's QUIC server ID (base64 or 0x hex). Ignored by an addon from before it existed. */
        quicServerId?: string;
        quicConfigRotation?: number;
      },
      onConnection: (pipe: import('./h3-socket.js').Http3Pipe, remoteAddress: string, remotePort: number) => void,
    ): {
      readonly port: number;
      stop(): void;
      /** A renewal for new handshakes. Absent from an addon that predates it (and that ignores quicServerId). */
      setCertificate?(cert: string, key: string): void;
    };
  };

  /**
   * The HTTP/3 upstream client, when the addon provides one. Optional for the
   * same reason as `Http3Listener`.
   */
  Http3Client?: {
    create(options: { caPem: string; connectTimeoutMs?: number; requestTimeoutMs?: number }): NativeHttp3Client;
  };

  /**
   * The `forward` stage as a native module — see `native-forwarder.ts`.
   * Optional for the same reason as `Http3Listener`.
   */
  /**
   * The `pubsub` stage in Rust: a `gatecast_proxy` transport delivering through
   * `deliver` (`pubsub/native-plugin.ts`). Optional, as the others.
   */
  NativePubSub?: new (name: string, config: string, instanceId: string, publishPath: string, deliver: (topic: string, message: string) => void) => {
    readonly name: string;
    start(): Promise<void>;
    stop(): Promise<void>;
    publish(topic: string, message: string): Promise<void>;
    onSubscribe(topic: string, subscriber: string): Promise<void>;
    onUnsubscribe(topic: string, subscriber: string): Promise<void>;
    onConnectionClosed(subscriber: string): Promise<void>;
  };
  /**
   * The `topics` stage's fan-out in Rust: `gatecast_core::fanout::SubscriptionIndex`
   * (`topics.ts`). Optional, so an older addon leaves the index in JavaScript.
   */
  NativeSubscriptionIndex?: new () => {
    add(connectionId: string, pattern: string): void;
    remove(connectionId: string, pattern: string): void;
    removeConnection(connectionId: string): void;
    subscribers(topic: string): string[];
    wildcardSubscribers(): number;
    clear(): void;
  };
  /**
   * The `codec` stage in Rust: route transcoding through `gatecast_codec`'s
   * `Transcoder` (`route-transcode.ts` `nativeCodec`). Optional, so an older
   * addon simply leaves the stage in JavaScript.
   */
  TranscoderNative?: new (descriptorSet: Buffer, rules: string) => {
    /** JSON `{method, path, body?}`. */
    grpcToRestRequest(rpc: string, frame: Buffer): string;
    /** A FRAMED message. */
    restToGrpcResponse(rpc: string, json: string): Buffer;
  };
  NativeForwarder?: {
    create(options: NativeForwarderOptions): NativeForwarder;
  };

  /** Same semantics as `globMatch` in `glob.ts`: `*` stops at `/`, `**` does not. */
  globMatch(pattern: string, value: string): boolean;
  /**
   * Host semantics: anchored, label-aware (`*` stops at `.`), port-tolerant and
   * case-insensitive. ⚠ NOT the same as `globMatch` — a host carries a port a
   * client chose to send and a casing nobody controls, and matching it as an
   * ordinary glob is how `apm.example.com:443` misses its own route.
   */
  hostMatches(pattern: string, host: string): boolean;

  /** Same semantics as `createMatcher` in `topics.ts` for the glob branch. */
  topicMatch(pattern: string, topic: string): boolean;
}

/** The addon's HTTP/3 client — the shape `ProxyConfig.http3Client` expects. */
export interface NativeHttp3Client {
  request(
    authority: string,
    method: string,
    url: string,
    headers: Record<string, string>,
    body: Buffer | null,
  ): Promise<{ status: number; headers: Record<string, string>; body: Buffer }>;
  readonly handshakes: number;
}

/** How the native forwarder is configured — mirrors `NativeForwarderOptions` in `forwarder.rs`. */
export interface NativeForwarderOptions {
  /** JSON object of backend name → URL. */
  backends: string;
  upstreamCaPem?: string;
  /** The proxy's own certificate for backends requiring mTLS — `upstreamTls.clientCert`, as PEM. */
  upstreamClientCertPem?: string;
  upstreamClientKeyPem?: string;
  forwarded?: string;
  principalHeader?: string;
  /** Also send the verified claims (JSON) in this header — `principalHeader.claimsName`. */
  claimsHeader?: string;
  http3CaPem?: string;
  http3OptOut?: string[];
  /** Longest wait for a backend's response headers, in ms; 0 waits forever. Default 60 000. */
  backendTimeoutMs?: number;
}

export interface NativeHeaderPair {
  name: string;
  value: string;
}

/** Everything the pipeline decided about a request, as data — mirrors `ForwardHead`. */
export interface NativeForwardHead {
  method: string;
  path: string;
  headers: NativeHeaderPair[];
  backend: string;
  principalId?: string;
  principalClaims?: string;
  contentLength?: number;
  /**
   * A BUFFERED body — a hook read or replaced it — sent whole instead of over
   * the pipe. ⚠ What makes a retry possible: Rust replays only a body it holds.
   */
  body?: Buffer;
}

/** The JavaScript end of a chunk pipe INTO Rust — `write()` resolves when the chunk is accepted. */
export interface NativeChunkSink {
  write(chunk: Buffer): Promise<void>;
  finish(): void;
  abort(): void;
  readonly open: boolean;
}

/** The JavaScript end of a chunk pipe OUT of Rust — `next()` until `null`. */
export interface NativeResponseSource {
  next(): Promise<Buffer | null>;
}

/** One request in flight through the native forwarder. */
export interface NativeForwardCall {
  sink(): NativeChunkSink;
  response(): Promise<{ status: number; headers: NativeHeaderPair[] }>;
  body(): NativeResponseSource;
}

export interface NativeForwarder {
  forward(head: NativeForwardHead): NativeForwardCall;
  optOut(backend: string): void;
  allow(backend: string): void;
  liveBackends(): string[];
  /** Retries the native forwarder has made, process-wide. */
  readonly retries: number;
}

/** Why the addon is not in use. `null` when it is. */
export type NativeUnavailableReason =
  | 'disabled'
  | 'not-installed'
  | 'abi-mismatch'
  | 'invalid'
  | 'load-failed';

export interface NativeStatus {
  bindings: NativeBindings | null;
  reason: NativeUnavailableReason | null;
  /** Human-readable detail for the startup log. */
  detail?: string;
}

/** The major version this build of gatecast expects an addon to declare. */
export const EXPECTED_ABI_VERSION = 3;

const NATIVE_PACKAGE = '@gatecast/native';

let cached: NativeStatus | undefined;

/**
 * Validate a loaded module against the ABI.
 *
 * Structural rather than nominal: a native addon is a `.node` binary, so there
 * is no class to instanceof and no way to be sure of anything except by looking
 * at what it exports.
 */
export function validateBindings(mod: unknown): NativeStatus {
  if (typeof mod !== 'object' || mod === null) {
    return { bindings: null, reason: 'invalid', detail: 'addon did not export an object' };
  }
  const candidate = mod as Partial<NativeBindings>;

  if (typeof candidate.abiVersion !== 'function') {
    return { bindings: null, reason: 'invalid', detail: 'addon declares no abiVersion()' };
  }

  let declared: unknown;
  try {
    declared = candidate.abiVersion();
  } catch (err) {
    return {
      bindings: null,
      reason: 'invalid',
      detail: `addon abiVersion() threw: ${err instanceof Error ? err.message : String(err)}`,
    };
  }
  if (typeof declared !== 'number') {
    return { bindings: null, reason: 'invalid', detail: 'addon abiVersion() did not return a number' };
  }
  if (declared !== EXPECTED_ABI_VERSION) {
    return {
      bindings: null,
      reason: 'abi-mismatch',
      detail:
        `addon declares ABI ${declared}, this build expects ` +
        `${EXPECTED_ABI_VERSION} — reinstall ${NATIVE_PACKAGE} at a matching major`,
    };
  }

  for (const name of ['globMatch', 'topicMatch', 'hostMatches'] as const) {
    if (typeof candidate[name] !== 'function') {
      return { bindings: null, reason: 'invalid', detail: `addon is missing ${name}()` };
    }
  }

  return { bindings: candidate as NativeBindings, reason: null };
}

/**
 * Load and validate the addon. Cached — including the failure, so a missing
 * package costs one resolution attempt rather than one per request.
 *
 * `DYNAMIC_PROXY_NO_NATIVE=1` forces the JavaScript path. That exists for
 * bisecting a suspected native bug in an environment where reinstalling is not
 * practical, which is exactly when it is needed and least convenient.
 */
export function loadNative(): NativeStatus {
  if (cached !== undefined) return cached;

  if (readEnv('DYNAMIC_PROXY_NO_NATIVE') !== undefined) {
    cached = { bindings: null, reason: 'disabled', detail: 'DYNAMIC_PROXY_NO_NATIVE is set' };
    return cached;
  }

  try {
    const require = createRequire(import.meta.url);
    cached = validateBindings(require(NATIVE_PACKAGE));
    // The addon's debug lines follow this process's `NODE_DEBUG=gatecast`.
    cached.bindings?.setDebug?.(debugEnabled());
  } catch (err) {
    // MODULE_NOT_FOUND is the ordinary case — the optional dependency was not
    // installed, or no prebuilt binary matches this platform. Anything else is
    // a real load failure (a corrupt binary, a missing libc symbol) and is worth
    // distinguishing, because the remedy is different.
    const code = (err as { code?: string }).code;
    cached =
      code === 'MODULE_NOT_FOUND' || code === 'ERR_MODULE_NOT_FOUND'
        ? { bindings: null, reason: 'not-installed', detail: `${NATIVE_PACKAGE} is not installed` }
        : {
            bindings: null,
            reason: 'load-failed',
            detail: err instanceof Error ? err.message : String(err),
          };
  }
  return cached;
}

/** True when a validated addon is loaded and usable. */
export function nativeAvailable(): boolean {
  return loadNative().bindings !== null;
}

/** The validated bindings, or null. */
export function nativeBindings(): NativeBindings | null {
  return loadNative().bindings;
}

/**
 * One line for the startup summary, or null when nothing needs saying.
 *
 * A plain "not installed" is silent: it is the default state for every
 * deployment that has not opted into the addon, and warning about it would
 * train people to ignore the line. A *broken* addon is not silent — someone
 * installed it and it is not working.
 */
export function describeNative(): string | null {
  const status = loadNative();
  if (status.bindings) return `  native addon: loaded (ABI ${status.bindings.abiVersion()})`;
  if (status.reason === 'not-installed') return null;
  return `  native addon: NOT IN USE — ${status.reason}: ${status.detail}`;
}

/** Test seam: forget the cached result. Not part of the public API. */
export function resetNativeCache(): void {
  cached = undefined;
}
