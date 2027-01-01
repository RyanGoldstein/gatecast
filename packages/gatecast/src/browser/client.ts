/**
 * Browser client library for the host application SSE/WebSocket connections.
 * Compiled by esbuild at runtime and served at /_/client.
 */

// Compile-time constants injected by esbuild `define`.
// Fall back to defaults when evaluated outside of the bundled context.
declare const __CONTROL_PREFIX__: string;
const CONTROL_PREFIX = typeof __CONTROL_PREFIX__ !== 'undefined' ? __CONTROL_PREFIX__ : '/_';
declare const __DEFAULT_PATH__: string;
const DEFAULT_PATH = typeof __DEFAULT_PATH__ !== 'undefined' ? __DEFAULT_PATH__ : '/';
// The served script's worker, by its versioned URL (cached as long as the
// client); unset for `gatecast/client`, which loads `worker.js`.
declare const __WORKER_HASH__: string | undefined;
const WORKER_HASH = typeof __WORKER_HASH__ !== 'undefined' ? __WORKER_HASH__ : undefined;


import { GATECAST_BINARY, GATECAST_JSON, base64ToBytes, bytesToBase64, decodeBinaryFrame, encodeBinaryFrame, type BinaryMetadata } from './protocols';
import { PeerMesh, type MeshOptions, type MeshPeer } from './peer-mesh';

/** What the client needs of a topic's mesh: a `PeerMesh`, or the hub's stand-in for one run in a tab. */
export type MeshLike = Pick<PeerMesh, 'state' | 'writer' | 'join' | 'leave' | 'handleSignal' | 'handleDisconnect' | 'close' | 'publish'>;
import { framesMarked, isGatecastFrame, ownFrame } from './frames';
import { formatMid, parseMid } from './mid';
import { createTopicDeduper, type TopicDeduper } from './dedupe';
import { createTabChannel, tabChannelName, type TabChannel, type TabCopy } from './tab-channel';
import { loadYjs, type YjsDoc, type YjsNamespace } from './yjs-loader';
import {
  TopicLeadership, leadershipFrame, setStateError, stateMessageBytes, toLeader, toState, uploadError,
  type LeadershipOptions, type SetStateError, type TopicLeader, type TopicState,
} from './leadership';
import { Collab, COLLAB_CONTENT_TYPE, COLLAB_GZIP_CONTENT_TYPE, COLLAB_ORIGIN, yjsAdapter, type CollabAdapter, type CollabHost, type CollabOptions, type EmbeddedDocument, type CollabSynced, type CollabPayloadKind, type YjsModule, type YDocLike, type YjsAdapterOptions } from './collab';
import { CoversTracker, coversTracker, type CoversTrackerOptions } from './covers';
import { TopicPresence, applyPresenceFrame, presenceFrame, type PresenceFrame, type PresenceMember, type PresenceWireMember } from './presence';
// Types only: the shared connection builds on this module and registers itself.
import type { SharedConnection as SharedConnectionClass } from './shared/strategies';

// ── Logging ─────────────────────────────────────────────────────────────

const LogLevel = { SILENT: 0, ERROR: 1, WARN: 2, INFO: 3, DEBUG: 4 } as const;
type LogLevelName = keyof typeof LogLevel;
let _logLevel: number = LogLevel.WARN;

const log = {
  debug: (...args: unknown[]) => { if (_logLevel >= LogLevel.DEBUG) console.debug('[MessageClient]', ...args); },
  info:  (...args: unknown[]) => { if (_logLevel >= LogLevel.INFO)  console.log('[MessageClient]', ...args); },
  warn:  (...args: unknown[]) => { if (_logLevel >= LogLevel.WARN)  console.warn('[MessageClient]', ...args); },
  error: (...args: unknown[]) => { if (_logLevel >= LogLevel.ERROR) console.error('[MessageClient]', ...args); },
};

// ── Singleton ───────────────────────────────────────────────────────────

let _singleton: ConnectionLike | null = null;

// ── Types ───────────────────────────────────────────────────────────────

/**
 * How the browser presents its credential when opening a connection.
 *
 * Neither `EventSource` nor `WebSocket` can set request headers, so the bearer
 * token that works for `sendMessage` is unavailable at connect time. These are
 * the options that remain:
 *
 *  - `subprotocol` — WebSocket only. The token rides in `Sec-WebSocket-Protocol`.
 *    The server must echo it back or the browser drops the connection.
 *  - `query` — either transport. Simple, but the token lands in access logs, CDN
 *    logs and browser history; the server rejects it unless explicitly permitted.
 *  - `cookie` — either transport, and the only one that keeps the token out of
 *    the URL. Requires a cookie scoped to the proxy's host, and (cross-origin)
 *    `withCredentials`, which in turn requires the proxy to allow credentials.
 *  - `auto` — `subprotocol` on WebSocket, `query` on SSE. Chosen only when a
 *    token is supplied.
 */
type TokenTransport = 'auto' | 'subprotocol' | 'query' | 'cookie' | 'none';

interface MessageClientOptions {
  /**
   * How many times `subscribe` and `publish` try again when the gateway answers
   * `Unavailable` — its topic authorizer could not answer, often a cold
   * backend — each after the `retryAfterMs` the refusal carries (capped at
   * 30 s). Default 3; 0 passes the refusal straight to the caller. A
   * `Forbidden` is never retried.
   */
  unavailableRetries?: number;
  /** Connection path (SSE/WebSocket endpoint). Default: injected by server or '/'. */
  path?: string;
  /**
   * The gateway's control prefix (`/_`). The served script has it built
   * in; set it when importing `gatecast/client` against a gateway that uses
   * another.
   */
  controlPrefix?: string;
  /** Base URL of the proxy server (e.g. "" for same-origin or "https://proxy.example.com"). */
  baseUrl?: string;
  transport?: 'websocket' | 'sse';
  /**
   * The WebSocket protocol (`docs/TYPED-STREAMS.md`): `'json'` (default,
   * `gatecast.json.v1`) or `'binary'` (`gatecast.binary.v1` — payloads as
   * bytes, no base64; the route must serve it). Either way `publish` and
   * `request` take bytes, and a received message with a payload has `bytes`.
   */
  protocol?: 'json' | 'binary';
  reconnect?: boolean;
  reconnectDelay?: number;
  reconnectMaxDelay?: number;
  reconnectMultiplier?: number;
  headers?: Record<string, string>;
  /**
   * Credential for the connection. A function is re-invoked on every connect and
   * reconnect, which is what keeps a refreshed token from being pinned to the
   * value it had at startup.
   */
  token?: string | (() => string | null | undefined | Promise<string | null | undefined>);
  /** How to present the token when connecting. Default: `auto`. */
  tokenTransport?: TokenTransport;
  /** Query parameter for `query` transport. Default: `access_token`. */
  tokenQueryParam?: string;
  /** Subprotocol prefix for `subprotocol` transport. Default: `bearer.`. */
  tokenSubprotocolPrefix?: string;
  /** Send cookies on a cross-origin SSE connection. Needed for `cookie` transport. */
  withCredentials?: boolean;
  /**
   * A session (`gatecast.session()`, or `createSession` from `gatecast/client`)
   * whose cookie authenticates the connection. Each connect waits for
   * `session.ready()`; a connection refused before it opened gets one fresh
   * token before the next try. With it, the defaults become `cookie` transport
   * and `withCredentials`, unless a `token` is given too.
   */
  session?: SessionLike;
  /**
   * How tabs share one connection (docs/SHARED-CONNECTION.md), for
   * `MessageClient.init` and `SharedConnection.create`:
   * `'auto'` (default) picks the first that works — `'worker'` (a same-origin
   * SharedWorker), `'leader'` (one tab holds the socket for the others) — and
   * otherwise one socket per tab; a name forces that one; `false` is one
   * socket per tab; a `SharedStrategy` is an app's own. A page-wide override
   * beats this: `localStorage['gatecast.shared']` or `window.gatecastShared`.
   */
  shared?: SharedMode | false | SharedStrategy;
  /**
   * Post this client's publishes to the other tabs of this browser that do
   * not share its connection, and deliver theirs at once (`via: 'tab'`;
   * docs/SHARED-CONNECTION.md, "Tabs without a shared connection"). Default
   * true in a page (where there is a `document`), false elsewhere (Node, a
   * worker); a shared connection's hub delivers to its tabs itself.
   */
  tabChannel?: boolean;
}

/** The built-in ways to share a connection. */
type SharedMode = 'auto' | 'worker' | 'frame' | 'leader' | 'tab';

/** A way to share a connection: an app may supply its own (`shared`). */
interface SharedStrategy {
  name: string;
  /** Whether it can run here, for these options. */
  available(options: MessageClientOptions): boolean;
  /** The tab's client. */
  open(options: MessageClientOptions): ConnectionLike;
}

/** What a page's client is, however it is shared: `MessageClient`'s API. */
type ConnectionLike = Pick<MessageClient,
  'connect' | 'disconnect' | 'subscribe' | 'unsubscribe' | 'publish' | 'request' | 'send' | 'sendMessage' | 'refreshToken'
  | 'isConnected' | 'canRequest' | 'connectionId' | 'callbackUrl' | 'baseUrl' | 'logLevel' | 'leadership' | 'presence' | 'collab' | 'whenConnected'
  | 'on' | 'off' | 'addEventListener' | 'onConnect' | 'onMessage' | 'onDisconnect' | 'onError' | 'onTopicMessage' | 'sharedMode'>;

/** What a client needs of a session (`Session` from `./session`). */
interface SessionLike {
  ready(): Promise<unknown>;
  refresh(): Promise<unknown>;
}

interface ConnectInfo {
  connectionId: string;
  callbackUrl: string;
}

interface PendingPubSub {
  resolve: (value: unknown) => void;
  reject: (reason: Error) => void;
  timer: ReturnType<typeof setTimeout>;
  /** Resolve with an error reply too: the caller reads it (`setState`). */
  raw?: boolean;
}

/** What a `byRef` frame names (docs/BY-REFERENCE.md): the URL to GET, the kept frame's size and type, and its topic when it has one. */
interface ByRef { url: string; bytes: number; contentType: string; topic?: string }

/**
 * The `error` event for a `byRef` frame whose GET failed: the message is
 * dropped, the frames behind it go on. `topic`: the topic it was on (a
 * gateway that names it), which the client then joins again (`MessageClient`,
 * "A dropped message").
 */
type ByRefError = Error & { byRef: ByRef; status?: number; topic?: string };

/** One frame waiting its turn behind a `byRef` GET: done once its text (or its failure) is in. */
interface Inbound {
  frame?: string | Record<string, unknown>;
  byRef?: ByRef;
  error?: ByRefError;
  done: boolean;
}

/**
 * A `byRef` frame's reference, or undefined for any other frame. Only the
 * gateway's own (`$gatecast`, docs/BY-REFERENCE.md), and only for this
 * connection's message URL: the GET carries the connection's credentials.
 */
export function byRefOf(data: unknown, messageUrl: string | null): ByRef | undefined {
  if (!data || typeof data !== 'object' || Array.isArray(data) || !isGatecastFrame(data as Record<string, unknown>)) return undefined;
  const ref = (data as Record<string, unknown>).byRef;
  if (!ref || typeof ref !== 'object') return undefined;
  const { url, bytes, contentType, topic } = ref as Record<string, unknown>;
  if (typeof url !== 'string' || !messageUrl || !url.startsWith(messageUrl + '?ref=')) return undefined;
  const out: ByRef = { url, bytes: typeof bytes === 'number' ? bytes : 0, contentType: typeof contentType === 'string' ? contentType : 'application/json' };
  if (typeof topic === 'string') out.topic = topic;
  return out;
}

/** A value a header can carry (printable ASCII): a topic or replay id that is not goes over the socket only. */
const HEADER_SAFE = /^[\x20-\x7e]*$/;

/** One in-flight `request()`, awaiting the frame carrying its `_ref`. */
interface PendingRpc {
  resolve: (value: RpcResult) => void;
  reject: (reason: Error) => void;
  timer: ReturnType<typeof setTimeout>;
}

/** What `request()` resolves with — the backend's reply, correlated. */
interface RpcResult {
  status: number;
  headers: Record<string, unknown>;
  body: unknown;
}

/** What `request()` sends. Every field is optional. */
interface RpcRequestInit {
  method?: string;
  path?: string;
  headers?: Record<string, string>;
  body?: unknown;
  backend?: string;
  /** Client-side give-up, independent of the proxy's own. Default 30000. */
  timeoutMs?: number;
}

/**
 * Shared by both client classes.
 *
 * `request()` differs from `send()` by correlation: each carries a `_ref` the
 * proxy echoes, so several can be in flight on one connection and each promise
 * settles with its own reply. `send()` has no reply — it resolves once written.
 *
 * Resolves for ANY status the backend returns, 404 and 500 included: those are
 * answers, not failures. Rejects only when no answer arrives — a proxy error
 * frame, the client timeout, or a closed socket.
 */
function _makeRequest(
  self: {
    _pendingRpc: Record<string, PendingRpc>;
    _rpcSeq: number;
    sendMessage(data: unknown): Promise<void>;
  },
  init: RpcRequestInit,
): Promise<RpcResult> {
  const ref = 'r' + ++self._rpcSeq + '-' + _generateRef();
  const timeoutMs = init.timeoutMs === undefined ? 30000 : init.timeoutMs;
  const request: Record<string, unknown> = {};
  for (const key of ['method', 'path', 'headers', 'body', 'backend'] as const) {
    if (init[key] !== undefined) request[key] = init[key];
  }
  // A body as bytes rides beside the request (`bytes`, with its content type);
  // `sendMessage` frames it for the connection's protocol.
  const bodyBytes = toBytes(init.body);
  const message: Record<string, unknown> = { _ref: ref, request: request };
  if (bodyBytes) {
    delete request.body;
    const declared = (init.headers as Record<string, string> | undefined)?.['content-type'];
    message.contentType = declared ?? 'application/octet-stream';
    message.bytes = bodyBytes;
  }

  return new Promise<RpcResult>(function (resolve, reject) {
    self._pendingRpc[ref] = {
      resolve: resolve,
      reject: reject,
      timer: setTimeout(function () {
        delete self._pendingRpc[ref];
        reject(new Error('Request timed out after ' + timeoutMs + 'ms'));
      }, timeoutMs),
    };

    self.sendMessage(message).catch(function (err: Error) {
      const pending = self._pendingRpc[ref];
      if (!pending) return;
      delete self._pendingRpc[ref];
      clearTimeout(pending.timer);
      reject(err);
    });
  });
}

/**
 * Settle a pending `request()` from an incoming frame.
 * Returns true when the frame was an RPC reply and has been handled.
 */
function _settleRpc(pending: Record<string, PendingRpc>, data: Record<string, unknown>): boolean {
  // Both RPC and pub-sub use `_ref`; only RPC also carries `response` or
  // `error`, so testing for those keeps the two from stealing each other's
  // frames.
  if (typeof data._ref !== 'string') return false;
  if (!('response' in data) && !('error' in data)) return false;
  const entry = pending[data._ref];
  if (!entry) return false;

  delete pending[data._ref];
  clearTimeout(entry.timer);
  if ('error' in data) {
    const err = data.error as { status?: number; message?: string };
    const error = new Error((err && err.message) || 'Request failed') as Error & { status?: number };
    error.status = err && err.status;
    entry.reject(error);
  } else {
    // An answer's body as bytes (a binary socket: the frame's payload).
    const response = data.response as Record<string, unknown>;
    if (data.bytes instanceof Uint8Array && !('body' in response)) response.body = data.bytes;
    entry.resolve(response as unknown as RpcResult);
  }
  return true;
}

/** Bytes, from anything that holds them; undefined for anything else. */
function toBytes(data: unknown): Uint8Array | undefined {
  if (data instanceof Uint8Array) return data;
  if (typeof ArrayBuffer !== 'undefined' && data instanceof ArrayBuffer) return new Uint8Array(data);
  if (typeof ArrayBuffer !== 'undefined' && ArrayBuffer.isView(data)) return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  return undefined;
}

/**
 * What `publish` takes beside the data: the payload's metadata
 * (docs/TYPED-STREAMS.md); `ephemeral` — delivered to the topic's
 * subscribers but never recorded for replay, so it carries no id and its
 * acknowledgement names none (docs/REPLAY.md); and `direct` — also sent
 * straight to every member of the topic's peer mesh with an open data
 * channel (docs/PEER-MESH.md, "Direct publishes"). Authorized exactly as any publish.
 */
export type PublishOptions = BinaryMetadata & { ephemeral?: boolean; direct?: boolean };

/** How a topic message reached this client (`Message.via`). */
export type MessageVia = 'server' | 'direct' | 'tab';

/** A publish: bytes ride as `bytes` (with a content type), anything else as `data`. */
export function publishMessage(topic: string, data: unknown, options: PublishOptions | undefined): Record<string, unknown> {
  const bytes = toBytes(data);
  const { ephemeral, direct: _direct, ...metadata } = options ?? {};
  const head = ephemeral === true ? { topic, ...metadata, ephemeral: true } : { topic, ...metadata };
  return bytes
    ? { ...head, contentType: metadata.contentType ?? 'application/octet-stream', bytes }
    : { ...head, data };
}

/**
 * A message as `gatecast.json.v1` takes it: `bytes` become `dataBase64` — on
 * an RPC, `request.bodyBase64` with its content type. ⇄ the gateway's own
 * reading of a binary frame.
 */
function bytesForJson(message: Record<string, unknown>): Record<string, unknown> {
  const bytes = toBytes(message.bytes);
  if (!bytes) return message;
  const { bytes: _bytes, ...rest } = message;
  if (typeof rest._ref === 'string' && rest.request && typeof rest.request === 'object') {
    const request = rest.request as Record<string, unknown>;
    const { contentType, ...envelope } = rest;
    return {
      ...envelope,
      request: { ...request, bodyBase64: bytesToBase64(bytes), headers: { ...(request.headers as Record<string, string> | undefined), 'content-type': (contentType as string | undefined) ?? 'application/octet-stream' } },
    };
  }
  return { ...rest, dataBase64: bytesToBase64(bytes) };
}

/** The most topics remembered as left (`_leave`), oldest forgotten first. */
const MAX_LEFT = 1024;

/** A received message with a payload as `dataBase64` gets it as `bytes` too. */
export function withBytes(message: Record<string, unknown>): Record<string, unknown> {
  if (message.bytes === undefined && typeof message.dataBase64 === 'string') {
    const bytes = base64ToBytes(message.dataBase64);
    if (bytes) return { ...message, bytes };
  }
  return message;
}

interface TabInfo {
  tabId: string;
  url: string;
  lastSeen?: number;
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any
type Callback = (...args: any[]) => void;

interface TopicCallbackEntry {
  cb: Callback;
  match?: (topic: string) => boolean;
}

// ── Helpers ─────────────────────────────────────────────────────────────

/**
 * A pub-sub error: its message as before (the gateway's reason, `Forbidden`,
 * `Unavailable`, …), a stable `code` (README, "Errors"), the HTTP `status`
 * when an HTTP call failed, and the wait the gateway asked for.
 */
export type PubSubError = Error & { code: string; status?: number; retryAfterMs?: number };

/** `Forbidden` → `forbidden`, `TooManySubscriptions` → `too_many_subscriptions`, `Connection not found` → `connection_not_found`. */
function codeOf(reason: string): string {
  const code = reason.trim().replace(/([a-z0-9])([A-Z])/g, '$1_$2').replace(/[^A-Za-z0-9]+/g, '_').replace(/^_+|_+$/g, '').toLowerCase();
  return code || 'error';
}

/** An HTTP status as a pub-sub error's code. */
const STATUS_CODES: Record<number, string> = { 400: 'invalid', 401: 'unauthorized', 403: 'forbidden', 404: 'not_found', 409: 'conflict', 413: 'too_large', 429: 'rate_limited', 503: 'unavailable' };

/** An error with a code (and an HTTP status). */
export function codedError(message: string, code: string, status?: number): PubSubError {
  const error = new Error(message) as PubSubError;
  error.code = code;
  if (status !== undefined) error.status = status;
  return error;
}

/**
 * Whether `err` is a pub-sub error (it has a string `code`; README, "Errors"),
 * and, given `code`, one with that code (or one of those codes).
 *
 * @example
 *   try { await client.publish(t, data); }
 *   catch (err) { if (isPubSubError(err, 'forbidden')) showReadOnly(); else throw err; }
 */
export function isPubSubError(err: unknown, code?: string | readonly string[]): err is PubSubError {
  if (!(err instanceof Error) || typeof (err as { code?: unknown }).code !== 'string') return false;
  if (code === undefined) return true;
  const actual = (err as PubSubError).code;
  return typeof code === 'string' ? actual === code : code.includes(actual);
}

/** Bytes (any typed array or `ArrayBuffer`) as standard base64, as the wire's `dataBase64` carries them. */
export function toBase64(bytes: Uint8Array | ArrayBuffer | ArrayBufferView): string {
  const view = bytes instanceof Uint8Array ? bytes
    : ArrayBuffer.isView(bytes) ? new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength)
      : new Uint8Array(bytes);
  return bytesToBase64(view);
}

/** Standard base64 (padded) as bytes; throws on text that is not base64. */
export function fromBase64(text: string): Uint8Array {
  const bytes = typeof text === 'string' ? base64ToBytes(text) : undefined;
  if (!bytes) throw new Error('fromBase64: not base64');
  return bytes;
}

/** `whenConnected()` for any client with `isConnected` and `on('connect')`. */
export function whenConnectedOf(client: { readonly isConnected: boolean; on(event: 'connect', handler: () => void): () => void }, timeoutMs?: number): Promise<void> {
  if (client.isConnected) return Promise.resolve();
  return new Promise((resolve, reject) => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const off = client.on('connect', () => { if (timer) clearTimeout(timer); off(); resolve(); });
    if (timeoutMs !== undefined) {
      timer = setTimeout(() => { off(); reject(codedError('Not connected within ' + timeoutMs + ' ms', 'timeout')); }, timeoutMs);
    }
  });
}

/** A failed HTTP call (a message POST): `<what> failed: <status>`, coded by its status. */
function httpError(what: string, status: number): PubSubError {
  return codedError(`${what} failed: ${status}`, STATUS_CODES[status] ?? 'http_error', status);
}

/** A pub-sub refusal as an Error: its message the reason (`Forbidden`, `Unavailable`), its code, and the wait the gateway asked for. */
function pubSubError(data: Record<string, unknown>): PubSubError {
  const reason = typeof data.data === 'string' ? data.data : typeof data.error === 'string' ? data.error : 'Pub-sub error';
  const error = codedError(reason, codeOf(reason));
  if (typeof data.retryAfterMs === 'number' && data.retryAfterMs >= 0) error.retryAfterMs = data.retryAfterMs;
  return error;
}

/** Longest wait between retries, whatever the gateway asks. */
const MAX_UNAVAILABLE_WAIT_MS = 30000;

/**
 * `operation`, tried again up to `retries` times while the gateway answers
 * `Unavailable`, each after the refusal's `retryAfterMs` (default 2 s).
 * Anything else — `Forbidden`, a timeout, a closed connection — is the
 * caller's at once.
 */
export function retryUnavailable<T>(operation: () => Promise<T>, retries: number): Promise<T> {
  return operation().catch((err: Error & { retryAfterMs?: number }) => {
    if (retries <= 0 || !(err instanceof Error) || (err.message !== 'Unavailable' && (err as { code?: string }).code !== 'unavailable')) throw err;
    const wait = Math.min(err.retryAfterMs ?? 2000, MAX_UNAVAILABLE_WAIT_MS);
    log.debug('Unavailable; retrying in', wait, 'ms');
    return new Promise<T>((resolve, reject) => {
      setTimeout(() => { retryUnavailable(operation, retries - 1).then(resolve, reject); }, wait);
    });
  });
}

const BASE64URL = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_';

/**
 * A fresh `_ref`: 128 random bits (22 base64url characters) from the platform's
 * CSPRNG, so no one can guess another connection's pending call. Only the
 * connection itself sees its refs (the gateway drops a publish's `_ref` from
 * what subscribers get); this keeps that true if one ever leaks.
 */
export function _generateRef(): string {
  const c = typeof crypto !== 'undefined' ? crypto : undefined;
  if (c?.getRandomValues) {
    // 128 random bits as 22 base64url characters (no `btoa`: not every worker or sandbox has it).
    const bytes = c.getRandomValues(new Uint8Array(16));
    let out = '';
    let bits = 0;
    let value = 0;
    for (let i = 0; i < bytes.length; i++) {
      value = (value << 8) | bytes[i];
      bits += 8;
      while (bits >= 6) { bits -= 6; out += BASE64URL[(value >> bits) & 63]; }
    }
    if (bits > 0) out += BASE64URL[(value << (6 - bits)) & 63];
    return out;
  }
  return Math.random().toString(36).slice(2) + Date.now().toString(36);
}

function _generateTabId(): string {
  const arr = new Uint8Array(8);
  if (typeof crypto !== 'undefined' && crypto.getRandomValues) {
    crypto.getRandomValues(arr);
  } else {
    for (let i = 0; i < arr.length; i++) {
      arr[i] = Math.floor(Math.random() * 256);
    }
  }
  let hex = '';
  for (let j = 0; j < arr.length; j++) {
    hex += ('0' + arr[j].toString(16)).slice(-2);
  }
  return hex;
}

function _emit(cbs: Callback[], ...args: unknown[]): void {
  for (let i = 0; i < cbs.length; i++) {
    try {
      cbs[i](...args);
    } catch (e) {
      log.error('callback error:', e);
    }
  }
}

function _globToRegex(pattern: string): RegExp {
  let regex = '';
  let i = 0;
  while (i < pattern.length) {
    const ch = pattern[i];
    if (ch === '*') {
      if (pattern[i + 1] === '*') {
        regex += '.*';
        i += 2;
      } else {
        regex += '[^/]*';
        i += 1;
      }
    } else if ('.+?^${}()|[]\\'.includes(ch)) {
      regex += '\\' + ch;
      i += 1;
    } else {
      regex += ch;
      i += 1;
    }
  }
  return new RegExp('^' + regex + '$');
}

function _createMatcher(pattern: string | RegExp): (topic: string) => boolean {
  if (pattern instanceof RegExp) {
    return (topic) => pattern.test(topic);
  }
  if (pattern.includes('*')) {
    const re = _globToRegex(pattern);
    return (topic) => re.test(topic);
  }
  return (topic) => topic === pattern;
}

/**
 * Where each topic was left, for resuming after a reconnect (docs/REPLAY.md):
 * the last replay id received, sent as `since` on the next subscribe; and the
 * recent ids, so a message delivered both live and replayed is seen once.
 */
class ReplayCursor {
  private readonly last = new Map<string, string>();
  private readonly recent = new Map<string, string[]>();
  /**
   * Pattern subscriptions (`chat.*`): the gateway's `at` from the last reply,
   * and the last id per topic received under the pattern — up to
   * `MAX_PATTERN_TOPICS`; more, and the next resume asks for nothing it cannot
   * answer (a gap).
   */
  private readonly patterns = new Map<string, { match: (topic: string) => boolean; at?: number; topics: Map<string, string>; overflow: boolean }>();

  /** False when this id was already delivered on this topic. */
  accept(topic: string, id: unknown): boolean {
    if (typeof id !== 'string') return true;
    const seen = this.recent.get(topic) ?? [];
    if (seen.includes(id)) return false;
    seen.push(id);
    if (seen.length > 256) seen.shift();
    this.recent.set(topic, seen);
    this.last.set(topic, id);
    for (const p of this.patterns.values()) {
      if (!p.match(topic)) continue;
      if (p.topics.has(topic) || p.topics.size < MAX_PATTERN_TOPICS) p.topics.set(topic, id);
      else p.overflow = true;
    }
    return true;
  }

  since(topic: string): string | undefined {
    return this.last.get(topic);
  }

  /** A pattern's resume (`{ topics, at }`), once a reply gave it an `at`; with too many topics, no `at` (a gap). */
  patternSince(pattern: string): { topics: Record<string, string>; at?: number } | undefined {
    const p = this.patterns.get(pattern);
    if (!p || p.at === undefined) return undefined;
    return { topics: Object.fromEntries(p.topics), ...(p.overflow ? {} : { at: p.at }) };
  }

  /** A pattern subscription was sent: start following it. */
  watchPattern(pattern: string): void {
    if (!this.patterns.has(pattern)) this.patterns.set(pattern, { match: _createMatcher(pattern), topics: new Map(), overflow: false });
  }

  /** The reply to a pattern subscribe: its `at` is where the next resume starts new topics. */
  patternSubscribed(pattern: string, ack: unknown): void {
    const p = this.patterns.get(pattern);
    const at = (ack as { data?: { at?: unknown } } | undefined)?.data?.at;
    if (!p || typeof at !== 'number') return;
    p.at = at;
    p.overflow = false;
  }

  /** Resume `topic` from `id` (one the app stored), as if it had just been delivered. */
  seed(topic: string, id: string): void {
    this.accept(topic, id);
    this.last.set(topic, id);
  }


  /** Forget `topic`: its resume position and its repeat window (an unsubscribe, a fresh join). */
  forget(topic: string): void {
    this.last.delete(topic);
    this.recent.delete(topic);
    this.patterns.delete(topic);
  }
}

/** `subscribe` options. */
export interface SubscribeOptions {
  /**
   * Resume from this message id — one the app stored, e.g. across a process
   * restart. The gateway sends what was recorded after it, then the reply;
   * or reports a gap (`on('gap')`) when it cannot (docs/REPLAY.md). Without
   * it, the client resumes from the last id it received on this topic, if any.
   */
  since?: string;
  /**
   * Join afresh, whatever this client received on the topic before: no
   * `since`, and the topic's resume position, repeat window and kept state
   * are forgotten, so a topic with state sends its state and the replay after
   * it (docs/LEADERSHIP.md) and nothing replayed is dropped as a repeat.
   */
  fresh?: boolean;
}

/** The most topics a pattern resume names. ⇄ the gateway's `MAX_PATTERN_TOPICS`. */
const MAX_PATTERN_TOPICS = 256;

/** A subscribe frame, resuming where the topic was left when there is a place. */
function subscribeFrame(topic: string, cursor: ReplayCursor, options?: SubscribeOptions): Message | Record<string, unknown> {
  // A pattern resumes per topic it matched (docs/REPLAY.md); `since` names one topic's id, so not here.
  if (topic.includes('*')) {
    cursor.watchPattern(topic);
    const resume = cursor.patternSince(topic);
    return resume ? { topic, action: 'subscribe', since: resume } : new Message(topic, { action: 'subscribe' });
  }
  if (options?.fresh) { cursor.forget(topic); return new Message(topic, { action: 'subscribe' }); }
  if (options?.since) cursor.seed(topic, options.since);
  const since = cursor.since(topic);
  return since ? { topic, action: 'subscribe', since } : new Message(topic, { action: 'subscribe' });
}

/** The reply said the resume could not be exact: the app must reload the topic. */
function isGap(ack: unknown): boolean {
  return Boolean(ack && typeof ack === 'object' && (ack as { data?: { gap?: unknown } }).data?.gap === true);
}

/** A topic is joined again after a dropped message at most this often (`_recover`). */
const RECOVER_EVERY_MS = 5000;

/** Replies to a pub-sub request — on a shared connection, possibly another tab's. */
const SHARED_REPLY_ACTIONS = new Set(['subscribed', 'unsubscribed', 'published', 'error']);

function _emitTopicMessage(entries: TopicCallbackEntry[], msg: Message): void {
  const topic = msg.topic;
  for (let i = 0; i < entries.length; i++) {
    try {
      if (!entries[i].match || entries[i].match!(topic)) {
        entries[i].cb(msg);
      }
    } catch (e) {
      log.error('callback error:', e);
    }
  }
}

// ── Message class ───────────────────────────────────────────────────────

/**
 * MessageClient.Message — pub-sub message class.
 * Any JSON object with a string "topic" property is a pub-sub message.
 */
class Message {
  topic: string;
  action?: string;
  sender?: string;
  data?: unknown;
  /** A payload as bytes (`gatecast.binary.v1`, or `dataBase64` decoded). */
  bytes?: Uint8Array;
  /** The payload's metadata, as the publisher sent it (docs/TYPED-STREAMS.md). */
  contentType?: string;
  filename?: string;
  correlationId?: string;
  meta?: Record<string, unknown>;
  _ref?: string;
  /** The gateway's replay id, on a message from a topic it records (docs/REPLAY.md). */
  id?: string;
  /** Published with `{ ephemeral: true }`: delivered live, never recorded, so without an id (docs/REPLAY.md). */
  ephemeral?: true;
  /**
   * The message id, `<connectionId>.<seq>`: the publishing connection's, on
   * every client publish (the gateway keeps it only when it is the
   * publisher's own). A copy with a `mid` already delivered is dropped.
   */
  mid?: string;
  /**
   * How it reached this client: `server` (the gateway), `direct` (a peer's
   * data channel, `publish(…, { direct: true })`), `tab` (a sibling tab of
   * this browser). Only a `server` copy has a replay `id`.
   */
  via?: MessageVia;

  constructor(topic: string, action?: string, options?: { sender?: string; data?: unknown; _ref?: string });
  constructor(topic: string, options?: { action?: string; sender?: string; data?: unknown; _ref?: string });
  constructor(topic: string, actionOrOptions?: string | { action?: string; sender?: string; data?: unknown; _ref?: string }, options?: { sender?: string; data?: unknown; _ref?: string }) {
    this.topic = topic;
    if (typeof actionOrOptions === 'string') {
      this.action = actionOrOptions;
      if (options) {
        if (options.sender !== undefined) this.sender = options.sender;
        if (options.data !== undefined) this.data = options.data;
        if (options._ref !== undefined) this._ref = options._ref;
      }
    } else if (actionOrOptions) {
      if (actionOrOptions.action !== undefined) this.action = actionOrOptions.action;
      if (actionOrOptions.sender !== undefined) this.sender = actionOrOptions.sender;
      if (actionOrOptions.data !== undefined) this.data = actionOrOptions.data;
      if (actionOrOptions._ref !== undefined) this._ref = actionOrOptions._ref;
    }
  }

  static subscribe(topic: string): Message {
    return new Message(topic, { action: 'subscribe' });
  }

  static unsubscribe(topic: string): Message {
    return new Message(topic, { action: 'unsubscribe' });
  }

  static publish(topic: string, data: unknown): Message {
    return new Message(topic, { data });
  }

  static from(obj: { topic: string; action?: string; sender?: string; data?: unknown; _ref?: string; id?: unknown } & Record<string, unknown>): Message {
    const message = new Message(obj.topic, obj);
    if (typeof obj.id === 'string') message.id = obj.id;
    if (obj.ephemeral === true) message.ephemeral = true;
    if (typeof obj.mid === 'string') message.mid = obj.mid;
    if (obj.bytes instanceof Uint8Array) message.bytes = obj.bytes;
    for (const field of ['contentType', 'filename', 'correlationId'] as const) {
      if (typeof obj[field] === 'string') message[field] = obj[field] as string;
    }
    if (obj.meta && typeof obj.meta === 'object' && !Array.isArray(obj.meta)) message.meta = obj.meta as Record<string, unknown>;
    return message;
  }

  isSubscribe(): boolean {
    return this.action === 'subscribe';
  }

  isUnsubscribe(): boolean {
    return this.action === 'unsubscribe';
  }

  toJSON(): Record<string, unknown> {
    const obj: Record<string, unknown> = { topic: this.topic };
    if (this.action !== undefined) obj.action = this.action;
    if (this.sender !== undefined) obj.sender = this.sender;
    if (this.data !== undefined) obj.data = this.data;
    if (this._ref !== undefined) obj._ref = this._ref;
    for (const field of ['contentType', 'filename', 'correlationId', 'meta'] as const) {
      if (this[field] !== undefined) obj[field] = this[field];
    }
    if (this.ephemeral === true) obj.ephemeral = true;
    if (this.mid !== undefined) obj.mid = this.mid;
    return obj;
  }
}

// ── MessageClient class ───────────────────────────────────────────────────────

/**
 * MessageClient — browser client for the host application persistent connections.
 *
 * @example
 *   const client = new MessageClient({ path: '/events', transport: 'sse' });
 *   client.onConnect((info) => console.log('Connected:', info.connectionId));
 *   client.onMessage((data) => console.log('Message:', data));
 *   client.onDisconnect(() => console.log('Disconnected'));
 *   client.onError((err) => console.error('Error:', err));
 *   client.connect();
 *
 *   // Later:
 *   client.sendMessage({ query: 'test' });
 *   client.disconnect();
 */
class MessageClient {
  // Static properties (assigned after class declarations)
  /** The shared connection (`shared/`), once registered: `SharedConnection.create(options)`. */
  static SharedConnection: typeof SharedConnectionClass;
  static Channel: typeof Channel;
  static Message: typeof Message;
  static isSharedWorkerSupported: boolean;
  static isBroadcastChannelSupported: boolean;

  // Singleton API (assigned after class declarations)
  static init: (pathOrOptions?: string | MessageClientOptions, options?: MessageClientOptions) => ConnectionLike;
  static destroy: () => void;
  static readonly instance: ConnectionLike | null;
  static logLevel: string;
  static baseUrl: string;
  static send: (data: unknown) => Promise<void>;
  static connect: () => void;
  static disconnect: () => void;
  static subscribe: (topic: string) => Promise<unknown>;
  static unsubscribe: (topic: string) => Promise<unknown>;
  static publish: (topic: string, data: unknown) => Promise<unknown>;
  static readonly isConnected: boolean;
  static readonly connectionId: string | null;
  /** The singleton's `request()`. */
  static request: (init?: RpcRequestInit) => Promise<RpcResult>;
  /** Whether the singleton can carry a `request()` now (`canRequest`). */
  static readonly canRequest: boolean;

  private _baseUrl: string;
  private _path: string;
  private _prefix: string;
  private _transport: 'websocket' | 'sse';
  private _unavailableRetries: number;
  private _protocol: 'json' | 'binary';
  private _reconnect: boolean;
  private _reconnectDelay: number;
  private _reconnectMaxDelay: number;
  private _reconnectMultiplier: number;
  private _headers: Record<string, string>;
  private _token: MessageClientOptions['token'];
  private _tokenTransport: TokenTransport;
  private _tokenQueryParam: string;
  private _tokenSubprotocolPrefix: string;
  private _withCredentials: boolean;
  private _session: SessionLike | undefined;
  /** A fresh token was already asked for since the last good connect. */
  private _sessionRefreshed = false;

  private _conn: WebSocket | EventSource | null = null;
  private _connectionId: string | null = null;
  /** Peer meshes by topic — see `mesh()`. */
  /** Per topic, its mesh: a `PeerMesh`, or on a shared connection's hub the browser's member run in a tab (`_attachMesh`). */
  private _meshes = new Map<string, MeshLike>();
  private _callbackUrl: string | null = null;
  private _messageUrl: string | null = null;
  /** The greeting said the gateway marks its own frames (`frames: 1`): `revoked`, `expired` and `signal` then need `$gatecast`. */
  private _framesMarked = false;
  private _connected = false;
  private _intentionalClose = false;
  private _currentDelay: number;

  private _onConnectCbs: Callback[] = [];
  private _onMessageCbs: Callback[] = [];
  private _onDirectMessageCbs: Callback[] = [];
  private _onDisconnectCbs: Callback[] = [];
  private _onErrorCbs: Callback[] = [];
  private _onExpiredCbs: Array<() => void> = [];
  private _onRevokedCbs: Array<(topic: string) => void> = [];
  private _onTopicMessageCbs: TopicCallbackEntry[] = [];
  private _onGapCbs: Callback[] = [];
  /** A copy of a message already delivered (the same `mid`): its replay id, for `covers`. */
  private _onDuplicateCbs: TopicCallbackEntry[] = [];
  private _cursor = new ReplayCursor();
  /**
   * Each message once per topic, however many ways it came (`dedupe.ts`);
   * a topic left is forgotten, so joining it again delivers its replay.
   */
  private _dedupe: TopicDeduper = createTopicDeduper();
  /** This connection's message ids: the connection they are of, and the last sequence number. */
  private _midConnection: string | null = null;
  private _midSeq = 0;
  /**
   * The topics where a publish of this connection was accepted: only there
   * are this client's publishes posted to sibling tabs at once (the writer
   * rule, docs/SHARED-CONNECTION.md). Forgotten with the connection, and on a refusal.
   */
  private _writerTopics = new Set<string>();
  private _tabChannelWanted: boolean;
  private _tabs: TabChannel | null = null;
  /** Subscribed topics and patterns, as matchers: where sibling tabs' copies are delivered. */
  private _subscriptions = new Map<string, (topic: string) => boolean>();
  /**
   * Topics and patterns `subscribe()` was called for and not `unsubscribe()`:
   * their messages are taken from the call on (a join's state and replay come
   * before its reply).
   */
  private _wanted = new Map<string, (topic: string) => boolean>();
  /**
   * Topics and patterns unsubscribed and not subscribed again: what still
   * arrives for them (it was on its way) is dropped, neither delivered nor
   * counted, so the next subscribe joins afresh.
   */
  private _left = new Map<string, (topic: string) => boolean>();
  /** The gateway said the peer mesh is off (`Unsupported`): collab does not try to join again. */
  private _meshOff = false;
  /** Topics whose mesh `collab()` joined itself (and leaves when it closes). */
  private _autoMeshes = new Set<string>();
  private _pendingPubSub: Record<string, PendingPubSub> = {};
  /** Open leadership handles by topic — see `leadership()`: each call has its own. */
  private _leaderships = new Map<string, Set<TopicLeadership>>();
  /** The exact topics subscribed (acknowledged, not unsubscribed). */
  private _subscribed = new Set<string>();
  /** When each topic was last joined again after a dropped message (`_recover`). */
  private _recovered = new Map<string, number>();
  /** Open collabs by topic — see `collab()`. */
  private _collabs = new Map<string, Collab>();
  /** What this connection was last told of each topic's leadership, for a `leadership()` opened later. */
  private _leads = new Map<string, { leader: TopicLeader | null; state?: TopicState | null }>();
  /** Open presence handles by topic — see `presence()`: each call has its own. */
  private _presences = new Map<string, Set<TopicPresence<any>>>(); // eslint-disable-line @typescript-eslint/no-explicit-any
  /** Each topic's members, as this connection was last told (absent: not told, or cleared). */
  private _present = new Map<string, PresenceWireMember[]>();
  /** Frames held behind a `byRef` GET, in arrival order. */
  private _inbox: Inbound[] = [];
  /** Bumped on every close: a GET answering after it belongs to a connection that is gone. */
  private _socketEpoch = 0;
  _pendingRpc: Record<string, PendingRpc> = {};
  _rpcSeq = 0;

  constructor(options?: MessageClientOptions) {
    options = options || {};
    this._baseUrl = (options.baseUrl || '').replace(/\/$/, '');
    this._path = options.path || DEFAULT_PATH;
    this._prefix = '/' + (options.controlPrefix ?? CONTROL_PREFIX).replace(/^\/+|\/+$/g, '');
    this._transport = options.transport || 'websocket';
    this._unavailableRetries = Math.max(0, options.unavailableRetries ?? 3);
    this._protocol = options.protocol === 'binary' ? 'binary' : 'json';
    this._reconnect = options.reconnect !== false;
    this._reconnectDelay = options.reconnectDelay || 1000;
    this._reconnectMaxDelay = options.reconnectMaxDelay || 30000;
    this._reconnectMultiplier = options.reconnectMultiplier || 2;
    this._headers = options.headers || {};
    this._token = options.token;
    this._session = options.session;
    const sessionCookie = this._session !== undefined && options.token === undefined;
    this._tokenTransport = options.tokenTransport || (sessionCookie ? 'cookie' : 'auto');
    this._tokenQueryParam = options.tokenQueryParam || 'access_token';
    this._tokenSubprotocolPrefix = options.tokenSubprotocolPrefix || 'bearer.';
    this._withCredentials = options.withCredentials ?? sessionCookie;
    this._currentDelay = this._reconnectDelay;
    this._tabChannelWanted = options.tabChannel ?? typeof document !== 'undefined';
  }

  /** The session's cookie in place, when there is a session. A failure still connects: the server decides. */
  private _sessionReady(): Promise<void> {
    if (!this._session) return Promise.resolve();
    return this._session.ready().then(() => undefined, (err: unknown) => {
      log.warn('session not ready; connecting anyway', err);
    });
  }

  // -- Internal: credentials --

  /** Resolve the configured token. A function is re-invoked on every connect. */
  private _resolveToken(): Promise<string | null> {
    const source = this._token;
    if (!source) return Promise.resolve(null);
    if (typeof source === 'string') return Promise.resolve(source || null);
    return Promise.resolve(source()).then((value) => value || null);
  }

  /** The transport actually used, resolving `auto` for the current connection type. */
  private _effectiveTokenTransport(): TokenTransport {
    if (this._tokenTransport !== 'auto') return this._tokenTransport;
    // A WebSocket can carry the token out of the URL; SSE cannot.
    return this._transport === 'websocket' ? 'subprotocol' : 'query';
  }

  /** Append the token as a query parameter, preserving any existing query. */
  private _withTokenQuery(url: string, token: string | null): string {
    if (!token) return url;
    const sep = url.indexOf('?') === -1 ? '?' : '&';
    return url + sep + encodeURIComponent(this._tokenQueryParam) + '=' + encodeURIComponent(token);
  }

  // -- Public API --

  /** Establish the persistent connection. Requires a baseUrl (via constructor or .baseUrl setter). */
  connect(): void {
    if (!this._baseUrl) {
      log.warn('connect() called without baseUrl — set .baseUrl first');
      return;
    }
    this._intentionalClose = false;
    this._currentDelay = this._reconnectDelay;
    log.info('connecting', this._path, this._transport, this._baseUrl);
    this._openTabs();

    if (this._transport === 'sse') {
      this._connectSSE();
    } else {
      this._connectWS();
    }
  }

  /** Close the connection. Does not trigger auto-reconnect. */
  disconnect(): void {
    log.info('disconnecting');
    this._intentionalClose = true;
    this._cleanup();
    this._tabs?.close();
    this._tabs = null;
  }

  /**
   * Get the base URL.
   */
  get baseUrl(): string { return this._baseUrl; }

  /**
   * Set or change the base URL. If not already connected, automatically connects.
   * @example client.baseUrl = 'http://localhost:3000'
   */
  set baseUrl(url: string) {
    this._baseUrl = url.replace(/\/$/, '');
    log.info('baseUrl set to', this._baseUrl);
    if (!this._connected) {
      this.connect();
    }
  }

  /**
   * Get the current log level name.
   * @example client.logLevel // 'WARN'
   */
  get logLevel(): string {
    for (const k in LogLevel) {
      if (LogLevel[k as LogLevelName] === _logLevel) return k;
    }
    return 'WARN';
  }

  /**
   * Set the log level. Controls which messages appear in the console.
   * Levels: 'SILENT' | 'ERROR' | 'WARN' | 'INFO' | 'DEBUG'. Default: 'WARN'.
   * @example client.logLevel = 'DEBUG'
   */
  set logLevel(level: string) {
    const upper = level.toUpperCase() as LogLevelName;
    const val = LogLevel[upper];
    if (val === undefined) throw new Error('Invalid log level: ' + level + '. Use: SILENT, ERROR, WARN, INFO, DEBUG');
    _logLevel = val;
  }

  /** Alias for sendMessage(). */
  send(data: unknown): Promise<void> {
    return this.sendMessage(data);
  }

  /** Send a request and await its correlated reply. See `_makeRequest`. */
  request(init: RpcRequestInit = {}): Promise<RpcResult> {
    return _makeRequest(this, init);
  }

  /**
   * Send a message to the backend.
   * For WebSocket: sends directly over the socket.
   * For SSE: POSTs to /_/message/{connectionId}.
   */
  sendMessage(data: unknown): Promise<void> {
    // `gatecast.binary.v1`: one binary frame — the message as its header, its
    // `bytes` (or a string's UTF-8) as the payload.
    if (this._transport === 'websocket' && this._conn && this._protocol === 'binary') {
      const plain = data instanceof Message ? data.toJSON() : data;
      let frame: Uint8Array;
      if (typeof plain === 'string') {
        frame = encodeBinaryFrame({ contentType: 'text/plain' }, new TextEncoder().encode(plain));
      } else {
        const { bytes, ...header } = (plain ?? {}) as Record<string, unknown>;
        frame = encodeBinaryFrame(header, toBytes(bytes) ?? new Uint8Array(0));
      }
      log.debug('sendMessage (binary)', frame.length);
      (this._conn as WebSocket).send(frame);
      return Promise.resolve();
    }
    const body = data && typeof data === 'object' && !(data instanceof Message) ? bytesForJson(data as Record<string, unknown>) : data;
    const payload = typeof body === 'string' ? body : JSON.stringify(body);
    log.debug('sendMessage', payload);

    if (this._transport === 'websocket' && this._conn) {
      (this._conn as WebSocket).send(payload);
      return Promise.resolve();
    }

    if (!this._messageUrl) {
      return Promise.reject(codedError('Not connected', 'not_connected'));
    }

    // Unlike the connection itself, this is a plain fetch — so the credential
    // travels as a proper Authorization header and never touches the URL. The
    // message endpoint authenticates, so subscribing without this gets a 403.
    return this._resolveToken().then((token) => {
      const headers: Record<string, string> = Object.assign(
        { 'Content-Type': 'application/json' },
        this._headers,
      );
      if (token && !headers['Authorization'] && !headers['authorization']) {
        headers['Authorization'] = 'Bearer ' + token;
      }
      return fetch(this._messageUrl as string, {
        method: 'POST',
        headers,
        credentials: this._withCredentials ? 'include' : 'same-origin',
        body: payload,
      }).then((res) => {
        if (!res.ok) throw httpError('sendMessage', res.status);
      });
    });
  }

  /** Register a callback for incoming messages. */
  onMessage(cb: Callback): void {
    this._onMessageCbs.push(cb);
  }

  /** Register a callback for connection establishment. */
  onConnect(cb: (info: ConnectInfo) => void): void {
    this._onConnectCbs.push(cb);
  }

  /** Register a callback for disconnection. */
  onDisconnect(cb: () => void): void {
    this._onDisconnectCbs.push(cb);
  }

  /** Register a callback for errors. */
  onError(cb: Callback): void {
    this._onErrorCbs.push(cb);
  }

  // -- Pub-sub API --

  /** Subscribe to a topic. Returns a Promise that resolves when the server acknowledges. */
  subscribe(topic: string, options?: SubscribeOptions): Promise<unknown> {
    log.debug('subscribe', topic);
    // A fresh join: what the connection kept of the topic's state was an earlier subscription's.
    if (options?.fresh) this._forgetState(topic);
    this._left.delete(topic);
    if (!this._wanted.has(topic)) this._wanted.set(topic, _createMatcher(topic));
    return retryUnavailable(() => this._sendPubSub(subscribeFrame(topic, this._cursor, options)), this._unavailableRetries).then((ack) => {
      if (topic.includes('*')) this._cursor.patternSubscribed(topic, ack);
      else this._subscribed.add(topic);
      if (!this._subscriptions.has(topic)) this._subscriptions.set(topic, _createMatcher(topic));
      // A topic with leadership (docs/LEADERSHIP.md): the reply names its leader.
      if (ack && typeof ack === 'object' && 'leader' in ack) this._leaderSeen(topic, toLeader((ack as Record<string, unknown>).leader));
      if (isGap(ack)) _emit(this._onGapCbs, topic);
      this._rejoinMesh(topic);
      return ack;
    }, (err: unknown) => {
      // Never joined: what arrives for it is not taken.
      if (!this._subscriptions.has(topic) && this._wanted.delete(topic)) this._leave(topic);
      throw err;
    });
  }

  /** Unsubscribe from a topic. */
  unsubscribe(topic: string): Promise<unknown> {
    log.debug('unsubscribe', topic);
    // The proxy takes this connection out of the topic's mesh and tells its
    // peers; suspend the local mesh too, so `send` fails loudly instead of
    // relaying into a refusal. Re-subscribing rejoins it.
    this._meshes.get(topic)?.handleDisconnect();
    // Unsubscribed, the connection leads nothing there and is told nothing more.
    if (this._leads.get(topic)?.leader) this._leaderSeen(topic, null);
    this._presenceSeen(topic, undefined);
    // And it starts over when it subscribes again: no resume position, no
    // repeat window, no kept state (a transport reconnect still resumes).
    this._subscribed.delete(topic);
    this._subscriptions.delete(topic);
    this._wanted.delete(topic);
    this._leave(topic);
    this._cursor.forget(topic);
    this._forgetState(topic);
    return this._sendPubSub(new Message(topic, { action: 'unsubscribe' }));
  }

  /**
   * `topic` (or a pattern) is left: what still arrives for it is dropped, and
   * the message ids delivered on it (on each topic it matched that no other
   * subscription still takes) are forgotten.
   */
  private _leave(topic: string): void {
    const match = _createMatcher(topic);
    this._left.delete(topic);
    this._left.set(topic, match);
    if (this._left.size > MAX_LEFT) this._left.delete(this._left.keys().next().value as string);
    this._dedupe.forgetWhere((t) => match(t) && !this._wants(t));
  }

  /** `subscribe()` was called for a topic or pattern matching `topic`, and not undone. */
  private _wants(topic: string): boolean {
    for (const match of this._wanted.values()) if (match(topic)) return true;
    return false;
  }

  /**
   * Whether a topic message is taken: on a topic subscribed (or being
   * subscribed), yes; on one left since, no — it was on its way; on any
   * other (a backend's push), as always, yes.
   */
  private _takes(topic: string): boolean {
    if (this._wants(topic)) return true;
    for (const match of this._left.values()) if (match(topic)) return false;
    return true;
  }

  /** A subscription the gateway acknowledged takes `topic`: only there are another tab's or a peer's copies delivered. */
  private _subscribedTo(topic: string): boolean {
    for (const match of this._subscriptions.values()) if (match(topic)) return true;
    return false;
  }

  /**
   * Publish to a topic. `data` may be bytes (`Uint8Array`, `ArrayBuffer`, a
   * typed array): they travel as bytes on a binary socket, as `dataBase64` on
   * a JSON one. `options` carry the payload's metadata — `contentType`,
   * `filename`, `correlationId` (ties messages together), `meta`.
   */
  publish(topic: string, data: unknown, options?: PublishOptions): Promise<unknown> {
    return this._publishOut(topic, data, options);
  }

  /**
   * `publish`, telling `sent` the message as it goes (with its `mid`), before
   * the gateway answers: the shared connection's hub hands it to sibling tabs.
   * Every publish carries a message id (`mid`); `direct: true` also sends it
   * straight to the topic's mesh members with an open channel; a topic where
   * this connection's publishes are accepted also posts it to sibling tabs.
   * @internal
   */
  _publishOut(topic: string, data: unknown, options?: PublishOptions, sent?: (message: Record<string, unknown>) => void): Promise<unknown> {
    log.debug('publish', topic);
    const message = publishMessage(topic, data, options);
    const mid = this._nextMid();
    if (mid !== undefined) {
      message.mid = mid;
      if (options?.direct === true) this._sendDirect(topic, message);
      if (this._writerTopics.has(topic)) this._tabs?.post(topic, message);
    }
    if (sent) { try { sent(message); } catch (err) { log.error('publish observer', err); } }
    return retryUnavailable(() => this._sendPubSub(message), this._unavailableRetries).then((ack) => {
      this._writerTopics.add(topic);
      return ack;
    }, (err: unknown) => {
      if (isPubSubError(err, ['forbidden', 'unauthorized'])) this._writerTopics.delete(topic);
      throw err;
    });
  }

  /** The next message id of this connection; undefined with no connection (the publish fails anyway). */
  private _nextMid(): string | undefined {
    const connectionId = this._connectionId;
    if (!connectionId) return undefined;
    if (this._midConnection !== connectionId) { this._midConnection = connectionId; this._midSeq = 0; }
    return formatMid(connectionId, ++this._midSeq);
  }

  /** `direct: true`: the message to every member of the topic's mesh with an open channel (none when it is not joined as a writer). */
  private _sendDirect(topic: string, message: Record<string, unknown>): void {
    const mesh = this._meshes.get(topic);
    if (!mesh || mesh.state !== 'joined' || !mesh.writer) return;
    mesh.publish(bytesForJson(message));
  }

  /** The tab channel, for this connection's gateway (once; not where BroadcastChannel is missing). */
  private _openTabs(): void {
    if (this._tabs || !this._tabChannelWanted) return;
    const tabs = createTabChannel(tabChannelName(_connectionKey({ baseUrl: this._baseUrl, controlPrefix: this._prefix, path: this._path })));
    if (!tabs) return;
    this._tabs = tabs;
    tabs.on((copy) => this._tabCopy(copy));
  }

  /**
   * A sibling tab's publish: delivered at once on a topic this client is
   * subscribed to (`via: 'tab'`), once (`mid`). Without a sender and a
   * replay id: the gateway vouches for those, and its own copy brings them
   * (to `on('duplicate')`).
   */
  private _tabCopy(copy: TabCopy): void {
    const topic = copy.topic;
    if (copy.message.topic !== topic || parseMid(copy.message.mid) === undefined) return;
    if (!this._subscribedTo(topic)) return;
    const { id: _id, sender: _sender, _ref, $gatecast: _own, action: _action, ...message } = copy.message;
    const msg = Message.from(withBytes(message) as { topic: string });
    msg.via = 'tab';
    this._deliver(msg);
  }

  /** A topic message, once: a copy with a `mid` already delivered goes to `on('duplicate')` instead. */
  private _deliver(msg: Message): void {
    if (msg.mid !== undefined && !this._dedupe.accept(msg.topic, msg.mid)) {
      _emitTopicMessage(this._onDuplicateCbs, msg);
      return;
    }
    _emitTopicMessage(this._onTopicMessageCbs, msg);
  }

  /** A mesh member's direct copy of its publish (`peer-mesh.ts` checked its `mid` and topic). */
  private _directCopy(message: Record<string, unknown>, _from: MeshPeer): void {
    // As a tab's copy: only on a topic subscribed (a copy on its way when it was left is dropped).
    if (typeof message.topic !== 'string' || !this._subscribedTo(message.topic)) return;
    const msg = Message.from(withBytes(message) as { topic: string });
    msg.via = 'direct';
    this._deliver(msg);
  }

  /**
   * Join `topic`'s mesh for `collab()` when the gateway allows it (a reader
   * joins read-only); quietly nothing when the mesh is off, on a binary
   * socket, or the app opened its own mesh on the topic.
   * @internal
   */
  _autoMesh(topic: string): void {
    // A binary socket (`gatecast.binary.v1`) carries no signal: their `data` would be refused there.
    if (this._meshOff || !this._connected || this._protocol === 'binary') return;
    const existing = this._meshes.get(topic);
    if (existing && existing.state !== 'closed' && !this._autoMeshes.has(topic)) return;
    const mesh = this.mesh(topic);
    if (mesh.state === 'joined' || mesh.state === 'joining') return;
    this._autoMeshes.add(topic);
    mesh.join().catch((err: unknown) => {
      if (isPubSubError(err, 'unsupported')) this._meshOff = true;
      log.debug('collab: no peer mesh on', topic, err);
    });
  }

  /** `collab()` closed: leave the mesh it joined. @internal */
  _autoMeshLeave(topic: string): void {
    if (!this._autoMeshes.delete(topic)) return;
    const mesh = this._meshes.get(topic);
    if (mesh) void mesh.leave().catch(() => { /* leaving */ });
  }

  /**
   * The peer mesh for `topic` — browsers subscribed to the same topic talking
   * directly (WebRTC), with this connection as signaling and fallback relay.
   * Subscribe first, then `await mesh.join()`. After a reconnect, re-subscribing
   * to the topic rejoins its mesh. See peer-mesh.ts.
   */
  mesh(topic: string, options?: MeshOptions): PeerMesh {
    let mesh = this._meshes.get(topic);
    if (!mesh || mesh.state === 'closed') {
      mesh = new PeerMesh(topic, {
        signal: (t, body) => this._signal(t, body),
        deliver: (message, from) => this._directCopy(message, from),
      }, options);
      this._meshes.set(topic, mesh);
    }
    return mesh as PeerMesh;
  }

  /**
   * Send a peer-mesh signal on `topic`; answers the gateway's reply. A plain
   * object, not a Message: Message.toJSON knows nothing of `to`, and dropping
   * it would turn every addressed signal into a broadcast.
   * @internal the mesh's transport, and the shared connection's hub
   */
  _signal(topic: string, body: { to?: string; data: Record<string, unknown> }): Promise<unknown> {
    return this._sendPubSub({ topic, action: 'signal', data: body.data, ...(body.to ? { to: body.to } : {}) });
  }

  /**
   * The shared connection's hub: `topic`'s mesh is the browser's one member,
   * run in a tab (`shared/hub.ts`). Signals for it, a disconnect, a rejoin and
   * `direct` publishes go to `mesh`; undefined removes it.
   * @internal
   */
  _attachMesh(topic: string, mesh: MeshLike | undefined): void {
    if (mesh) this._meshes.set(topic, mesh); else this._meshes.delete(topic);
  }

  /** Route a peer-mesh signal to its mesh. True when `data` was one. */
  private _routeSignal(data: Record<string, unknown>): boolean {
    if (data.action !== 'signal' || typeof data.topic !== 'string' || !ownFrame(data, this._framesMarked)) return false;
    this._meshes.get(data.topic)?.handleSignal(data as Parameters<PeerMesh['handleSignal']>[0]);
    return true;
  }

  /** The connection is gone: meshes stop until their topics are re-subscribed. */
  private _disconnectMeshes(): void {
    for (const mesh of this._meshes.values()) mesh.handleDisconnect();
  }

  /** A re-subscribe after a reconnect rejoins the topic's mesh. */
  private _rejoinMesh(topic: string): void {
    const mesh = this._meshes.get(topic);
    if (mesh?.state === 'disconnected') void mesh.join().catch((err) => log.warn('mesh rejoin failed', topic, err));
  }

  /**
   * The leadership of `topic` (docs/LEADERSHIP.md, "In the browser"): who
   * leads it, its state, and `setState` for the leader. Each call returns a
   * handle of its own over what the connection was told: its handlers are its
   * own, and its `close()` removes only them. Subscribe to the topic for the
   * connection to be told anything: the leadership frames then come here, and
   * never to the topic's message listeners. A connection never receives its
   * own publishes, so two parts of one client do not hear each other's.
   */
  leadership(topic: string, options?: LeadershipOptions): TopicLeadership {
    const lead = new TopicLeadership(topic, {
      setState: (t, data, covers, term, socketMaxBytes) => this._setState(t, data, covers, term, socketMaxBytes),
      release: (t, closed) => {
        const handles = this._leaderships.get(t);
        if (handles?.delete(closed) && handles.size === 0) this._leaderships.delete(t);
      },
    }, this._leads.get(topic) ?? {}, options);
    const handles = this._leaderships.get(topic) ?? new Set<TopicLeadership>();
    handles.add(lead);
    this._leaderships.set(topic, handles);
    return lead;
  }

  /**
   * The presence of `topic` (docs/PRESENCE.md): who is subscribed to it, each
   * with the small data it set (`set(data)`), and `join` / `leave` / `update`
   * / `change` events. The topic needs a presence rule on the gateway.
   * Each call returns a handle of its own over what the connection was told:
   * its handlers are its own, and its `close()` removes only them. Subscribe
   * to the topic for the connection to be a member and to be told anything
   * (`whenReady()` resolves with the list then); the presence frames come
   * here, never to the topic's message listeners.
   */
  presence<D = unknown>(topic: string): TopicPresence<D> {
    const handle = new TopicPresence<D>(topic, {
      set: (t, data) => this._sendPubSub({ topic: t, action: 'presence', data }).then(() => undefined),
      release: (t, closed) => {
        const handles = this._presences.get(t);
        if (handles?.delete(closed) && handles.size === 0) this._presences.delete(t);
      },
      connectionId: () => this._connectionId,
    }, this._present.get(topic));
    const handles = this._presences.get(topic) ?? new Set();
    handles.add(handle);
    this._presences.set(topic, handles);
    return handle;
  }

  /** A topic's members, as told (undefined: cleared): kept for later, and passed to its open presence handles. */
  private _presenceSeen(topic: string, list: PresenceWireMember[] | undefined): void {
    if (list) this._present.set(topic, list);
    else if (!this._present.delete(topic)) return;
    for (const handle of [...(this._presences.get(topic) ?? [])]) handle.handleList(list);
  }

  /** A presence frame from the gateway. A change before the topic's list (one in flight past an unsubscribe) is dropped. */
  private _presenceFrame(frame: PresenceFrame): void {
    const known = this._present.get(frame.topic);
    if (!frame.members && !known) return;
    this._presenceSeen(frame.topic, applyPresenceFrame(known, frame));
  }

  /** The connection is gone: every topic's members are unknown until it subscribes again. */
  private _presenceGone(): void {
    for (const topic of [...this._present.keys()]) this._presenceSeen(topic, undefined);
  }

  /** Each open leadership handle of `topic`, in the order opened. */
  private _handles(topic: string): TopicLeadership[] {
    return [...(this._leaderships.get(topic) ?? [])];
  }

  /** The state kept for `topic` is an earlier subscription's: forget it, here and in its handles. */
  private _forgetState(topic: string): void {
    const known = this._leads.get(topic);
    if (known) delete known.state;
    for (const lead of this._handles(topic)) lead.forgetState();
  }

  /**
   * A message on `topic` was dropped (its `byRef` GET failed): join the topic
   * again, so nothing is resumed past the hole. A topic with state joins
   * afresh (its state, then the replay after it); any other resumes from
   * where it was before the hole (its replay re-sends the dropped message).
   * With no id received yet, a topic with leadership joins afresh too (with
   * no state yet, a joiner is sent the next one); any other has nowhere to
   * resume from: `gap`, the app reloads it. At most once per topic in
   * `RECOVER_EVERY_MS`: a message that fails again is left as a hole (`error` only).
   */
  private _recover(topic: string): void {
    const at = Date.now();
    if (!this._subscribed.has(topic) || !this._connected || at - (this._recovered.get(topic) ?? -Infinity) < RECOVER_EVERY_MS) return;
    this._recovered.set(topic, at);
    const known = this._leads.get(topic);
    const since = known?.state != null ? undefined : this._cursor.since(topic);
    if (since === undefined && !known) { _emit(this._onGapCbs, topic); return; }
    const options: SubscribeOptions = since === undefined ? { fresh: true } : { since };
    log.warn('rejoining', topic, 'after a dropped message', options);
    // Sent now, before the frames that waited behind the dropped one are handed on: `since` is the last id before the hole.
    this.subscribe(topic, options).catch((err) => log.warn('rejoin failed', topic, err));
  }

  /**
   * Collaborative editing on `topic` (docs/LEADERSHIP.md, "Collaborative
   * editing"): keeps a CRDT document (through `adapter`; `yjsAdapter` for
   * Yjs) in step with every client on the topic, using the topic's messages,
   * its leadership and its state. It subscribes to the topic itself (and
   * again after a reconnect) and unsubscribes on `close()`. One per topic:
   * a second while one is open throws (a connection never receives its own
   * publishes, so two on one connection would never hear each other).
   */
  collab(topic: string, adapter?: CollabAdapter | CollabOptions, options?: CollabOptions): Collab {
    const open = this._collabs.get(topic);
    if (open && !open.closed) throw new Error(`collab('${topic}') is already open: close() it first`);
    const [document, opts] = collabArgs(adapter, options);
    const host = collabHost(this, (t, closed) => { if (this._collabs.get(t) === closed) this._collabs.delete(t); });
    host.joinMesh = (t) => this._autoMesh(t);
    host.leaveMesh = (t) => this._autoMeshLeave(t);
    const collab = new Collab(topic, document, host, opts);
    this._collabs.set(topic, collab);
    return collab;
  }

  /** A topic's leader, as told: kept for later, and passed to its open leaderships (each fires `change` only when it changed). */
  private _leaderSeen(topic: string, leader: TopicLeader | null): void {
    const known = this._leads.get(topic);
    if (known) known.leader = leader; else this._leads.set(topic, { leader });
    for (const lead of this._handles(topic)) lead.handleLeader(leader);
  }

  /** A leadership frame from the gateway. */
  private _leadershipFrame(topic: string, kind: 'leader' | 'state' | 'stateWanted', value: unknown): void {
    if (kind === 'leader') { this._leaderSeen(topic, toLeader(value)); return; }
    if (kind === 'stateWanted') { for (const lead of this._handles(topic)) lead.handleStateWanted(); return; }
    const state = toState(value);
    const known = this._leads.get(topic);
    if (known) known.state = state; else this._leads.set(topic, { leader: null, state });
    for (const lead of this._handles(topic)) lead.handleState(state);
  }

  /**
   * Set `topic`'s state under `term`: the socket's `state` action when the
   * frame fits `socketMaxBytes`, else the bytes POSTed to the message URL.
   * Rejects with a `SetStateError` for the gateway's refusals.
   */
  private _setState(topic: string, data: Uint8Array, covers: string, term: number, socketMaxBytes: number): Promise<void> {
    // A binary socket carries the bytes as the frame's payload, and an empty
    // payload is no data at all: an empty state goes by POST there.
    const emptyOnBinary = data.length === 0 && this._transport === 'websocket' && this._protocol === 'binary';
    if (stateMessageBytes(topic, data, covers) <= socketMaxBytes && !emptyOnBinary) {
      return this._sendPubSub({ topic, action: 'state', bytes: data, covers, term }, true).then((reply) => {
        const r = reply as Record<string, unknown>;
        if (r.action !== 'error') return;
        throw typeof r.error === 'string' ? setStateError(r.error, r.leader) : pubSubError(r);
      });
    }
    return this._uploadState(topic, data, covers, term);
  }

  /** The state as raw bytes, POSTed to the message URL (docs/LEADERSHIP.md, "Setting the state"). */
  private _uploadState(topic: string, data: Uint8Array, covers: string, term: number): Promise<void> {
    const url = this._messageUrl;
    if (!url) return Promise.reject(codedError('Not connected', 'not_connected'));
    if (!HEADER_SAFE.test(topic) || !HEADER_SAFE.test(covers)) return Promise.reject(setStateError('invalid'));
    return this._resolveToken().then((token) => {
      const headers: Record<string, string> = Object.assign({}, this._headers, {
        'Content-Type': 'application/octet-stream',
        'Gatecast-Topic': topic,
        'Gatecast-Covers': covers,
        'Gatecast-Term': String(term),
      });
      if (token && !headers['Authorization'] && !headers['authorization']) headers['Authorization'] = 'Bearer ' + token;
      return fetch(url, { method: 'POST', headers, credentials: this._withCredentials ? 'include' : 'same-origin', body: data as BodyInit });
    }).then((res) => {
      if (res.ok) return undefined;
      return res.json().catch(() => undefined).then((body: unknown) => { throw uploadError(res.status, body); });
    });
  }

  /**
   * Re-present a credential on the live connection.
   *
   * ⚠ A connection lives for hours; a token lives for minutes. At the token's
   * `exp` the server drops the connection's identity (an `expired` event fires
   * here) — existing subscriptions keep flowing, but a new subscribe or
   * publish is decided as anonymous until this is called with a fresh token
   * for the SAME subject. Resolves with `{ id, expiresAt? }`.
   */
  refreshToken(token: string): Promise<unknown> {
    log.debug('refreshToken');
    return this._sendPubSub({ action: 'auth', token });
  }

  /** Register a callback for incoming topic messages, optionally filtered by pattern. */
  onTopicMessage(cb: (msg: Message) => void): void;
  onTopicMessage(pattern: string | RegExp, cb: (msg: Message) => void): void;
  onTopicMessage(patternOrCb: string | RegExp | ((msg: Message) => void), cb?: (msg: Message) => void): void {
    if (typeof patternOrCb === 'function') {
      this._onTopicMessageCbs.push({ cb: patternOrCb });
    } else {
      this._onTopicMessageCbs.push({ cb: cb!, match: _createMatcher(patternOrCb) });
    }
  }

  /** Register an event listener. Returns an unsubscribe function. */
  on(event: 'connect', handler: (info: ConnectInfo) => void): () => void;
  on(event: 'disconnect', handler: () => void): () => void;
  /**
   * A transport error, or a message dropped because its `byRef` GET failed
   * (an Error with `byRef` and the HTTP `status`; docs/BY-REFERENCE.md).
   */
  on(event: 'error', handler: (err: unknown) => void): () => void;
  on(event: 'message', handler: (data: unknown) => void): () => void;
  on(event: 'topic', handler: (msg: Message) => void): () => void;
  on(event: 'topic', pattern: string | RegExp, handler: (msg: Message) => void): () => void;
  /** The server dropped this connection's credential at its `exp`; call `refreshToken()` to subscribe or publish again. */
  on(event: 'expired', handler: () => void): () => void;
  /** The server removed a live subscription (access was revoked); `topic` is the subscribed pattern. */
  on(event: 'revoked', handler: (topic: string) => void): () => void;
  /** A resume could not be exact (docs/REPLAY.md): reload this topic's state. */
  on(event: 'gap', handler: (topic: string) => void): () => void;
  /**
   * A later copy of a topic message already delivered (the same `mid`): not
   * delivered again, but here — a `server` copy's replay `id` and `sender`
   * for whoever tracks them (`coversTracker`).
   */
  on(event: 'duplicate', handler: (msg: Message) => void): () => void;
  on(event: 'duplicate', pattern: string | RegExp, handler: (msg: Message) => void): () => void;
  on(event: string, ...args: unknown[]): () => void {
    let handler: Callback;
    let pattern: string | RegExp | undefined;

    if ((event === 'topic' || event === 'duplicate') && args.length >= 2 && (typeof args[0] === 'string' || args[0] instanceof RegExp)) {
      pattern = args[0] as string | RegExp;
      handler = args[1] as Callback;
    } else {
      handler = args[0] as Callback;
    }

    switch (event) {
      case 'connect':
        this._onConnectCbs.push(handler);
        return () => { const i = this._onConnectCbs.indexOf(handler); if (i >= 0) this._onConnectCbs.splice(i, 1); };
      case 'disconnect':
        this._onDisconnectCbs.push(handler);
        return () => { const i = this._onDisconnectCbs.indexOf(handler); if (i >= 0) this._onDisconnectCbs.splice(i, 1); };
      case 'error':
        this._onErrorCbs.push(handler);
        return () => { const i = this._onErrorCbs.indexOf(handler); if (i >= 0) this._onErrorCbs.splice(i, 1); };
      case 'message':
        this._onDirectMessageCbs.push(handler);
        return () => { const i = this._onDirectMessageCbs.indexOf(handler); if (i >= 0) this._onDirectMessageCbs.splice(i, 1); };
      case 'expired':
        this._onExpiredCbs.push(handler);
        return () => { const i = this._onExpiredCbs.indexOf(handler); if (i >= 0) this._onExpiredCbs.splice(i, 1); };
      case 'revoked':
        this._onRevokedCbs.push(handler);
        return () => { const i = this._onRevokedCbs.indexOf(handler); if (i >= 0) this._onRevokedCbs.splice(i, 1); };
      case 'gap':
        this._onGapCbs.push(handler);
        return () => { const i = this._onGapCbs.indexOf(handler); if (i >= 0) this._onGapCbs.splice(i, 1); };
      case 'topic':
      case 'duplicate': {
        const list = event === 'topic' ? this._onTopicMessageCbs : this._onDuplicateCbs;
        const entry: TopicCallbackEntry = pattern !== undefined
          ? { cb: handler, match: _createMatcher(pattern) }
          : { cb: handler };
        list.push(entry);
        return () => { const i = list.indexOf(entry); if (i >= 0) list.splice(i, 1); };
      }
      default:
        return () => {};
    }
  }

  /** Remove an event listener by reference. */
  off(event: string, handler: Callback): void {
    switch (event) {
      case 'connect': { const i = this._onConnectCbs.indexOf(handler); if (i >= 0) this._onConnectCbs.splice(i, 1); break; }
      case 'disconnect': { const i = this._onDisconnectCbs.indexOf(handler); if (i >= 0) this._onDisconnectCbs.splice(i, 1); break; }
      case 'error': { const i = this._onErrorCbs.indexOf(handler); if (i >= 0) this._onErrorCbs.splice(i, 1); break; }
      case 'message': { const i = this._onDirectMessageCbs.indexOf(handler); if (i >= 0) this._onDirectMessageCbs.splice(i, 1); break; }
      case 'expired': { const i = this._onExpiredCbs.indexOf(handler); if (i >= 0) this._onExpiredCbs.splice(i, 1); break; }
      case 'revoked': { const i = this._onRevokedCbs.indexOf(handler); if (i >= 0) this._onRevokedCbs.splice(i, 1); break; }
      case 'gap': { const i = this._onGapCbs.indexOf(handler); if (i >= 0) this._onGapCbs.splice(i, 1); break; }
      case 'topic':
      case 'duplicate': {
        const list = event === 'topic' ? this._onTopicMessageCbs : this._onDuplicateCbs;
        const idx = list.findIndex((e) => e.cb === handler);
        if (idx >= 0) list.splice(idx, 1);
        break;
      }
    }
  }

  /** Alias for .on() — familiar browser API. */
  addEventListener = this.on.bind(this);

  /** Whether the connection is currently established. */
  get isConnected(): boolean {
    return this._connected;
  }

  /**
   * Resolves once the connection is established (at once when it is). With
   * `timeoutMs`, rejects with code `timeout` if it is not by then. It does not
   * connect: call `connect()` too.
   */
  whenConnected(timeoutMs?: number): Promise<void> {
    return whenConnectedOf(this, timeoutMs);
  }

  /**
   * Whether a `request()` can be carried now: an open WebSocket. The gateway
   * answers RPCs on a WebSocket only (an SSE client's message is forwarded as
   * a bare message), so `createFetch` sends anything else over the network.
   */
  get canRequest(): boolean {
    return this._connected && this._transport === 'websocket';
  }

  /** The current connectionId (null if not connected). */
  get connectionId(): string | null {
    return this._connectionId;
  }

  /** How this client shares its connection: `'tab'`, one socket of its own. */
  get sharedMode(): string { return 'tab'; }

  /** The current callbackUrl (null if not connected). */
  get callbackUrl(): string | null {
    return this._callbackUrl;
  }

  // -- Internal: Pub-sub --

  /** Send `msg` with a fresh `_ref` and await its reply; `raw`: an error reply resolves too. */
  private _sendPubSub(msg: Message | Record<string, unknown>, raw = false): Promise<unknown> {
    const ref = _generateRef();
    if (msg instanceof Message) msg._ref = ref;
    else msg = { ...msg, _ref: ref };
    return new Promise((resolve, reject) => {
      this._pendingPubSub[ref] = {
        resolve,
        reject,
        raw,
        timer: setTimeout(() => {
          delete this._pendingPubSub[ref];
          reject(codedError('Pub-sub operation timed out', 'timeout'));
        }, 10000),
      };
      // An SSE client's POST (or a closed socket) can fail before any reply: the call fails with it.
      this.sendMessage(msg).catch((err: unknown) => {
        const pending = this._pendingPubSub[ref];
        if (!pending) return;
        delete this._pendingPubSub[ref];
        clearTimeout(pending.timer);
        pending.reject(err instanceof Error ? err : new Error(String(err)));
      });
    });
  }

  // -- Internal: WebSocket --

  private _connectWS(): void {
    void this._sessionReady().then(() => this._resolveToken()).then((token) => this._openWS(token));
  }

  private _openWS(token: string | null): void {
    const base = this._baseUrl || location.origin;
    const transport = this._effectiveTokenTransport();
    let url = base.replace(/^http/, 'ws') + this._path;

    // The subprotocol keeps the credential out of the URL — and so out of every
    // access log between here and the proxy. Preferred wherever it works.
    // The protocol first (docs/TYPED-STREAMS.md): the gateway refuses a socket without it.
    const protocols: string[] = [this._protocol === 'binary' ? GATECAST_BINARY : GATECAST_JSON];
    if (token && transport === 'subprotocol') {
      protocols.push(this._tokenSubprotocolPrefix + token);
    } else if (token && transport === 'query') {
      url = this._withTokenQuery(url, token);
    }

    log.info('opening WebSocket', url);
    const ws = new WebSocket(url, protocols);
    this._conn = ws;

    ws.onopen = () => {
      log.debug('WebSocket opened');
    };

    // `gatecast.binary.v1`: frames arrive as bytes, a JSON header then any payload.
    ws.binaryType = 'arraybuffer';
    ws.onmessage = (event) => {
      if (event.data instanceof ArrayBuffer) {
        const decoded = decodeBinaryFrame(new Uint8Array(event.data));
        if ('error' in decoded) { log.error('malformed binary frame', decoded.error); return; }
        this._receive(decoded.payload.length > 0 ? { ...decoded.header, bytes: decoded.payload } : decoded.header);
        return;
      }
      this._receive(event.data);
    };

    ws.onerror = (event) => {
      log.error('WebSocket error');
      _emit(this._onErrorCbs, event);
    };

    ws.onclose = () => {
      this._handleClose();
    };
  }

  // -- Internal: SSE --

  private _connectSSE(): void {
    void this._sessionReady().then(() => this._resolveToken()).then((token) => this._openSSE(token));
  }

  private _openSSE(token: string | null): void {
    const base = this._baseUrl || location.origin;
    const transport = this._effectiveTokenTransport();
    let url = base + this._path;

    // EventSource has no headers and no subprotocol, so the credential is either
    // in the URL or in a cookie the browser already holds.
    if (token && transport === 'query') url = this._withTokenQuery(url, token);

    // Cross-origin EventSource sends no cookies unless withCredentials is set —
    // which also requires the proxy to answer with Access-Control-Allow-Credentials.
    const needsCredentials = this._withCredentials || transport === 'cookie';

    log.info('opening SSE', url);
    const es = needsCredentials
      ? new EventSource(url, { withCredentials: true })
      : new EventSource(url);
    this._conn = es;

    es.onopen = () => {
      log.debug('EventSource opened');
    };

    es.onmessage = (event) => {
      this._receive(event.data);
    };

    es.onerror = (event) => {
      if (es.readyState === EventSource.CLOSED) {
        this._handleClose();
      } else {
        log.error('SSE error');
        _emit(this._onErrorCbs, event);
      }
    };
  }

  // -- Internal: Shared --

  /**
   * A frame off the socket, in order (docs/BY-REFERENCE.md): a `byRef` frame
   * is fetched by GET and handled as if it had arrived here; the frames after
   * it wait for it. A failed GET fires `error` naming the dropped message and
   * releases the frames behind it.
   */
  private _receive(raw: string | Record<string, unknown>): void {
    let frame: string | Record<string, unknown> = raw;
    if (typeof raw === 'string') {
      try { const parsed = JSON.parse(raw); if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) frame = parsed; } catch { /* not JSON: as it is */ }
    }
    const byRef = byRefOf(frame, this._messageUrl);
    if (!byRef && this._inbox.length === 0) { this._handleMessage(frame); return; }
    const slot: Inbound = byRef ? { byRef, done: false } : { frame, done: true };
    this._inbox.push(slot);
    if (byRef) this._fetchByRef(slot, byRef, this._socketEpoch);
  }

  private _fetchByRef(slot: Inbound, byRef: ByRef, epoch: number): void {
    const failed = (status: number | undefined, cause?: unknown): ByRefError => {
      const on = byRef.topic !== undefined ? ` on ${byRef.topic}` : '';
      const err = new Error(`byRef fetch failed${status !== undefined ? ': ' + status : ''} (a ${byRef.bytes}-byte message${on} was dropped)`) as ByRefError;
      err.byRef = byRef;
      if (byRef.topic !== undefined) err.topic = byRef.topic;
      if (status !== undefined) err.status = status;
      if (cause !== undefined) (err as Error & { cause?: unknown }).cause = cause;
      return err;
    };
    void this._resolveToken().then((token) => {
      const headers: Record<string, string> = Object.assign({}, this._headers);
      delete headers['Content-Type'];
      delete headers['content-type'];
      if (token && !headers['Authorization'] && !headers['authorization']) headers['Authorization'] = 'Bearer ' + token;
      return fetch(byRef.url, { method: 'GET', headers, credentials: this._withCredentials ? 'include' : 'same-origin', cache: 'no-store' });
    }).then((res) => {
      if (!res.ok) throw failed(res.status);
      return res.text();
    }).then((text) => {
      slot.frame = text;
    }, (err: unknown) => {
      slot.error = err instanceof Error && (err as ByRefError).byRef ? err as ByRefError : failed(undefined, err);
    }).then(() => {
      slot.done = true;
      // The connection closed meanwhile: its held frames were dropped with it.
      if (epoch === this._socketEpoch) this._drain();
    });
  }

  /** Hand on the frames at the front of the inbox that are ready, in order. */
  private _drain(): void {
    while (this._inbox.length > 0 && this._inbox[0].done) {
      const slot = this._inbox.shift()!;
      if (slot.error) {
        log.warn(slot.error.message);
        const topic = slot.error.topic;
        _emit(this._onErrorCbs, slot.error);
        if (topic !== undefined) this._recover(topic);
        continue;
      }
      let frame = slot.frame!;
      if (slot.byRef && typeof frame === 'string') {
        try { const parsed = JSON.parse(frame); if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) frame = parsed; } catch { /* as it is */ }
      }
      this._handleMessage(frame);
    }
  }

  /**
   * The connection is gone: frames still held behind a `byRef` GET are
   * dropped (the gateway dropped their kept frames too). Nothing in them was
   * accepted, so a resume (docs/REPLAY.md) sends their messages again.
   */
  private _dropInbox(): void {
    this._socketEpoch++;
    this._inbox = [];
  }

  /** Every topic's leader is gone with the connection: leadership is per connection. */
  private _leadersGone(): void {
    for (const [topic, known] of this._leads) if (known.leader) this._leaderSeen(topic, null);
  }

  private _handleMessage(raw: string | Record<string, unknown>): void {
    let data: Record<string, unknown> | string;
    if (typeof raw === 'string') {
      try {
        data = JSON.parse(raw);
      } catch {
        data = raw;
      }
    } else {
      data = raw;
    }
    if (data && typeof data === 'object' && !Array.isArray(data)) data = withBytes(data);
    log.debug('message received', data);

    // First message is the init message
    if (!this._connected && data && typeof data === 'object' && 'connectionId' in data) {
      this._connectionId = data.connectionId as string;
      this._framesMarked = framesMarked(data as Record<string, unknown>);
      this._callbackUrl = (data.callbackUrl as string) || null;
      this._messageUrl = (data.messageUrl as string) || (this._baseUrl || location.origin) + this._prefix + '/message/' + data.connectionId;
      this._connected = true;
      this._currentDelay = this._reconnectDelay;
      this._sessionRefreshed = false;
      log.info('connected', { connectionId: this._connectionId, callbackUrl: this._callbackUrl, messageUrl: this._messageUrl });
      _emit(this._onConnectCbs, {
        connectionId: data.connectionId,
        callbackUrl: data.callbackUrl,
      });
      return;
    }

    // Request/response reply, checked before pub-sub — see `_settleRpc`.
    if (data && typeof data === 'object' && _settleRpc(this._pendingRpc, data as Record<string, unknown>)) {
      return;
    }

    // Pub-sub ack/nack — resolve/reject pending promise by _ref
    if (data && typeof data === 'object' && '_ref' in data) {
      const ref = data._ref as string;
      if (this._pendingPubSub[ref]) {
        const pending = this._pendingPubSub[ref];
        delete this._pendingPubSub[ref];
        clearTimeout(pending.timer);
        if (data.action === 'error' && !pending.raw) {
          pending.reject(pubSubError(data));
        } else {
          pending.resolve(data);
        }
        return;
      }
    }

    // A peer-mesh signal is for the mesh, never for topic listeners.
    if (data && typeof data === 'object' && this._routeSignal(data as Record<string, unknown>)) return;

    // Leadership (docs/LEADERSHIP.md) is for `leadership()`, never for topic listeners.
    if (data && typeof data === 'object') {
      const lead = leadershipFrame(data as Record<string, unknown>);
      if (lead) { this._leadershipFrame(lead.topic, lead.kind, lead.value); return; }
      // Presence (docs/PRESENCE.md) is for `presence()`, never for topic listeners.
      const present = presenceFrame(data as Record<string, unknown>);
      if (present) { this._presenceFrame(present); return; }
    }

    // Incoming topic message — emit to onTopicMessage and on('topic') listeners
    if (data && typeof data === 'object' && data.action === 'expired' && ownFrame(data as Record<string, unknown>, this._framesMarked)) {
      log.debug('credential expired');
      for (const cb of this._onExpiredCbs) { try { cb(); } catch (err) { log.error('expired handler', err); } }
      return;
    }
    if (data && typeof data === 'object' && data.action === 'revoked' && typeof data.topic === 'string' && ownFrame(data as Record<string, unknown>, this._framesMarked)) {
      log.debug('subscription revoked', data.topic);
      this._meshes.get(data.topic)?.close();
      this._presenceSeen(data.topic, undefined);
      for (const cb of this._onRevokedCbs) { try { cb(data.topic); } catch (err) { log.error('revoked handler', err); } }
      return;
    }

    if (data && typeof data === 'object' && typeof data.topic === 'string') {
      log.debug('topic message', data.topic);
      const msg = Message.from(data as { topic: string });
      msg.via = 'server';
      // Not on a topic left meanwhile: neither delivered nor counted, so the next subscribe is a fresh join.
      if (this._takes(msg.topic) && this._cursor.accept(msg.topic, msg.id)) this._deliver(msg);
    }

    // Decode base64-wrapped non-JSON responses
    if (data && typeof data === 'object' && 'contentType' in data && 'data' in data) {
      try {
        data = {
          contentType: data.contentType,
          data: atob(data.data as string),
          raw: data.data,
        };
      } catch {
        // Not valid base64; pass through as-is
      }
    }

    // on('message') — direct messages only (no topic field)
    if (!(data && typeof data === 'object' && typeof (data as Record<string, unknown>).topic === 'string')) {
      _emit(this._onDirectMessageCbs, data);
    }

    // onMessage() — all messages (backward compatible)
    _emit(this._onMessageCbs, data);
  }

  private _handleClose(): void {
    log.warn('connection closed');
    this._writerTopics.clear();
    this._disconnectMeshes();
    this._dropInbox();
    this._leadersGone();
    const wasConnected = this._connected;
    this._presenceGone();
    this._connected = false;
    this._connectionId = null;
    this._callbackUrl = null;
    this._messageUrl = null;

    if (wasConnected) {
      _emit(this._onDisconnectCbs);
    }

    // Refused before it opened: neither WebSocket nor EventSource says why, and
    // an expired session cookie is the likeliest cause. One fresh token per run
    // of failures — the next connect waits for it (`_sessionReady`) — never one
    // per attempt.
    if (!wasConnected && this._session && !this._sessionRefreshed && !this._intentionalClose) {
      this._sessionRefreshed = true;
      this._session.refresh().catch(() => { /* the session reports its own failures */ });
    }

    if (!this._intentionalClose && this._reconnect) {
      this._scheduleReconnect();
    }
  }

  private _cleanup(): void {
    log.debug('cleanup');
    this._writerTopics.clear();
    this._disconnectMeshes();
    this._dropInbox();
    this._leadersGone();
    this._presenceGone();
    if (this._conn) {
      this._conn.close();
      this._conn = null;
    }
    this._connected = false;
    this._connectionId = null;
    this._callbackUrl = null;
    this._messageUrl = null;

    // Reject all pending pub-sub promises
    for (const ref in this._pendingPubSub) {
      const p = this._pendingPubSub[ref];
      clearTimeout(p.timer);
      p.reject(codedError('Disconnected', 'disconnected'));
    }
    this._pendingPubSub = {};
  }

  private _scheduleReconnect(): void {
    const delay = this._currentDelay;
    this._currentDelay = Math.min(
      this._currentDelay * this._reconnectMultiplier,
      this._reconnectMaxDelay,
    );
    log.info('reconnecting in', delay, 'ms');
    setTimeout(() => {
      if (!this._intentionalClose) {
        this.connect();
      }
    }, delay);
  }
}

// ── Channel class ───────────────────────────────────────────────────────

/**
 * MessageClient.Channel — cross-tab messaging and tab discovery via BroadcastChannel.
 *
 * @example
 *   const channel = new MessageClient.Channel('my-channel');
 *   channel.onBroadcast((data, fromTabId) => console.log(fromTabId, data));
 *   channel.onTabJoin((tab) => console.log('Tab joined:', tab.tabId, tab.url));
 *   channel.onTabLeave((tab) => console.log('Tab left:', tab.tabId));
 *   channel.broadcast({ hello: 'world' });
 *   console.log(channel.getTabs());
 */
class Channel {
  private _name: string;
  private _bc: BroadcastChannel;
  private _tabId: string;
  private _tabs: Record<string, TabInfo> = {};
  private _closed = false;

  private _onBroadcastCbs: Callback[] = [];
  private _onTabJoinCbs: Callback[] = [];
  private _onTabLeaveCbs: Callback[] = [];

  private _heartbeatInterval: ReturnType<typeof setInterval>;
  private _beforeUnloadHandler: () => void;

  constructor(name: string) {
    if (typeof BroadcastChannel === 'undefined') {
      throw new Error('BroadcastChannel is not supported in this browser');
    }

    this._name = name;
    this._bc = new BroadcastChannel(this._name);
    this._tabId = _generateTabId();

    // Message handler
    this._bc.onmessage = (event: MessageEvent) => {
      const msg = event.data;
      if (!msg) return;

      // System message (tab discovery protocol)
      if (msg._fdp === true) {
        this._handleSystemMessage(msg);
        return;
      }

      // User broadcast
      if (msg._fdp === false && msg.from !== this._tabId) {
        _emit(this._onBroadcastCbs, msg.data, msg.from);
      }
    };

    // Heartbeat interval (5 seconds)
    this._heartbeatInterval = setInterval(() => {
      if (this._closed) return;
      this._sendSystemMessage('heartbeat');
      this._cleanupStaleTabs();
    }, 5000);

    // Announce presence
    this._sendSystemMessage('announce');

    // Leave on page unload
    this._beforeUnloadHandler = () => {
      this._sendSystemMessage('leave');
    };
    if (typeof addEventListener !== 'undefined') {
      addEventListener('beforeunload', this._beforeUnloadHandler);
    }
  }

  /** Broadcast data to all other tabs on this channel. */
  broadcast(data: unknown): void {
    if (this._closed) return;
    this._bc.postMessage({ _fdp: false, from: this._tabId, data });
  }

  /** Register a callback for incoming broadcasts from other tabs. */
  onBroadcast(cb: (data: unknown, fromTabId: string) => void): void {
    this._onBroadcastCbs.push(cb);
  }

  /** Register a callback for when a new tab joins. */
  onTabJoin(cb: (tab: TabInfo) => void): void {
    this._onTabJoinCbs.push(cb);
  }

  /** Register a callback for when a tab leaves. */
  onTabLeave(cb: (tab: { tabId: string }) => void): void {
    this._onTabLeaveCbs.push(cb);
  }

  /** Get all known tabs (excluding this one). */
  getTabs(): TabInfo[] {
    const result: TabInfo[] = [];
    for (const id in this._tabs) {
      result.push({
        tabId: this._tabs[id].tabId,
        url: this._tabs[id].url,
        lastSeen: this._tabs[id].lastSeen,
      });
    }
    return result;
  }

  /** Close the channel and clean up resources. */
  close(): void {
    if (this._closed) return;
    this._closed = true;

    this._sendSystemMessage('leave');
    clearInterval(this._heartbeatInterval);
    this._bc.close();

    if (typeof removeEventListener !== 'undefined') {
      removeEventListener('beforeunload', this._beforeUnloadHandler);
    }
  }

  /** This tab's unique ID. */
  get tabId(): string { return this._tabId; }

  /** This tab's current URL. */
  get url(): string { return typeof location !== 'undefined' ? location.href : ''; }

  // -- Internal --

  private _sendSystemMessage(type: string): void {
    if (this._closed && type !== 'leave') return;
    this._bc.postMessage({
      _fdp: true,
      type,
      tabId: this._tabId,
      url: typeof location !== 'undefined' ? location.href : '',
    });
  }

  private _handleSystemMessage(msg: { type: string; tabId: string; url?: string }): void {
    const tabId = msg.tabId;
    if (!tabId || tabId === this._tabId) return;

    if (msg.type === 'leave') {
      if (this._tabs[tabId]) {
        const leftTab = { tabId };
        delete this._tabs[tabId];
        _emit(this._onTabLeaveCbs, leftTab);
      }
      return;
    }

    // announce or heartbeat
    const isNew = !this._tabs[tabId];
    this._tabs[tabId] = {
      tabId,
      url: msg.url || '',
      lastSeen: Date.now(),
    };

    if (isNew) {
      _emit(this._onTabJoinCbs, { tabId, url: msg.url || '' });

      // If this was an announce, respond with a heartbeat so the new tab discovers us
      if (msg.type === 'announce') {
        this._sendSystemMessage('heartbeat');
      }
    }
  }

  private _cleanupStaleTabs(): void {
    const now = Date.now();
    const staleThreshold = 15000; // 3x heartbeat interval
    for (const id in this._tabs) {
      if (now - (this._tabs[id].lastSeen || 0) > staleThreshold) {
        const staleTab = { tabId: id };
        delete this._tabs[id];
        _emit(this._onTabLeaveCbs, staleTab);
      }
    }
  }
}

// ── Static properties ───────────────────────────────────────────────────

MessageClient.Channel = Channel;
MessageClient.Message = Message;
MessageClient.isSharedWorkerSupported = typeof SharedWorker !== 'undefined';
MessageClient.isBroadcastChannelSupported = typeof BroadcastChannel !== 'undefined';

// ── Singleton API ────────────────────────────────────────────────────────

/**
 * How `init` makes the page's client. One socket per tab until the shared
 * connection registers itself (`gatecast/client` and the served script do):
 * kept out of this module so the shared code can build on it without a cycle.
 */
let _connectShared: (options?: MessageClientOptions) => ConnectionLike = (options) => new MessageClient(options);

/** For `shared/`: the SharedWorker script for these options (the served script's versioned one when known). */
export function _workerUrl(options?: MessageClientOptions): string {
  const base = (options?.baseUrl ?? '').replace(/\/$/, '');
  return base + (options?.controlPrefix ?? CONTROL_PREFIX) + (WORKER_HASH ? `/worker.${WORKER_HASH}.js` : '/worker.js');
}

/** For `shared/`: one name per gateway connection (origin, prefix, path), for the leader's lock and channel. */
export function _connectionKey(options?: MessageClientOptions): string {
  const origin = typeof location !== 'undefined' ? new URL(options?.baseUrl || location.origin, location.href).origin : (options?.baseUrl ?? '');
  return `${origin}${options?.controlPrefix ?? CONTROL_PREFIX}${options?.path ?? DEFAULT_PATH}`;
}

/** For `shared/`: install the shared connection as `init`'s, and as `MessageClient.SharedConnection`. */
export function _registerSharedConnection(connect: (options?: MessageClientOptions) => ConnectionLike, sharedConnection: typeof SharedConnectionClass): void {
  _connectShared = connect;
  MessageClient.SharedConnection = sharedConnection;
}

MessageClient.init = function(pathOrOptions?: string | MessageClientOptions, options?: MessageClientOptions): ConnectionLike {
  if (!_singleton) {
    const opts = typeof pathOrOptions === 'string'
      ? { ...options, path: pathOrOptions }
      : pathOrOptions;
    _singleton = _connectShared(opts);
    log.info('singleton created');
  }
  return _singleton;
};

MessageClient.destroy = function(): void {
  if (_singleton) {
    _singleton.disconnect();
    _singleton = null;
    log.info('singleton destroyed');
  }
};

Object.defineProperty(MessageClient, 'instance', {
  get: () => _singleton,
  configurable: true,
});

Object.defineProperty(MessageClient, 'logLevel', {
  get(): string {
    if (_singleton) return _singleton.logLevel;
    for (const k in LogLevel) {
      if (LogLevel[k as LogLevelName] === _logLevel) return k;
    }
    return 'WARN';
  },
  set(level: string) {
    if (_singleton) { _singleton.logLevel = level; return; }
    const upper = level.toUpperCase() as LogLevelName;
    const val = LogLevel[upper];
    if (val === undefined) throw new Error('Invalid log level: ' + level + '. Use: SILENT, ERROR, WARN, INFO, DEBUG');
    _logLevel = val;
  },
  configurable: true,
});

Object.defineProperty(MessageClient, 'baseUrl', {
  get(): string {
    if (_singleton) return _singleton.baseUrl;
    return '';
  },
  set(url: string) {
    if (_singleton) { _singleton.baseUrl = url; return; }
    // No singleton yet — pass baseUrl to create() so cross-origin check works
    const normalized = url.replace(/\/$/, '');
    _singleton = _connectShared({ baseUrl: normalized });
    log.info('singleton created via baseUrl setter');
    _singleton.connect();
  },
  configurable: true,
});

MessageClient.send = function(data: unknown): Promise<void> {
  if (!_singleton) return Promise.reject(new Error('No MessageClient instance — call MessageClient.init() first'));
  return _singleton.sendMessage(data);
};

MessageClient.connect = function(): void {
  if (_singleton) _singleton.connect();
};

MessageClient.disconnect = function(): void {
  if (_singleton) _singleton.disconnect();
};

MessageClient.subscribe = function(topic: string): Promise<unknown> {
  if (!_singleton) return Promise.reject(new Error('No MessageClient instance — call MessageClient.init() first'));
  return _singleton.subscribe(topic);
};

MessageClient.unsubscribe = function(topic: string): Promise<unknown> {
  if (!_singleton) return Promise.reject(new Error('No MessageClient instance — call MessageClient.init() first'));
  return _singleton.unsubscribe(topic);
};

MessageClient.publish = function(topic: string, data: unknown): Promise<unknown> {
  if (!_singleton) return Promise.reject(new Error('No MessageClient instance — call MessageClient.init() first'));
  return _singleton.publish(topic, data);
};

Object.defineProperty(MessageClient, 'isConnected', {
  get: () => _singleton?.isConnected ?? false,
  configurable: true,
});

MessageClient.request = function(init?: RpcRequestInit): Promise<RpcResult> {
  if (!_singleton) return Promise.reject(new Error('No MessageClient instance — call MessageClient.init() first'));
  return _singleton.request(init);
};

Object.defineProperty(MessageClient, 'canRequest', {
  get: () => _singleton?.canRequest ?? false,
  configurable: true,
});

Object.defineProperty(MessageClient, 'connectionId', {
  get: () => _singleton?.connectionId ?? null,
  configurable: true,
});

// ── Exports ─────────────────────────────────────────────────────────────
// No side effects: `gatecast/client` imports this module, and so may a server
// render. The served script installs `window.MessageClient` (global.ts).

/**
 * What a collab needs of a client (`MessageClient`, or a shared connection's
 * tab): its subscribe, publish, leadership and events.
 */
export function collabHost(
  client: Pick<MessageClient, 'subscribe' | 'unsubscribe' | 'publish' | 'on'> & { readonly isConnected: boolean; leadership(topic: string, options?: LeadershipOptions): TopicLeadership },
  release: CollabHost['release'],
  siblings?: CollabHost['siblings'],
): CollabHost {
  return {
    get isConnected() { return client.isConnected; },
    subscribe: (topic, options) => client.subscribe(topic, options),
    unsubscribe: (topic) => client.unsubscribe(topic),
    publish: (topic, data, options) => client.publish(topic, data, options),
    leadership: (topic, options) => client.leadership(topic, options),
    onTopic: (topic, handler) => client.on('topic', topic, handler),
    onDuplicate: (topic, handler) => client.on('duplicate', topic, handler),
    onConnect: (handler) => client.on('connect', handler),
    onDisconnect: (handler) => client.on('disconnect', handler),
    onError: (handler) => client.on('error', handler),
    onRevoked: (handler) => client.on('revoked', handler),
    siblings,
    release,
  };
}

/**
 * `collab(topic, adapter?, options?)`'s arguments: an adapter (the app's
 * own CRDT document), or none — then the embedded Yjs, loaded on demand
 * (`embeddedYjs`) — and the options, in either place.
 */
export function collabArgs(adapter: CollabAdapter | CollabOptions | undefined, options: CollabOptions | undefined): [CollabAdapter | EmbeddedDocument, CollabOptions | undefined] {
  const isAdapter = adapter !== undefined && typeof (adapter as CollabAdapter).encodeState === 'function';
  if (isAdapter) return [adapter as CollabAdapter, options];
  return [embeddedYjs, options ?? (adapter as CollabOptions | undefined)];
}

/** The embedded Yjs, loaded (`loadYjs`), with a fresh `Y.Doc` and its adapter: `collab(topic)` with no adapter. */
export function embeddedYjs(): Promise<{ adapter: CollabAdapter; doc: YjsDoc; Y: YjsNamespace }> {
  return loadYjs().then((Y) => {
    const doc = new Y.Doc();
    return { adapter: yjsAdapter(Y as unknown as YjsModule, doc as unknown as YDocLike), doc, Y };
  });
}

export { MessageClient, Message, Channel, PeerMesh, TopicLeadership, TopicPresence, Collab, COLLAB_CONTENT_TYPE, COLLAB_GZIP_CONTENT_TYPE, COLLAB_ORIGIN, yjsAdapter, CoversTracker, coversTracker };
/** A topic or pattern (`doc.*`, `doc.**`, a RegExp) as a matcher, as `on('topic', pattern)` matches. */
export { _createMatcher as createTopicMatcher };
export { createDeduper, createTopicDeduper, type Deduper, type DeduperOptions, type TopicDeduper, type TopicDeduperOptions } from './dedupe';
export { createTabChannel, tabChannelName, type TabChannel, type TabCopy } from './tab-channel';
export { formatMid, parseMid, MID_FIELD } from './mid';
export { loadYjs, setYjsLoader, scriptYjsLoader, type YjsNamespace, type YjsDoc } from './yjs-loader';
export type { MeshPeer, MeshPeerRoute, MeshMessage, MeshVia } from './peer-mesh';
export type {
  MessageClientOptions, ConnectInfo, RpcResult, RpcRequestInit, TabInfo, TokenTransport, MeshOptions, SessionLike,
  SharedMode, SharedStrategy, ConnectionLike,
  TopicLeader, TopicState, SetStateError, LeadershipOptions, ByRef, ByRefError, PresenceMember, PresenceWireMember,
  CollabAdapter, CollabOptions, CollabSynced, CollabPayloadKind, YjsModule, YDocLike, YjsAdapterOptions, CoversTrackerOptions,
};
