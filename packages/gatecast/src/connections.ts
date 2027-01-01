import { randomUUID, createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import { expiresAtMs } from './messaging-rules.js';
import { HttpHeaders } from './http.js';
import { ConnectionInfo, Context } from './hooks.js';
import { ResolvedRoute } from './proxy.js';
import { logPrefix, logError } from './log.js';
import { debug } from './debug.js';
import { contentPush, expiredFrame } from './frames.js';
import { getInstruments } from './telemetry.js';
import { removeInterest } from './interest.js';
import type { TopicSubscription } from './topics.js';
import type { Principal } from './auth/types.js';

/** HMAC secret generated once at process startup. */
const SECRET = randomBytes(32);

export interface ConnectionEntry {
  connectionId: string;
  /** The resolved route hooks for this connection. */
  route: ResolvedRoute;
  /** The original request context at connection time (for correlation in onResponse). */
  requestContext: Context;
  /** Push a JSON string to the client (SSE write or WS send). */
  push: (data: string) => void;
  /** Connection type. */
  type: 'sse' | 'ws';
  /** The callback URL generated for this connection. */
  callbackUrl: string;
  /** Topic subscriptions for pub-sub routing. */
  subscriptions: TopicSubscription[];
  /**
   * The caller that opened this connection, when an auth plugin authenticated it.
   * Held here so `onDisconnected` still has the identity after the request object
   * — and any `WeakMap` keyed on it — is long gone.
   */
  principal?: Principal;
  /** When the current credential expires (ms since epoch), if it says. */
  principalExpiresAt?: number;
  /**
   * Topics whose peer mesh this connection has joined, and whether it may SEND
   * there (its publish decision at join time) — see peer-mesh.ts.
   */
  peerTopics?: Map<string, { writer: boolean }>;
  /** What limits what this connection sends (`docs/LIMITS.md` §2, §3). */
  limits?: import('./limits.js').ConnectionLimits;
}

const connections = new Map<string, ConnectionEntry>();
const expiryTimers = new Map<string, ReturnType<typeof setTimeout>>();

/**
 * Downgrade the connection to anonymous when its credential reaches `exp`.
 *
 * ⚠ A connection lives for hours; a token lives for minutes. Before this, the
 * principal captured at the handshake was trusted for the socket's lifetime —
 * every authorization decision after `exp` was made on a credential the issuer
 * no longer honoured. Now the principal is DROPPED at `exp`: existing
 * subscriptions keep flowing (revocation is a separate, explicit act), but a
 * new subscribe or publish is decided as anonymous until the client
 * re-presents a token (`action: 'auth'`). The client is told, so it can.
 */
export function armPrincipalExpiry(entry: ConnectionEntry, now = Date.now()): void {
  const existing = expiryTimers.get(entry.connectionId);
  if (existing) { clearTimeout(existing); expiryTimers.delete(entry.connectionId); }
  const expiresAt = expiresAtMs(entry.principal?.claims as Record<string, unknown> | undefined);
  if (expiresAt === undefined) { entry.principalExpiresAt = undefined; return; }
  entry.principalExpiresAt = expiresAt;
  const delay = Math.max(0, expiresAt - now);
  const timer = setTimeout(() => {
    expiryTimers.delete(entry.connectionId);
    if (!connections.has(entry.connectionId)) return;
    entry.principal = undefined;
    entry.principalExpiresAt = undefined;
    getInstruments().principalExpirations.add(1, { transport: entry.type });
    debug('[connections] principal expired connectionId=%s', entry.connectionId);
    entry.push(expiredFrame());
  }, delay);
  timer.unref?.();
  expiryTimers.set(entry.connectionId, timer);
}

export function createConnection(
  route: ResolvedRoute,
  requestContext: Context,
  push: (data: string) => void,
  type: 'sse' | 'ws',
  limits?: import('./limits.js').ConnectionLimits,
): ConnectionEntry {
  const connectionId = randomUUID();
  const entry: ConnectionEntry = {
    connectionId,
    route,
    requestContext,
    push,
    type,
    callbackUrl: '',
    subscriptions: [],
    principal: requestContext.principal,
    limits,
  };
  connections.set(connectionId, entry);
  armPrincipalExpiry(entry);
  getInstruments().connectionsActive.add(1, { transport: type });
  debug('[connections] created connectionId=%s type=%s', connectionId, type);
  return entry;
}

export function getConnection(connectionId: string): ConnectionEntry | undefined {
  return connections.get(connectionId);
}

/**
 * Observers notified as a connection is removed.
 *
 * A directed pub-sub transport keeps an external registry of subscribers and has
 * to drop the entry here — otherwise it keeps delivering to a dead connection,
 * and eventually to whatever else answers on that pod's address.
 */
const closeListeners: Array<(entry: ConnectionEntry) => void> = [];

/** Observe connection removal. Returns an unregister function. */
export function onConnectionClosed(listener: (entry: ConnectionEntry) => void): () => void {
  closeListeners.push(listener);
  return () => {
    const i = closeListeners.indexOf(listener);
    if (i >= 0) closeListeners.splice(i, 1);
  };
}

/** Remove all close observers (tests). */
export function clearConnectionClosedListeners(): void {
  closeListeners.length = 0;
}

export function removeConnection(connectionId: string): void {
  const timer = expiryTimers.get(connectionId);
  if (timer) { clearTimeout(timer); expiryTimers.delete(connectionId); }
  const entry = connections.get(connectionId);
  if (entry) {
    getInstruments().connectionsActive.add(-1, { transport: entry.type });
    debug('[connections] removed connectionId=%s type=%s', connectionId, entry.type);
    // Notified BEFORE subscriptions are cleared, so a listener can still see what
    // this connection was subscribed to.
    for (const listener of closeListeners) {
      try {
        listener(entry);
      } catch (err) {
        logError(`${logPrefix()}: connection close listener error:`, err);
      }
    }
    for (const sub of entry.subscriptions) removeInterest(sub.pattern);
    entry.subscriptions.length = 0;
  }
  connections.delete(connectionId);
}

export function getAllConnections(): ConnectionEntry[] {
  return Array.from(connections.values());
}

export function generateSignature(connectionId: string): string {
  return createHmac('sha256', SECRET).update(connectionId).digest('hex');
}

export function verifySignature(connectionId: string, signature: string): boolean {
  const expected = generateSignature(connectionId);
  if (expected.length !== signature.length) return false;
  return timingSafeEqual(Buffer.from(expected), Buffer.from(signature));
}

export interface ControlUrlOptions {
  /** Control prefix (e.g. '/_'). Default: '/_'. */
  controlPrefix?: string;
  /** Override the scheme://host base URL (e.g. for separate control servers). */
  baseUrl?: string;
  /**
   * This instance's routing tag: callback and message URLs take the
   * pod-addressed form `{base}{prefix}/i/{tag}/callback/…` (`…/message/…`),
   * which any instance forwards here
   * (docs/CLUSTER.md). Set only when other instances can reach this one.
   */
  instanceTag?: string;
}

/**
 * Build the callback URL from the incoming request's headers.
 * Scheme is inferred from X-Forwarded-Proto, falling back to 'http'.
 */
export function buildCallbackUrl(headers: HttpHeaders, connectionId: string, options?: ControlUrlOptions): string {
  const prefix = options?.controlPrefix ?? '/_';
  const signature = generateSignature(connectionId);
  const path = options?.instanceTag
    ? `${prefix}/i/${options.instanceTag}/callback/${connectionId}/${signature}`
    : `${prefix}/callback/${connectionId}/${signature}`;
  if (options?.baseUrl) {
    return `${options.baseUrl}${path}`;
  }
  const host = headers.host ?? 'localhost';
  const scheme = (headers['x-forwarded-proto'] as string) ?? 'http';
  return `${scheme}://${host}${path}`;
}

/**
 * Build the message URL from the incoming request's headers.
 * Used in SSE/WS init events so browser clients know where to POST messages.
 */
export function buildMessageUrl(headers: HttpHeaders, connectionId: string, options?: ControlUrlOptions): string {
  const prefix = options?.controlPrefix ?? '/_';
  // Pod-addressed with the cluster on (docs/CLUSTER.md): any pod forwards it here.
  const path = options?.instanceTag
    ? `${prefix}/i/${options.instanceTag}/message/${connectionId}`
    : `${prefix}/message/${connectionId}`;
  if (options?.baseUrl) {
    return `${options.baseUrl}${path}`;
  }
  const host = headers.host ?? 'localhost';
  const scheme = (headers['x-forwarded-proto'] as string) ?? 'http';
  return `${scheme}://${host}${path}`;
}

/**
 * Format a backend response for pushing to the client.
 * JSON responses are passed through as-is; everything else is base64-wrapped.
 */
export function formatResponseForPush(contentType: string | undefined, body: Buffer): string {
  if (contentType && contentType.includes('application/json')) {
    // Nothing a backend sends may carry gatecast's own field.
    return contentPush(body.toString('utf-8'));
  }
  return JSON.stringify({
    contentType: contentType ?? 'application/octet-stream',
    data: body.toString('base64'),
  });
}

// ── Disconnect scheduling ──────────────────────────────────────────────

/** Pending disconnect timers keyed by connectionId. */
const pendingDisconnects = new Map<string, ReturnType<typeof setTimeout>>();

/**
 * Schedule the onDisconnected hook to fire after the route's `disconnectDelay`.
 * If the delay is 0 or unset, fires immediately.
 * Call `cancelDisconnect` to prevent a pending hook from firing.
 */
export function scheduleDisconnect(entry: ConnectionEntry): void {
  const { connectionId, route, requestContext, callbackUrl, principal } = entry;
  const delay = route.disconnectDelay ?? 0;

  const fire = () => {
    pendingDisconnects.delete(connectionId);
    if (route.onDisconnected) {
      const noop = () => {};
      const info: ConnectionInfo = { connectionId, callbackUrl, subscribe: noop, unsubscribe: noop, principal };
      Promise.resolve(route.onDisconnected(info, requestContext)).catch((err) => {
        logError(`${logPrefix()}: onDisconnected error (ignored):`, err);
      });
    }
  };

  if (delay <= 0) {
    fire();
  } else {
    const timer = setTimeout(fire, delay);
    timer.unref();
    pendingDisconnects.set(connectionId, timer);
  }
}

/**
 * Cancel a pending onDisconnected timer.
 * Returns true if a pending timer was cancelled, false if none was found.
 */
export function cancelDisconnect(connectionId: string): boolean {
  const timer = pendingDisconnects.get(connectionId);
  if (timer) {
    clearTimeout(timer);
    pendingDisconnects.delete(connectionId);
    return true;
  }
  return false;
}

export type ProxyPathInfo =
  | { type: 'callback'; connectionId: string; signature: string }
  | { type: 'message'; connectionId: string };

/**
 * Parse a control URL into its components, or return null if it doesn't match.
 * @param controlPrefix The control path prefix (e.g. '/_'). Default: '/_'.
 */
export function parseProxyPath(url: string, controlPrefix: string = '/_'): ProxyPathInfo | null {
  if (!url.startsWith(controlPrefix + '/')) return null;
  const rest = url.slice(controlPrefix.length);

  const cbMatch = rest.match(/^\/callback\/([^/]+)\/([^/?]+)/);
  if (cbMatch) {
    return { type: 'callback', connectionId: cbMatch[1], signature: cbMatch[2] };
  }

  const msgMatch = rest.match(/^\/message\/([^/?]+)/);
  if (msgMatch) {
    return { type: 'message', connectionId: msgMatch[1] };
  }

  return null;
}

/**
 * Parse a publish URL: `{controlPrefix}/publish/{topic}`.
 * Returns the topic string, or null if the URL doesn't match.
 * @param controlPrefix The control path prefix (e.g. '/_'). Default: '/_'.
 */
export function parsePublishPath(url: string, controlPrefix: string = '/_'): string | null {
  const prefix = controlPrefix + '/publish/';
  if (!url.startsWith(prefix)) return null;
  const raw = url.slice(prefix.length).split('?')[0];
  if (!raw) return null;

  // DECODED, because both spellings reach here and only one used to work.
  //
  // The documented form appends the topic as path segments — `/publish/a/b/c`
  // for topic `a/b/c` — and `/` is one of the topic separators, so hierarchical
  // topics are the normal case. But a caller building the URL from a variable
  // reaches for `encodeURIComponent`, which is the obvious thing to do, and sent
  // `a%2Fb%2Fc`. That matched no subscription, and the endpoint answered
  // **202 with `recipients: 0`** — accepted, delivered to nobody, no error
  // anywhere. Found on 2026-09-14 by the load harness publishing to four topics
  // and receiving nothing.
  //
  // Decoding makes both forms mean the same topic: the path-segment form has
  // nothing to decode, so it is unchanged.
  try {
    return decodeURIComponent(raw);
  } catch {
    // A malformed escape (`%zz`) is not worth a 500. Treat it as a literal
    // topic, which simply will not match — the same outcome as before, for the
    // one input where decoding cannot be what the caller meant.
    return raw;
  }
}
