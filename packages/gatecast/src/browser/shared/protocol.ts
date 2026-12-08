/**
 * What tabs and the hub say to each other (docs/SHARED-CONNECTION.md).
 *
 * Every message names its tab, so one channel can carry many tabs (the leader
 * tab's BroadcastChannel) as well as one (a SharedWorker's MessagePort). Only
 * structured-clonable values travel: plain objects, strings, numbers,
 * `Uint8Array`.
 */

/** The connection options a tab hands the hub: the serializable part of `MessageClientOptions`. */
export interface HubClientOptions {
  path?: string;
  controlPrefix?: string;
  baseUrl?: string;
  transport?: 'websocket' | 'sse';
  protocol?: 'json' | 'binary';
  reconnect?: boolean;
  reconnectDelay?: number;
  reconnectMaxDelay?: number;
  reconnectMultiplier?: number;
  headers?: Record<string, string>;
  tokenTransport?: 'auto' | 'subprotocol' | 'query' | 'cookie' | 'none';
  tokenQueryParam?: string;
  tokenSubprotocolPrefix?: string;
  withCredentials?: boolean;
  unavailableRetries?: number;
  /** The tab has a session (`ready()` / `refresh()`): the hub asks a tab before connecting. */
  session?: boolean;
  /** The tab resolves a token: the hub asks a tab for it on every connect. */
  token?: boolean;
}

/** The calls a tab makes on the hub's connection. */
export type HubMethod = 'subscribe' | 'unsubscribe' | 'publish' | 'request' | 'send' | 'sendMessage' | 'refreshToken' | 'logLevel';

/** An error as it crosses: its message, and `retryAfterMs` for `Unavailable`. */
export interface WireError { message: string; retryAfterMs?: number }

export type TabToHub =
  | { t: 'hello'; tab: string; options: HubClientOptions }
  | { t: 'connect'; tab: string }
  | { t: 'call'; tab: string; id: number; method: HubMethod; args: unknown[] }
  | { t: 'auth-result'; tab: string; id: number; ok: boolean; value?: unknown; error?: WireError }
  | { t: 'bye'; tab: string };

/** Events the hub passes on. `topic`, `revoked` and `gap` go only to the tabs subscribed. */
export type HubEventName = 'connect' | 'disconnect' | 'error' | 'topic' | 'direct' | 'expired' | 'revoked' | 'gap'
  /** A new hub is up (a leader was elected): every tab announces itself to it again. */
  | 'hub';

export type HubToTab =
  | { t: 'state'; tab: string; connected: boolean; connectionId: string | null; callbackUrl: string | null; mode: string }
  | { t: 'result'; tab: string; id: number; ok: boolean; value?: unknown; error?: WireError }
  | { t: 'event'; tab: string | null; name: HubEventName; payload?: unknown }
  | { t: 'auth'; tab: string; id: number; kind: 'ready' | 'refresh' | 'token' };

export type HubMessage = TabToHub | HubToTab;

export function toWireError(err: unknown): WireError {
  if (err instanceof Error) {
    const retryAfterMs = (err as Error & { retryAfterMs?: unknown }).retryAfterMs;
    return typeof retryAfterMs === 'number' ? { message: err.message, retryAfterMs } : { message: err.message };
  }
  return { message: String(err) };
}

export function fromWireError(wire: WireError | undefined): Error {
  const err = new Error(wire?.message ?? 'shared connection error') as Error & { retryAfterMs?: number };
  if (typeof wire?.retryAfterMs === 'number') err.retryAfterMs = wire.retryAfterMs;
  return err;
}

/** A random id for a tab: unique across the browser, never reused. */
export function newTabId(): string {
  const c = (globalThis as { crypto?: { randomUUID?: () => string } }).crypto;
  return c?.randomUUID ? c.randomUUID() : `t${Date.now().toString(36)}${Math.random().toString(36).slice(2)}`;
}
