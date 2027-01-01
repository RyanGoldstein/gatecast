/**
 * What tabs and the hub say to each other (docs/SHARED-CONNECTION.md).
 *
 * Every message names its tab, so one channel can carry many tabs (the leader
 * tab's BroadcastChannel) as well as one (a SharedWorker's MessagePort). Only
 * structured-clonable values travel: plain objects, strings, numbers,
 * `Uint8Array`.
 */
import type { PresenceWireMember } from '../presence';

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
export type HubMethod = 'subscribe' | 'unsubscribe' | 'publish' | 'request' | 'send' | 'sendMessage' | 'refreshToken' | 'logLevel'
  /** A tab opens a topic's leadership (answers what the connection knows), closes it, sets the state. */
  | 'leadership' | 'leadershipClose' | 'setState'
  /** A tab opens collab on a topic (answers whether it answers for it), closes it, asks its siblings for their document, sends its own. */
  | 'collab' | 'collabClose' | 'collabSync' | 'collabSnapshot'
  /** A tab asks to run a topic's `whileLeader` work (answers whether it is the tab that runs it), and stops asking. */
  | 'answer' | 'answerClose'
  /** A tab opens a topic's presence (answers the members the connection knows, or null), closes it, sets the connection's data. */
  | 'presence' | 'presenceClose' | 'presenceSet';

/**
 * An error as it crosses: its message, `retryAfterMs` for `Unavailable`,
 * `code` and `leader` for a refused `setState`, `byRef` and `status` for a
 * message whose GET failed.
 */
export interface WireError { message: string; retryAfterMs?: number; code?: string; leader?: unknown; byRef?: unknown; status?: number; topic?: string }

/** A topic's members, for the tabs that opened its presence: null when cleared (unsubscribed, disconnected). */
export interface PresenceEvent { topic: string; members: PresenceWireMember[] | null }

/** A leadership event for the tabs that opened the topic's leadership. */
export interface LeadershipEvent { topic: string; kind: 'change' | 'state' | 'stateWanted'; value?: unknown }

/**
 * A collab event for one tab (docs/SHARED-CONNECTION.md, "Collaborative
 * editing"): which tab answers for the topic now; a sibling wants this tab's
 * document; a sibling's document.
 */
export type CollabEvent =
  /** `work: 'lead'`: the tab that runs `whileLeader` work (`answer` calls); else collab's. */
  | { topic: string; kind: 'answerer'; answerer: string; work?: 'lead' }
  | { topic: string; kind: 'snapshotWanted'; for: string }
  | { topic: string; kind: 'snapshot'; data: Uint8Array; state: 'applied' | 'none' };

export type TabToHub =
  | { t: 'hello'; tab: string; options: HubClientOptions }
  | { t: 'connect'; tab: string }
  | { t: 'call'; tab: string; id: number; method: HubMethod; args: unknown[] }
  | { t: 'auth-result'; tab: string; id: number; ok: boolean; value?: unknown; error?: WireError }
  | { t: 'bye'; tab: string };

/** Events the hub passes on. `topic`, `revoked` and `gap` go only to the tabs subscribed. */
export type HubEventName = 'connect' | 'disconnect' | 'error' | 'topic' | 'direct' | 'expired' | 'revoked' | 'gap'
  /** A `LeadershipEvent`: only to the tabs that opened that topic's leadership. */
  | 'leadership'
  /** A `CollabEvent`: only to the tabs that opened collab on that topic. */
  | 'collab'
  /** A `PresenceEvent`: only to the tabs that opened that topic's presence. */
  | 'presence'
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
    const e = err as Error & { retryAfterMs?: unknown; code?: unknown; leader?: unknown; byRef?: unknown; status?: unknown; topic?: unknown };
    const wire: WireError = { message: err.message };
    if (typeof e.retryAfterMs === 'number') wire.retryAfterMs = e.retryAfterMs;
    if (typeof e.code === 'string') wire.code = e.code;
    if (e.leader !== undefined) wire.leader = e.leader;
    if (e.byRef !== undefined) wire.byRef = e.byRef;
    if (typeof e.status === 'number') wire.status = e.status;
    if (typeof e.topic === 'string') wire.topic = e.topic;
    return wire;
  }
  return { message: String(err) };
}

export function fromWireError(wire: WireError | undefined): Error {
  const err = new Error(wire?.message ?? 'shared connection error') as Error & Omit<WireError, 'message'>;
  if (typeof wire?.retryAfterMs === 'number') err.retryAfterMs = wire.retryAfterMs;
  if (typeof wire?.code === 'string') err.code = wire.code;
  if (wire?.leader !== undefined) err.leader = wire.leader;
  if (wire?.byRef !== undefined) err.byRef = wire.byRef;
  if (typeof wire?.status === 'number') err.status = wire.status;
  if (typeof wire?.topic === 'string') err.topic = wire.topic;
  return err;
}

/** A random id for a tab: unique across the browser, never reused. */
export function newTabId(): string {
  const c = (globalThis as { crypto?: { randomUUID?: () => string } }).crypto;
  return c?.randomUUID ? c.randomUUID() : `t${Date.now().toString(36)}${Math.random().toString(36).slice(2)}`;
}
