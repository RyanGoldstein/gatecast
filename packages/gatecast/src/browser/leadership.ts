/**
 * Topic leadership in the browser (docs/LEADERSHIP.md, "In the browser"):
 * `client.leadership(topic)` — who leads a topic, the topic's state, and the
 * leader's `setState`. Each call returns a handle of its own over what the
 * connection was told of the topic: its handlers are its own, and `close()`
 * removes only them.
 *
 * The gateway's leadership frames (`leader`, `state`, `stateWanted`) are
 * consumed here and never reach the app's topic listeners as messages.
 */
import { base64ToBytes } from './protocols';

/** Who leads a topic, as this connection is told. */
export interface TopicLeader {
  connectionId: string;
  principal?: string;
  /** The leadership's term: it rises with every change of leader. */
  term: number;
  /** This connection leads (in the shared connection: this browser). */
  you: boolean;
}

/** A topic's state: bytes its leader set, and the replay id they cover. */
export interface TopicState {
  data: Uint8Array;
  covers: string;
  term: number;
}

/** Why `setState` was refused: not the current leader, larger than the topic's `maxBytes`, or malformed. */
export type SetStateError = Error & { code: 'not_leader' | 'too_large' | 'invalid'; leader?: TopicLeader | null };

export interface LeadershipOptions {
  /**
   * The largest state frame `setState` sends over the connection; a larger
   * state is POSTed as bytes to the connection's message URL. Default 1 MiB,
   * under the gateway's message-body cap (SSE) and its WebSocket default (8 MiB).
   */
  socketMaxBytes?: number;
}

/** `setState`'s default socket limit. */
export const DEFAULT_SOCKET_STATE_BYTES = 1024 * 1024;

/** How a `TopicLeadership` reaches its connection. */
export interface LeadershipPort {
  /** Set the state: resolves on `ok`, rejects with a `SetStateError` (or the transport's error). */
  setState(topic: string, data: Uint8Array, covers: string, term: number, socketMaxBytes: number): Promise<void>;
  /** The leadership was closed: the client forgets it. */
  release(topic: string, lead: TopicLeadership): void;
}

type Handler = (...args: any[]) => void; // eslint-disable-line @typescript-eslint/no-explicit-any

/** A leadership frame from the gateway, by kind; undefined for anything else (an ordinary message). */
export function leadershipFrame(data: Record<string, unknown>): { topic: string; kind: 'leader' | 'state' | 'stateWanted'; value: unknown } | undefined {
  const { topic, action } = data;
  // Gatecast's own frames carry no replay id and no `_ref` (a reply is the caller's).
  if (typeof topic !== 'string' || data._ref !== undefined || data.id !== undefined) return undefined;
  if (action === 'leader' && 'leader' in data) return { topic, kind: 'leader', value: data.leader };
  // A published `action: 'state'` (a topic without state) carries `dataBase64`, never `state`.
  if (action === 'state' && 'state' in data && !('dataBase64' in data)) return { topic, kind: 'state', value: data.state };
  if (action === 'stateWanted' && data.stateWanted === true) return { topic, kind: 'stateWanted', value: true };
  return undefined;
}

/** The wire's leader, checked: a `TopicLeader`, or null. */
export function toLeader(value: unknown): TopicLeader | null {
  if (!value || typeof value !== 'object') return null;
  const v = value as Record<string, unknown>;
  if (typeof v.connectionId !== 'string' || typeof v.term !== 'number') return null;
  const leader: TopicLeader = { connectionId: v.connectionId, term: v.term, you: v.you === true };
  if (typeof v.principal === 'string') leader.principal = v.principal;
  return leader;
}

/** The wire's state (`{ dataBase64, covers, term }`), as bytes; null for `null` or anything malformed. */
export function toState(value: unknown): TopicState | null {
  if (!value || typeof value !== 'object') return null;
  const v = value as Record<string, unknown>;
  if (typeof v.dataBase64 !== 'string' || typeof v.covers !== 'string' || typeof v.term !== 'number') return null;
  const data = base64ToBytes(v.dataBase64);
  return data ? { data, covers: v.covers, term: v.term } : null;
}

/** A refusal from the gateway (a socket reply's `error`, or an upload's status) as a `SetStateError`. */
export function setStateError(code: string, leader?: unknown): SetStateError {
  const known = code === 'not_leader' || code === 'too_large' || code === 'invalid' ? code : 'invalid';
  const err = new Error(known) as SetStateError;
  err.code = known;
  if (leader !== undefined) err.leader = toLeader(leader);
  return err;
}

/** An upload's HTTP status as the refusal it means. ⇄ the gateway's `state_upload` (409, 413, 400). */
export function uploadError(status: number, body: unknown): Error {
  const leader = body && typeof body === 'object' ? (body as Record<string, unknown>).leader : undefined;
  if (status === 409) return setStateError('not_leader', leader);
  if (status === 413) return setStateError('too_large');
  if (status === 400) return setStateError('invalid');
  return new Error('setState failed: ' + status);
}

/** The size of the state frame `setState` would send, as JSON (base64), without building it: what `socketMaxBytes` is compared with. */
export function stateMessageBytes(topic: string, data: Uint8Array, covers: string): number {
  const base64 = Math.ceil(data.length / 3) * 4;
  return base64 + new TextEncoder().encode(JSON.stringify({ topic, action: 'state', dataBase64: '', covers, term: Number.MAX_SAFE_INTEGER, _ref: 'x'.repeat(24) })).length;
}

export class TopicLeadership {
  readonly topic: string;
  private _leader: TopicLeader | null;
  /** The last state received: undefined until one is. */
  private _state: TopicState | null | undefined;
  private _closed = false;
  private readonly _port: LeadershipPort;
  private readonly _socketMaxBytes: number;
  private readonly _handlers = { change: [] as Handler[], state: [] as Handler[], stateWanted: [] as Handler[] };

  constructor(topic: string, port: LeadershipPort, initial: { leader?: TopicLeader | null; state?: TopicState | null } = {}, options: LeadershipOptions = {}) {
    this.topic = topic;
    this._port = port;
    this._leader = initial.leader ?? null;
    this._state = initial.state;
    this._socketMaxBytes = options.socketMaxBytes ?? DEFAULT_SOCKET_STATE_BYTES;
  }

  /** Who leads, as this connection was last told; null when nobody does (or it has not been told yet). */
  get leader(): TopicLeader | null { return this._leader; }
  /** This connection leads. */
  get isLeader(): boolean { return this._leader?.you === true; }
  /** `close()` was called. */
  get closed(): boolean { return this._closed; }

  /**
   * `change`: the leader changed (`TopicLeader | null`). `state`: the topic's
   * state (`TopicState | null`); a handler added after one arrived is given
   * the last one at once. `stateWanted`: this connection leads and a
   * subscriber is waiting: set the state now. Returns an unsubscribe function.
   */
  on(event: 'change', handler: (leader: TopicLeader | null) => void): () => void;
  on(event: 'state', handler: (state: TopicState | null) => void): () => void;
  on(event: 'stateWanted', handler: () => void): () => void;
  on(event: 'change' | 'state' | 'stateWanted', handler: Handler): () => void {
    const list = this._handlers[event];
    if (!list || this._closed) return () => {};
    list.push(handler);
    if (event === 'state' && this._state !== undefined) {
      const state = this._state;
      // Unless a newer state reached the handler first.
      queueMicrotask(() => { if (list.includes(handler) && this._state === state) call(handler, state); });
    }
    return () => { const i = list.indexOf(handler); if (i >= 0) list.splice(i, 1); };
  }

  /**
   * Set the topic's state (leader only): `data`, covering the messages up to
   * replay id `covers`, under the current term. Rejects with a
   * `SetStateError` — `'not_leader'`, `'too_large'`, `'invalid'`.
   */
  setState(data: Uint8Array, covers: string): Promise<void> {
    if (this._closed) return Promise.reject(new Error('closed'));
    // Any realm's bytes (an iframe's, a worker's): `instanceof` would refuse them.
    if (!ArrayBuffer.isView(data) || typeof covers !== 'string') return Promise.reject(setStateError('invalid'));
    // Refused here when this connection was told it does not lead: the gateway would refuse it too.
    if (!this._leader?.you) return Promise.reject(setStateError('not_leader', this._leader));
    const view = data as ArrayBufferView;
    const bytes = view instanceof Uint8Array ? view : new Uint8Array(view.buffer, view.byteOffset, view.byteLength);
    return this._port.setState(this.topic, bytes, covers, this._leader.term, this._socketMaxBytes);
  }

  /** Stop listening. The topic's subscription is the app's: unsubscribe separately. */
  close(): void {
    if (this._closed) return;
    this._closed = true;
    for (const list of Object.values(this._handlers)) list.length = 0;
    this._port.release(this.topic, this);
  }

  // ── From the connection ───────────────────────────────────────────────

  /** The leader, as told (a leader frame, a subscribe reply, a disconnect): `change` only when it changed. */
  handleLeader(leader: TopicLeader | null): void {
    if (this._closed || sameLeader(leader, this._leader)) return;
    this._leader = leader;
    for (const h of [...this._handlers.change]) call(h, leader);
  }

  /** A state frame. */
  handleState(state: TopicState | null): void {
    if (this._closed) return;
    this._state = state;
    for (const h of [...this._handlers.state]) call(h, state);
  }

  /** The state kept was an earlier subscription's (an unsubscribe, a fresh join): a handler added now is given none. */
  forgetState(): void {
    this._state = undefined;
  }

  /** A `stateWanted` frame. */
  handleStateWanted(): void {
    if (this._closed) return;
    for (const h of [...this._handlers.stateWanted]) call(h);
  }

  /**
   * What the connection knew when this was opened through a shared
   * connection's hub: the leader when it differs, the state when none came yet.
   */
  seed(leader: TopicLeader | null, state: TopicState | null | undefined): void {
    if (this._closed) return;
    this.handleLeader(leader);
    if (state !== undefined && this._state === undefined) this.handleState(state);
  }
}

/** The same leader: connection, term and `you`. */
export function sameLeader(a: TopicLeader | null, b: TopicLeader | null): boolean {
  if (!a || !b) return a === b;
  return a.connectionId === b.connectionId && a.term === b.term && a.you === b.you && a.principal === b.principal;
}

function call(handler: Handler, ...args: unknown[]): void {
  try { handler(...args); } catch (err) { console.error('[MessageClient] leadership handler error:', err); }
}
