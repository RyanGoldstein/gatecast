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
import { isGatecastFrame } from './frames';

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
  /**
   * On a shared connection: take part in choosing the one tab that runs
   * `whileLeader` work for `topic`; `onAnswering` is told whether this tab is
   * it, now and on every change. Returns the release. Absent: this client
   * always answers (a connection of its own).
   */
  answer?(topic: string, onAnswering: (answering: boolean) => void): () => void;
}

/** What `whileLeader`'s `start` may return: a stop function, or a promise of one (or nothing). */
export type LeaderStop = void | (() => void | Promise<void>) | Promise<void | (() => void | Promise<void>)>;

type Handler = (...args: any[]) => void; // eslint-disable-line @typescript-eslint/no-explicit-any

/** A leadership frame from the gateway, by kind; undefined for anything else (an ordinary message). */
export function leadershipFrame(data: Record<string, unknown>): { topic: string; kind: 'leader' | 'state' | 'stateWanted'; value: unknown } | undefined {
  const { topic, action } = data;
  // Only the gateway sets `$gatecast` (it removes it from everything published); its own frames carry
  // no replay id and no `_ref` (a reply is the caller's).
  if (!isGatecastFrame(data) || typeof topic !== 'string' || data._ref !== undefined || data.id !== undefined) return undefined;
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
  /** `whileLeader` work: each start, and its stop while running. */
  private readonly _work: { start: () => LeaderStop; running: boolean; stop?: LeaderStop }[] = [];
  /** This tab runs `whileLeader` work (always, on a connection of its own). */
  private _answering: boolean;
  private _offAnswer: (() => void) | undefined;
  private _waiters: { resolve: () => void; reject: (err: Error) => void }[] = [];

  constructor(topic: string, port: LeadershipPort, initial: { leader?: TopicLeader | null; state?: TopicState | null } = {}, options: LeadershipOptions = {}) {
    this.topic = topic;
    this._port = port;
    this._leader = initial.leader ?? null;
    this._state = initial.state;
    this._socketMaxBytes = options.socketMaxBytes ?? DEFAULT_SOCKET_STATE_BYTES;
    this._answering = !port.answer;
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

  /**
   * Run `start` while this connection leads the topic: when it becomes the
   * leader (at once if it is), and again each time it becomes the leader
   * after losing it. `start` may return a stop function (or a promise of
   * one), called when the leadership is lost, the connection drops, this
   * handle closes, or the returned unsubscribe is called. On a shared
   * connection the leadership is the browser's, and the work runs in one tab
   * only (the first that asked; the next when it closes), as `collab()`'s
   * state work does. Returns the unsubscribe.
   *
   * @example
   *   lead.whileLeader(() => {
   *     const timer = setInterval(() => syncToServer(), 10_000);
   *     return () => clearInterval(timer);
   *   });
   */
  whileLeader(start: () => LeaderStop): () => void {
    if (this._closed) return () => {};
    const work: (typeof this._work)[number] = { start, running: false };
    this._work.push(work);
    if (this._port.answer && !this._offAnswer) {
      this._offAnswer = this._port.answer(this.topic, (answering) => { this._answering = answering; this._runWork(); });
    }
    this._runWork();
    return () => {
      const i = this._work.indexOf(work);
      if (i < 0) return;
      this._work.splice(i, 1);
      this._stopWork(work);
      if (this._work.length === 0 && this._offAnswer) { this._offAnswer(); this._offAnswer = undefined; this._answering = false; }
    };
  }

  /** Resolves when this connection leads the topic (at once if it does); rejects when the handle closes first. */
  whenLeader(): Promise<void> {
    if (this._closed) return Promise.reject(new Error('closed'));
    if (this.isLeader) return Promise.resolve();
    return new Promise((resolve, reject) => this._waiters.push({ resolve, reject }));
  }

  /** Stop listening. The topic's subscription is the app's: unsubscribe separately. */
  close(): void {
    if (this._closed) return;
    this._closed = true;
    for (const list of Object.values(this._handlers)) list.length = 0;
    for (const work of this._work.splice(0)) this._stopWork(work);
    this._offAnswer?.();
    this._offAnswer = undefined;
    for (const w of this._waiters.splice(0)) w.reject(new Error('closed'));
    this._port.release(this.topic, this);
  }

  /** Start or stop the `whileLeader` work as the leadership (and, shared, the answering tab) now says. */
  private _runWork(): void {
    const active = !this._closed && this._answering && this.isLeader;
    for (const work of [...this._work]) {
      if (active && !work.running) {
        work.running = true;
        try { work.stop = work.start(); } catch (err) { work.stop = undefined; console.error('[MessageClient] whileLeader start error:', err); }
      } else if (!active && work.running) {
        this._stopWork(work);
      }
    }
  }

  private _stopWork(work: (typeof this._work)[number]): void {
    if (!work.running) return;
    work.running = false;
    const stop = work.stop;
    work.stop = undefined;
    void Promise.resolve(stop).then((fn) => { if (typeof fn === 'function') return fn(); }).catch((err) => console.error('[MessageClient] whileLeader stop error:', err));
  }

  // ── From the connection ───────────────────────────────────────────────

  /** The leader, as told (a leader frame, a subscribe reply, a disconnect): `change` only when it changed. */
  handleLeader(leader: TopicLeader | null): void {
    if (this._closed || sameLeader(leader, this._leader)) return;
    this._leader = leader;
    for (const h of [...this._handlers.change]) call(h, leader);
    if (leader?.you) for (const w of this._waiters.splice(0)) w.resolve();
    this._runWork();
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
