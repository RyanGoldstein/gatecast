/**
 * Collaborative editing over a topic (docs/LEADERSHIP.md, "Collaborative
 * editing"): `client.collab(topic, adapter)` keeps a CRDT document in step
 * with every other client on the topic. It is built only from what the client
 * already has — the topic's messages, its replay ids, and topic leadership
 * with the leader-held state — and knows nothing of the CRDT: an adapter
 * (`CollabAdapter`; `yjsAdapter` for Yjs) turns the document into bytes and
 * back.
 *
 * - Local changes are batched (`batchMs`), merged and published on the topic
 *   as bytes with the content type `COLLAB_CONTENT_TYPE`.
 * - Others' changes arriving on the topic are applied; anything else on the
 *   topic is left to the app's own listeners.
 * - The topic's state (sent to a joiner, then the replay after it) is applied;
 *   the leader sets it (`encodeState`) when asked, when it takes over, every
 *   `stateIntervalMs` while the document changed, and on `close()`.
 * - Joining, resuming and gaps are the gateway's: a fresh join gets the state
 *   then the replay after it; a resume gets the replay; a gap waits for the
 *   next state, which the gateway asks the leader for.
 */
import type { LeadershipOptions, TopicLeader, TopicLeadership, TopicState } from './leadership';
import type { YjsDoc, YjsNamespace } from './yjs-loader';
import { CoversTracker } from './covers';

import { CollabPayloads, COLLAB_CONTENT_TYPE, COLLAB_GZIP_CONTENT_TYPE, canCompress, type CollabCodec, type CollabPayloadKind } from './collab-codec';

export { COLLAB_CONTENT_TYPE, COLLAB_GZIP_CONTENT_TYPE };
export type { CollabCodec, CollabPayloadKind };

/** A CRDT document, as `collab()` needs it. Every method is synchronous. */
export interface CollabAdapter {
  /** The whole document, as one update (Yjs: `encodeStateAsUpdate`). */
  encodeState(): Uint8Array;
  /** Apply a topic state (a whole document from the leader, or a sibling tab). */
  applyState(state: Uint8Array): void;
  /** Apply another client's update. */
  applyUpdate(update: Uint8Array): void;
  /**
   * Report each LOCAL change as an update; returns the stop. It must not
   * report what `applyState` and `applyUpdate` applied (Yjs: their origin).
   */
  onUpdate(cb: (update: Uint8Array) => void): () => void;
  /** Merge several updates into one (Yjs: `mergeUpdates`). Without it, a batch is published update by update. */
  mergeUpdates?(updates: Uint8Array[]): Uint8Array;
  /**
   * What this document holds that `state` lacks, as an update (Yjs:
   * `encodeStateAsUpdate(doc, encodeStateVectorFromUpdate(state))`); null
   * for nothing. After the gateway lost the topic's history (a restart), a
   * member that is not the leader publishes it when the new leader's state
   * comes, so nothing only it had is lost. Without it, nothing is published.
   */
  diff?(state: Uint8Array): Uint8Array | null;
}

export interface CollabOptions {
  /** Apply others' changes and the state, never publish or set the state. Default false. */
  readOnly?: boolean;
  /** Local changes within this many ms go as one message. Default 50. */
  batchMs?: number;
  /**
   * The leader sets the state this often while the document changed. Default
   * 30 000 (30 s): well inside replay's default retention (5 minutes, 1,000
   * messages), so a joiner's `covers` is still in replay and it does not wait.
   */
  stateIntervalMs?: number;
  /**
   * How old a replay id must be before a state may name it as `covers`
   * (docs/LEADERSHIP.md, "covers"). Covers the time a message can trail one
   * recorded after it between gateway instances. Default 1000.
   */
  coversLagMs?: number;
  /** How long a joiner with no state waits for the leader's before `synced` fires anyway. Default 5000. */
  stateWaitMs?: number;
  /** How long `close()` waits for the unsent changes and the leader's last state. Default 2000. */
  closeTimeoutMs?: number;
  /** The leadership's options (`socketMaxBytes`). */
  leadership?: LeadershipOptions;
  /**
   * gzip updates and states when it makes them smaller (`CompressionStream`;
   * ignored where there is none). Self-describing: every client reads
   * compressed payloads, whether or not it compresses. Default false.
   */
  compress?: boolean;
  /**
   * The app's transform of every outgoing update and state (end-to-end
   * encryption, a custom codec): after compression. May be async. Every
   * client of a topic must use the same `encode`/`decode`.
   */
  encode?(bytes: Uint8Array, kind: CollabPayloadKind): Uint8Array | Promise<Uint8Array>;
  /** The reverse of `encode`, on every incoming update and state: before decompression. */
  decode?(bytes: Uint8Array, kind: CollabPayloadKind): Uint8Array | Promise<Uint8Array>;
}

/** `on('synced')`: how the document was first filled. */
export interface CollabSynced {
  /** `'applied'`: a state (the leader's, or a sibling tab's document) or others' changes; `'none'`: no state exists anywhere — the app may seed. */
  state: 'applied' | 'none';
  /** This client answers for the topic (it leads). */
  isLeader: boolean;
}

/**
 * The shared connection's coordination of the tabs that opened collab on one
 * topic (`shared/hub.ts`): which tab answers for the browser's leadership,
 * and a newly opened tab's copy of the document from a sibling.
 */
export interface CollabSiblings {
  /** Register this tab: answers whether it answers for the topic. */
  open(topic: string): Promise<boolean>;
  /** Ask the other tabs for their document: answers how many were asked. */
  sync(topic: string): Promise<number>;
  /** Send this tab's document to the tab that asked. */
  answer(topic: string, forTab: string, data: Uint8Array, state: CollabSynced['state']): void;
  close(topic: string): void;
}

/**
 * `collab(topic)` with no adapter: the document comes later, from the
 * embedded Yjs (`embeddedYjs` in client.ts) — its adapter, the `Y.Doc` and
 * the module.
 */
export type EmbeddedDocument = () => Promise<{ adapter: CollabAdapter; doc: YjsDoc; Y: YjsNamespace }>;

/** What a collab needs of its client: `MessageClient` or a shared connection's tab. */
export interface CollabHost {
  readonly isConnected: boolean;
  subscribe(topic: string, options?: { fresh?: boolean }): Promise<unknown>;
  unsubscribe(topic: string): Promise<unknown>;
  /** `direct: true`: also straight to the topic's mesh members (when it is joined). */
  publish(topic: string, data: unknown, options: { contentType: string; direct?: boolean }): Promise<unknown>;
  /** A leadership handle of the collab's own (closed with it). */
  leadership(topic: string, options?: LeadershipOptions): TopicLeadership;
  onTopic(topic: string, handler: (msg: { id?: string; contentType?: string; bytes?: Uint8Array }) => void): () => void;
  /** A later copy of a message already delivered (a direct or tab copy came first): its replay id still counts for `covers`. */
  onDuplicate?(topic: string, handler: (msg: { id?: string; ephemeral?: boolean }) => void): () => void;
  /** Join the topic's peer mesh when the gateway allows it (after each subscribe); nothing where it is off. */
  joinMesh?(topic: string): void;
  /** Leave the mesh `joinMesh` joined. */
  leaveMesh?(topic: string): void;
  onConnect(handler: () => void): () => void;
  onDisconnect(handler: () => void): () => void;
  onError(handler: (err: unknown) => void): () => void;
  /** The gateway revoked a subscription of the connection (the topic). */
  onRevoked?(handler: (topic: string) => void): () => void;
  /** On a shared connection. */
  siblings?: CollabSiblings;
  /** The collab is closed: the client forgets it. */
  release(topic: string, collab: Collab): void;
}

type Handler = (...args: any[]) => void; // eslint-disable-line @typescript-eslint/no-explicit-any
type Event = 'synced' | 'leader' | 'error' | 'pending' | 'status';

/** Local changes waiting to go: bytes, and how many updates they hold. */
interface Unit { bytes: Uint8Array; count: number }

export class Collab {
  readonly topic: string;
  /**
   * With no adapter (`client.collab(topic)`): the embedded Yjs's `Y.Doc`,
   * once `ready` resolved — bind the editor to it. Undefined with an adapter.
   */
  doc: YjsDoc | undefined = undefined;
  /**
   * With no adapter: the embedded Yjs module (`Y.Text`, `Y.Map`, …), the same
   * copy `doc` is of, once `ready` resolved. Undefined with an adapter.
   */
  Y: YjsNamespace | undefined = undefined;
  /** Resolves once the document is there: at once with an adapter; with none, once Yjs is loaded (rejects when it cannot be). */
  readonly ready: Promise<void>;
  private _adapter!: CollabAdapter;
  private _started = false;
  /** Yjs could not be loaded: the collab never starts. */
  private _loadError: Error | null = null;
  private readonly _host: CollabHost;
  private readonly _readOnly: boolean;
  private readonly _batchMs: number;
  private readonly _stateIntervalMs: number;
  private readonly _coversLagMs: number;
  private readonly _stateWaitMs: number;
  private readonly _closeTimeoutMs: number;
  private _lead: TopicLeadership | undefined;
  private readonly _options: CollabOptions;
  private readonly _offs: (() => void)[] = [];
  private _offUpdate: () => void = () => {};
  private readonly _handlers: Record<Event, Handler[]> = { synced: [], leader: [], error: [], pending: [], status: [] };

  private _closed = false;
  private _closing: Promise<void> | null = null;
  private _online: boolean;
  /** On a shared connection, until the hub says otherwise, another tab answers. */
  private _answering: boolean;
  private _synced: CollabSynced | null = null;
  private _syncWaiters: { resolve: (synced: CollabSynced) => void; reject: (err: Error) => void }[] = [];
  /** The first subscribe is in flight: the state frames that arrive meanwhile are the join's. */
  private _joining = false;
  private _joined = false;
  /** Subscribes of this collab in flight: a state that arrives meanwhile is a join's, followed by its replay. */
  private _subscribing = 0;
  /** The last catch-up after a pushed state found a gap: the next pushed state is taken as it is. */
  private _catchUpGap = false;
  /** A resume after a reconnect was a gap (the gateway lost the topic's history): the next state is checked for what it lacks. */
  private _resumeGap = false;
  private _joinState: TopicState | null | undefined;
  /** The join found no complete state: waiting for the next one, or for a sibling tab's document. */
  private _waiting: 'state' | 'sibling' | null = null;
  private _waitTimer: ReturnType<typeof setTimeout> | null = null;
  /** A state, a sibling's document or another client's change was applied. */
  private _hasRemote = false;
  /** Siblings asked for this tab's document before it had one. */
  private _snapshotsWanted = new Set<string>();

  /** Local updates: queued, the one in flight, how many acknowledged. */
  private _queue: Unit[] = [];
  private _sending = false;
  private _seq = 0;
  private _acked = 0;
  private _flushes: { upTo: number; resolve: () => void; reject: (err: Error) => void }[] = [];
  private _batchTimer: ReturnType<typeof setTimeout> | null = null;

  /** The replay ids this client has, for the state's `covers` (`covers.ts`). */
  private readonly _coversOf: CoversTracker;
  /** Compression and the app's codec (`collab-codec.ts`). */
  private readonly _payloads: CollabPayloads;
  /** Incoming steps (updates, states, sibling documents, join judgements), run in order: a decode may be async. */
  private readonly _inbox: (() => void | Promise<void>)[] = [];
  private _pumping = false;
  /** The document changed since the leader last set the state. */
  private _changed = false;
  private _stateBusy = false;
  private _stateInFlight: Promise<void> | null = null;
  private _stateAgain = false;
  private _stateTimer: ReturnType<typeof setTimeout> | null = null;
  /** After a state that named an older `covers` than the newest id: set it again once that id settles. */
  private _coversTimer: ReturnType<typeof setTimeout> | null = null;
  private _interval: ReturnType<typeof setInterval> | null = null;
  private _lastLeader: TopicLeader | null | undefined;

  constructor(topic: string, adapter: CollabAdapter | EmbeddedDocument, host: CollabHost, options: CollabOptions = {}) {
    if (typeof topic !== 'string' || topic === '' || topic.includes('*')) throw new Error('collab() needs an exact topic');
    const embedded = typeof adapter === 'function';
    if (!embedded && (!adapter || typeof adapter.encodeState !== 'function' || typeof adapter.applyUpdate !== 'function' || typeof adapter.onUpdate !== 'function')) {
      throw new Error('collab() needs an adapter (encodeState, applyState, applyUpdate, onUpdate)');
    }
    this.topic = topic;
    this._host = host;
    this._options = options;
    this._readOnly = options.readOnly === true;
    this._batchMs = options.batchMs ?? 50;
    this._stateIntervalMs = options.stateIntervalMs ?? 30_000;
    this._coversLagMs = options.coversLagMs ?? 1000;
    this._coversOf = new CoversTracker({ lagMs: this._coversLagMs });
    const codec: CollabCodec = {};
    if (typeof options.encode === 'function') codec.encode = options.encode;
    if (typeof options.decode === 'function') codec.decode = options.decode;
    this._payloads = new CollabPayloads(codec, options.compress === true && canCompress());
    this._stateWaitMs = options.stateWaitMs ?? 5000;
    this._closeTimeoutMs = options.closeTimeoutMs ?? 2000;
    this._online = host.isConnected;
    this._answering = !host.siblings;
    if (!embedded) {
      this._start(adapter);
      this.ready = Promise.resolve();
      return;
    }
    // The embedded Yjs, on demand: nothing is subscribed until the document is there.
    this.ready = adapter().then(({ adapter: loaded, doc, Y }) => {
      this.doc = doc;
      this.Y = Y;
      if (!this._closed && !this._closing) this._start(loaded);
    }, (err: unknown) => {
      const error = err instanceof Error ? err : new Error(String(err));
      this._loadError = error;
      this._error(error);
      for (const w of this._syncWaiters.splice(0)) w.reject(error);
      throw error;
    });
    // `ready` is for the app to await; an unawaited failure is reported as `error` above.
    this.ready.catch(() => {});
  }

  /** Listen, subscribe and publish: from the constructor with an adapter, once Yjs is loaded without one. */
  private _start(adapter: CollabAdapter): void {
    const { topic, _host: host, _options: options } = this;
    this._adapter = adapter;
    this._started = true;
    this._online = host.isConnected;
    // The topic's messages and the leadership first: the state and the replay come before the subscribe reply.
    this._offs.push(host.onTopic(topic, (msg) => this._message(msg)));
    if (host.onDuplicate) this._offs.push(host.onDuplicate(topic, (msg) => this._duplicate(msg)));
    const lead = host.leadership(topic, options.leadership);
    this._lead = lead;
    this._offs.push(
      lead.on('change', () => this._leaderChanged()),
      lead.on('state', (state) => this._onState(state)),
      lead.on('stateWanted', () => { if (this._answering) this._setState(); }),
      host.onConnect(() => this._connected()),
      host.onDisconnect(() => this._disconnected()),
      host.onError((err) => this._hostError(err)),
    );
    if (host.onRevoked) this._offs.push(host.onRevoked((t) => { if (t === topic) this._revoked(); }));
    this._offUpdate = adapter.onUpdate((update) => this._local(update));
    if (host.siblings) {
      host.siblings.open(topic).then((answering) => this.handleAnswering(answering), (err) => this._error(err));
    }
    this._interval = setInterval(() => { if (this._changed) this._setState(); }, this._stateIntervalMs);
    (this._interval as { unref?: () => void }).unref?.();
    // After the leadership's own catch-up (a state it already knew is handed to handlers in a microtask).
    if (this._online) queueMicrotask(() => void this._subscribe());
  }

  /** The document was first filled (see `on('synced')`). */
  get synced(): boolean { return this._synced !== null; }
  /** This client answers for the topic: it leads (on a shared connection, the browser leads and this is the tab that answers). */
  get isLeader(): boolean { return this._answering && this._lead?.isLeader === true; }
  /** Who leads, as this connection was told; `you` is `isLeader`. */
  get leader(): TopicLeader | null { return this._leaderView(); }
  /** Local updates not yet acknowledged by the gateway. */
  get pending(): number { return this._seq - this._acked; }
  /** The client's connection is up. */
  get online(): boolean { return this._online; }
  get closed(): boolean { return this._closed; }

  /**
   * `synced` (`CollabSynced`): the document was first filled; fired before
   * the local changes made meanwhile are published, so a handler may seed an
   * empty document (`state: 'none'`) and have that published. A handler
   * added later is called at once. `leader` (`TopicLeader | null`, `you` =
   * `isLeader`). `error`: a publish failed, the state was refused (other than
   * `not_leader`), a `byRef` frame on the topic failed (the topic is joined
   * afresh: the state and the replay after it). `pending` (number): unacknowledged local updates. `status`
   * (boolean): online. Returns the unsubscribe.
   */
  on(event: 'synced', handler: (synced: CollabSynced) => void): () => void;
  on(event: 'leader', handler: (leader: TopicLeader | null) => void): () => void;
  on(event: 'error', handler: (err: Error) => void): () => void;
  on(event: 'pending', handler: (pending: number) => void): () => void;
  on(event: 'status', handler: (online: boolean) => void): () => void;
  on(event: Event, handler: Handler): () => void {
    const list = this._handlers[event];
    if (!list || this._closed) return () => {};
    list.push(handler);
    if (event === 'synced' && this._synced) {
      const synced = this._synced;
      queueMicrotask(() => { if (list.includes(handler)) call(handler, synced); });
    }
    return () => { const i = list.indexOf(handler); if (i >= 0) list.splice(i, 1); };
  }

  /**
   * Publish the unsent local changes now. Resolves once every change made so
   * far is acknowledged by the gateway; rejects when a publish fails, and at
   * once when offline or not yet synced (the changes stay pending and go
   * when they can).
   */
  flush(): Promise<void> {
    if (this.pending === 0) return Promise.resolve();
    if (!this._online) return Promise.reject(coded('offline', 'not_connected'));
    if (!this._synced) return Promise.reject(coded('not_synced', 'not_synced'));
    const upTo = this._seq;
    const done = new Promise<void>((resolve, reject) => this._flushes.push({ upTo, resolve, reject }));
    this._send();
    return done;
  }

  /**
   * Stop: the unsent changes go, and the leader sets a last state (both
   * bounded by `closeTimeoutMs`); then every listener is removed and the
   * topic unsubscribed (the next member leads at once). The document itself
   * is never touched. Resolves when that is done; never rejects.
   */
  close(): Promise<void> {
    if (this._closing) return this._closing;
    this._closing = this._close();
    return this._closing;
  }

  /** `close()`, not waited for. */
  destroy(): void { void this.close(); }

  /**
   * Resolves with `synced`'s value once the document is first filled (at once
   * if it is); rejects when the collab closes first. It resolves after the
   * `synced` handlers ran and the changes made meanwhile started to go: to
   * seed before them, use `on('synced')`.
   */
  whenSynced(): Promise<CollabSynced> {
    if (this._synced) return Promise.resolve(this._synced);
    if (this._loadError) return Promise.reject(this._loadError);
    if (this._closed || this._closing) return Promise.reject(coded('closed', 'closed'));
    return new Promise((resolve, reject) => this._syncWaiters.push({ resolve, reject }));
  }

  // ── Joining ───────────────────────────────────────────────────────────

  private _subscribe(options?: { fresh?: boolean; since?: string }): Promise<unknown> {
    if (this._closed || !this._online) return Promise.resolve(undefined);
    const first = !this._joined && !this._joining;
    if (first) { this._joining = true; this._joinState = undefined; }
    // The first join is fresh on a connection of its own: the state and the
    // replay after it, never a resume from an earlier subscription's position.
    // (On a shared connection a later tab gets a sibling's document instead.)
    const opts = options ?? (first && !this._host.siblings ? { fresh: true } : undefined);
    const resume = !first && !options;
    this._subscribing++;
    return this._host.subscribe(this.topic, opts).then((ack) => {
      this._subscribing--;
      const gap = (ack as { data?: { gap?: unknown } } | undefined)?.data?.gap === true;
      // A synced member resuming after a reconnect, into a gap: the history is gone (a gateway restart, say).
      if (resume && gap && this._synced) this._resumeGap = true;
      // The topic's peer mesh, where the gateway allows it: updates then go straight to its members too.
      this._host.joinMesh?.(this.topic);
      if (first) this._in(() => this._afterJoin(ack));
      if (this._synced) this._send();
      return ack;
    }, (err) => {
      this._subscribing--;
      if (first) this._joining = false;
      // The connection went: the next connect subscribes again.
      if (!gone(err)) this._error(failed('subscribe', this.topic, err));
      return undefined;
    });
  }

  /** The first subscribe's reply: synced now, or wait for the state. */
  private _afterJoin(ack: unknown): void {
    this._joining = false;
    this._joined = true;
    if (this._closed || this._synced) return;
    const reply = (ack && typeof ack === 'object' ? ack : {}) as { leader?: unknown; data?: { gap?: unknown } };
    if (!('leader' in reply)) this._error(new Error(`collab: topic ${this.topic} has no leadership rule with state; joiners get no state (docs/LEADERSHIP.md)`));
    const gap = reply.data?.gap === true;
    const siblings = this._host.siblings;
    if (siblings) {
      // A tab that opened the topic after another: the connection was not sent the state again, so a sibling sends its document.
      siblings.sync(this.topic).then((asked) => {
        if (asked > 0) this._wait('sibling');
        else this._judge(gap);
      }, (err) => { this._error(err); this._judge(gap); });
      return;
    }
    this._judge(gap);
  }

  private _judge(gap: boolean): void {
    if (this._synced || this._closed) return;
    if (this._joinState && !gap) { this._sync('applied'); return; }
    // No state, or a state and a gap: the gateway asked the leader. Wait, unless nobody else could answer.
    if (this._otherLeads()) this._wait('state');
    else this._sync(this._found());
  }

  /** Another connection leads: it was asked for the state. */
  private _otherLeads(): boolean {
    const leader = this._lead?.leader;
    return Boolean(leader && !leader.you);
  }

  /** What the document holds so far. */
  private _found(): CollabSynced['state'] {
    return this._joinState || this._hasRemote ? 'applied' : 'none';
  }

  private _wait(kind: 'state' | 'sibling'): void {
    this._waiting = kind;
    if (this._waitTimer || this._synced) return;
    this._waitTimer = setTimeout(() => {
      this._waitTimer = null;
      this._sync(this._found());
    }, this._stateWaitMs);
  }

  private _sync(state: CollabSynced['state']): void {
    if (this._synced || this._closed) return;
    if (this._waitTimer) { clearTimeout(this._waitTimer); this._waitTimer = null; }
    this._waiting = null;
    const synced: CollabSynced = { state, isLeader: this.isLeader };
    this._synced = synced;
    // Before the queue goes: a handler may seed an empty document.
    this._emit('synced', synced);
    for (const w of this._syncWaiters.splice(0)) w.resolve(synced);
    this._send();
    for (const tab of this._snapshotsWanted) this._answerSibling(tab);
    this._snapshotsWanted.clear();
    if (this.isLeader) this._setState();
  }

  // ── From the connection ───────────────────────────────────────────────

  /** Run `step` after the incoming steps before it (at once when none waits and nothing is async). */
  private _in(step: () => void | Promise<void>): void {
    this._inbox.push(step);
    this._pump();
  }

  private _pump(): void {
    if (this._pumping) return;
    this._pumping = true;
    while (this._inbox.length > 0) {
      const next = this._inbox.shift()!;
      let result: void | Promise<void>;
      try { result = next(); } catch (err) { this._error(err); continue; }
      if (result instanceof Promise) {
        result.catch((err) => this._error(err)).finally(() => { this._pumping = false; this._pump(); });
        return;
      }
    }
    this._pumping = false;
  }

  private _message(msg: { id?: string; contentType?: string; bytes?: Uint8Array; ephemeral?: boolean }): void {
    if (this._closed || msg.ephemeral === true) return;
    // Counted for `covers` once applied, as of when it arrived.
    const at = Date.now();
    const id = typeof msg.id === 'string' ? msg.id : undefined;
    const isUpdate = (msg.contentType === COLLAB_CONTENT_TYPE || msg.contentType === COLLAB_GZIP_CONTENT_TYPE) && msg.bytes;
    this._in(() => {
      if (!isUpdate) { if (id) this._coversOf.seen(id, at); return; }
      const apply = (update: Uint8Array) => {
        if (this._closed) return;
        try {
          this._adapter.applyUpdate(update);
        } catch (err) {
          this._error(err);
          return;
        }
        if (id) this._coversOf.seen(id, at);
        this._hasRemote = true;
        this._changed = true;
      };
      const update = this._payloads.inUpdate(msg.bytes!, msg.contentType!);
      if (update instanceof Promise) return update.then(apply);
      apply(update);
    });
  }

  /**
   * The gateway's copy of an update this client already applied (its direct
   * or tab copy came first; `mid`): not applied again, but its replay id is
   * counted for `covers` — after the first copy's apply, in order, and as of
   * when it arrived, as any id is.
   */
  private _duplicate(msg: { id?: string; ephemeral?: boolean }): void {
    if (this._closed || msg.ephemeral === true || typeof msg.id !== 'string') return;
    const id = msg.id;
    const at = Date.now();
    this._in(() => { if (!this._closed) this._coversOf.seen(id, at); });
  }

  /** A state from the leadership: judged as of when it arrived (a join's, or one pushed while waiting). */
  private _onState(state: TopicState | null): void {
    if (this._closed) return;
    const joining = this._joining;
    const pushed = this._subscribing === 0 && this._joined;
    this._in(() => {
      if (!state) { this._state(null, joining, pushed); return; }
      const data = this._payloads.inState(state.data);
      if (data instanceof Promise) return data.then((d) => this._state({ ...state, data: d }, joining, pushed));
      this._state({ ...state, data }, joining, pushed);
    });
  }

  private _state(state: TopicState | null, joining: boolean, pushed: boolean): void {
    if (this._closed) return;
    if (joining) this._joinState = state;
    if (!state) {
      // Nobody else has it: a joiner that was waiting is done.
      return;
    }
    try {
      this._adapter.applyState(state.data);
    } catch (err) {
      this._error(err);
      return;
    }
    this._hasRemote = true;
    this._changed = true;
    // Everything up to `covers` is in the document now: it may be named at once.
    this._coversOf.applied(state.covers);
    if (pushed && this._resumeGap) this._republishLacking(state.data);
    // A join's state is judged by its reply (`_afterJoin`, a catch-up's own); one pushed while waiting, here.
    if (pushed) this._pushed(state);
  }

  /**
   * A state pushed to this client while it waited (not a join's). The leader
   * may have encoded it before this client subscribed, so what was published
   * between the encoding and the subscribe is in neither the state nor the
   * live messages. Catch up: resume from its `covers` (the replay after it,
   * without what this client already has) — or, with no `covers` to resume
   * from, join afresh (the current state and the replay after it) — then
   * count it synced. A catch-up that is itself a gap waits again, and the
   * next pushed state is taken as it is: one extra round at most.
   */
  private _pushed(state: TopicState): void {
    if (this._catchUpGap || !this._online) {
      this._catchUpGap = false;
      if (!this._synced) this._sync('applied');
      return;
    }
    void this._subscribe(state.covers === '' ? { fresh: true } : { since: state.covers }).then((ack) => {
      if (!ack) return;
      // After the replay it brought is applied.
      this._in(() => {
        if ((ack as { data?: { gap?: unknown } }).data?.gap === true) { this._catchUpGap = true; return; }
        if (!this._synced) this._sync('applied');
      });
    });
  }

  /**
   * After a resume that found the topic's history gone: publish what this
   * document has that the new leader's state lacks (an update published
   * before the loss that never reached the leader, say), so the leader, and
   * the joiners after it, have it too. The leader's own document is the base:
   * the leader never does this.
   */
  private _republishLacking(state: Uint8Array): void {
    this._resumeGap = false;
    if (this.isLeader || this._readOnly || !this._adapter.diff) return;
    let lacking: Uint8Array | null;
    try {
      lacking = this._adapter.diff(state);
    } catch (err) {
      this._error(err);
      return;
    }
    // An empty Yjs update is two bytes.
    if (lacking && lacking.length > 2) this._local(lacking);
  }

  /** The gateway revoked this topic's subscription: the app is told (`error`, code `revoked`); nothing more arrives. */
  private _revoked(): void {
    if (this._closed) return;
    this._error(coded(`collab: the subscription to ${this.topic} was revoked`, 'revoked', { topic: this.topic, operation: 'subscribe' }));
  }

  private _leaderChanged(): void {
    if (this._closed) return;
    this._tellLeader();
    // Waiting for the state, and now nobody else could send it.
    if (this._waiting === 'state' && !this._otherLeads()) {
      this._sync(this._found());
      return;
    }
    if (this.isLeader) this._setState();
  }

  /** On a shared connection: whether this tab answers for the browser's leadership. */
  handleAnswering(answering: boolean): void {
    if (this._closed || answering === this._answering) return;
    this._answering = answering;
    this._tellLeader();
    if (this.isLeader) this._setState();
  }

  /** On a shared connection: a sibling tab opened the topic and wants this tab's document. */
  handleSnapshotWanted(forTab: string): void {
    if (this._closed) return;
    if (this._synced) this._answerSibling(forTab);
    else this._snapshotsWanted.add(forTab);
  }

  /** On a shared connection: a sibling's document. */
  handleSnapshot(data: Uint8Array, state: CollabSynced['state']): void {
    if (this._closed) return;
    this._in(() => this._snapshot(data, state));
  }

  private _snapshot(data: Uint8Array, state: CollabSynced['state']): void {
    if (this._closed) return;
    try {
      this._adapter.applyState(data);
    } catch (err) {
      this._error(err);
      return;
    }
    if (state === 'applied') this._hasRemote = true;
    if (this._joined) this._sync(this._hasRemote ? 'applied' : 'none');
  }

  private _answerSibling(forTab: string): void {
    try {
      this._host.siblings?.answer(this.topic, forTab, this._adapter.encodeState(), this._hasRemote || this.pending > 0 || this._acked > 0 ? 'applied' : 'none');
    } catch (err) {
      this._error(err);
    }
  }

  private _connected(): void {
    if (this._closed) return;
    if (!this._online) { this._online = true; this._emit('status', true); }
    // A plain client resumes from its last id (the gateway sends what was missed, or a gap and then the next state).
    void this._subscribe();
  }

  private _disconnected(): void {
    if (this._closed || !this._online) return;
    this._online = false;
    this._emit('status', false);
  }

  private _hostError(err: unknown): void {
    if (this._closed || !err || typeof err !== 'object' || !(err as { byRef?: unknown }).byRef) return;
    const topic = (err as { topic?: unknown }).topic;
    if (typeof topic === 'string') {
      // The client joins that topic again itself (the state and the replay after it).
      if (topic === this.topic) this._error(err);
      return;
    }
    // A gateway that does not name the topic: any could have been this one. Join afresh.
    const e = err as Error;
    const wrapped = new Error(`collab: a ${this.topic} message may have been dropped (${e.message}); joining again for the state`) as Error & { cause?: unknown; byRef?: unknown };
    wrapped.cause = err;
    wrapped.byRef = (err as { byRef?: unknown }).byRef;
    this._error(wrapped);
    void this._subscribe({ fresh: true });
  }

  // ── Local changes ─────────────────────────────────────────────────────

  private _local(update: Uint8Array): void {
    if (this._closed) return;
    this._changed = true;
    if (this._readOnly || !update || update.length === 0) return;
    this._queue.push({ bytes: update, count: 1 });
    this._seq++;
    this._emit('pending', this.pending);
    if (this._synced && this._online && !this._batchTimer) {
      this._batchTimer = setTimeout(() => { this._batchTimer = null; this._send(); }, this._batchMs);
    }
  }

  /** Publish what is queued, one message at a time, in order. */
  private _send(): void {
    if (this._batchTimer) { clearTimeout(this._batchTimer); this._batchTimer = null; }
    if (this._sending || this._queue.length === 0 || !this._synced || !this._online || this._readOnly) return;
    let unit: Unit;
    if (this._queue.length > 1 && this._adapter.mergeUpdates) {
      const all = this._queue.splice(0);
      try {
        unit = { bytes: this._adapter.mergeUpdates(all.map((u) => u.bytes)), count: all.reduce((n, u) => n + u.count, 0) };
      } catch (err) {
        this._queue.unshift(...all);
        this._error(err);
        return;
      }
    } else {
      unit = this._queue.shift()!;
    }
    this._sending = true;
    const out = this._payloads.outUpdate(unit.bytes);
    const published = out instanceof Promise
      ? out.then((o) => this._host.publish(this.topic, o.bytes, { contentType: o.contentType, direct: true }))
      : this._host.publish(this.topic, out.bytes, { contentType: out.contentType, direct: true });
    published.then((ack) => {
      this._sending = false;
      const id = (ack as { data?: { id?: unknown } } | undefined)?.data?.id;
      if (typeof id === 'string') this._coversOf.seen(id, Date.now());
      this._acked += unit.count;
      this._emit('pending', this.pending);
      this._flushes = this._flushes.filter((f) => { if (f.upTo <= this._acked) { f.resolve(); return false; } return true; });
      this._send();
    }, (err: unknown) => {
      this._sending = false;
      this._queue.unshift(unit);
      const error = failed('publish', this.topic, err);
      for (const f of this._flushes.splice(0)) f.reject(error);
      // Offline: it goes again on reconnect, no error. Otherwise it goes with the next change.
      if (this._online && !this._closed) this._error(error);
    });
  }

  // ── The state ─────────────────────────────────────────────────────────

  /**
   * The replay id a state set now may name as `covers` (docs/LEADERSHIP.md,
   * "Collaborative editing"): the last id to arrive at least `coversLagMs`
   * ago — a message received, or one this client published (its ack) — or
   * the `covers` of the last state applied. Never one younger: a message
   * recorded before it may still be on its way. A covers that is too old only
   * sends the joiner updates it already has.
   */
  private _covers(now: number): string {
    return this._coversOf.covers(now);
  }

  /** Set the topic's state, if this client answers for it. */
  private _setState(): void {
    if (this._closed || !this._synced || this._readOnly || !this.isLeader) return;
    if (this._stateBusy) { this._stateAgain = true; return; }
    const now = Date.now();
    const covers = this._covers(now);
    // Nothing settled yet, but ids arrived: wait (at most `coversLagMs`) for the first to settle, else joiners wait for the next state.
    const wait = covers === '' ? this._coversOf.waitMs(now) : 0;
    if (wait > 0) {
      if (!this._stateTimer) this._stateTimer = setTimeout(() => { this._stateTimer = null; this._setState(); }, wait);
      return;
    }
    void this._putState(covers);
  }

  private _putState(covers: string): Promise<void> {
    let data: Uint8Array;
    try {
      data = this._adapter.encodeState();
    } catch (err) {
      this._error(err);
      return Promise.resolve();
    }
    this._stateBusy = true;
    this._changed = false;
    const out = this._payloads.outState(data);
    const lead = this._lead!;
    const sent = out instanceof Promise ? out.then((bytes) => lead.setState(bytes, covers)) : lead.setState(out, covers);
    const put = sent.then(() => { this._coversFollowUp(); }, (err: Error & { code?: string }) => {
      this._changed = true;
      // Lost the leadership meanwhile (the change event says so), or the connection (it says so too).
      if (err?.code !== 'not_leader' && !gone(err)) this._error(failed('setState', this.topic, err));
    }).finally(() => {
      this._stateBusy = false;
      this._stateInFlight = null;
      if (this._stateAgain) { this._stateAgain = false; this._setState(); }
    });
    this._stateInFlight = put;
    return put;
  }

  /**
   * A state names the last id old enough (`coversLagMs`), so one set soon
   * after a change names the one before it, and a joiner replays what the
   * state already holds. Once the newest id settles, set it again — unless
   * the document changed since (the interval sets it then).
   */
  private _coversFollowUp(): void {
    if (this._closed || this._coversTimer) return;
    const wait = this._coversOf.settleMs(Date.now());
    if (wait <= 0) return;
    this._coversTimer = setTimeout(() => {
      this._coversTimer = null;
      if (!this._changed) this._setState();
    }, wait);
    (this._coversTimer as { unref?: () => void }).unref?.();
  }

  // ── Closing ───────────────────────────────────────────────────────────

  private async _close(): Promise<void> {
    if (this._closed) return;
    // Nothing more from the document.
    this._offUpdate();
    const deadline = Date.now() + this._closeTimeoutMs;
    const bounded = <T>(p: Promise<T>) => Promise.race([p.catch(() => undefined), new Promise<undefined>((r) => setTimeout(r, Math.max(0, deadline - Date.now())))]);
    if (this._synced && this._online && !this._readOnly) {
      await bounded(this.flush());
      if (this.isLeader && Date.now() < deadline) {
        if (this._stateInFlight) await bounded(this._stateInFlight);
        await bounded(this._putState(this._covers(Date.now())));
      }
    }
    this._closed = true;
    for (const w of this._syncWaiters.splice(0)) w.reject(coded('closed', 'closed'));
    for (const timer of [this._batchTimer, this._stateTimer, this._waitTimer, this._coversTimer]) if (timer) clearTimeout(timer);
    if (this._interval) clearInterval(this._interval);
    for (const off of this._offs.splice(0)) { try { off(); } catch { /* detaching */ } }
    for (const f of this._flushes.splice(0)) f.reject(coded('closed', 'closed'));
    if (this._started) {
      this._lead?.close();
      this._host.siblings?.close(this.topic);
      this._host.leaveMesh?.(this.topic);
      if (this._online) await this._host.unsubscribe(this.topic).catch(() => undefined);
    }
    for (const list of Object.values(this._handlers)) list.length = 0;
    this._host.release(this.topic, this);
  }

  // ── Events ────────────────────────────────────────────────────────────

  private _leaderView(): TopicLeader | null {
    const leader = this._lead?.leader;
    return leader ? { ...leader, you: this.isLeader } : null;
  }

  private _tellLeader(): void {
    const leader = this._leaderView();
    const last = this._lastLeader;
    if (last !== undefined && (last === leader || (last && leader && last.connectionId === leader.connectionId && last.term === leader.term && last.you === leader.you))) return;
    this._lastLeader = leader;
    this._emit('leader', leader);
  }

  private _error(err: unknown): void {
    const error = err instanceof Error ? err : new Error(String(err));
    if (this._handlers.error.length === 0) { console.warn('[MessageClient] collab:', error.message); return; }
    this._emit('error', error);
  }

  private _emit(event: Event, ...args: unknown[]): void {
    for (const h of [...this._handlers[event]]) call(h, ...args);
  }
}

/** The connection closed under a call: not the app's error, the next connect retries. */
function gone(err: unknown): boolean {
  const code = (err as { code?: unknown } | null)?.code;
  const message = err instanceof Error ? err.message : '';
  return code === 'disconnected' || code === 'not_connected' || message === 'Disconnected' || message === 'Not connected';
}

/** An `Error` with a `code` (`isPubSubError`), and more fields. */
function coded(message: string, code: string, fields: Record<string, unknown> = {}): Error & { code: string } {
  return Object.assign(new Error(message), { code, ...fields });
}

/**
 * A collab call the gateway refused or that failed, as the client gave it
 * (its `message`, `code` for `isPubSubError`, fields), saying which call
 * (`operation`: `subscribe`, `publish` or `setState`) and on which `topic`.
 */
function failed(operation: 'subscribe' | 'publish' | 'setState', topic: string, err: unknown): Error & { code?: string; operation: string; topic: string } {
  const error = (err instanceof Error ? err : new Error(String(err))) as Error & { code?: string; operation: string; topic: string };
  // The gateway's answer: the client's own error object, kept (a caller may compare it).
  try { error.operation = operation; if (typeof error.topic !== 'string') error.topic = topic; } catch { /* frozen: as it is */ }
  return error;
}

function call(handler: Handler, ...args: unknown[]): void {
  try { handler(...args); } catch (err) { console.error('[MessageClient] collab handler error:', err); }
}

// ── Yjs ─────────────────────────────────────────────────────────────────

/** The origin `yjsAdapter` applies the topic's state and others' updates with, by default. */
export const COLLAB_ORIGIN: unique symbol = Symbol.for('gatecast.collab') as never;

/** The parts of the Yjs module `yjsAdapter` uses: the app's own `import * as Y from 'yjs'`. */
export interface YjsModule {
  encodeStateAsUpdate(doc: never, encodedTargetStateVector?: Uint8Array): Uint8Array;
  /** For `diff` (present in every Yjs 13.5+). */
  encodeStateVectorFromUpdate?(update: Uint8Array): Uint8Array;
  applyUpdate(doc: never, update: Uint8Array, origin?: unknown): void;
  mergeUpdates(updates: Uint8Array[]): Uint8Array;
}

/** The parts of a `Y.Doc` `yjsAdapter` uses. */
export interface YDocLike {
  on(event: 'update', handler: (update: Uint8Array, origin: unknown, ...rest: never[]) => void): void;
  off(event: 'update', handler: (update: Uint8Array, origin: unknown, ...rest: never[]) => void): void;
}

export interface YjsAdapterOptions {
  /** The origin the topic's changes are applied with; changes with it are never published. Default `COLLAB_ORIGIN`. */
  remoteOrigin?: unknown;
}

/**
 * A `CollabAdapter` for a Yjs document. Takes the app's Yjs module, so the
 * page has one copy of Yjs and gatecast none. Every update with an origin
 * other than `remoteOrigin` is published — the app's own origins (undo,
 * attribution) included.
 *
 * @example
 *   import * as Y from 'yjs';
 *   const doc = new Y.Doc();
 *   const collab = client.collab('doc.42', yjsAdapter(Y, doc));
 */
export function yjsAdapter(Y: YjsModule, doc: YDocLike, options: YjsAdapterOptions = {}): CollabAdapter {
  const origin = 'remoteOrigin' in options ? options.remoteOrigin : COLLAB_ORIGIN;
  const d = doc as never;
  return {
    encodeState: () => Y.encodeStateAsUpdate(d),
    applyState: (state) => Y.applyUpdate(d, state, origin),
    applyUpdate: (update) => Y.applyUpdate(d, update, origin),
    onUpdate(cb) {
      const handler = (update: Uint8Array, from: unknown) => { if (from !== origin) cb(update); };
      doc.on('update', handler);
      return () => doc.off('update', handler);
    },
    mergeUpdates: (updates) => Y.mergeUpdates(updates),
    ...(typeof Y.encodeStateVectorFromUpdate === 'function'
      ? { diff: (state: Uint8Array) => Y.encodeStateAsUpdate(d, Y.encodeStateVectorFromUpdate!(state)) }
      : {}),
  };
}
