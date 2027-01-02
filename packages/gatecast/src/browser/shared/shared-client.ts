/**
 * A tab's client on a shared connection (docs/SHARED-CONNECTION.md): the
 * `MessageClient` API, carried over a `HubLink` to the hub that holds the
 * socket. The tab keeps what cannot travel — its session, its token, its
 * handlers — and answers the hub's session requests.
 */
import { Message, createTopicMatcher, TopicLeadership, TopicPresence, Collab, collabHost, collabArgs, whenConnectedOf, type MessageVia, type MessageClientOptions, type ConnectInfo, type RpcRequestInit, type RpcResult, type SessionLike, type SubscribeOptions, type PublishOptions } from '../client';
import type { HubLink, LockProvider } from './links';
import { tabLiveness } from './links';
import type { LeadershipOptions, TopicLeader, TopicState } from '../leadership';
import type { CollabAdapter, CollabOptions, CollabSiblings } from '../collab';
import type { PresenceWireMember } from '../presence';
import { fromWireError, newTabId, toWireError, type CollabEvent, type HubClientOptions, type HubMethod, type HubToTab, type HubMessage, type LeadershipEvent, type MeshEvent, type PresenceEvent } from './protocol';
import { SharedMesh } from './shared-mesh';
import { createTopicDeduper } from '../dedupe';
import type { MeshOptions } from '../peer-mesh';

type Callback = (...args: any[]) => void;
interface TopicEntry { cb: (msg: Message) => void; match?: (topic: string) => boolean }

export interface SharedClientOptions extends MessageClientOptions {
  /** Hold a Web Lock for the tab's life, so the hub notices a tab that ends without a `bye`. */
  locks?: LockProvider;
  /** Called when the client is closed (`disconnect()`): the strategy's own clean-up. */
  onClose?: () => void;
}

/** The serializable connection options, and which credentials the tab can supply. */
export function hubOptionsOf(options: MessageClientOptions): HubClientOptions {
  const out: HubClientOptions = {};
  const keys = ['path', 'controlPrefix', 'baseUrl', 'transport', 'protocol', 'reconnect', 'reconnectDelay', 'reconnectMaxDelay',
    'reconnectMultiplier', 'headers', 'tokenTransport', 'tokenQueryParam', 'tokenSubprotocolPrefix', 'withCredentials', 'unavailableRetries'] as const;
  for (const key of keys) if (options[key] !== undefined) (out as Record<string, unknown>)[key] = options[key];
  if (options.session) out.session = true;
  if (options.token !== undefined) out.token = true;
  return out;
}

export class SharedClient {
  /** This tab's id on the shared connection. */
  readonly tabId = newTabId();
  /** How the connection is shared: `'worker'`, `'frame'`, `'leader'`, or a custom strategy's name. */
  sharedMode: string;
  /** In leader mode: this tab holds the socket. */
  isLeader = false;

  private _link: HubLink;
  private _options: SharedClientOptions;
  private _offLink: () => void;
  private _releaseLock: (() => void) | null = null;
  private _calls = new Map<number, { method: HubMethod; args: unknown[]; resolve: (v: unknown) => void; reject: (e: Error) => void }>();
  /** This tab's topics, made again on a new hub. */
  private _topics = new Set<string>();
  /**
   * This tab's open leaderships, opened again on a new hub: per topic, its
   * open handles and what the hub told of the topic (a later handle starts from it).
   */
  private _leads = new Map<string, { handles: Set<TopicLeadership>; options?: LeadershipOptions; known: { leader?: TopicLeader | null; state?: TopicState | null } }>();
  /**
   * This tab's open presences, opened again on a new hub: per topic, its open
   * handles and the members the hub last told (a later handle starts from them).
   */
  private _presences = new Map<string, { handles: Set<TopicPresence<any>>; known?: PresenceWireMember[] }>(); // eslint-disable-line @typescript-eslint/no-explicit-any
  /** This tab's open collabs, opened again on a new hub. */
  private _collabs = new Map<string, Collab>();
  /** This tab's asks to run `whileLeader` work, per topic: each told whether this tab runs it. Made again on a new hub. */
  private _answers = new Map<string, Set<(answering: boolean) => void>>();
  /** This tab's view of each topic's peer mesh (the browser's one member; joined again on a new hub). */
  private _meshes = new Map<string, SharedMesh>();
  /** The meshes `collab()` joined (not the app's own). */
  private _autoMeshes = new Set<string>();
  /** The gateway has no peer mesh (a join was refused `Unsupported`): collab stops asking. */
  private _meshOff = false;
  /** `connect()` was called (and not `disconnect()`). */
  private _wantsConnection = false;
  /** A hub has answered this tab (`state`). */
  private _hubSeen = false;
  private _hubSeenCbs: (() => void)[] = [];
  private _closeCbs: (() => void)[] = [];
  private _seq = 0;
  private _connected = false;
  private _connectionId: string | null = null;
  private _callbackUrl: string | null = null;
  private _closed = false;
  private _logLevel = 'warn';
  private _onConnect: Callback[] = [];
  private _onDisconnect: Callback[] = [];
  private _onError: Callback[] = [];
  private _onDirect: Callback[] = [];
  private _onMessage: Callback[] = [];
  private _onExpired: Callback[] = [];
  private _onRevoked: Callback[] = [];
  private _onGap: Callback[] = [];
  private _onTopic: TopicEntry[] = [];
  private _onDuplicate: TopicEntry[] = [];
  /** Each message once: the hub hands a sibling tab's publish over at once, then again with its replay id (`mid`). */
  /** Each message once per topic (`dedupe.ts`); a topic left is forgotten, so joining it again delivers its replay. */
  private _dedupe = createTopicDeduper();
  /** Topics and patterns subscribed (or being subscribed) by this tab, and not unsubscribed. */
  private _wanted = new Map<string, (topic: string) => boolean>();
  /** Topics and patterns this tab left and did not subscribe again: what still arrives for them is dropped. */
  private _left = new Map<string, (topic: string) => boolean>();
  private _pagehide = () => this._bye();

  constructor(link: HubLink, mode: string, options: SharedClientOptions = {}) {
    this._link = link;
    this._options = options;
    this.sharedMode = mode;
    this._offLink = link.onMessage((m) => this._receive(m));
    if (options.locks) this._releaseLock = tabLiveness.hold(options.locks, this.tabId);
    if (typeof addEventListener !== 'undefined') addEventListener('pagehide', this._pagehide);
    link.post({ t: 'hello', tab: this.tabId, options: hubOptionsOf(options) });
  }

  // ── Connection ────────────────────────────────────────────────────────

  connect(): void {
    if (this._closed) return;
    this._wantsConnection = true;
    this._link.post({ t: 'connect', tab: this.tabId });
  }

  /** Leave the shared connection. The socket closes when the last tab leaves. */
  disconnect(): void {
    if (this._closed) return;
    this._wantsConnection = false;
    this._bye();
    if (typeof removeEventListener !== 'undefined') removeEventListener('pagehide', this._pagehide);
    const wasConnected = this._connected;
    this._disconnected_();
    if (wasConnected) _emit(this._onDisconnect);
    this._options.onClose?.();
    for (const cb of this._closeCbs.splice(0)) { try { cb(); } catch { /* clean-up */ } }
  }

  /**
   * Announce this tab to a new hub (a leader handover), on `link` or the
   * current one: it connects if this tab wanted to, makes this tab's
   * subscriptions again, and resends the calls still waiting — except
   * `publish`, `send` and `request`, which may have gone out already: those
   * fail `Unavailable`, which a caller may retry; and the calls of a mesh
   * this tab ran on the old hub, whose member is gone (its meshes join again).
   */
  rejoin(link: HubLink = this._link): void {
    if (this._closed) return;
    // A new hub has a socket of its own: the old hub's connection is not this
    // tab's any more, even when that hub went without saying so (a leader tab
    // killed). Until the new one connects, no id — as when a hub closes cleanly.
    if (this._connected) {
      this._disconnected_();
      _emit(this._onDisconnect);
    }
    if (link !== this._link) {
      this._offLink();
      this._link = link;
      this._offLink = link.onMessage((m) => this._receive(m));
    }
    link.post({ t: 'hello', tab: this.tabId, options: hubOptionsOf(this._options) });
    if (this._wantsConnection) link.post({ t: 'connect', tab: this.tabId });
    for (const topic of this._topics) {
      void this._call('subscribe', [topic]).catch((err) => _emit(this._onError, err));
    }
    for (const [topic, { options }] of this._leads) this._openLeadership(topic, options);
    for (const topic of this._presences.keys()) this._openPresence(topic);
    for (const [topic, asks] of this._answers) {
      for (const ask of asks) this._call('answer', [topic]).then((first) => ask(first === true), (err) => _emit(this._onError, err));
    }
    for (const [topic, collab] of this._collabs) {
      this._call('collab', [topic]).then((answering) => collab.handleAnswering(answering === true), (err) => _emit(this._onError, err));
    }
    for (const mesh of this._meshes.values()) mesh.rejoin();
    for (const [id, call] of [...this._calls]) {
      // A mesh's signals, views and copies were for the old hub's member: dropped (its join is sent again).
      const meshCall = call.method.startsWith('mesh') && call.method !== 'meshJoin';
      if (call.method === 'publish' || call.method === 'send' || call.method === 'request' || meshCall) {
        this._calls.delete(id);
        const err = new Error('Unavailable') as Error & { retryAfterMs?: number };
        err.retryAfterMs = 0;
        call.reject(err);
      } else {
        link.post({ t: 'call', tab: this.tabId, id, method: call.method, args: call.args });
      }
    }
  }

  /** A hub has answered this tab. */
  get hasHub(): boolean { return this._hubSeen; }

  /** For strategies: called once, when a hub first answers. */
  onHub(cb: () => void): void {
    if (this._hubSeen) cb(); else this._hubSeenCbs.push(cb);
  }

  /** For strategies: their clean-up, run when the client is closed. */
  onClosed(cb: () => void): void { this._closeCbs.push(cb); }

  /** Whether `disconnect()` has been called. */
  get closed(): boolean { return this._closed; }

  /** The strategy could not reach a hub (a worker that did not start): an `error` event. */
  fail(err: Error): void {
    _emit(this._onError, err);
  }

  private _bye(): void {
    if (this._closed) return;
    this._closed = true;
    this._link.post({ t: 'bye', tab: this.tabId });
    this._offLink();
    this._releaseLock?.();
    for (const pending of this._calls.values()) pending.reject(new Error('Disconnected'));
    this._calls.clear();
    // What this tab ran for the browser stops; the hub hands it to the next tab on the bye.
    for (const mesh of this._meshes.values()) mesh.stop();
  }

  get isConnected(): boolean { return this._connected; }
  /** As `MessageClient.whenConnected()`. */
  whenConnected(timeoutMs?: number): Promise<void> { return whenConnectedOf(this, timeoutMs); }
  get canRequest(): boolean { return this._connected && (this._options.transport ?? 'websocket') === 'websocket'; }
  get connectionId(): string | null { return this._connectionId; }
  get callbackUrl(): string | null { return this._callbackUrl; }
  get baseUrl(): string { return this._options.baseUrl ?? ''; }
  set baseUrl(url: string) { this._options.baseUrl = url; }
  get logLevel(): string { return this._logLevel; }
  set logLevel(level: string) {
    this._logLevel = level;
    void this._call('logLevel', [level]).catch(() => { /* best effort */ });
  }

  // ── Calls ─────────────────────────────────────────────────────────────

  subscribe(topic: string, options?: SubscribeOptions): Promise<unknown> {
    if (options?.fresh) this._forgetState(topic);
    this._left.delete(topic);
    if (!this._wanted.has(topic)) this._wanted.set(topic, createTopicMatcher(topic));
    return this._call('subscribe', [topic, options]).then((ack) => { this._topics.add(topic); return ack; }, (err: unknown) => {
      if (!this._topics.has(topic) && this._wanted.delete(topic)) this._leave(topic);
      throw err;
    });
  }
  unsubscribe(topic: string): Promise<unknown> {
    this._topics.delete(topic);
    this._wanted.delete(topic);
    this._leave(topic);
    this._forgetState(topic);
    return this._call('unsubscribe', [topic]);
  }

  /** As `MessageClient`'s: what still arrives for `topic` is dropped, and the ids delivered on it forgotten. */
  private _leave(topic: string): void {
    const match = createTopicMatcher(topic);
    this._left.delete(topic);
    this._left.set(topic, match);
    if (this._left.size > 1024) this._left.delete(this._left.keys().next().value as string);
    this._dedupe.forgetWhere((t) => match(t) && ![...this._wanted.values()].some((m) => m(t)));
  }

  /** On a topic this tab subscribed to, yes; on one it left since, no (it was on its way); otherwise yes. */
  private _takes(topic: string): boolean {
    for (const match of this._wanted.values()) if (match(topic)) return true;
    for (const match of this._left.values()) if (match(topic)) return false;
    return true;
  }
  publish(topic: string, data: unknown, options?: PublishOptions): Promise<unknown> { return this._call('publish', [topic, data, options]); }
  request(init: RpcRequestInit = {}): Promise<RpcResult> { return this._call('request', [init]) as Promise<RpcResult>; }
  send(data: unknown): Promise<void> { return this._call('send', [data]) as Promise<void>; }
  sendMessage(data: unknown): Promise<void> { return this._call('sendMessage', [data]) as Promise<void>; }
  refreshToken(token: string): Promise<unknown> { return this._call('refreshToken', [token]); }

  /**
   * The topic's leadership, as `MessageClient.leadership()`: the connection's,
   * so this browser's — every tab that opens it sees the same leader (`you`
   * in each), the same states and each `stateWanted`; any of them may
   * `setState`, through the shared socket. Each call returns a handle of its
   * own; the tab gives the leadership back to the hub when its last closes.
   */
  leadership(topic: string, options?: LeadershipOptions): TopicLeadership {
    let open = this._leads.get(topic);
    const lead = new TopicLeadership(topic, {
      setState: (t, data, covers) => this._call('setState', [t, data, covers]).then(() => undefined),
      answer: (t, onAnswering) => this._answer(t, onAnswering),
      release: (t, closed) => {
        const entry = this._leads.get(t);
        if (!entry?.handles.delete(closed) || entry.handles.size > 0) return;
        this._leads.delete(t);
        void this._call('leadershipClose', [t]).catch(() => { /* the hub is gone or closing */ });
      },
    }, open?.known ?? {}, options);
    if (open) { open.handles.add(lead); return lead; }
    open = { handles: new Set([lead]), options, known: {} };
    this._leads.set(topic, open);
    this._openLeadership(topic, options);
    return lead;
  }

  /**
   * The topic's presence, as `MessageClient.presence()`: the connection's, so
   * this browser is one member — every tab that opens it sees the same
   * members (`you` on the browser's), and `set` from any tab sets the
   * browser's data (the last one set wins). Each call returns a handle of its
   * own; the tab gives the presence back to the hub when its last closes.
   */
  presence<D = unknown>(topic: string): TopicPresence<D> {
    let open = this._presences.get(topic);
    const handle = new TopicPresence<D>(topic, {
      set: (t, data) => this._call('presenceSet', [t, data]).then(() => undefined),
      release: (t, closed) => {
        const entry = this._presences.get(t);
        if (!entry?.handles.delete(closed) || entry.handles.size > 0) return;
        this._presences.delete(t);
        void this._call('presenceClose', [t]).catch(() => { /* the hub is gone or closing */ });
      },
      connectionId: () => this._connectionId,
    }, open?.known);
    if (open) { open.handles.add(handle); return handle; }
    open = { handles: new Set([handle]) };
    this._presences.set(topic, open);
    this._openPresence(topic);
    return handle;
  }

  /** Ask the hub for the presence: the members the connection already knows come back. */
  private _openPresence(topic: string): void {
    this._call('presence', [topic]).then((members) => this._presenceSeen(topic, (members ?? null) as PresenceWireMember[] | null), (err) => _emit(this._onError, err));
  }

  private _presenceSeen(topic: string, members: PresenceWireMember[] | null): void {
    const open = this._presences.get(topic);
    if (!open) return;
    open.known = members ?? undefined;
    for (const handle of [...open.handles]) handle.handleList(open.known);
  }

  /** Ask the hub to run `topic`'s `whileLeader` work in this tab: `onAnswering` is told whether it does. Returns the release. */
  private _answer(topic: string, onAnswering: (answering: boolean) => void): () => void {
    const asks = this._answers.get(topic) ?? new Set();
    // Its own function: one ask per handle, even when two handles pass the same one.
    const ask = (answering: boolean) => onAnswering(answering);
    asks.add(ask);
    this._answers.set(topic, asks);
    this._call('answer', [topic]).then((first) => { if (asks.has(ask)) ask(first === true); }, (err) => _emit(this._onError, err));
    return () => {
      if (!asks.delete(ask)) return;
      if (asks.size === 0) this._answers.delete(topic);
      void this._call('answerClose', [topic]).catch(() => { /* the hub is gone or closing */ });
    };
  }

  /** The state kept for `topic` is an earlier subscription's: forget it, here and in its handles. */
  private _forgetState(topic: string): void {
    const open = this._leads.get(topic);
    if (!open) return;
    delete open.known.state;
    for (const lead of open.handles) lead.forgetState();
  }

  /**
   * Collaborative editing on `topic`, as `MessageClient.collab()`. Each tab
   * keeps its own document: a tab's changes reach the other tabs through the
   * hub, the first tab that opened the topic answers for the browser's
   * leadership (the next one when it closes), and a tab that opens it later
   * is sent a sibling's document.
   */
  collab(topic: string, adapter?: CollabAdapter | CollabOptions, options?: CollabOptions): Collab {
    const open = this._collabs.get(topic);
    if (open && !open.closed) throw new Error(`collab('${topic}') is already open: close() it first`);
    const siblings: CollabSiblings = {
      open: (t) => this._call('collab', [t]).then((answering) => answering === true),
      sync: (t) => this._call('collabSync', [t]).then((asked) => (typeof asked === 'number' ? asked : 0)),
      answer: (t, forTab, data, state) => { void this._call('collabSnapshot', [t, forTab, data, state]).catch(() => { /* the hub is gone */ }); },
      close: (t) => { void this._call('collabClose', [t]).catch(() => { /* the hub is gone or closing */ }); },
    };
    const release = (t: string, closed: Collab) => { if (this._collabs.get(t) === closed) this._collabs.delete(t); };
    const [document, opts] = collabArgs(adapter, options);
    const host = collabHost(this, release, siblings);
    host.joinMesh = (t) => this._autoMesh(t);
    host.leaveMesh = (t) => this._autoMeshLeave(t);
    const collab = new Collab(topic, document, host, opts);
    this._collabs.set(topic, collab);
    return collab;
  }

  /** Ask the hub for the leadership: what the connection already knows comes back. */
  private _openLeadership(topic: string, options?: LeadershipOptions): void {
    this._call('leadership', options ? [topic, options] : [topic]).then((known) => {
      const open = this._leads.get(topic);
      if (!open) return;
      const k = (known ?? {}) as { leader?: TopicLeader | null; state?: TopicState | null };
      open.known.leader = k.leader ?? null;
      if (k.state !== undefined) open.known.state = k.state;
      for (const lead of [...open.handles]) lead.seed(k.leader ?? null, k.state);
    }, (err) => _emit(this._onError, err));
  }

  /**
   * The peer mesh for `topic`, as `MessageClient.mesh()`: the browser is one
   * member (the shared connection's), run by the first tab that joined it —
   * WebRTC needs a page — and shared by the others, which see its members and
   * messages and send through it. When that tab closes, the next one runs it.
   * Subscribe first, then `await mesh.join()`.
   */
  mesh(topic: string, options?: MeshOptions): SharedMesh {
    let mesh = this._meshes.get(topic);
    if (!mesh || mesh.state === 'closed') {
      const connectionId = () => this._connectionId;
      mesh = new SharedMesh(topic, { call: (method, args) => this._call(method, args), get connectionId() { return connectionId(); } }, options);
      this._meshes.set(topic, mesh);
    }
    return mesh;
  }

  /** `collab()` joins the topic's mesh when the gateway offers one (quietly not otherwise). */
  private _autoMesh(topic: string): void {
    // A binary socket (`gatecast.binary.v1`) carries no signal: their `data` would be refused there.
    if (this._meshOff || !this._connected || this._options.protocol === 'binary') return;
    const existing = this._meshes.get(topic);
    if (existing && existing.state !== 'closed' && !this._autoMeshes.has(topic)) return;
    const mesh = this.mesh(topic);
    if (mesh.state === 'joined' || mesh.state === 'joining') return;
    this._autoMeshes.add(topic);
    mesh.join().catch((err: unknown) => {
      if ((err as { code?: unknown })?.code === 'unsupported' || (err as Error)?.message === 'Unsupported') this._meshOff = true;
    });
  }

  private _autoMeshLeave(topic: string): void {
    if (!this._autoMeshes.delete(topic)) return;
    const mesh = this._meshes.get(topic);
    if (mesh) void mesh.leave();
  }

  private _call(method: HubMethod, args: unknown[]): Promise<unknown> {
    if (this._closed) return Promise.reject(new Error('Disconnected'));
    const id = ++this._seq;
    const sent = [...args];
    while (sent.length > 0 && sent[sent.length - 1] === undefined) sent.pop();
    return new Promise((resolve, reject) => {
      this._calls.set(id, { method, args: sent, resolve, reject });
      this._link.post({ t: 'call', tab: this.tabId, id, method, args: sent });
    });
  }

  // ── From the hub ──────────────────────────────────────────────────────

  private _receive(message: HubMessage): void {
    if (!message || this._closed) return;
    const m = message as HubToTab;
    if (m.tab !== null && m.tab !== this.tabId) return;
    switch (m.t) {
      case 'state':
        // A worker reached through the frame still reports `frame`: the way in, not the hub.
        if (!(this.sharedMode === 'frame' && m.mode === 'worker')) this.sharedMode = m.mode;
        if (!this._hubSeen) { this._hubSeen = true; for (const cb of this._hubSeenCbs.splice(0)) cb(); }
        if (m.connected && !this._connected && m.connectionId) this._connected_(m.connectionId, m.callbackUrl ?? '');
        return;
      case 'result': {
        const pending = this._calls.get(m.id);
        if (!pending) return;
        this._calls.delete(m.id);
        if (m.ok) pending.resolve(m.value); else pending.reject(fromWireError(m.error));
        return;
      }
      case 'auth': void this._answerAuth(m.id, m.kind); return;
      case 'event': this._event(m.name, m.payload); return;
    }
  }

  private _connected_(connectionId: string, callbackUrl: string): void {
    this._connected = true;
    this._connectionId = connectionId;
    this._callbackUrl = callbackUrl;
    const info: ConnectInfo = { connectionId, callbackUrl };
    _emit(this._onConnect, info);
  }

  /**
   * Not connected: no connection id or callback URL until the next connect,
   * as `MessageClient`. ⚠ In a leader handover the old id must not outlive
   * the old leader's socket: the next tab's connection has a new one.
   */
  private _disconnected_(): void {
    this._connected = false;
    this._connectionId = null;
    this._callbackUrl = null;
  }

  private _event(name: string, payload: unknown): void {
    switch (name) {
      case 'connect': {
        const info = payload as ConnectInfo;
        this._connected_(info.connectionId, info.callbackUrl);
        return;
      }
      case 'disconnect':
        if (!this._connected) return;
        this._disconnected_();
        _emit(this._onDisconnect);
        return;
      case 'error': _emit(this._onError, fromWireError(payload as never)); return;
      case 'topic': {
        const msg = Message.from(payload as { topic: string });
        // On a topic this tab left: it was on its way; the next subscribe joins afresh.
        if (!this._takes(msg.topic)) return;
        const via = (payload as { via?: unknown }).via;
        msg.via = via === 'tab' || via === 'direct' ? (via as MessageVia) : 'server';
        // A copy already delivered (a sibling's publish, handed over before the gateway's ack, then with its id).
        const duplicate = msg.mid !== undefined && !this._dedupe.accept(msg.topic, msg.mid);
        for (const entry of duplicate ? this._onDuplicate : this._onTopic) {
          try { if (!entry.match || entry.match(msg.topic)) entry.cb(msg); } catch (err) { console.error('[MessageClient] callback error:', err); }
        }
        if (!duplicate) _emit(this._onMessage, payload);
        return;
      }
      case 'direct': _emit(this._onDirect, payload); _emit(this._onMessage, payload); return;
      case 'expired': _emit(this._onExpired); return;
      case 'revoked': this._topics.delete(payload as string); _emit(this._onRevoked, payload); return;
      case 'hub': if (!this.isLeader) this.rejoin(); return;
      case 'gap': _emit(this._onGap, payload); return;
      case 'collab': {
        const e = payload as CollabEvent;
        if (e.kind === 'answerer' && e.work === 'lead') {
          for (const ask of [...(this._answers.get(e.topic) ?? [])]) ask(e.answerer === this.tabId);
          return;
        }
        const collab = this._collabs.get(e.topic);
        if (!collab) return;
        if (e.kind === 'answerer') collab.handleAnswering(e.answerer === this.tabId);
        else if (e.kind === 'snapshotWanted') collab.handleSnapshotWanted(e.for);
        else collab.handleSnapshot(e.data, e.state);
        return;
      }
      case 'mesh': {
        const e = payload as MeshEvent;
        this._meshes.get(e.topic)?.handleEvent(e);
        return;
      }
      case 'presence': {
        const { topic, members } = payload as PresenceEvent;
        this._presenceSeen(topic, members);
        return;
      }
      case 'leadership': {
        const { topic, kind, value } = payload as LeadershipEvent;
        const open = this._leads.get(topic);
        if (!open) return;
        if (kind === 'change') open.known.leader = (value ?? null) as TopicLeader | null;
        else if (kind === 'state') open.known.state = (value ?? null) as TopicState | null;
        for (const lead of [...open.handles]) {
          if (kind === 'change') lead.handleLeader((value ?? null) as TopicLeader | null);
          else if (kind === 'state') lead.handleState((value ?? null) as TopicState | null);
          else lead.handleStateWanted();
        }
        return;
      }
    }
  }

  private async _answerAuth(id: number, kind: 'ready' | 'refresh' | 'token'): Promise<void> {
    try {
      let value: unknown;
      const session: SessionLike | undefined = this._options.session;
      if (kind === 'ready') await session?.ready();
      else if (kind === 'refresh') await session?.refresh();
      else {
        const token = this._options.token;
        value = typeof token === 'function' ? await token() : token ?? null;
      }
      this._link.post({ t: 'auth-result', tab: this.tabId, id, ok: true, value: value ?? null });
    } catch (err) {
      this._link.post({ t: 'auth-result', tab: this.tabId, id, ok: false, error: toWireError(err) });
    }
  }

  // ── Handlers: MessageClient's API ─────────────────────────────────────

  onConnect(cb: (info: ConnectInfo) => void): void { this._onConnect.push(cb); }
  onMessage(cb: Callback): void { this._onMessage.push(cb); }
  onDisconnect(cb: () => void): void { this._onDisconnect.push(cb); }
  onError(cb: Callback): void { this._onError.push(cb); }
  onTopicMessage(patternOrCb: string | RegExp | ((msg: Message) => void), cb?: (msg: Message) => void): void {
    if (typeof patternOrCb === 'function') this._onTopic.push({ cb: patternOrCb });
    else this._onTopic.push({ cb: cb!, match: createTopicMatcher(patternOrCb) });
  }

  on(event: string, ...args: unknown[]): () => void {
    if (event === 'topic' || event === 'duplicate') {
      const list = event === 'topic' ? this._onTopic : this._onDuplicate;
      const entry: TopicEntry = args.length >= 2 && (typeof args[0] === 'string' || args[0] instanceof RegExp)
        ? { cb: args[1] as TopicEntry['cb'], match: createTopicMatcher(args[0] as string | RegExp) }
        : { cb: args[0] as TopicEntry['cb'] };
      list.push(entry);
      return () => { const i = list.indexOf(entry); if (i >= 0) list.splice(i, 1); };
    }
    const list = this._list(event);
    if (!list) return () => {};
    const handler = args[0] as Callback;
    list.push(handler);
    return () => { const i = list.indexOf(handler); if (i >= 0) list.splice(i, 1); };
  }

  off(event: string, handler: Callback): void {
    if (event === 'topic' || event === 'duplicate') {
      const list = event === 'topic' ? this._onTopic : this._onDuplicate;
      const i = list.findIndex((e) => e.cb === handler);
      if (i >= 0) list.splice(i, 1);
      return;
    }
    const list = this._list(event);
    const i = list ? list.indexOf(handler) : -1;
    if (list && i >= 0) list.splice(i, 1);
  }

  addEventListener = this.on.bind(this);
  removeEventListener = this.off.bind(this);

  private _list(event: string): Callback[] | null {
    switch (event) {
      case 'connect': return this._onConnect;
      case 'disconnect': return this._onDisconnect;
      case 'error': return this._onError;
      case 'message': return this._onDirect;
      case 'expired': return this._onExpired;
      case 'revoked': return this._onRevoked;
      case 'gap': return this._onGap;
      default: return null;
    }
  }
}

function _emit(cbs: Callback[], ...args: unknown[]): void {
  for (const cb of [...cbs]) {
    try { cb(...args); } catch (err) { console.error('[MessageClient] callback error:', err); }
  }
}
