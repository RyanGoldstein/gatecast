/**
 * A tab's client on a shared connection (docs/SHARED-CONNECTION.md): the
 * `MessageClient` API, carried over a `HubLink` to the hub that holds the
 * socket. The tab keeps what cannot travel — its session, its token, its
 * handlers — and answers the hub's session requests.
 */
import { Message, createTopicMatcher, TopicLeadership, type MessageClientOptions, type ConnectInfo, type RpcRequestInit, type RpcResult, type SessionLike, type SubscribeOptions, type PublishOptions } from '../client';
import type { HubLink, LockProvider } from './links';
import { tabLiveness } from './links';
import type { LeadershipOptions, TopicLeader, TopicState } from '../leadership';
import { fromWireError, newTabId, toWireError, type HubClientOptions, type HubMethod, type HubToTab, type HubMessage, type LeadershipEvent } from './protocol';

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
  /** This tab's open leaderships, opened again on a new hub. */
  private _leads = new Map<string, { lead: TopicLeadership; options?: LeadershipOptions }>();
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
    this._connected = false;
    if (wasConnected) _emit(this._onDisconnect);
    this._options.onClose?.();
    for (const cb of this._closeCbs.splice(0)) { try { cb(); } catch { /* clean-up */ } }
  }

  /**
   * Announce this tab to a new hub (a leader handover), on `link` or the
   * current one: it connects if this tab wanted to, makes this tab's
   * subscriptions again, and resends the calls still waiting — except
   * `publish`, `send` and `request`, which may have gone out already: those
   * fail `Unavailable`, which a caller may retry.
   */
  rejoin(link: HubLink = this._link): void {
    if (this._closed) return;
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
    for (const [topic, { lead, options }] of this._leads) this._openLeadership(topic, lead, options);
    for (const [id, call] of [...this._calls]) {
      if (call.method === 'publish' || call.method === 'send' || call.method === 'request') {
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
  }

  get isConnected(): boolean { return this._connected; }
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
    return this._call('subscribe', [topic, options]).then((ack) => { this._topics.add(topic); return ack; });
  }
  unsubscribe(topic: string): Promise<unknown> {
    this._topics.delete(topic);
    return this._call('unsubscribe', [topic]);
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
   * `setState`, through the shared socket.
   */
  leadership(topic: string, options?: LeadershipOptions): TopicLeadership {
    const open = this._leads.get(topic);
    if (open && !open.lead.closed) return open.lead;
    const lead = new TopicLeadership(topic, {
      setState: (t, data, covers) => this._call('setState', [t, data, covers]).then(() => undefined),
      release: (t, closed) => {
        if (this._leads.get(t)?.lead !== closed) return;
        this._leads.delete(t);
        void this._call('leadershipClose', [t]).catch(() => { /* the hub is gone or closing */ });
      },
    }, {}, options);
    this._leads.set(topic, { lead, options });
    this._openLeadership(topic, lead, options);
    return lead;
  }

  /** Ask the hub for the leadership: what the connection already knows comes back. */
  private _openLeadership(topic: string, lead: TopicLeadership, options?: LeadershipOptions): void {
    this._call('leadership', options ? [topic, options] : [topic]).then((known) => {
      const k = (known ?? {}) as { leader?: TopicLeader | null; state?: TopicState | null };
      lead.seed(k.leader ?? null, k.state);
    }, (err) => _emit(this._onError, err));
  }

  /** The peer mesh needs its own connection's signaling: not on a shared one. */
  mesh(): never {
    throw new Error('mesh() needs a connection of its own: create the client with shared: false');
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

  private _event(name: string, payload: unknown): void {
    switch (name) {
      case 'connect': {
        const info = payload as ConnectInfo;
        this._connected_(info.connectionId, info.callbackUrl);
        return;
      }
      case 'disconnect':
        if (!this._connected) return;
        this._connected = false;
        _emit(this._onDisconnect);
        return;
      case 'error': _emit(this._onError, fromWireError(payload as never)); return;
      case 'topic': {
        const msg = Message.from(payload as { topic: string });
        for (const entry of this._onTopic) {
          try { if (!entry.match || entry.match(msg.topic)) entry.cb(msg); } catch (err) { console.error('[MessageClient] callback error:', err); }
        }
        _emit(this._onMessage, payload);
        return;
      }
      case 'direct': _emit(this._onDirect, payload); _emit(this._onMessage, payload); return;
      case 'expired': _emit(this._onExpired); return;
      case 'revoked': this._topics.delete(payload as string); _emit(this._onRevoked, payload); return;
      case 'hub': if (!this.isLeader) this.rejoin(); return;
      case 'gap': _emit(this._onGap, payload); return;
      case 'leadership': {
        const { topic, kind, value } = payload as LeadershipEvent;
        const lead = this._leads.get(topic)?.lead;
        if (!lead) return;
        if (kind === 'change') lead.handleLeader((value ?? null) as TopicLeader | null);
        else if (kind === 'state') lead.handleState((value ?? null) as TopicState | null);
        else lead.handleStateWanted();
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
    if (event === 'topic') {
      const entry: TopicEntry = args.length >= 2 && (typeof args[0] === 'string' || args[0] instanceof RegExp)
        ? { cb: args[1] as TopicEntry['cb'], match: createTopicMatcher(args[0] as string | RegExp) }
        : { cb: args[0] as TopicEntry['cb'] };
      this._onTopic.push(entry);
      return () => { const i = this._onTopic.indexOf(entry); if (i >= 0) this._onTopic.splice(i, 1); };
    }
    const list = this._list(event);
    if (!list) return () => {};
    const handler = args[0] as Callback;
    list.push(handler);
    return () => { const i = list.indexOf(handler); if (i >= 0) list.splice(i, 1); };
  }

  off(event: string, handler: Callback): void {
    if (event === 'topic') {
      const i = this._onTopic.findIndex((e) => e.cb === handler);
      if (i >= 0) this._onTopic.splice(i, 1);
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
