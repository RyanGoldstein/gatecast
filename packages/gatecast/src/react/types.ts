// ── Options & info types ────────────────────────────────────────────────

/** How the browser presents its credential when opening a connection. */
export type TokenTransport = 'auto' | 'subprotocol' | 'query' | 'cookie' | 'none';

export interface MessageClientOptions {
  /** Retries of `subscribe`/`publish` answered `Unavailable`, each after its `retryAfterMs`. Default 3; 0 none. */
  unavailableRetries?: number;
  /**
   * How tabs share one connection (docs/SHARED-CONNECTION.md): `'auto'`
   * (default), `'worker'`, `'leader'`, `'tab'` or `false` (one socket per tab),
   * or an app's own strategy. `window.gatecastShared` or
   * `localStorage['gatecast.shared']` overrides it page-wide.
   */
  // eslint-disable-next-line @typescript-eslint/no-explicit-any -- a strategy object is `SharedStrategy` from `gatecast/client`, typed there
  shared?: 'auto' | 'worker' | 'frame' | 'leader' | 'tab' | false | { name: string; available(options: MessageClientOptions): boolean; open(options: MessageClientOptions): any };
  path?: string;
  baseUrl?: string;
  /** The gateway's control prefix, e.g. `_proxy` (`gatecast/client` only; the served script has it built in). */
  controlPrefix?: string;
  transport?: 'websocket' | 'sse';
  reconnect?: boolean;
  reconnectDelay?: number;
  reconnectMaxDelay?: number;
  reconnectMultiplier?: number;
  headers?: Record<string, string>;
  /**
   * Credential for the connection. A function is re-invoked on every connect and
   * reconnect, so a refreshed token is picked up rather than pinned at startup.
   */
  token?: string | (() => string | null | undefined | Promise<string | null | undefined>);
  /** How to present the token when connecting. Default: `auto`. */
  tokenTransport?: TokenTransport;
  /** Query parameter for `query` transport. Default: `access_token`. */
  tokenQueryParam?: string;
  /** Subprotocol prefix for `subprotocol` transport. Default: `bearer.`. */
  tokenSubprotocolPrefix?: string;
  /** Send cookies on a cross-origin SSE connection. */
  withCredentials?: boolean;
  /**
   * A session whose cookie authenticates the connection: each connect waits for
   * `session.ready()`, and a connection refused before it opened gets one fresh
   * token. Defaults then become `cookie` transport and `withCredentials`.
   */
  session?: Pick<ISession, 'ready' | 'refresh'>;
  /**
   * Post this tab's publishes to its sibling tabs that have a connection of
   * their own, over a BroadcastChannel, so they deliver them at once
   * (`via: 'tab'`; docs/SHARED-CONNECTION.md). Default: on in a page.
   */
  tabChannel?: boolean;
}

export interface ConnectInfo {
  connectionId: string;
  callbackUrl: string;
}

export interface TabInfo {
  tabId: string;
  url: string;
  lastSeen?: number;
}

export interface MessageOptions {
  action?: string;
  sender?: string;
  data?: unknown;
  _ref?: string;
}

// ── Instance interfaces ─────────────────────────────────────────────────

export interface IMessage {
  /** The gateway's replay id, on a message from a topic it records (docs/REPLAY.md). */
  id?: string;
  topic: string;
  action?: string;
  sender?: string;
  data?: unknown;
  _ref?: string;
  /** Published as ephemeral: delivered live, never recorded for replay (docs/REPLAY.md). */
  ephemeral?: true;
  /** The message id, `<connectionId>.<seq>`: every client publish has one; a client delivers each once (docs/PEER-MESH.md, "Direct publishes"). */
  mid?: string;
  /** How this copy came: from the gateway, a mesh member's channel, or a sibling tab. */
  via?: 'server' | 'direct' | 'tab';
  isSubscribe(): boolean;
  isUnsubscribe(): boolean;
  toJSON(): Record<string, unknown>;
}

/** `publish`'s options. */
export interface PublishOptions {
  contentType?: string;
  filename?: string;
  correlationId?: string;
  meta?: Record<string, unknown>;
  /** Delivered live, never recorded for replay (docs/REPLAY.md, "Ephemeral messages"). */
  ephemeral?: boolean;
  /** Also straight to the topic's mesh members with an open channel (docs/PEER-MESH.md, "Direct publishes"); the gateway's copy still goes. */
  direct?: boolean;
}

/** A request sent over the connection, answered by a backend (RPC over WebSocket). */
export interface RpcRequestInit {
  method?: string;
  path?: string;
  headers?: Record<string, string>;
  body?: unknown;
  backend?: string;
  /** Client-side give-up, independent of the gateway's own. Default 30000. */
  timeoutMs?: number;
}

export interface RpcResult {
  status: number;
  headers: Record<string, unknown>;
  body: unknown;
}

// ── Topic leadership (docs/LEADERSHIP.md, "In the browser") ─────────────

/** Who leads a topic, as this connection is told. */
export interface TopicLeader {
  connectionId: string;
  principal?: string;
  /** Rises with every change of leader. */
  term: number;
  /** This connection leads (on a shared connection: this browser). */
  you: boolean;
}

/** A topic's state: the bytes its leader set, and the replay id they cover. */
export interface TopicState {
  data: Uint8Array;
  covers: string;
  term: number;
}

export interface LeadershipOptions {
  /** The largest state frame `setState` sends over the connection; a larger state is POSTed. Default 1 MiB. */
  socketMaxBytes?: number;
}

/** A topic's leadership: `client.leadership(topic)`. */
export interface ITopicLeadership {
  readonly topic: string;
  /** Who leads, as last told; null when nobody does (or before the connection is told). */
  readonly leader: TopicLeader | null;
  /** This connection leads. */
  readonly isLeader: boolean;
  readonly closed: boolean;
  /** The leader changed. */
  on(event: 'change', handler: (leader: TopicLeader | null) => void): () => void;
  /** The topic's state; a handler added later is given the last one at once. */
  on(event: 'state', handler: (state: TopicState | null) => void): () => void;
  /** This connection leads and a subscriber waits: set the state now. May fire in several tabs of a shared connection. */
  on(event: 'stateWanted', handler: () => void): () => void;
  /**
   * Set the state (leader only), covering the messages up to replay id
   * `covers`, under the current term. Rejects with an Error whose `code` (and
   * message) is `'not_leader'` (with `leader`), `'too_large'` or `'invalid'`.
   */
  setState(data: Uint8Array, covers: string): Promise<void>;
  /**
   * Run `start` while this connection leads (at once if it does, again each
   * time it leads after losing it); its returned stop runs when the
   * leadership is lost, the connection drops, the handle closes or the
   * returned unsubscribe is called. On a shared connection, in one tab only.
   */
  whileLeader(start: () => void | (() => void | Promise<void>) | Promise<void | (() => void | Promise<void>)>): () => void;
  /** Resolves when this connection leads (at once if it does); rejects when the handle closes first. */
  whenLeader(): Promise<void>;
  /** Stop listening; the subscription is the app's. */
  close(): void;
}

// ── Presence (docs/PRESENCE.md) ─────────────────────────────────────────

/** A member of a topic, as this connection is told. */
export interface PresenceMember<D = unknown> {
  connectionId: string;
  principal?: string;
  /** When it joined (the serving instance's clock, ms); members are in this order. */
  since: number;
  /** What it set; absent until it sets any. */
  data?: D;
  /** This connection (on a shared connection: this browser). */
  you: boolean;
}

/** A topic's presence: `client.presence(topic)`. */
export interface ITopicPresence<D = unknown> {
  readonly topic: string;
  /** The members, in join order; empty until the list arrives. */
  readonly members: PresenceMember<D>[];
  /** The list has arrived (the topic is subscribed). */
  readonly ready: boolean;
  readonly closed: boolean;
  /** A member came or went (changes to a known list; the first list fires `change` only). */
  on(event: 'join' | 'leave', handler: (member: PresenceMember<D>) => void): () => void;
  /** A member set its data. */
  on(event: 'update', handler: (member: PresenceMember<D>, previous: PresenceMember<D>) => void): () => void;
  /** The list changed, any way (cleared to `[]` on unsubscribe or a dropped connection). */
  on(event: 'change', handler: (members: PresenceMember<D>[]) => void): () => void;
  /** Set this connection's data (`null` clears it). Rejects `not_member`, `too_large`, `invalid` or `forbidden`. */
  set(data: D | null): Promise<void>;
  /** Resolves with the members once the list has arrived. */
  whenReady(): Promise<PresenceMember<D>[]>;
  /** Stop listening; the subscription is the app's. */
  close(): void;
}

// ── Collaborative editing (docs/LEADERSHIP.md, "Collaborative editing") ──

/** A CRDT document, as `client.collab()` needs it (`yjsAdapter` for Yjs). */
export interface CollabAdapter {
  /** The whole document, as one update. */
  encodeState(): Uint8Array;
  /** Apply a topic state (a whole document). */
  applyState(state: Uint8Array): void;
  /** Apply another client's update. */
  applyUpdate(update: Uint8Array): void;
  /** Report each LOCAL change (never what `applyState`/`applyUpdate` applied); returns the stop. */
  onUpdate(cb: (update: Uint8Array) => void): () => void;
  /** Merge updates into one; without it a batch goes update by update. */
  mergeUpdates?(updates: Uint8Array[]): Uint8Array;
  /** What this document has that `state` lacks, as an update; null for nothing (published after the gateway lost the topic's history). */
  diff?(state: Uint8Array): Uint8Array | null;
}

export interface CollabOptions {
  /** Apply others' changes and the state; never publish or set the state. */
  readOnly?: boolean;
  /** Local changes within this many ms go as one message. Default 50. */
  batchMs?: number;
  /** The leader sets the state this often while the document changed. Default 30 000. */
  stateIntervalMs?: number;
  /** How old a replay id must be before a state names it as `covers`. Default 1000. */
  coversLagMs?: number;
  /** How long a joiner with no state waits for the leader's before `synced` fires anyway. Default 5000. */
  stateWaitMs?: number;
  /** How long `close()` waits for unsent changes and the leader's last state. Default 2000. */
  closeTimeoutMs?: number;
  leadership?: LeadershipOptions;
  /** gzip updates and states when smaller (self-describing: every client reads them). Default false. */
  compress?: boolean;
  /** The app's transform of every outgoing update and state (after compression); every client of a topic uses the same. */
  encode?(bytes: Uint8Array, kind: 'update' | 'state'): Uint8Array | Promise<Uint8Array>;
  /** The reverse of `encode` (before decompression). */
  decode?(bytes: Uint8Array, kind: 'update' | 'state'): Uint8Array | Promise<Uint8Array>;
}

/** How the document was first filled: `'none'` — no state anywhere, the app may seed (deterministically). */
export interface CollabSynced {
  state: 'applied' | 'none';
  isLeader: boolean;
}

/** `client.collab(topic, adapter)`, or `client.collab(topic)` with the embedded Yjs. */
export interface ICollab {
  readonly topic: string;
  /**
   * With no adapter: the embedded Yjs's `Y.Doc`, once `ready` resolved.
   * Undefined with an adapter.
   */
  // eslint-disable-next-line @typescript-eslint/no-explicit-any -- a `Y.Doc`; the served types carry no Yjs
  readonly doc: any;
  /** With no adapter: the Yjs module `doc` is of (`Y.Text`, `Y.Map`, …), once `ready` resolved. */
  // eslint-disable-next-line @typescript-eslint/no-explicit-any -- the Yjs module
  readonly Y: any;
  /** Resolves once the document is there (at once with an adapter; the embedded Yjs loaded otherwise); rejects when it cannot be loaded. */
  readonly ready: Promise<void>;
  /** The document was first filled. */
  readonly synced: boolean;
  /** This client answers for the topic (on a shared connection: this tab). */
  readonly isLeader: boolean;
  /** Who leads; `you` is `isLeader`. */
  readonly leader: TopicLeader | null;
  /** Local updates not yet acknowledged. */
  readonly pending: number;
  /** The connection is up. */
  readonly online: boolean;
  readonly closed: boolean;
  /** Fired before the changes made meanwhile are published (seed an empty document here); a handler added later is called at once. */
  on(event: 'synced', handler: (synced: CollabSynced) => void): () => void;
  on(event: 'leader', handler: (leader: TopicLeader | null) => void): () => void;
  /** A publish failed, the state was refused (not `not_leader`), or a `byRef` frame on the topic failed (the topic is joined afresh). */
  on(event: 'error', handler: (err: Error) => void): () => void;
  on(event: 'pending', handler: (pending: number) => void): () => void;
  on(event: 'status', handler: (online: boolean) => void): () => void;
  /** Resolves when `synced` fires (at once if it has); rejects when closed first. */
  whenSynced(): Promise<CollabSynced>;
  /** Resolves once every change so far is acknowledged; rejects on failure, or at once offline (`'offline'`) or before `synced` (`'not_synced'`). */
  flush(): Promise<void>;
  /** Unsent changes go, the leader sets a last state (bounded), then everything is detached and the topic unsubscribed. Never touches the document. */
  close(): Promise<void>;
  /** `close()`, not waited for. */
  destroy(): void;
}

/** The parts of the Yjs module `yjsAdapter` uses (the app's own `import * as Y from 'yjs'`). */
export interface YjsModule {
  encodeStateAsUpdate(doc: never, encodedTargetStateVector?: Uint8Array): Uint8Array;
  /** For the adapter's `diff` (every Yjs 13.5+). */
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
  /** The origin the topic's changes are applied with (never published). Default `COLLAB_ORIGIN`. */
  remoteOrigin?: unknown;
}

export interface IMessageClient {
  connect(): void;
  disconnect(): void;
  sendMessage(data: unknown): Promise<void>;
  onMessage(cb: (data: unknown) => void): void;
  onConnect(cb: (info: ConnectInfo) => void): void;
  onDisconnect(cb: () => void): void;
  onError(cb: (err: unknown) => void): void;
  subscribe(topic: string, options?: { since?: string; fresh?: boolean }): Promise<unknown>;
  unsubscribe(topic: string): Promise<unknown>;
  /** `ephemeral`: delivered live, never recorded for replay. Binary metadata: `contentType`, `filename`, `correlationId`, `meta`. */
  publish(topic: string, data: unknown, options?: PublishOptions): Promise<unknown>;
  request(init?: RpcRequestInit): Promise<RpcResult>;
  /** Resolves when connected (at once if it is); rejects after `timeoutMs` when given. */
  whenConnected(timeoutMs?: number): Promise<void>;
  onTopicMessage(cb: (msg: IMessage) => void): void;
  onTopicMessage(pattern: string | RegExp, cb: (msg: IMessage) => void): void;
  on(event: 'connect', handler: (info: ConnectInfo) => void): () => void;
  on(event: 'disconnect', handler: () => void): () => void;
  /** A transport error, or a message dropped because its `byRef` GET failed (`err.byRef`, `err.status`; docs/BY-REFERENCE.md). */
  on(event: 'error', handler: (err: unknown) => void): () => void;
  on(event: 'message', handler: (data: unknown) => void): () => void;
  on(event: 'topic', handler: (msg: IMessage) => void): () => void;
  on(event: 'topic', pattern: string | RegExp, handler: (msg: IMessage) => void): () => void;
  /** A later copy of a message already delivered (same `mid`): the gateway's copy after a direct or tab one brings its replay `id` here. */
  on(event: 'duplicate', handler: (msg: IMessage) => void): () => void;
  on(event: 'duplicate', pattern: string | RegExp, handler: (msg: IMessage) => void): () => void;
  /** A resume could not be exact (docs/REPLAY.md): reload this topic's state. */
  on(event: 'gap', handler: (topic: string) => void): () => void;
  addEventListener: IMessageClient['on'];
  /** A topic's leadership (docs/LEADERSHIP.md): a handle of its own per call; subscribe to the topic to be told. */
  leadership(topic: string, options?: LeadershipOptions): ITopicLeadership;
  /** Collaborative editing on `topic` (docs/LEADERSHIP.md): subscribes itself; one per topic per client (a connection never hears its own publishes). */
  collab(topic: string, adapter: CollabAdapter, options?: CollabOptions): ICollab;
  /** Collaborative editing with the embedded Yjs, loaded on demand: `collab.doc` once `collab.ready` resolved. */
  collab(topic: string, options?: CollabOptions): ICollab;
  /** A topic's presence (docs/PRESENCE.md): a handle of its own per call; subscribe to the topic to be a member and be told. */
  presence<D = unknown>(topic: string): ITopicPresence<D>;
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  off(event: string, handler: (...args: any[]) => void): void;
  readonly isConnected: boolean;
  /** Whether a `request()` can be carried now (an open WebSocket). */
  readonly canRequest: boolean;
  readonly connectionId: string | null;
  readonly callbackUrl: string | null;
  /** How the connection is shared: `'worker'`, `'leader'`, `'tab'` (its own socket), or a custom strategy's name. */
  readonly sharedMode?: string;
}

export interface ISharedConnection extends IMessageClient {}

export interface IChannel {
  broadcast(data: unknown): void;
  onBroadcast(cb: (data: unknown, fromTabId: string) => void): void;
  onTabJoin(cb: (tab: TabInfo) => void): void;
  onTabLeave(cb: (tab: { tabId: string }) => void): void;
  getTabs(): TabInfo[];
  close(): void;
  readonly tabId: string;
  readonly url: string;
}

// ── Constructor interfaces ──────────────────────────────────────────────

/**
 * What the served script (`<prefix>/client.js`) knows about the gateway that
 * served it: everything a page needs to connect, given only the script's URL.
 */
export interface ServedInfo {
  /** The gateway as the page reaches it: the script's URL up to `prefix`, e.g. `https://messages.example.com` or `https://example.com/messages`. */
  baseUrl: string;
  /** The gateway's control prefix, e.g. `/_`. */
  prefix: string;
  /** The default connection path. */
  path: string;
}

export interface IMessageClientConstructor {
  new (options?: MessageClientOptions): IMessageClient;
  /** Set by the served script only (not `gatecast/client`). */
  readonly served?: ServedInfo;
  SharedConnection: ISharedConnectionConstructor;
  Channel: IChannelConstructor;
  Message: IMessageConstructor;
  isSharedWorkerSupported: boolean;
  isBroadcastChannelSupported: boolean;
  // Singleton API
  init(options?: MessageClientOptions): ISharedConnection | IMessageClient;
  init(path: string, options?: MessageClientOptions): ISharedConnection | IMessageClient;
  destroy(): void;
  readonly instance: (ISharedConnection | IMessageClient) | null;
  logLevel: string;
  baseUrl: string;
  send(data: unknown): Promise<void>;
  connect(): void;
  disconnect(): void;
  subscribe(topic: string, options?: { since?: string }): Promise<unknown>;
  unsubscribe(topic: string): Promise<unknown>;
  publish(topic: string, data: unknown): Promise<unknown>;
  /** The singleton's `request()`. */
  request(init?: RpcRequestInit): Promise<RpcResult>;
  readonly isConnected: boolean;
  /** Whether the singleton can carry a `request()` now. */
  readonly canRequest: boolean;
  readonly connectionId: string | null;
}

export interface ISharedConnectionConstructor {
  create(options?: MessageClientOptions): ISharedConnection | IMessageClient;
  new (options?: MessageClientOptions): ISharedConnection;
}

export interface IChannelConstructor {
  new (name: string): IChannel;
}

export interface IMessageConstructor {
  new (topic: string, action?: string, options?: Omit<MessageOptions, 'action'>): IMessage;
  new (topic: string, options?: MessageOptions): IMessage;
  subscribe(topic: string): IMessage;
  unsubscribe(topic: string): IMessage;
  publish(topic: string, data: unknown): IMessage;
  from(obj: {
    topic: string;
    action?: string;
    sender?: string;
    data?: unknown;
    _ref?: string;
  }): IMessage;
}

// ── Session tokens (`gatecast.session()`, `createSession`) ──────────────

export type SessionStatus = 'idle' | 'refreshing' | 'active' | 'signed-out' | 'error';

export interface SessionHostState {
  ok: boolean;
  /** The HTTP status, or 0 when there was none (offline, or refused by CORS). */
  status: number;
}

export interface SessionState {
  status: SessionStatus;
  /** When the current token expires (epoch milliseconds). */
  expiresAt: number | null;
  /** Each host that takes the token, and how it answered last. */
  hosts: Record<string, SessionHostState | null>;
  error: ISessionError | null;
}

export interface ISessionError extends Error {
  readonly status: number;
  /** `mint`, or the host the hand-over failed on. */
  readonly step: string;
  readonly retryAfterMs: number | undefined;
}

export interface SessionOptions {
  /** Hosts that take the token, as base URLs. The served script adds its own gateway. */
  hosts?: readonly string[];
  /** Where to mint. Default: this page's origin + `<prefix>/session`. */
  mintUrl?: string;
  /** Control prefix. Default: `/_` (the served script: its own). */
  prefix?: string;
  /** A bearer token for the mint request, for apps that keep it in script. */
  getAccessToken?: () => string | null | undefined | Promise<string | null | undefined>;
  /** Refresh this long before expiry. Default: a minute (or a quarter of the lifetime). */
  refreshMarginMs?: number;
  /** Mint on creation. Default: true. */
  autoStart?: boolean;
  fetch?: typeof fetch;
}

export interface ISession {
  readonly state: SessionState;
  /** Every host holds a token that is not about to expire — minting first if needed. */
  ready(): Promise<SessionState>;
  /** Mint and hand over now. */
  refresh(): Promise<SessionState>;
  /** Clear the cookie on every host, and tell the other tabs. */
  signOut(): Promise<void>;
  /** `fetch` with credentials, after `ready()`; one retry on 401 (fresh token) or a short `Retry-After`. */
  fetch(input: RequestInfo | URL, init?: RequestInit & { maxRetryAfterMs?: number }): Promise<Response>;
  on(event: 'change', cb: (state: SessionState) => void): () => void;
  on(event: 'error', cb: (error: ISessionError) => void): () => void;
  /** Stop timers and listeners; the cookies stay. */
  close(): void;
}

// ── Diagnose (`gatecast.diagnose()`) ────────────────────────────────────

export interface DiagnoseCheck {
  check: string;
  target: string;
  /** `null`: skipped. */
  ok: boolean | null;
  detail: string;
}

export interface DiagnoseReport {
  ok: boolean;
  checks: DiagnoseCheck[];
}

export interface DiagnoseOptions {
  hosts?: readonly string[];
  prefix?: string;
  /** The session to check; `true` for a throwaway one. Default: the page's. */
  session?: ISession | boolean;
  /** Where a throwaway session (`session: true`) mints. */
  mintUrl?: string;
  /** The client whose connection to report. Default: the page's. */
  client?: { isConnected: boolean; connectionId: string | null } | null;
  /** Print the table. Default: true. */
  log?: boolean;
  fetch?: typeof fetch;
}

// ── Fetch over the socket (`createFetch`, `interceptFetch`) ─────────────

/** Which requests go over the socket. */
export type FetchMatch = string | RegExp | ((url: URL, method: string) => boolean) | readonly (string | RegExp)[];

/** ⇄ `gatecast/client` `GatecastFetchOptions` (docs/WEB-APPS.md, "Fetch over the socket"). */
export interface GatecastFetchOptions {
  /** `/path` prefix on the page's origin, URL prefix, RegExp on the URL, or a function of the URL and method. */
  match: FetchMatch;
  /** Removed from the start of the path before it is sent. */
  stripPrefix?: string;
  /** The path the backend is given. Default: the URL's path (less `stripPrefix`) and query. */
  path?: (url: URL) => string;
  /** The gateway backend to send to. Default: the route's. */
  backend?: string;
  /** The connection. Default: the `MessageClient` singleton. */
  client?: { request(init?: RpcRequestInit): Promise<RpcResult>; readonly canRequest: boolean } | (() => { request(init?: RpcRequestInit): Promise<RpcResult>; readonly canRequest: boolean } | null | undefined);
  /** Default 30000. */
  timeoutMs?: number;
  /** No WebSocket open: `network` (default) or `error`. */
  whenDisconnected?: 'network' | 'error';
  /** The network `fetch`. */
  fetch?: typeof fetch;
  /** The origin `/…` matches are on. Default: the page's. */
  origin?: string;
}

// ── The served script's global (`window.gatecast`) ──────────────────────

export interface CoversTrackerOptions {
  /** How old an id must be before a state may name it. Default 1000. */
  lagMs?: number;
  /** The clock (ms). Default `Date.now`. */
  now?: () => number;
}

/** `createDeduper()`: delivers each message id once, whichever copy comes first. */
export interface IDeduper {
  /** True the first time `mid` is seen (and for anything without a message id); false for a later copy. */
  accept(mid: unknown): boolean;
  /** Whether `mid` was accepted already (nothing is recorded). */
  seen(mid: unknown): boolean;
  /** Forget one sender's ids, or everyone's. */
  forget(sender?: string): void;
  /** Senders remembered. */
  readonly size: number;
}

export interface DeduperOptions {
  /** Message ids remembered per sender behind its highest. Default 1024. */
  windowSize?: number;
  /** Senders remembered, the least recently heard dropped first. Default 1024. */
  maxSenders?: number;
}

/** `createTabChannel()`: publishes between the tabs of one origin (docs/SHARED-CONNECTION.md). */
export interface ITabChannel {
  readonly tabId: string;
  post(topic: string, message: Record<string, unknown>): void;
  on(handler: (copy: { v: 1; tab: string; topic: string; message: Record<string, unknown> }) => void): () => void;
  close(): void;
}

/** `coversTracker()`: which replay id a leader's state may name as `covers`. */
export interface ICoversTracker {
  /** A replay id received (a message on the topic, or an own publish's ack). */
  seen(id: string, at?: number): void;
  /** A state applied: its `covers` is settled. */
  applied(covers: string): void;
  /** The id a state encoded now may name ('' while none has settled). */
  covers(at?: number): string;
  /** How long until the first id settles, when none has (0 otherwise). */
  waitMs(at?: number): number;
  /** Forget everything (the topic was left). */
  reset(): void;
}

export interface IGatecast {
  MessageClient: IMessageClientConstructor;
  Message: IMessageConstructor;
  Channel: IChannelConstructor;
  SharedConnection: ISharedConnectionConstructor;
  /**
   * The page's session: created on the first call (the serving gateway is
   * always a host), returned for the same options, replaced for different ones.
   */
  session(options?: SessionOptions): ISession;
  /** A session of its own, not the page's. */
  createSession(options?: SessionOptions): ISession;
  /** What works between this page and its gateways; prints a table. */
  diagnose(options?: DiagnoseOptions): Promise<DiagnoseReport>;
  /** A `fetch` that sends matching requests over the socket, the rest over the network. */
  createFetch(options: GatecastFetchOptions): typeof fetch;
  /** `createFetch` in place of `window.fetch`; returns the function that undoes it. */
  interceptFetch(options: GatecastFetchOptions): () => void;
  /** A Yjs document as `client.collab()`'s adapter, given the page's own Yjs module. */
  yjsAdapter(Y: YjsModule, doc: YDocLike, options?: YjsAdapterOptions): CollabAdapter;
  /** The origin `yjsAdapter` applies others' changes with, by default. */
  readonly COLLAB_ORIGIN: symbol;
  /** Collab updates' content type: `'application/vnd.gatecast.collab'`. */
  readonly COLLAB_CONTENT_TYPE: string;
  /** Gzipped collab updates' content type: `'application/vnd.gatecast.collab+gzip'`. */
  readonly COLLAB_GZIP_CONTENT_TYPE: string;
  /** The `covers` rule for an app's own state loop on `client.leadership()` (docs/LEADERSHIP.md). */
  coversTracker(options?: CoversTrackerOptions): ICoversTracker;
  /** The filter every client delivers topic messages through: each message id once. */
  createDeduper(options?: DeduperOptions): IDeduper;
  /** The tab channel on `name` (undefined without BroadcastChannel). */
  createTabChannel(name: string): ITabChannel | undefined;
  /** The tab channel's name for one gateway connection. */
  tabChannelName(connectionKey: string): string;
  /** A message id: `<connectionId>.<seq>`. */
  formatMid(connectionId: string, seq: number): string;
  /** A message id's sender and sequence, or undefined when it is not one. */
  parseMid(mid: unknown): { sender: string; seq: number } | undefined;
  /** The embedded Yjs (`<prefix>/yjs.js`), loaded once. */
  // eslint-disable-next-line @typescript-eslint/no-explicit-any -- the Yjs module
  loadYjs(): Promise<any>;
  /** How `loadYjs()` (and `collab(topic)` with no adapter) gets Yjs, e.g. `() => import('yjs')` for the page's own copy. */
  // eslint-disable-next-line @typescript-eslint/no-explicit-any -- the Yjs module
  setYjsLoader(loader: (() => Promise<any>) | undefined): void;
  /** Whether `err` is a pub-sub error (it has a string `code`), and, given `code`, one with that code (or one of those). */
  isPubSubError(err: unknown, code?: string | readonly string[]): err is Error & { code: string; status?: number; retryAfterMs?: number };
  /** Bytes as standard base64, as the wire's `dataBase64` carries them. */
  toBase64(bytes: Uint8Array | ArrayBuffer | ArrayBufferView): string;
  /** Standard base64 as bytes; throws on anything else. */
  fromBase64(base64: string): Uint8Array;
  /** The gateway that served this script. */
  readonly served?: ServedInfo;
}
