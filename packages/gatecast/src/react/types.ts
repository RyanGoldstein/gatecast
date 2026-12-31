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
  isSubscribe(): boolean;
  isUnsubscribe(): boolean;
  toJSON(): Record<string, unknown>;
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
  /** Stop listening; the subscription is the app's. */
  close(): void;
}

export interface IMessageClient {
  connect(): void;
  disconnect(): void;
  sendMessage(data: unknown): Promise<void>;
  onMessage(cb: (data: unknown) => void): void;
  onConnect(cb: (info: ConnectInfo) => void): void;
  onDisconnect(cb: () => void): void;
  onError(cb: (err: unknown) => void): void;
  subscribe(topic: string, options?: { since?: string }): Promise<unknown>;
  unsubscribe(topic: string): Promise<unknown>;
  publish(topic: string, data: unknown): Promise<unknown>;
  request(init?: RpcRequestInit): Promise<RpcResult>;
  onTopicMessage(cb: (msg: IMessage) => void): void;
  onTopicMessage(pattern: string | RegExp, cb: (msg: IMessage) => void): void;
  on(event: 'connect', handler: (info: ConnectInfo) => void): () => void;
  on(event: 'disconnect', handler: () => void): () => void;
  /** A transport error, or a message dropped because its `byRef` GET failed (`err.byRef`, `err.status`; docs/BY-REFERENCE.md). */
  on(event: 'error', handler: (err: unknown) => void): () => void;
  on(event: 'message', handler: (data: unknown) => void): () => void;
  on(event: 'topic', handler: (msg: IMessage) => void): () => void;
  on(event: 'topic', pattern: string | RegExp, handler: (msg: IMessage) => void): () => void;
  /** A resume could not be exact (docs/REPLAY.md): reload this topic's state. */
  on(event: 'gap', handler: (topic: string) => void): () => void;
  addEventListener: IMessageClient['on'];
  /** A topic's leadership (docs/LEADERSHIP.md): one per topic; subscribe to the topic to be told. */
  leadership(topic: string, options?: LeadershipOptions): ITopicLeadership;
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
  /** The gateway that served this script. */
  readonly served?: ServedInfo;
}
