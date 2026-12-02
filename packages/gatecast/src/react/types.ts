// ── Options & info types ────────────────────────────────────────────────

/** How the browser presents its credential when opening a connection. */
export type TokenTransport = 'auto' | 'subprotocol' | 'query' | 'cookie' | 'none';

export interface MessageClientOptions {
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
  on(event: 'error', handler: (err: unknown) => void): () => void;
  on(event: 'message', handler: (data: unknown) => void): () => void;
  on(event: 'topic', handler: (msg: IMessage) => void): () => void;
  on(event: 'topic', pattern: string | RegExp, handler: (msg: IMessage) => void): () => void;
  /** A resume could not be exact (docs/REPLAY.md): reload this topic's state. */
  on(event: 'gap', handler: (topic: string) => void): () => void;
  addEventListener: IMessageClient['on'];
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  off(event: string, handler: (...args: any[]) => void): void;
  readonly isConnected: boolean;
  readonly connectionId: string | null;
  readonly callbackUrl: string | null;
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
  readonly isConnected: boolean;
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
