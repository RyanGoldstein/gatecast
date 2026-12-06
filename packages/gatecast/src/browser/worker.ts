/**
 * SharedWorker script for the host application.
 * Maintains a single WebSocket/SSE connection shared across all browser tabs.
 * Compiled by esbuild at runtime and served at /_/worker and /_/worker.js.
 */

// Compile-time constants injected by esbuild `define`.
// Fall back to defaults when evaluated outside of the bundled context.
declare const __CONTROL_PREFIX__: string;
const CONTROL_PREFIX = typeof __CONTROL_PREFIX__ !== 'undefined' ? __CONTROL_PREFIX__ : '/_';
declare const __DEFAULT_PATH__: string;
const DEFAULT_PATH = typeof __DEFAULT_PATH__ !== 'undefined' ? __DEFAULT_PATH__ : '/';

// Force TypeScript to treat this file as a module (avoids redeclaration errors
// with client.ts). esbuild strips `export {}` for IIFE output.
export {};
import { GATECAST_JSON } from './protocols';

// ── Logging ─────────────────────────────────────────────────────────────

const LogLevel = { SILENT: 0, ERROR: 1, WARN: 2, INFO: 3, DEBUG: 4 } as const;
type LogLevelName = keyof typeof LogLevel;
let _logLevel: number = LogLevel.WARN;

const log = {
  debug: (...args: unknown[]) => { if (_logLevel >= LogLevel.DEBUG) console.debug('[MessageClient:Worker]', ...args); },
  info:  (...args: unknown[]) => { if (_logLevel >= LogLevel.INFO)  console.log('[MessageClient:Worker]', ...args); },
  warn:  (...args: unknown[]) => { if (_logLevel >= LogLevel.WARN)  console.warn('[MessageClient:Worker]', ...args); },
  error: (...args: unknown[]) => { if (_logLevel >= LogLevel.ERROR) console.error('[MessageClient:Worker]', ...args); },
};

// Use `declare` so TypeScript knows about SharedWorkerGlobalScope's onconnect
declare const self: SharedWorkerGlobalScope;

// ── Types ───────────────────────────────────────────────────────────────

interface ConnectMessage {
  type: 'connect';
  path: string;
  options?: {
    transport?: string;
    headers?: Record<string, string>;
    /**
     * Credential for the connection, already resolved by the page. The worker
     * never fetches a token itself — it has no access to the app's auth state,
     * and keeping resolution in the page means a refreshed token reaches the
     * worker on the next connect rather than being pinned at worker startup.
     */
    token?: string | null;
    tokenTransport?: string;
    tokenQueryParam?: string;
    tokenSubprotocolPrefix?: string;
  };
}

interface DisconnectMessage {
  type: 'disconnect';
}

interface SendMessage {
  type: 'send';
  data: string;
}

interface LogLevelMessage {
  type: 'logLevel';
  level: string;
}

type PortMessage = ConnectMessage | DisconnectMessage | SendMessage | LogLevelMessage;

interface ConnOptions {
  transport: string;
  headers: Record<string, string>;
  /** Resolved by the page — the worker never fetches a token itself. */
  token: string | null;
  tokenTransport: string;
  tokenQueryParam: string;
  tokenSubprotocolPrefix: string;
}

// ── State ───────────────────────────────────────────────────────────────

const ports = new Set<MessagePort>();
let conn: WebSocket | EventSource | null = null;
let connInfo: { connectionId: string; callbackUrl: string; messageUrl?: string } | null = null;
let connPath: string | null = null;
let connOptions: ConnOptions | null = null;
let connected = false;
let connecting = false;
let intentionalClose = false;
let currentDelay = 1000;

const RECONNECT_DELAY = 1000;
const RECONNECT_MAX_DELAY = 30000;
const RECONNECT_MULTIPLIER = 2;

// ── Port management ─────────────────────────────────────────────────────

self.onconnect = (e: MessageEvent) => {
  const port = e.ports[0];
  ports.add(port);
  log.info('port connected, total ports:', ports.size);

  port.onmessage = (event: MessageEvent) => {
    const msg = event.data as PortMessage;

    switch (msg.type) {
      case 'connect':
        handleConnect(msg.path, msg.options, port);
        break;
      case 'disconnect':
        handleDisconnect(port);
        break;
      case 'send':
        handleSend(msg.data);
        break;
      case 'logLevel': {
        const val = LogLevel[msg.level.toUpperCase() as LogLevelName];
        if (val !== undefined) _logLevel = val;
        log.info('log level set to', msg.level);
        break;
      }
    }
  };

  // If already connected, immediately inform the new port
  if (connected && connInfo) {
    port.postMessage({ type: 'connected', connectionId: connInfo.connectionId, callbackUrl: connInfo.callbackUrl, messageUrl: connInfo.messageUrl });
  }
};

// ── Handlers ────────────────────────────────────────────────────────────

function handleConnect(path: string, options: ConnectMessage['options'], port: MessagePort): void {
  log.info('connect request', path, options?.transport || 'websocket');

  // Store connection params from first connect request
  if (!connPath) {
    connPath = path || DEFAULT_PATH;
    connOptions = {
      transport: options?.transport || 'websocket',
      headers: options?.headers || {},
      token: options?.token || null,
      tokenTransport: options?.tokenTransport || 'auto',
      tokenQueryParam: options?.tokenQueryParam || 'access_token',
      tokenSubprotocolPrefix: options?.tokenSubprotocolPrefix || 'bearer.',
    };
  }

  if (connected && connInfo) {
    // Already connected — inform this port immediately
    log.info('already connected, notifying port');
    port.postMessage({ type: 'connected', connectionId: connInfo.connectionId, callbackUrl: connInfo.callbackUrl, messageUrl: connInfo.messageUrl });
    return;
  }

  if (connecting) {
    // Connection in progress — port will be notified when it completes
    log.debug('connection in progress, port will be notified');
    return;
  }

  // Open new connection
  intentionalClose = false;
  currentDelay = RECONNECT_DELAY;
  openConnection();
}

function handleDisconnect(port: MessagePort): void {
  ports.delete(port);
  log.info('port disconnected, remaining ports:', ports.size);

  if (ports.size === 0) {
    log.info('last port disconnected, closing connection');
    intentionalClose = true;
    closeConnection();
  }
}

function handleSend(data: string): void {
  const payload = typeof data === 'string' ? data : JSON.stringify(data);
  const transport = connOptions ? connOptions.transport : 'websocket';
  log.debug('send', transport, payload.length, 'bytes');

  if (transport === 'websocket' && conn && (conn as WebSocket).readyState === WebSocket.OPEN) {
    (conn as WebSocket).send(payload);
    return;
  }

  // SSE transport: POST to message endpoint
  if (connInfo && connInfo.connectionId) {
    const messageUrl = connInfo.messageUrl
      || (self.location.origin
        ? self.location.origin + CONTROL_PREFIX + '/message/' + connInfo.connectionId
        : CONTROL_PREFIX + '/message/' + connInfo.connectionId);

    const headers: Record<string, string> = { 'Content-Type': 'application/json' };
    if (connOptions && connOptions.headers) {
      for (const key in connOptions.headers) {
        headers[key] = connOptions.headers[key];
      }
    }
    // The message endpoint authenticates, and this is a fetch, so the credential
    // goes in a header rather than the URL.
    if (connOptions && connOptions.token && !headers['Authorization'] && !headers['authorization']) {
      headers['Authorization'] = 'Bearer ' + connOptions.token;
    }

    fetch(messageUrl, {
      method: 'POST',
      headers,
      body: payload,
    }).catch((err: Error) => {
      broadcastToAllPorts({ type: 'error', error: 'sendMessage failed: ' + err.message });
    });
  }
}

// ── Connection lifecycle ────────────────────────────────────────────────

function openConnection(): void {
  if (!connPath) return;

  connecting = true;
  const transport = connOptions ? connOptions.transport : 'websocket';

  if (transport === 'sse') {
    openSSE();
  } else {
    openWS();
  }
}

/** Which credential transport applies, resolving `auto` for the current type. */
function effectiveTokenTransport(): string {
  const configured = connOptions?.tokenTransport || 'auto';
  if (configured !== 'auto') return configured;
  return (connOptions?.transport || 'websocket') === 'websocket' ? 'subprotocol' : 'query';
}

/** Append the token as a query parameter, preserving any existing query. */
function withTokenQuery(url: string): string {
  const token = connOptions?.token;
  if (!token) return url;
  const param = connOptions?.tokenQueryParam || 'access_token';
  const sep = url.indexOf('?') === -1 ? '?' : '&';
  return url + sep + encodeURIComponent(param) + '=' + encodeURIComponent(token);
}

function openWS(): void {
  const protocol = self.location.protocol === 'https:' ? 'wss:' : 'ws:';
  let url = protocol + '//' + self.location.host + connPath;

  const token = connOptions?.token;
  const transport = effectiveTokenTransport();
  // The protocol first (docs/TYPED-STREAMS.md): the gateway refuses a socket without it.
  const protocols: string[] = [GATECAST_JSON];
  if (token && transport === 'subprotocol') {
    protocols.push((connOptions?.tokenSubprotocolPrefix || 'bearer.') + token);
  } else if (token && transport === 'query') {
    url = withTokenQuery(url);
  }

  log.info('opening WebSocket', url);
  const ws = new WebSocket(url, protocols);
  conn = ws;

  ws.onopen = () => {
    log.debug('WebSocket opened');
  };

  ws.onmessage = (event: MessageEvent) => {
    handleIncomingMessage(event.data);
  };

  ws.onerror = () => {
    log.error('WebSocket error');
    broadcastToAllPorts({ type: 'error', error: 'WebSocket error' });
  };

  ws.onclose = () => {
    handleConnectionClose();
  };
}

function openSSE(): void {
  let url = self.location.origin + connPath;
  if (connOptions?.token && effectiveTokenTransport() === 'query') {
    url = withTokenQuery(url);
  }
  log.info('opening SSE', url);
  // The worker is same-origin by construction (SharedConnection falls back to a
  // direct client otherwise), so cookies are sent without withCredentials.
  const es = new EventSource(url);
  conn = es;

  es.onopen = () => {
    log.debug('EventSource opened');
  };

  es.onmessage = (event: MessageEvent) => {
    handleIncomingMessage(event.data);
  };

  es.onerror = () => {
    if (es.readyState === EventSource.CLOSED) {
      handleConnectionClose();
    } else {
      log.error('SSE error');
      broadcastToAllPorts({ type: 'error', error: 'SSE error' });
    }
  };
}

function handleIncomingMessage(raw: string): void {
  let data: Record<string, unknown> | string;
  try {
    data = JSON.parse(raw);
  } catch {
    data = raw;
  }
  log.debug('message received', data);

  // First message is the init message with connectionId
  if (!connected && data && typeof data === 'object' && 'connectionId' in data) {
    connInfo = { connectionId: data.connectionId as string, callbackUrl: data.callbackUrl as string, messageUrl: data.messageUrl as string | undefined };
    connected = true;
    connecting = false;
    currentDelay = RECONNECT_DELAY;
    log.info('connected', { connectionId: data.connectionId });
    broadcastToAllPorts({ type: 'connected', connectionId: data.connectionId, callbackUrl: data.callbackUrl, messageUrl: data.messageUrl });
    return;
  }

  // Decode base64-wrapped non-JSON responses
  if (data && typeof data === 'object' && 'contentType' in data && 'data' in data) {
    try {
      data = {
        contentType: data.contentType,
        data: atob(data.data as string),
        raw: data.data,
      };
    } catch {
      // Not valid base64; pass through
    }
  }

  broadcastToAllPorts({ type: 'message', data });
}

function handleConnectionClose(): void {
  log.warn('connection closed');
  const wasConnected = connected;
  connected = false;
  connecting = false;
  connInfo = null;

  if (wasConnected) {
    broadcastToAllPorts({ type: 'disconnected' });
  }

  if (!intentionalClose && ports.size > 0) {
    scheduleReconnect();
  }
}

function closeConnection(): void {
  if (conn) {
    conn.close();
    conn = null;
  }
  connected = false;
  connecting = false;
  connInfo = null;
}

function scheduleReconnect(): void {
  const delay = currentDelay;
  currentDelay = Math.min(currentDelay * RECONNECT_MULTIPLIER, RECONNECT_MAX_DELAY);
  log.info('reconnecting in', delay, 'ms');
  setTimeout(() => {
    if (!intentionalClose && ports.size > 0) {
      openConnection();
    }
  }, delay);
}

// ── Helpers ─────────────────────────────────────────────────────────────

function broadcastToAllPorts(msg: Record<string, unknown>): void {
  ports.forEach((port) => {
    try {
      port.postMessage(msg);
    } catch {
      // Port may be closed; remove it
      ports.delete(port);
    }
  });
}
