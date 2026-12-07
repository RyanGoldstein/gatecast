/**
 * HTTP calls over the gatecast WebSocket (docs/WEB-APPS.md, "Fetch over the
 * socket"). `createFetch` makes a `fetch`: a request it matches is sent as an
 * RPC (`request()`) on the page's connection and answered with an ordinary
 * `Response`; anything else, or anything sent while no WebSocket is open,
 * goes over the network as before. `interceptFetch` puts it in place of
 * `window.fetch`, so code that calls `fetch` — and axios with
 * `adapter: 'fetch'`, and Orval's clients — needs no other change.
 *
 * @example
 *   gatecast.interceptFetch({ match: '/api/', stripPrefix: '/api' });
 *   // or, for one axios instance only:
 *   Axios.create({ adapter: 'fetch', env: { fetch: gatecast.createFetch({ match: '/api/', stripPrefix: '/api' }) } });
 */
import { MessageClient, type RpcRequestInit, type RpcResult } from './client';

/** What carries the requests: a `MessageClient`, a `SharedConnection`, or the `MessageClient` singleton. */
export interface RequestCarrier {
  request(init?: RpcRequestInit): Promise<RpcResult>;
  /** Whether a request can be carried now. */
  readonly canRequest: boolean;
}

/** Which requests go over the socket. */
export type FetchMatch = string | RegExp | ((url: URL, method: string) => boolean) | readonly (string | RegExp)[];

export interface GatecastFetchOptions {
  /**
   * Which requests go over the socket. A string starting with `/` is a path
   * prefix on the page's origin (`origin`); any other string is a URL prefix
   * (`https://api.example.com/v1/`); a RegExp is tested against the whole URL;
   * a function of the URL and method decides. Everything else goes over the
   * network, untouched (its body is never read).
   */
  match: FetchMatch;
  /** Removed from the start of the path before it is sent (`/api` for `/api/v1/notes` → `/v1/notes`). */
  stripPrefix?: string;
  /** The path the backend is given, from the URL. Default: its path (less `stripPrefix`) and query. */
  path?: (url: URL) => string;
  /** The gateway backend to send to (`request.backend`). Default: the route's. */
  backend?: string;
  /** The connection. Default: the `MessageClient` singleton, looked up on each call. */
  client?: RequestCarrier | (() => RequestCarrier | null | undefined);
  /** Give up after this long: the request fails as a network error would. Default 30000. */
  timeoutMs?: number;
  /**
   * When no WebSocket is open: `network` (default) sends the request over
   * the network as if it had not matched; `error` fails it as a network error.
   */
  whenDisconnected?: 'network' | 'error';
  /** The network `fetch`. Default: `window.fetch` as it was before `interceptFetch`. */
  fetch?: typeof fetch;
  /** The origin `/…` matches are on. Default: the page's (`location.origin`). */
  origin?: string;
}

/** Content types sent (and read back) as text; anything else travels as bytes. */
function isText(contentType: string): boolean {
  const type = contentType.split(';')[0].trim().toLowerCase();
  return type.startsWith('text/') || type === 'application/json' || type.endsWith('+json')
    || type === 'application/x-www-form-urlencoded' || type === 'application/xml' || type.endsWith('+xml');
}

function matcher(match: FetchMatch, origin: string | undefined): (url: URL, method: string) => boolean {
  if (typeof match === 'function') return match;
  const one = (m: string | RegExp) => (url: URL): boolean => {
    if (m instanceof RegExp) return m.test(url.href);
    if (m.startsWith('/')) return origin !== undefined && url.origin === origin && url.pathname.startsWith(m);
    return url.href.startsWith(m);
  };
  const all = (Array.isArray(match) ? match : [match]).map((m) => one(m as string | RegExp));
  return (url) => all.some((test) => test(url));
}

/** Headers a response built in the page must not carry: the body is whole and decoded. */
const DROPPED = new Set(['content-length', 'content-encoding', 'transfer-encoding', 'connection', 'keep-alive', 'set-cookie', 'set-cookie2']);
/** Statuses whose response has no body. */
const NULL_BODY = new Set([101, 103, 204, 205, 304]);

function base64ToBytes(text: string): Uint8Array {
  const raw = atob(text);
  const out = new Uint8Array(raw.length);
  for (let i = 0; i < raw.length; i++) out[i] = raw.charCodeAt(i);
  return out;
}

/** An RPC's answer as a `Response`. */
function toResponse(result: RpcResult, url: string): Response {
  const headers = new Headers();
  for (const [name, value] of Object.entries(result.headers ?? {})) {
    if (value === undefined || value === null || DROPPED.has(name.toLowerCase())) continue;
    try { headers.append(name, Array.isArray(value) ? value.join(', ') : String(value)); } catch { /* not a valid header in a browser */ }
  }
  const type = headers.get('content-type') ?? '';
  const raw = result.body;
  let body: BodyInit | null;
  if (raw === undefined || raw === null) body = null;
  else if (raw instanceof Uint8Array) body = raw as unknown as BodyInit;
  else if (type.includes('json')) body = JSON.stringify(raw);
  else if (typeof raw === 'string') body = raw;
  // A JSON socket's binary answer: `{ contentType, data }` (base64).
  else if (typeof raw === 'object' && typeof (raw as { data?: unknown }).data === 'string') body = base64ToBytes((raw as { data: string }).data) as unknown as BodyInit;
  else body = JSON.stringify(raw);
  const status = result.status >= 200 && result.status <= 599 ? result.status : 502;
  const response = new Response(NULL_BODY.has(status) ? null : body, { status, headers });
  Object.defineProperty(response, 'url', { value: url });
  return response;
}

/** The gateway refused or could not deliver: an answer, as an HTTP gateway gives one. */
function gatewayResponse(status: number, message: string, url: string): Response {
  const response = new Response(JSON.stringify({ error: message }), { status, headers: { 'content-type': 'application/json', 'x-gatecast-error': '1' } });
  Object.defineProperty(response, 'url', { value: url });
  return response;
}

function abortReason(signal: AbortSignal): unknown {
  return signal.reason ?? new DOMException('The operation was aborted.', 'AbortError');
}

/**
 * A `fetch` that sends the requests `match` selects over the gatecast
 * WebSocket as RPCs, and everything else over the network. A request it sends
 * gets the backend's status, headers and body as a `Response`; a refusal by
 * the gateway (429, 502, 504…) is a `Response` with that status and
 * `{ error }`; no answer (the connection closed, `timeoutMs`) rejects with a
 * `TypeError`, as a network failure does. An `AbortSignal` is honoured.
 */
export function createFetch(options: GatecastFetchOptions): typeof fetch {
  const origin = options.origin ?? (typeof location !== 'undefined' ? location.origin : undefined);
  const matches = matcher(options.match, origin);
  const network: typeof fetch = (input, init) => (options.fetch ?? originalFetch ?? globalThis.fetch)(input, init);
  const carrier = (): RequestCarrier | null => {
    const c = options.client;
    if (typeof c === 'function') return c() ?? null;
    return c ?? (MessageClient as unknown as RequestCarrier);
  };

  const gatecastFetch = async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
    const href = input instanceof Request ? input.url : String(input);
    let url: URL;
    try { url = new URL(href, origin ?? undefined); } catch { return network(input, init); }
    const method = (init?.method ?? (input instanceof Request ? input.method : 'GET')).toUpperCase();
    // Decided on the URL alone: a request left to the network keeps its body unread.
    if (!matches(url, method)) return network(input, init);
    const client = carrier();
    if (!client || !client.canRequest) {
      if ((options.whenDisconnected ?? 'network') === 'network') return network(input, init);
      throw new TypeError('Failed to fetch: no gatecast connection is open');
    }
    const request = input instanceof Request ? new Request(input, init) : new Request(url, init);
    const signal = request.signal;
    if (signal?.aborted) throw abortReason(signal);

    const headers: Record<string, string> = {};
    request.headers.forEach((value, name) => { headers[name] = value; });
    const bytes = request.body === null ? new Uint8Array(0) : new Uint8Array(await request.arrayBuffer());
    const type = headers['content-type'] ?? '';
    let body: unknown;
    if (bytes.length > 0) body = isText(type) ? new TextDecoder().decode(bytes) : bytes;
    let path: string;
    if (options.path) path = options.path(url);
    else {
      const prefix = options.stripPrefix?.replace(/\/+$/, '');
      const pathname = prefix && (url.pathname === prefix || url.pathname.startsWith(prefix + '/')) ? url.pathname.slice(prefix.length) || '/' : url.pathname;
      path = pathname + url.search;
    }

    const sent = client.request({
      method: request.method,
      path,
      headers,
      ...(body !== undefined ? { body } : {}),
      ...(options.backend ? { backend: options.backend } : {}),
      timeoutMs: options.timeoutMs ?? 30_000,
    });
    const answered = sent.then(
      (result) => toResponse(result, url.href),
      (err: Error & { status?: number }) => {
        if (typeof err.status === 'number') return gatewayResponse(err.status, err.message, url.href);
        throw new TypeError(`Failed to fetch: ${err.message}`, { cause: err });
      },
    );
    if (!signal) return answered;
    return new Promise<Response>((resolve, reject) => {
      const onAbort = () => reject(abortReason(signal));
      signal.addEventListener('abort', onAbort, { once: true });
      answered.then(resolve, reject).finally(() => signal.removeEventListener('abort', onAbort));
    });
  };
  return gatecastFetch as typeof fetch;
}

/** `window.fetch` before the first `interceptFetch`, so the network stays reachable. */
let originalFetch: typeof fetch | undefined;

/**
 * Put `createFetch(options)` in place of `window.fetch` (`globalThis.fetch`).
 * Returns a function that puts the previous one back.
 */
export function interceptFetch(options: GatecastFetchOptions): () => void {
  const previous = globalThis.fetch;
  originalFetch ??= previous;
  const patched = createFetch({ ...options, fetch: options.fetch ?? previous });
  globalThis.fetch = patched;
  return () => {
    if (globalThis.fetch === patched) globalThis.fetch = previous;
    if (globalThis.fetch === originalFetch) originalFetch = undefined;
  };
}
