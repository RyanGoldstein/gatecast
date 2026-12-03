/**
 * The browser half of the session handoff (`docs/SESSION.md`): get a session
 * token from the main site, hand it to every host that takes it, keep it
 * fresh, and clear it on sign-out — so a page writes none of that itself.
 *
 *   1. `POST <mintUrl>` (default: this page's origin + `<prefix>/session`)
 *      → `{ token, expiresAt }`. The caller is authenticated however the mint
 *      route says: a cookie the site already holds goes along by itself, and
 *      `getAccessToken` adds a bearer token for an app that keeps it in script.
 *   2. `PUT <host><prefix>/session` with `{ token }` and credentials, for each
 *      host → each sets its own host-only, HttpOnly cookie. Page script never
 *      holds the token on those hosts.
 *   3. Again, a little before `expiresAt`; again when the tab comes back into
 *      view or the browser back online after it lapsed.
 *   4. `signOut()`: `DELETE <host><prefix>/session` on each host.
 *
 * Several tabs: the cookies are the browser's, not the tab's, so one tab's
 * refresh serves them all. A Web Lock lets one tab mint at a time, and a
 * BroadcastChannel tells the others the new expiry (and a sign-out), so they
 * reschedule instead of minting again. Both are optional: without them each
 * tab simply refreshes for itself.
 */
import { retryAfterMs } from './retry-after';

/** What a session is doing. */
export type SessionStatus = 'idle' | 'refreshing' | 'active' | 'signed-out' | 'error';

/** One host's answer to the last hand-over. */
export interface SessionHostState {
  ok: boolean;
  /** The HTTP status, or 0 when the request never got one (offline, or refused by CORS). */
  status: number;
}

export interface SessionState {
  status: SessionStatus;
  /** When the current token expires (epoch milliseconds), once there is one. */
  expiresAt: number | null;
  /** The hosts the token is handed to, by base URL, and how each answered last. */
  hosts: Record<string, SessionHostState | null>;
  /** Why the last attempt failed, while `status` is `error` or `signed-out`. */
  error: SessionError | null;
}

export interface SessionOptions {
  /**
   * The hosts that take the token, as base URLs (`https://apm.example.com`, or
   * with a path in front of the prefix). The served script adds the gateway
   * that served it.
   */
  hosts?: readonly string[];
  /** Where to mint. Default: this page's origin + `<prefix>/session`. */
  mintUrl?: string;
  /** The gateway's control prefix. Default: `/_` (the served script: its own). */
  prefix?: string;
  /**
   * A bearer token for the mint request, for an app that keeps its sign-in
   * token in script. Called on every mint, so a refreshed token is used.
   * Without it, the mint request carries only the site's cookies.
   */
  getAccessToken?: () => string | null | undefined | Promise<string | null | undefined>;
  /** Refresh this long before expiry. Default: a minute, or a quarter of the lifetime if that is shorter. */
  refreshMarginMs?: number;
  /** Mint and hand over on creation, without waiting for a `ready()`. Default: true. */
  autoStart?: boolean;
  /** For tests, or a fetch wrapped by the app. Default: the global `fetch`. */
  fetch?: typeof fetch;
}

/** A failed mint or hand-over. `status` 0: no HTTP answer (offline, or refused by CORS). */
export class SessionError extends Error {
  readonly status: number;
  /** Which step: `mint`, or the host the hand-over failed on. */
  readonly step: string;
  /** From a 429 or 503's `Retry-After`, when it had one. */
  readonly retryAfterMs: number | undefined;
  constructor(step: string, status: number, message: string, retryAfter?: number) {
    super(message);
    this.name = 'SessionError';
    this.step = step;
    this.status = status;
    this.retryAfterMs = retryAfter;
  }
}

export type SessionEvent = 'change' | 'error';

export interface Session {
  /** The current state (a copy). */
  readonly state: SessionState;
  /**
   * Resolves once every host holds a token that is not about to expire —
   * minting and handing over first if needed. Rejects with a `SessionError`
   * when that fails; a later call tries again.
   */
  ready(): Promise<SessionState>;
  /** Mint and hand over now, whatever the expiry. */
  refresh(): Promise<SessionState>;
  /** Clear the cookie on every host, and tell the other tabs. */
  signOut(): Promise<void>;
  /**
   * `fetch` for a host that takes the token: credentials included, after
   * `ready()`. A 401 gets one fresh token and one retry; a 429 or 503 with a
   * short `Retry-After` (up to `maxRetryAfterMs`, default 10 s) one wait and one
   * retry. A body that is a stream is never retried.
   */
  fetch(input: RequestInfo | URL, init?: RequestInit & { maxRetryAfterMs?: number }): Promise<Response>;
  /** `change` (the new state) or `error` (a `SessionError`). Returns the unsubscribe. */
  on(event: 'change', cb: (state: SessionState) => void): () => void;
  on(event: 'error', cb: (error: SessionError) => void): () => void;
  /** Stop the timers and listeners. The cookies stay. */
  close(): void;
}

const DEFAULT_MARGIN_MS = 60_000;
const FIRST_RETRY_MS = 5_000;
const MAX_RETRY_MS = 5 * 60_000;
const DEFAULT_MAX_RETRY_AFTER_MS = 10_000;

/** A base URL without its trailing slashes. */
function trimBase(url: string): string {
  return url.replace(/\/+$/, '');
}

function pageOrigin(): string | undefined {
  return typeof location !== 'undefined' && /^https?:$/.test(location.protocol) ? location.origin : undefined;
}

/** The status of a failed fetch: 0 when it threw (offline, DNS, refused by CORS). */
async function attempt(fetcher: typeof fetch, url: string, init: RequestInit): Promise<Response | 0> {
  try {
    return await fetcher(url, init);
  } catch {
    return 0;
  }
}

/** A body that can be sent twice. */
function replayable(body: BodyInit | null | undefined): boolean {
  return body == null || typeof body === 'string' || body instanceof URLSearchParams
    || (typeof Blob !== 'undefined' && body instanceof Blob)
    || (typeof FormData !== 'undefined' && body instanceof FormData)
    || body instanceof ArrayBuffer || ArrayBuffer.isView(body);
}

/** Create a session. A page usually wants one: `gatecast.session()` keeps it. */
export function createSession(options: SessionOptions = {}): Session {
  const prefix = '/' + (options.prefix ?? '/_').replace(/^\/+|\/+$/g, '');
  const origin = pageOrigin();
  const mintUrl = options.mintUrl ?? (origin ? origin + prefix + '/session' : undefined);
  const hosts = [...new Set((options.hosts ?? []).map(trimBase))];
  const fetcher: typeof fetch = options.fetch ?? ((input, init) => fetch(input, init));
  const lockName = `gatecast-session:${mintUrl ?? ''}`;

  let state: SessionState = {
    status: 'idle',
    expiresAt: null,
    hosts: Object.fromEntries(hosts.map((h) => [h, null])),
    error: null,
  };
  let inflight: Promise<SessionState> | null = null;
  let timer: ReturnType<typeof setTimeout> | null = null;
  let retryDelay = FIRST_RETRY_MS;
  let closed = false;
  const changeCbs: ((s: SessionState) => void)[] = [];
  const errorCbs: ((e: SessionError) => void)[] = [];

  const copy = (): SessionState => ({ ...state, hosts: { ...state.hosts } });
  const set = (next: Partial<SessionState>): void => {
    state = { ...state, ...next };
    const snapshot = copy();
    for (const cb of changeCbs.slice()) {
      try { cb(snapshot); } catch { /* a listener's fault is its own */ }
    }
  };
  const fail = (error: SessionError): void => {
    for (const cb of errorCbs.slice()) {
      try { cb(error); } catch { /* a listener's fault is its own */ }
    }
  };

  const margin = (expiresAt: number): number => {
    const lifetime = Math.max(0, expiresAt - Date.now());
    return options.refreshMarginMs ?? Math.min(DEFAULT_MARGIN_MS, lifetime / 4);
  };
  const fresh = (): boolean =>
    state.status === 'active' && state.expiresAt !== null && Date.now() < state.expiresAt - margin(state.expiresAt);

  const clearTimer = (): void => {
    if (timer !== null) clearTimeout(timer);
    timer = null;
  };
  const schedule = (delay: number): void => {
    clearTimer();
    if (closed) return;
    timer = setTimeout(() => {
      timer = null;
      void refresh().catch(() => { /* reported through `error` */ });
    }, Math.max(0, delay));
  };
  const scheduleRefresh = (): void => {
    if (state.expiresAt === null) return;
    // A token minted with a short lifetime must not refresh in a tight loop.
    schedule(Math.max(1_000, state.expiresAt - margin(state.expiresAt) - Date.now()));
  };

  // ── Other tabs ──
  const channel = typeof BroadcastChannel !== 'undefined' ? new BroadcastChannel(lockName) : null;
  type Note = { type: 'active'; expiresAt: number; hosts: string[] } | { type: 'signed-out' };
  const tell = (note: Note): void => {
    try { channel?.postMessage(note); } catch { /* closed */ }
  };
  if (channel) {
    channel.onmessage = (event: MessageEvent<Note>) => {
      const note = event.data;
      if (!note || closed) return;
      if (note.type === 'signed-out') {
        clearTimer();
        set({ status: 'signed-out', expiresAt: null, error: null });
      } else if (note.type === 'active' && hosts.every((h) => note.hosts.includes(h))) {
        // Another tab handed a token to every host this one uses: the cookies
        // are shared, so this tab is current too.
        set({
          status: 'active', expiresAt: note.expiresAt, error: null,
          hosts: Object.fromEntries(hosts.map((h) => [h, { ok: true, status: 204 }])),
        });
        retryDelay = FIRST_RETRY_MS;
        scheduleRefresh();
      }
    };
  }
  const withLock = <T>(fn: () => Promise<T>): Promise<T> => {
    const locks = typeof navigator !== 'undefined'
      ? (navigator as Navigator & { locks?: { request(name: string, cb: () => Promise<unknown>): Promise<unknown> } }).locks
      : undefined;
    return locks ? locks.request(lockName, fn) as Promise<T> : fn();
  };

  // ── Mint and hand over ──
  async function mintAndHandOver(): Promise<SessionState> {
    if (!mintUrl) throw new SessionError('mint', 0, 'session: no mintUrl, and this page has no http(s) origin to default to');
    const headers: Record<string, string> = {};
    const bearer = options.getAccessToken ? await options.getAccessToken() : null;
    if (bearer) headers.authorization = `Bearer ${bearer}`;
    const minted = await attempt(fetcher, mintUrl, { method: 'POST', headers, credentials: 'include', cache: 'no-store' });
    if (minted === 0) throw new SessionError('mint', 0, `session: could not reach ${mintUrl}`);
    if (!minted.ok) {
      throw new SessionError('mint', minted.status, `session: mint answered ${minted.status}`, retryAfterMs(minted.headers.get('retry-after')));
    }
    const body = await minted.json() as { token?: unknown; expiresAt?: unknown };
    if (typeof body.token !== 'string' || typeof body.expiresAt !== 'number') {
      throw new SessionError('mint', minted.status, 'session: the mint answer has no token');
    }
    const token = body.token;
    const answers = await Promise.all(hosts.map(async (host): Promise<[string, SessionHostState, Response | 0]> => {
      const res = await attempt(fetcher, host + prefix + '/session', {
        method: 'PUT',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ token }),
        credentials: 'include',
      });
      return [host, { ok: res !== 0 && res.ok, status: res === 0 ? 0 : res.status }, res];
    }));
    const hostStates = Object.fromEntries(answers.map(([h, s]) => [h, s]));
    const failed = answers.find(([, s]) => !s.ok);
    if (failed) {
      const [host, s, res] = failed;
      set({ hosts: hostStates });
      throw new SessionError(host, s.status,
        s.status === 0
          ? `session: ${host} could not be reached, or refused this page's origin (CORS)`
          : `session: ${host} answered ${s.status}`,
        res === 0 ? undefined : retryAfterMs(res.headers.get('retry-after')));
    }
    set({ status: 'active', expiresAt: body.expiresAt, hosts: hostStates, error: null });
    tell({ type: 'active', expiresAt: body.expiresAt, hosts });
    return copy();
  }

  function refresh(): Promise<SessionState> {
    if (closed) return Promise.reject(new SessionError('mint', 0, 'session: closed'));
    if (inflight) return inflight;
    const startedAt = state.expiresAt;
    set({ status: 'refreshing' });
    inflight = withLock(async () => {
      // Another tab may have refreshed while this one waited for the lock.
      if (state.expiresAt !== startedAt && fresh()) return copy();
      return mintAndHandOver();
    }).then((result) => {
      retryDelay = FIRST_RETRY_MS;
      scheduleRefresh();
      return result;
    }, (err: unknown) => {
      const error = err instanceof SessionError ? err : new SessionError('mint', 0, String(err));
      // 401 from the mint: nobody signed in. Not retried on a timer — a sign-in
      // brings the next `ready()`.
      if (error.step === 'mint' && error.status === 401) {
        clearTimer();
        set({ status: 'signed-out', expiresAt: null, error });
      } else {
        set({ status: 'error', error });
        schedule(error.retryAfterMs ?? retryDelay);
        retryDelay = Math.min(retryDelay * 2, MAX_RETRY_MS);
      }
      fail(error);
      throw error;
    }).finally(() => {
      inflight = null;
    });
    return inflight;
  }

  function ready(): Promise<SessionState> {
    if (inflight) return inflight;
    if (fresh()) return Promise.resolve(copy());
    return refresh();
  }

  async function signOut(): Promise<void> {
    clearTimer();
    await Promise.all(hosts.map((host) =>
      attempt(fetcher, host + prefix + '/session', { method: 'DELETE', credentials: 'include' })));
    set({ status: 'signed-out', expiresAt: null, error: null });
    tell({ type: 'signed-out' });
  }

  async function sessionFetch(input: RequestInfo | URL, init: RequestInit & { maxRetryAfterMs?: number } = {}): Promise<Response> {
    const { maxRetryAfterMs = DEFAULT_MAX_RETRY_AFTER_MS, ...rest } = init;
    // Not ready is not fatal: a host where the token is optional still answers.
    await ready().catch(() => undefined);
    const canRetry = replayable(rest.body) && !(typeof Request !== 'undefined' && input instanceof Request && input.bodyUsed);
    const send = (): Promise<Response> =>
      fetcher(typeof Request !== 'undefined' && input instanceof Request ? input.clone() : input, { ...rest, credentials: 'include' });
    const first = await send();
    if (!canRetry) return first;
    if (first.status === 401 && hosts.length > 0) {
      try { await refresh(); } catch { return first; }
      return send();
    }
    if (first.status === 429 || first.status === 503) {
      const wait = retryAfterMs(first.headers.get('retry-after'));
      if (wait !== undefined && wait <= maxRetryAfterMs) {
        await new Promise((r) => setTimeout(r, wait));
        return send();
      }
    }
    return first;
  }

  // ── Back in view, back online ──
  const wake = (): void => {
    if (closed || state.status === 'signed-out' || state.status === 'idle') return;
    if (typeof document !== 'undefined' && document.visibilityState === 'hidden') return;
    if (!fresh()) void refresh().catch(() => { /* reported through `error` */ });
  };
  if (typeof document !== 'undefined' && typeof document.addEventListener === 'function') document.addEventListener('visibilitychange', wake);
  if (typeof window !== 'undefined' && typeof window.addEventListener === 'function') window.addEventListener('online', wake);

  const session: Session = {
    get state() { return copy(); },
    ready,
    refresh,
    signOut,
    fetch: sessionFetch,
    on(event: SessionEvent, cb: ((s: SessionState) => void) | ((e: SessionError) => void)): () => void {
      const list = (event === 'change' ? changeCbs : errorCbs) as unknown[];
      list.push(cb);
      return () => {
        const at = list.indexOf(cb);
        if (at >= 0) list.splice(at, 1);
      };
    },
    close() {
      closed = true;
      clearTimer();
      channel?.close();
      if (typeof document !== 'undefined' && typeof document.removeEventListener === 'function') document.removeEventListener('visibilitychange', wake);
      if (typeof window !== 'undefined' && typeof window.removeEventListener === 'function') window.removeEventListener('online', wake);
    },
  } as Session;

  if (options.autoStart !== false && mintUrl) void ready().catch(() => { /* reported through `error` */ });
  return session;
}
