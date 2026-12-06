/**
 * The browser session helper (`src/browser/session.ts`, `gatecast.session()`):
 * mint on the site, hand over to each host, refresh before expiry, sign out —
 * one mint for many callers and many tabs; a 401 mint is "signed out", not a
 * retry loop; a failed host retries on `Retry-After`; and `session.fetch`
 * retries once on 401 or a short `Retry-After`. Then `MessageClient` with a
 * session (cookie transport, one fresh token per run of refused connects), and
 * `retryAfterMs`. End to end against a real gateway: test/browser-session-e2e.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createSession, SessionError, type Session } from '../src/browser/session.js';
import { retryAfterMs } from '../src/browser/retry-after.js';
import { MessageClient } from '../src/browser/client.js';

interface Call { method: string; url: string; headers: Record<string, string>; body?: string; credentials?: string }

/** A fake fetch: answers by "METHOD url", records every call. */
function fakeFetch(answer: (call: Call) => Response | Promise<Response> | 'throw') {
  const calls: Call[] = [];
  const fn = (async (input: RequestInfo | URL, init: RequestInit = {}) => {
    const call: Call = {
      method: init.method ?? 'GET',
      url: String(input instanceof Request ? input.url : input),
      headers: Object.fromEntries(Object.entries((init.headers ?? {}) as Record<string, string>).map(([k, v]) => [k.toLowerCase(), v])),
      body: typeof init.body === 'string' ? init.body : undefined,
      credentials: init.credentials,
    };
    calls.push(call);
    const a = await answer(call);
    if (a === 'throw') throw new TypeError('Failed to fetch');
    return a;
  }) as typeof fetch;
  return { fn, calls };
}

const MINT = 'https://site.test/_/session';
const HOSTS = ['https://apm.test', 'https://metrics.test/'];
const minted = (expiresAt: number) => new Response(JSON.stringify({ token: 'tok', expiresAt }), { status: 200, headers: { 'content-type': 'application/json' } });
const accepted = () => new Response(null, { status: 204 });

const open: Session[] = [];
const make = (opts: Parameters<typeof createSession>[0]) => {
  const s = createSession({ autoStart: false, mintUrl: MINT, hosts: HOSTS, ...opts });
  open.push(s);
  return s;
};

afterEach(() => {
  for (const s of open.splice(0)) s.close();
  vi.useRealTimers();
});

describe('session: mint and hand over', () => {
  it('mints on the site, hands the token to each host with credentials, and is active', async () => {
    const { fn, calls } = fakeFetch((c) => (c.method === 'POST' ? minted(Date.now() + 900_000) : accepted()));
    const s = make({ fetch: fn, getAccessToken: () => 'oidc-token' });
    const state = await s.ready();
    expect(state.status).toBe('active');
    expect(calls[0]).toMatchObject({ method: 'POST', url: MINT, credentials: 'include', headers: { authorization: 'Bearer oidc-token' } });
    // The trailing slash on a host is not doubled.
    expect(calls.slice(1).map((c) => [c.method, c.url, c.credentials, c.headers['content-type'], c.body]).sort()).toEqual([
      ['PUT', 'https://apm.test/_/session', 'include', 'application/json', '{"token":"tok"}'],
      ['PUT', 'https://metrics.test/_/session', 'include', 'application/json', '{"token":"tok"}'],
    ]);
    expect(state.hosts).toEqual({ 'https://apm.test': { ok: true, status: 204 }, 'https://metrics.test': { ok: true, status: 204 } });
  });

  it('the mint URL defaults to the page origin and the prefix', async () => {
    vi.stubGlobal('location', { protocol: 'https:', origin: 'https://www.site.test' });
    try {
      const { fn, calls } = fakeFetch((c) => (c.method === 'POST' ? minted(Date.now() + 900_000) : accepted()));
      const s = createSession({ autoStart: false, hosts: ['https://apm.test'], prefix: '/_gc', fetch: fn });
      open.push(s);
      await s.ready();
      expect(calls.map((c) => c.url)).toEqual(['https://www.site.test/_gc/session', 'https://apm.test/_gc/session']);
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('many callers, one mint; a fresh token is not minted again', async () => {
    const { fn, calls } = fakeFetch((c) => (c.method === 'POST' ? minted(Date.now() + 900_000) : accepted()));
    const s = make({ fetch: fn });
    await Promise.all([s.ready(), s.ready(), s.ready()]);
    await s.ready();
    expect(calls.filter((c) => c.method === 'POST')).toHaveLength(1);
  });

  it('refreshes a minute before expiry, by itself', async () => {
    vi.useFakeTimers();
    const { fn, calls } = fakeFetch((c) => (c.method === 'POST' ? minted(Date.now() + 900_000) : accepted()));
    const s = make({ fetch: fn });
    await s.ready();
    await vi.advanceTimersByTimeAsync(838_000);
    expect(calls.filter((c) => c.method === 'POST')).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(3_000);
    expect(calls.filter((c) => c.method === 'POST')).toHaveLength(2);
  });

  it('⚠ a 401 mint is "signed out": rejected, and not retried on a timer', async () => {
    vi.useFakeTimers();
    const { fn, calls } = fakeFetch(() => new Response('', { status: 401 }));
    const s = make({ fetch: fn });
    const errors: SessionError[] = [];
    s.on('error', (e) => errors.push(e));
    await expect(s.ready()).rejects.toMatchObject({ name: 'SessionError', step: 'mint', status: 401 });
    expect(s.state.status).toBe('signed-out');
    await vi.advanceTimersByTimeAsync(600_000);
    expect(calls).toHaveLength(1);
    expect(errors).toHaveLength(1);
  });

  it('a host that fails: error naming it, retried after its Retry-After', async () => {
    vi.useFakeTimers();
    let refuse = true;
    const { fn, calls } = fakeFetch((c) => {
      if (c.method === 'POST') return minted(Date.now() + 900_000);
      if (c.url.startsWith('https://metrics.test') && refuse) return new Response('', { status: 429, headers: { 'retry-after': '7' } });
      return accepted();
    });
    const s = make({ fetch: fn });
    await expect(s.ready()).rejects.toMatchObject({ step: 'https://metrics.test', status: 429, retryAfterMs: 7000 });
    expect(s.state.status).toBe('error');
    expect(s.state.hosts['https://metrics.test']).toEqual({ ok: false, status: 429 });
    refuse = false;
    await vi.advanceTimersByTimeAsync(6_900);
    expect(calls.filter((c) => c.method === 'POST')).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(200);
    expect(calls.filter((c) => c.method === 'POST')).toHaveLength(2);
    expect(s.state.status).toBe('active');
  });

  it('a host that cannot be reached (or refuses the origin): status 0, and the message says CORS', async () => {
    const { fn } = fakeFetch((c) => (c.method === 'POST' ? minted(Date.now() + 900_000) : c.url.includes('apm') ? 'throw' : accepted()));
    const s = make({ fetch: fn });
    const err = await s.ready().catch((e: SessionError) => e);
    expect(err).toBeInstanceOf(SessionError);
    expect((err as SessionError).status).toBe(0);
    expect((err as SessionError).message).toMatch(/CORS/);
  });

  it('signOut clears every host and is signed out', async () => {
    const { fn, calls } = fakeFetch((c) => (c.method === 'POST' ? minted(Date.now() + 900_000) : accepted()));
    const s = make({ fetch: fn });
    await s.ready();
    await s.signOut();
    expect(calls.filter((c) => c.method === 'DELETE').map((c) => [c.url, c.credentials]).sort()).toEqual([
      ['https://apm.test/_/session', 'include'],
      ['https://metrics.test/_/session', 'include'],
    ]);
    expect(s.state).toMatchObject({ status: 'signed-out', expiresAt: null });
  });

  it('change events carry the state', async () => {
    const { fn } = fakeFetch((c) => (c.method === 'POST' ? minted(Date.now() + 900_000) : accepted()));
    const s = make({ fetch: fn });
    const seen: string[] = [];
    const off = s.on('change', (st) => seen.push(st.status));
    await s.ready();
    off();
    await s.signOut();
    expect(seen).toEqual(['refreshing', 'active']);
  });
});

describe('session: several tabs', () => {
  it('⚠ one tab refreshes, the other adopts its expiry instead of minting', async () => {
    const mints: number[] = [];
    const answer = (c: Call) => {
      if (c.method === 'POST') { mints.push(1); return minted(Date.now() + 900_000); }
      return accepted();
    };
    const a = make({ fetch: fakeFetch(answer).fn });
    const b = make({ fetch: fakeFetch(answer).fn });
    const adopted = new Promise<void>((r) => b.on('change', (st) => { if (st.status === 'active') r(); }));
    await a.ready();
    await adopted;
    await b.ready();
    expect(mints).toHaveLength(1);
    expect(b.state.expiresAt).toBe(a.state.expiresAt);
  });

  it('a sign-out in one tab signs the others out', async () => {
    const answer = (c: Call) => (c.method === 'POST' ? minted(Date.now() + 900_000) : accepted());
    const a = make({ fetch: fakeFetch(answer).fn });
    const b = make({ fetch: fakeFetch(answer).fn });
    await a.ready();
    await vi.waitFor(() => expect(b.state.status).toBe('active'));
    await a.signOut();
    await vi.waitFor(() => expect(b.state.status).toBe('signed-out'));
  });

  it('a tab with a host the other did not hand over to does not adopt', async () => {
    const answer = (c: Call) => (c.method === 'POST' ? minted(Date.now() + 900_000) : accepted());
    const a = make({ fetch: fakeFetch(answer).fn, hosts: ['https://apm.test'] });
    const b = make({ fetch: fakeFetch(answer).fn });
    await a.ready();
    await new Promise((r) => setTimeout(r, 20));
    expect(b.state.status).toBe('idle');
  });
});

describe('session.fetch', () => {
  it('sends credentials; a 401 gets one fresh token and one retry', async () => {
    let apm = 0;
    const { fn, calls } = fakeFetch((c) => {
      if (c.method === 'POST' && c.url === MINT) return minted(Date.now() + 900_000);
      if (c.method === 'PUT') return accepted();
      apm += 1;
      return new Response('', { status: apm === 1 ? 401 : 200 });
    });
    const s = make({ fetch: fn });
    const res = await s.fetch('https://apm.test/intake', { method: 'POST', body: '{}' });
    expect(res.status).toBe(200);
    expect(calls.filter((c) => c.method === 'POST' && c.url === MINT)).toHaveLength(2);
    expect(calls.filter((c) => c.url === 'https://apm.test/intake').map((c) => c.credentials)).toEqual(['include', 'include']);
  });

  it('a short Retry-After: one wait, one retry; a long one: the 429 as is', async () => {
    vi.useFakeTimers();
    let n = 0;
    const { fn } = fakeFetch((c) => {
      if (c.method === 'POST' && c.url === MINT) return minted(Date.now() + 900_000);
      if (c.method === 'PUT') return accepted();
      n += 1;
      if (c.url.endsWith('/short')) return new Response('', n === 1 ? { status: 429, headers: { 'retry-after': '2' } } : { status: 200 });
      return new Response('', { status: 429, headers: { 'retry-after': '120' } });
    });
    const s = make({ fetch: fn });
    const short = s.fetch('https://apm.test/short');
    await vi.advanceTimersByTimeAsync(2_100);
    expect((await short).status).toBe(200);
    expect((await s.fetch('https://apm.test/long')).status).toBe(429);
  });

  it('a stream body is never retried', async () => {
    let n = 0;
    const { fn } = fakeFetch((c) => {
      if (c.method === 'POST' && c.url === MINT) return minted(Date.now() + 900_000);
      if (c.method === 'PUT') return accepted();
      n += 1;
      return new Response('', { status: 401 });
    });
    const s = make({ fetch: fn });
    const body = new ReadableStream({ start(c) { c.close(); } });
    expect((await s.fetch('https://apm.test/x', { method: 'POST', body, duplex: 'half' } as RequestInit)).status).toBe(401);
    expect(n).toBe(1);
  });
});

describe('MessageClient with a session', () => {
  const sockets: { url: string; protocols?: string | string[] }[] = [];
  class FakeWebSocket {
    onopen: (() => void) | null = null;
    onmessage: ((e: { data: string }) => void) | null = null;
    onerror: ((e: unknown) => void) | null = null;
    onclose: (() => void) | null = null;
    constructor(url: string, protocols?: string | string[]) {
      sockets.push({ url, protocols });
      // Refused before it opened, as a browser reports a 401 upgrade.
      setTimeout(() => this.onclose?.(), 0);
    }
    close() { /* nothing open */ }
  }
  beforeEach(() => {
    sockets.length = 0;
    vi.stubGlobal('WebSocket', FakeWebSocket);
  });
  afterEach(() => vi.unstubAllGlobals());

  it('⚠ waits for the session, uses its cookie (no token in the URL or subprotocol), and asks for ONE fresh token per run of refusals', async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => { release = r; });
    const session = { ready: vi.fn(() => gate), refresh: vi.fn(() => Promise.resolve()) };
    const client = new MessageClient({ baseUrl: 'https://messages.test', session, reconnectDelay: 5, reconnectMaxDelay: 5 });
    client.connect();
    await new Promise((r) => setTimeout(r, 10));
    expect(sockets).toHaveLength(0);
    release();
    await vi.waitFor(() => expect(sockets.length).toBeGreaterThanOrEqual(3));
    client.disconnect();
    // The protocol only: no token in the URL or a credential subprotocol.
    expect(sockets[0]).toEqual({ url: 'wss://messages.test/', protocols: ['gatecast.json.v1'] });
    expect(session.refresh).toHaveBeenCalledTimes(1);
  });
});

describe('retryAfterMs', () => {
  it('delay-seconds, an HTTP-date, and nonsense', () => {
    const now = Date.parse('2026-12-03T00:00:00Z');
    expect(retryAfterMs('3', now)).toBe(3000);
    expect(retryAfterMs('Thu, 03 Dec 2026 00:00:10 GMT', now)).toBe(10_000);
    expect(retryAfterMs('Wed, 02 Dec 2026 00:00:00 GMT', now)).toBe(0);
    expect(retryAfterMs('soon', now)).toBeUndefined();
    expect(retryAfterMs(null, now)).toBeUndefined();
  });
});
