/**
 * Large messages fetched by GET (docs/BY-REFERENCE.md): the rules held to
 * `fixtures/by-reference.json` (the Rust twin reads the same file), and a
 * server sending frames larger than `messaging.byReference.minBytes` by
 * reference, over WebSocket and SSE, each fetched once from the connection's
 * message URL.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { readFileSync } from 'node:fs';

import {
  BY_REFERENCE_DEFAULT_MAX_HELD_BYTES, BY_REFERENCE_DEFAULT_TTL_MS, RefStore, byRefFrame, byRefUrl, byRefWanted, byReferenceRule, frameTopic, messagingEnabled, refQuery,
  type ByReferenceRule,
} from '../src/by-reference-rules.js';
import { newRefId } from '../src/by-reference.js';
import { next, reject } from '../src/hooks.js';
import { startServer, type StartServerResult } from '../src/server.js';

const fixture = JSON.parse(readFileSync(new URL('./fixtures/by-reference.json', import.meta.url), 'utf8')) as {
  defaults: { ttlMs: number; maxHeldBytes: number };
  options: { messaging: unknown; enabled: boolean; rule?: ByReferenceRule | null; error?: string }[];
  wanted: { bytes: number; rule: ByReferenceRule | null; wanted: boolean }[];
  frames: { messageUrl: string; refId: string; bytes: number; url: string; frame: string }[];
  queries: { query: string; ref: string | null }[];
  stores: { name: string; maxHeldBytes: number; ttlMs: number; steps: { op: string; id?: string; bytes?: number; now: number; result: unknown; heldBytes: number; size: number }[] }[];
};

describe('the by-reference rules (fixtures/by-reference.json)', () => {
  it('the defaults', () => {
    expect(fixture.defaults).toEqual({ ttlMs: BY_REFERENCE_DEFAULT_TTL_MS, maxHeldBytes: BY_REFERENCE_DEFAULT_MAX_HELD_BYTES });
  });

  it('⚠ `messaging`: true or an object turns it on; byReference is checked, or what is wrong is named', () => {
    expect(fixture.options.length).toBeGreaterThanOrEqual(15);
    for (const c of fixture.options) {
      const value = c.messaging ?? undefined;
      expect(messagingEnabled(value), JSON.stringify(c)).toBe(c.enabled);
      if (c.error !== undefined) expect(() => byReferenceRule(value), JSON.stringify(c)).toThrow(c.error);
      else expect(byReferenceRule(value) ?? null, JSON.stringify(c)).toEqual(c.rule);
    }
  });

  it('frames larger than minBytes go by reference; the frame and URL', () => {
    for (const c of fixture.wanted) expect(byRefWanted(c.bytes, c.rule ?? undefined)).toBe(c.wanted);
    for (const c of fixture.frames) {
      expect(byRefUrl(c.messageUrl, c.refId)).toBe(c.url);
      expect(byRefFrame(c.url, c.bytes, (c as { topic?: string }).topic)).toBe(c.frame);
    }
  });

  it('the byRef frame names the kept frame\'s topic (its top-level string topic) and nothing else', () => {
    for (const c of (fixture as unknown as { topics: { frame: string; topic: string | null }[] }).topics) expect(frameTopic(c.frame) ?? null, c.frame).toBe(c.topic);
  });

  it('⚠ the query names only a ref id the server could have made', () => {
    for (const c of fixture.queries) expect(refQuery(c.query) ?? null, c.query).toBe(c.ref);
    const id = newRefId();
    expect(refQuery(`?ref=${id}`)).toBe(id);
    expect(newRefId()).not.toBe(id);
  });

  it('⚠ a connection\'s kept frames: single use, gone after their ttl, the oldest dropped past the budget', () => {
    for (const { name, maxHeldBytes, ttlMs, steps } of fixture.stores) {
      const store = new RefStore(maxHeldBytes, ttlMs);
      for (const step of steps) {
        const got = step.op === 'put' ? store.put(step.id!, `body-${step.id}`, step.bytes!, step.now)
          : step.op === 'take' ? store.take(step.id!, step.now) ?? null
          : store.expire(step.now);
        expect(got, `${name}: ${JSON.stringify(step)}`).toEqual(step.result);
        expect([store.heldBytes, store.size], `${name}: ${JSON.stringify(step)}`).toEqual([step.heldBytes, step.size]);
      }
    }
  });
});

// ── A server ───────────────────────────────────────────────────────────────

type Frame = Record<string, unknown>;

async function until(check: () => boolean, what: string): Promise<void> {
  for (let i = 0; i < 300 && !check(); i++) await new Promise((r) => setTimeout(r, 10));
  if (!check()) throw new Error(`timed out waiting for ${what}`);
}

async function socket(url: string) {
  const ws = new WebSocket(url, 'gatecast.json.v1');
  const frames: Frame[] = [];
  ws.onmessage = (e) => frames.push(JSON.parse(String(e.data)) as Frame);
  await new Promise<void>((resolve, reject) => { ws.onopen = () => resolve(); ws.onerror = () => reject(new Error(url)); });
  await until(() => frames.length > 0, 'greeting');
  const hello = frames.shift()!;
  const reply = async (frame: Frame): Promise<Frame> => {
    ws.send(JSON.stringify(frame));
    await until(() => frames.some((f) => f._ref === frame._ref), `reply ${String(frame._ref)}`);
    return frames.find((f) => f._ref === frame._ref)!;
  };
  return { id: hello.connectionId as string, hello, frames, reply, close: () => ws.close() };
}

const byRefs = (frames: Frame[]) => frames.filter((f) => f.byRef !== undefined).map((f) => f.byRef as { url: string; bytes: number; contentType: string });

describe('a server sending large frames by reference', () => {
  let server: StartServerResult;
  let base: string;

  beforeAll(async () => {
    server = await startServer({
      port: 0,
      logPrefix: 'byref-test',
      handlersDir: false,
      builtinPlugins: false,
      hooks: {
        messaging: { byReference: { minBytes: 300, ttlMs: 400, maxHeldBytes: 2000 } },
        // The route's onRequest runs for the GET, as for every message request.
        onRequest: (ctx) => (ctx.headers['x-deny'] !== undefined ? reject(403, 'denied by the test') : next),
      },
      backends: { default: 'http://127.0.0.1:9' },
    });
    base = `127.0.0.1:${(server.server.address() as { port: number }).port}`;
  });
  afterAll(async () => {
    await server?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  });

  it('⚠ over WebSocket: a large frame is replaced in place; its URL serves it once; small frames go as they are', async () => {
    const reader = await socket(`ws://${base}/`);
    const writer = await socket(`ws://${base}/`);
    await reader.reply({ topic: 'room', action: 'subscribe', _ref: 's' });
    await writer.reply({ topic: 'room', n: 1, _ref: 'p1' });
    await writer.reply({ topic: 'room', n: 2, text: 'x'.repeat(400), _ref: 'p2' });
    await writer.reply({ topic: 'room', n: 3, _ref: 'p3' });
    const messages = () => reader.frames.filter((f) => f.byRef !== undefined || (f.topic === 'room' && f.action === undefined));
    await until(() => messages().length === 3, 'three messages');
    const order = messages().map((f) => (f.byRef ? 'byRef' : `n${String(f.n)}`));
    expect(order).toEqual(['n1', 'byRef', 'n3']);
    const [ref] = byRefs(reader.frames);
    expect(ref.url).toMatch(new RegExp(`^http://${base}/_/message/${reader.id}\\?ref=[A-Za-z0-9_-]{22}$`));
    expect(ref.url.startsWith(String(reader.hello.messageUrl))).toBe(true);
    expect(ref.contentType).toBe('application/json');

    const got = await fetch(ref.url);
    expect(got.status).toBe(200);
    expect(got.headers.get('content-type')).toBe('application/json');
    expect(got.headers.get('cache-control')).toBe('no-store');
    const text = await got.text();
    expect(Buffer.byteLength(text)).toBe(ref.bytes);
    expect(JSON.parse(text)).toMatchObject({ topic: 'room', n: 2, text: 'x'.repeat(400) });
    // Single use.
    const again = await fetch(ref.url);
    expect([again.status, await again.json()]).toEqual([404, { error: 'Not found' }]);
    reader.close(); writer.close();
  });

  it('⚠ bound to its connection: another connection\'s message URL with the ref is 404, and does not use it up', async () => {
    const reader = await socket(`ws://${base}/`);
    const other = await socket(`ws://${base}/`);
    await reader.reply({ topic: 'big', action: 'subscribe', _ref: 's' });
    await other.reply({ topic: 'big', data: 'y'.repeat(500), _ref: 'p' });
    await until(() => byRefs(reader.frames).length === 1, 'the byRef frame');
    const [ref] = byRefs(reader.frames);
    const query = ref.url.slice(ref.url.indexOf('?'));
    const wrong = await fetch(`${String(other.hello.messageUrl)}${query}`);
    expect(wrong.status).toBe(404);
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const denied = await fetch(ref.url, { headers: { 'x-deny': '1' } });
    expect(denied.status, 'the route\'s onRequest refuses it').toBe(403);
    const logged = warn.mock.calls.map((c) => c.join(' ')).join('\n');
    warn.mockRestore();
    expect(logged).toContain('rejected GET');
    expect(logged, 'the ref is never logged').not.toContain(query.slice('?ref='.length));
    expect((await fetch(ref.url)).status, 'still there for its own connection').toBe(200);
    expect((await fetch(`${String(reader.hello.messageUrl)}?ref=nonsense`)).status).toBe(404);
    expect((await fetch(String(reader.hello.messageUrl))).status, 'a GET with no query is not a ref').toBe(405);
    reader.close(); other.close();
  });

  it('⚠ gone after ttlMs; past maxHeldBytes the oldest are dropped; gone when the connection closes', async () => {
    const reader = await socket(`ws://${base}/`);
    const writer = await socket(`ws://${base}/`);
    await reader.reply({ topic: 't', action: 'subscribe', _ref: 's' });
    await writer.reply({ topic: 't', data: 'a'.repeat(500), _ref: 'p0' });
    await until(() => byRefs(reader.frames).length === 1, 'one');
    await new Promise((r) => setTimeout(r, 450));
    expect((await fetch(byRefs(reader.frames)[0].url)).status, 'expired').toBe(404);
    // Five of ~530 bytes against a 2000-byte budget: the first two are dropped.
    for (let i = 1; i <= 5; i++) await writer.reply({ topic: 't', data: 'b'.repeat(500), _ref: `p${i}` });
    await until(() => byRefs(reader.frames).length === 6, 'five more');
    const statuses = [];
    for (const ref of byRefs(reader.frames).slice(1)) statuses.push((await fetch(ref.url)).status);
    expect(statuses).toEqual([404, 404, 200, 200, 200]);
    await writer.reply({ topic: 't', data: 'c'.repeat(500), _ref: 'p6' });
    await until(() => byRefs(reader.frames).length === 7, 'the last');
    const last = byRefs(reader.frames)[6].url;
    reader.close();
    await new Promise((r) => setTimeout(r, 50));
    expect((await fetch(last)).status).toBe(404);
    writer.close();
  });

  it('⚠ over SSE: the same, every event after the connection details', async () => {
    const sse = await fetch(`http://${base}/`, { headers: { accept: 'text/event-stream' } });
    const reader = sse.body!.getReader();
    const events: Frame[] = [];
    let buffer = '';
    const pump = async () => {
      for (;;) {
        const { value, done } = await reader.read();
        if (done) return;
        buffer += new TextDecoder().decode(value);
        let end: number;
        while ((end = buffer.indexOf('\n\n')) >= 0) {
          const event = buffer.slice(0, end);
          buffer = buffer.slice(end + 2);
          if (event.startsWith('data: ')) events.push(JSON.parse(event.slice(6)) as Frame);
        }
      }
    };
    void pump().catch(() => {});
    await until(() => events.length > 0, 'details');
    const details = events.shift()!;
    const post = (body: Frame) => fetch(String(details.messageUrl), { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
    expect((await post({ topic: 'sse', action: 'subscribe' })).status).toBe(200);
    const writer = await socket(`ws://${base}/`);
    await writer.reply({ topic: 'sse', data: 'z'.repeat(600), _ref: 'p' });
    await until(() => byRefs(events).length === 1, 'the byRef event');
    const [ref] = byRefs(events);
    expect(ref.url.startsWith(`${String(details.messageUrl)}?ref=`)).toBe(true);
    const got = await fetch(ref.url);
    expect(got.status).toBe(200);
    expect(JSON.parse(await got.text())).toMatchObject({ topic: 'sse', data: 'z'.repeat(600) });
    await reader.cancel();
    writer.close();
  });

  it('a route option that does not parse fails startServer, naming it', async () => {
    await expect(startServer({
      port: 0, logPrefix: 'byref-bad', handlersDir: false, builtinPlugins: false,
      hooks: { messaging: { byReference: { minBytes: 0 } } },
      backends: { default: 'http://127.0.0.1:9' },
    })).rejects.toThrow('messaging.byReference.minBytes must be a positive whole number');
  });
});
