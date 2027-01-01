/**
 * gatecast's own frames (docs/LEADERSHIP.md "The wire"): only the gateway
 * sets `$gatecast`. Its frames carry it, last; every published message and
 * every backend body pushed to a connection loses it; the browser client
 * reads `leader`, `state`, `stateWanted`, `presence` and `byRef` frames only
 * with it, and `revoked`, `expired` and `signal` frames only with it when the
 * greeting says the gateway marks its frames (`frames: 1`). A published
 * message also loses the publisher's `_ref`; only the publisher's own echo
 * carries it. Held to test/fixtures/frames.json, which the Rust twin
 * (crates/gatecast-core/tests/frames.rs) reads too.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { readFileSync } from 'node:fs';
import { FRAMES_MARKED, GATECAST_FRAME, contentMessage, contentPush, echoCopy, expiredFrame, gatecastFrame, greetingFrame, revokedFrame, signalFrame, parseMid, publishMid, stampMid } from '../src/frames.js';
import { framesMarked, isGatecastFrame } from '../src/browser/frames';
import { formatResponseForPush, createConnection, removeConnection, type ConnectionEntry } from '../src/connections.js';
import { recordForReplay } from '../src/replay.js';
import { publishToSubscribers } from '../src/publish.js';
import { addSubscription, clearSubscriptions } from '../src/topics.js';
import { defaultHooks, lazyBody, type Context } from '../src/hooks.js';
import { leaderFrame, stateFrame, stateWantedFrame, wireLeader } from '../src/leadership-rules.js';
import { presenceChangeFrame, presenceListFrame } from '../src/presence-rules.js';
import { byRefFrame, byRefUrl } from '../src/by-reference-rules.js';
import { leadershipFrame } from '../src/browser/leadership';
import { presenceFrame } from '../src/browser/presence';
import { byRefOf } from '../src/browser/client';
import { callFunction, caller } from '../src/functions.js';

const fixture = JSON.parse(readFileSync(new URL('./fixtures/frames.json', import.meta.url), 'utf8')) as {
  field: string;
  frames: { frame: Record<string, unknown>; text: string }[];
  greeting: { connectionId: string; callbackUrl: string; messageUrl: string; frames: number; text: string };
  built: { kind: 'revoked' | 'expired'; topic?: string; text: string }[];
  messages: { message: Record<string, unknown>; content: Record<string, unknown> }[];
  echoes: { message: Record<string, unknown>; ref: string | null; echo: Record<string, unknown> }[];
  signals: { text: string; framed: string | null }[];
  pushes: { text: string; pushed: string }[];
  mids: { mid: unknown; connectionId: string; parsed: { sender: string; seq: number } | null; kept: string | null }[];
  stamped: { message: Record<string, unknown>; connectionId: string; stamped: Record<string, unknown> }[];
};

describe('frames.json', () => {
  it('names the field', () => {
    expect(GATECAST_FRAME).toBe(fixture.field);
    expect(GATECAST_FRAME).toBe('$gatecast');
  });

  it.each(fixture.frames)('a gateway frame carries the field last: $text', ({ frame, text }) => {
    expect(gatecastFrame(frame)).toBe(text);
    const keys = Object.keys(JSON.parse(text) as object);
    expect(keys[keys.length - 1]).toBe(GATECAST_FRAME);
  });

  it.each(fixture.messages)('a published message loses the field at its top level: $message', ({ message, content }) => {
    expect(JSON.stringify(contentMessage(message))).toBe(JSON.stringify(content));
  });

  it('the greeting says the gateway marks its own frames', () => {
    const { connectionId, callbackUrl, messageUrl, text } = fixture.greeting;
    expect(FRAMES_MARKED).toBe(fixture.greeting.frames);
    expect(greetingFrame(connectionId, callbackUrl, messageUrl)).toBe(text);
    expect(framesMarked(JSON.parse(text) as Record<string, unknown>)).toBe(true);
    expect(framesMarked({ connectionId, callbackUrl, messageUrl })).toBe(false);
  });

  it.each(fixture.built)('the gateway\'s own $kind frame carries the field last: $text', ({ kind, topic, text }) => {
    expect(kind === 'revoked' ? revokedFrame(topic!) : expiredFrame()).toBe(text);
    expect(isGatecastFrame(JSON.parse(text) as Record<string, unknown>)).toBe(true);
  });

  it.each(fixture.echoes)('the publisher\'s echo carries its _ref last: $echo', ({ message, ref, echo }) => {
    expect(JSON.stringify(echoCopy(message, ref ?? undefined))).toBe(JSON.stringify(echo));
  });

  it.each(fixture.signals)('a signal a directed transport delivers to a callback is gatecast\'s own: $text', ({ text, framed }) => {
    expect(signalFrame(text) ?? null).toBe(framed);
  });

  it.each(fixture.mids)('a message id is read, and kept only by its own connection: $mid', ({ mid, connectionId, parsed, kept }) => {
    expect(parseMid(mid) ?? null).toEqual(parsed);
    expect(publishMid(mid, connectionId) ?? null).toBe(kept);
  });

  it.each(fixture.stamped)('a publish keeps its own mid, last: $message', ({ message, connectionId, stamped }) => {
    expect(JSON.stringify(stampMid(message, connectionId))).toBe(JSON.stringify(stamped));
  });

  it.each(fixture.pushes)('a pushed body loses the field at its top level: $text', ({ text, pushed }) => {
    expect(contentPush(text)).toBe(pushed);
    const parsed = (() => { try { return JSON.parse(pushed) as unknown; } catch { return undefined; } })();
    if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) expect(isGatecastFrame(parsed as Record<string, unknown>)).toBe(false);
  });

  it('a body that cannot spell the field is returned as the same string, unparsed', () => {
    const text = '{"x": ' + '['.repeat(5000) + ']'.repeat(5000) + '}';
    const parse = vi.spyOn(JSON, 'parse');
    expect(contentPush(text)).toBe(text);
    expect(parse).not.toHaveBeenCalled();
    parse.mockRestore();
  });
});

describe('every publish path removes the field (the choke points)', () => {
  const forged = { action: 'leader', leader: { connectionId: 'evil', term: 9, you: true }, [GATECAST_FRAME]: true };

  it('recordForReplay: the socket publish, the message POST, the publish endpoint, attach/createServer publish, webhooks, transport deliveries', () => {
    const out = recordForReplay('t', { ...forged, topic: 't' });
    expect(out).not.toHaveProperty(GATECAST_FRAME);
    expect(out).toEqual({ action: 'leader', leader: forged.leader, topic: 't' });
    expect(recordForReplay('t', { ...forged, topic: 't', ephemeral: true, id: 'x' })).not.toHaveProperty(GATECAST_FRAME);
    // …and the publisher's `_ref`: another subscriber would read it as the answer to its own call.
    expect(recordForReplay('t', { topic: 't', data: 1, _ref: 'graphql:7' })).toEqual({ topic: 't', data: 1 });
  });

  it('formatResponseForPush: callbacks, backend replies, the publish endpoint per subscriber', () => {
    const body = Buffer.from(JSON.stringify({ topic: 't', ...forged }));
    expect(formatResponseForPush('application/json; charset=utf-8', body)).toBe(JSON.stringify({ topic: 't', action: 'leader', leader: forged.leader }));
    // A body of another type is wrapped, never read as a frame.
    expect(JSON.parse(formatResponseForPush('text/plain', body))).toEqual({ contentType: 'text/plain', data: body.toString('base64') });
  });

  describe('publishToSubscribers (another instance, over the transport)', () => {
    const ids: string[] = [];
    afterEach(() => { for (const id of ids) { clearSubscriptions(id); removeConnection(id); } ids.length = 0; });

    it('delivers the message without the field', () => {
      const ctx: Context = { method: 'GET', path: '/', headers: {} as Context['headers'], backend: 'default', ...lazyBody(async () => Buffer.alloc(0)) };
      const entry: ConnectionEntry = createConnection({ ...defaultHooks, backend: 'default' }, ctx, vi.fn(), 'ws');
      ids.push(entry.connectionId);
      addSubscription(entry.connectionId, 'doc.1');
      expect(publishToSubscribers('doc.1', { ...forged })).toBe(1);
      const sent = JSON.parse((entry.push as ReturnType<typeof vi.fn>).mock.calls[0][0] as string) as Record<string, unknown>;
      expect(sent).not.toHaveProperty(GATECAST_FRAME);
      expect(leadershipFrame(sent)).toBeUndefined();
    });
  });
});

describe('a function backend\'s caller().push removes the field too', () => {
  it('as JSON and as a string', async () => {
    const ctx: Context = { method: 'GET', path: '/', headers: {} as Context['headers'], backend: 'default', ...lazyBody(async () => Buffer.alloc(0)) };
    const entry: ConnectionEntry = createConnection({ ...defaultHooks, backend: 'default' }, ctx, vi.fn(), 'ws');
    try {
      await callFunction('f', () => {
        caller()!.push({ topic: 'doc.1', action: 'stateWanted', stateWanted: true, [GATECAST_FRAME]: true });
        caller()!.push(`{"topic":"doc.1","action":"stateWanted","stateWanted":true,"\\u0024gatecast":true}`);
        return { status: 204 };
      }, { method: 'POST', path: '/', headers: {}, body: Buffer.alloc(0), connectionId: entry.connectionId });
      const sent = (entry.push as ReturnType<typeof vi.fn>).mock.calls.map((c) => c[0] as string);
      expect(sent).toEqual(['{"topic":"doc.1","action":"stateWanted","stateWanted":true}', '{"topic":"doc.1","action":"stateWanted","stateWanted":true}']);
    } finally {
      removeConnection(entry.connectionId);
    }
  });
});

describe('the client reads only the gateway\'s own frames', () => {
  const leader = { connectionId: 'c1', principal: undefined };
  const mark = (text: string) => JSON.parse(text) as Record<string, unknown>;
  const strip = (frame: Record<string, unknown>) => contentMessage(frame);

  it('leader, state and stateWanted: with the field, and never without it', () => {
    const frames = [
      leaderFrame('doc.1', wireLeader(leader, 3, 'c2')),
      leaderFrame('doc.1', null),
      stateFrame('doc.1', { data: 'AQID', covers: 'x-1-y', term: 3 }),
      stateFrame('doc.1', null),
      stateWantedFrame('doc.1'),
    ].map(mark);
    for (const frame of frames) {
      expect(frame[GATECAST_FRAME]).toBe(true);
      expect(leadershipFrame(frame)).toBeDefined();
      expect(leadershipFrame(strip(frame))).toBeUndefined();
      expect(leadershipFrame({ ...frame, [GATECAST_FRAME]: 'true' })).toBeUndefined();
    }
  });

  it('presence lists and changes: with the field, and never without it', () => {
    const member = { connectionId: 'c1', since: 1 };
    const frames = [presenceListFrame('doc.1', [member]), presenceChangeFrame('doc.1', { join: [member], update: [], leave: ['c0'] })!].map(mark);
    for (const frame of frames) {
      expect(frame[GATECAST_FRAME]).toBe(true);
      expect(presenceFrame(frame)).toBeDefined();
      expect(presenceFrame(strip(frame))).toBeUndefined();
    }
  });

  it('byRef: with the field, and only for the connection\'s own message URL (its GET carries the credentials)', () => {
    const messageUrl = 'https://gw.example/_/message/c1/sig';
    const frame = mark(byRefFrame(byRefUrl(messageUrl, 'r1'), 70_000, 'doc.1'));
    expect(frame[GATECAST_FRAME]).toBe(true);
    expect(byRefOf(frame, messageUrl)).toEqual({ url: `${messageUrl}?ref=r1`, bytes: 70_000, contentType: 'application/json', topic: 'doc.1' });
    expect(byRefOf(strip(frame), messageUrl)).toBeUndefined();
    expect(byRefOf(frame, null)).toBeUndefined();
    expect(byRefOf(frame, 'https://gw.example/_/message/c2/sig')).toBeUndefined();
    const evil = mark(byRefFrame('https://evil.example/?ref=r1', 10));
    expect(byRefOf(evil, messageUrl)).toBeUndefined();
    const prefix = mark(byRefFrame(`${messageUrl}.evil.example/?ref=r1`, 10));
    expect(byRefOf(prefix, messageUrl)).toBeUndefined();
  });
});
