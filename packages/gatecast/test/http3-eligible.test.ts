/**
 * Which requests may cross to the buffering HTTP/3 client.
 *
 * ⚠ Every case is "might this stream?" — a false negative costs a request the
 * HTTP/3 path, a false positive BREAKS an endpoint. The doubt goes one way.
 */
import { describe, expect, it } from 'vitest';

import { MAX_HTTP3_BODY_BYTES, http3Ineligible } from '../src/http3-eligible.js';

type Headers = Record<string, string | string[] | undefined>;
const req = (headers: Headers = {}) => ({ headers }) as unknown as Parameters<typeof http3Ineligible>[0];

describe('http3Ineligible', () => {
  it('allows an ordinary request', () => {
    expect(http3Ineligible(req({ accept: 'application/json' }), {})).toBeUndefined();
    expect(http3Ineligible(req({ 'content-length': '512' }), {})).toBeUndefined();
  });

  it('⚠ refuses a request asking for an EVENT STREAM', () => {
    // The bug this file exists for. The client waits for a whole response body;
    // an SSE response never finishes, so the request dies on the timeout and
    // the endpoint stops working rather than degrading.
    expect(http3Ineligible(req({ accept: 'text/event-stream' }), {}))
      .toMatch(/event stream/);
    // Real browsers send a list, and the check must find it inside one.
    expect(http3Ineligible(req({ accept: 'text/event-stream, */*;q=0.1' }), {}))
      .toMatch(/event stream/);
    // Case is not the client's problem.
    expect(http3Ineligible(req({ accept: 'TEXT/EVENT-STREAM' }), {}))
      .toMatch(/event stream/);
  });

  it('refuses a realtime route outright', () => {
    // A long-lived connection is not a request/response exchange.
    expect(http3Ineligible(req(), { messaging: true })).toMatch(/realtime/);
  });

  it('refuses a connection upgrade', () => {
    expect(http3Ineligible(req({ upgrade: 'websocket' }), {})).toMatch(/upgrade/);
  });

  it('⚠ refuses a CHUNKED body, whose size cannot be known', () => {
    // Chunked is how a client streams an upload. Buffering it defeats the
    // point and is unbounded by definition.
    expect(http3Ineligible(req({ 'transfer-encoding': 'chunked' }), {}))
      .toMatch(/chunked/);
    expect(http3Ineligible(req({ 'transfer-encoding': 'gzip, chunked' }), {}))
      .toMatch(/chunked/);
  });

  it('refuses a body too large to hold in memory twice', () => {
    // ⚠ Held whole in JavaScript AND copied to Rust, so two copies coexist.
    expect(http3Ineligible(req({ 'content-length': String(MAX_HTTP3_BODY_BYTES + 1) }), {}))
      .toMatch(/exceeds the buffer limit/);
    // Exactly at the limit is allowed — the limit is a maximum, not a fence.
    expect(http3Ineligible(req({ 'content-length': String(MAX_HTTP3_BODY_BYTES) }), {}))
      .toBeUndefined();
  });

  it('⚠ refuses an UNREADABLE content-length rather than ignoring it', () => {
    // Treating a malformed length as "no length" would send exactly the
    // request whose size could not be established down the path that must
    // buffer it — the one case where guessing is worst.
    for (const bad of ['abc', '-1', '1e9999999', '']) {
      const verdict = http3Ineligible(req({ 'content-length': bad }), {});
      expect(verdict, `content-length: "${bad}"`).toBeDefined();
    }
  });

  it('⚠ takes the UNION of a repeated header, not the first value', () => {
    // A repeated header is a SET. `Accept: application/json` followed by
    // `Accept: text/event-stream` is a request for an event stream — reading
    // only the first would upgrade it and break it. This ordering is the one
    // that distinguishes the two readings; the reverse passes either way,
    // which is why a mutation to first-wins escaped the earlier version.
    expect(http3Ineligible(req({ accept: ['application/json', 'text/event-stream'] }), {}))
      .toMatch(/event stream/);
    expect(http3Ineligible(req({ accept: ['text/event-stream', 'application/json'] }), {}))
      .toMatch(/event stream/);
    expect(http3Ineligible(req({ 'transfer-encoding': ['gzip', 'chunked'] }), {}))
      .toMatch(/chunked/);
  });

  it('⚠ REFUSES a repeated content-length instead of picking one', () => {
    // Two lengths for one body is a request-smuggling signature: the whole
    // point is that two parties disagree about where the body ends, and any
    // rule for choosing — first, last, largest — is a rule an attacker aims at.
    expect(http3Ineligible(req({ 'content-length': ['10', '20'] }), {}))
      .toMatch(/repeated content-length/);
    // A single value in array form is still just a value.
    expect(http3Ineligible(req({ 'content-length': ['10'] }), {})).toBeUndefined();
  });

  it('returns a REASON, not a boolean', () => {
    // "Not upgraded" with no explanation is undebuggable, and the reason is a
    // metric dimension.
    const verdict = http3Ineligible(req({ accept: 'text/event-stream' }), {});
    expect(typeof verdict).toBe('string');
    expect(verdict!.length).toBeGreaterThan(0);
  });
});
