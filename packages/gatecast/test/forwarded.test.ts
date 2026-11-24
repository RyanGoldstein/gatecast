/**
 * `Forwarded` (RFC 7239) and the `X-Forwarded-*` trio.
 */
import { createServer, type Server } from 'node:http';
import { afterEach, describe, expect, it } from 'vitest';

import { applyForwardedHeaders, forwardedNode } from '../src/forwarded.js';
import { startServer } from '../src/server.js';
import { next } from '../src/hooks.js';

type Headers = Record<string, string | string[] | undefined>;
const facts = { clientAddress: '192.0.2.1', proto: 'https', host: 'api.example.com' };

describe('forwardedNode', () => {
  it('leaves an IPv4 address bare', () => {
    expect(forwardedNode('192.0.2.1')).toBe('192.0.2.1');
  });

  it('⚠ brackets AND quotes IPv6', () => {
    // `for=2001:db8::1` is not merely ugly, it is unparseable — the colons make
    // it an invalid token, so a receiver may reject the WHOLE header and lose
    // every hop in it, including the well-formed ones.
    expect(forwardedNode('2001:db8::1')).toBe('"[2001:db8::1]"');
  });

  it('unwraps an IPv4-mapped IPv6 address', () => {
    // Node reports these for IPv4 clients on a dual-stack socket. Emitting
    // `"[::ffff:10.0.0.1]"` is correct but unreadable, and does not match what
    // the X- header has always carried for the same client.
    expect(forwardedNode('::ffff:10.0.0.1')).toBe('10.0.0.1');
  });

  it('⚠ says `unknown` rather than omitting the node', () => {
    // RFC 7239 §6.3. Omitting `for=` would silently SHORTEN the chain, which
    // reads as one fewer proxy rather than one unidentified one.
    expect(forwardedNode(undefined)).toBe('unknown');
    expect(forwardedNode('')).toBe('unknown');
  });
});

describe('applyForwardedHeaders', () => {
  it('emits BOTH spellings by default', () => {
    const headers: Headers = {};
    applyForwardedHeaders(headers, facts);
    // ⚠ NOT quoted. `api.example.com` is a valid RFC 7230 token — dots and
    // hyphens are token characters — and quoting a value that does not need it
    // is legal but noisy, and differs from what every other implementation
    // emits for the same host.
    expect(headers.forwarded).toBe('for=192.0.2.1;proto=https;host=api.example.com');
    expect(headers['x-forwarded-for']).toBe('192.0.2.1');
    expect(headers['x-forwarded-proto']).toBe('https');
    expect(headers['x-forwarded-host']).toBe('api.example.com');
  });

  it('emits only the standard header on `standard`', () => {
    const headers: Headers = {};
    applyForwardedHeaders(headers, facts, 'standard');
    expect(headers.forwarded).toBeDefined();
    expect(headers['x-forwarded-for']).toBeUndefined();
  });

  it('emits only the legacy trio on `legacy`', () => {
    const headers: Headers = {};
    applyForwardedHeaders(headers, facts, 'legacy');
    expect(headers.forwarded).toBeUndefined();
    expect(headers['x-forwarded-for']).toBe('192.0.2.1');
  });

  it('emits nothing on `none`', () => {
    const headers: Headers = {};
    applyForwardedHeaders(headers, facts, 'none');
    expect(Object.keys(headers)).toEqual([]);
  });

  it('⚠ APPENDS to an existing chain rather than replacing it', () => {
    // The chain records every proxy a request passed through. Overwriting makes
    // this proxy look like the origin and hides whatever is in front of it —
    // which is what an operator is trying to see by reading these at all.
    const headers: Headers = {
      forwarded: 'for=203.0.113.9;proto=http',
      'x-forwarded-for': '203.0.113.9',
    };
    applyForwardedHeaders(headers, facts);
    expect(headers.forwarded).toBe(
      'for=203.0.113.9;proto=http, for=192.0.2.1;proto=https;host=api.example.com',
    );
    expect(headers['x-forwarded-for']).toBe('203.0.113.9, 192.0.2.1');
  });

  it('⚠ does NOT overwrite an existing proto or host', () => {
    // A value already present came from a proxy CLOSER to the client, so it
    // describes the original connection better than ours does.
    const headers: Headers = { 'x-forwarded-proto': 'http', 'x-forwarded-host': 'origin.example' };
    applyForwardedHeaders(headers, facts, 'legacy');
    expect(headers['x-forwarded-proto']).toBe('http');
    expect(headers['x-forwarded-host']).toBe('origin.example');
  });

  it('quotes a host that is not a bare token', () => {
    const headers: Headers = {};
    applyForwardedHeaders(headers, { ...facts, host: 'api.example.com:8443' }, 'standard');
    expect(headers.forwarded).toContain('host="api.example.com:8443"');
  });

  it('handles an unknown client address in both spellings', () => {
    const headers: Headers = {};
    applyForwardedHeaders(headers, { ...facts, clientAddress: undefined });
    expect(headers.forwarded).toContain('for=unknown');
    expect(headers['x-forwarded-for']).toBe('');
  });
});

describe('through startServer', () => {
  let started: Array<{ stop(o?: never): Promise<void> }> = [];
  let servers: Server[] = [];
  afterEach(async () => {
    for (const s of started) await s.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 } as never);
    for (const s of servers) s.close();
    started = []; servers = [];
  });

  async function boot(forwarded?: string) {
    const seen: Headers[] = [];
    const backend = createServer((req, res) => { seen.push(req.headers); res.end('ok'); });
    servers.push(backend);
    await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
    const result = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${(backend.address() as { port: number }).port}` },
      logPrefix: 'fwd-test',
      handlersDir: false,
      hooks: { onRequest: () => next },
      ...(forwarded ? { forwarded } : {}),
    } as never);
    started.push(result as never);
    return { seen, port: (result.server.address() as { port: number }).port };
  }

  it('sends both by default', async () => {
    const { seen, port } = await boot();
    await fetch(`http://127.0.0.1:${port}/x`);
    expect(seen[0].forwarded).toBeDefined();
    expect(seen[0]['x-forwarded-for']).toBeDefined();
  });

  it('honours the switch passed to startServer', async () => {
    const { seen, port } = await boot('standard');
    await fetch(`http://127.0.0.1:${port}/x`);
    expect(seen[0].forwarded).toBeDefined();
    expect(seen[0]['x-forwarded-for']).toBeUndefined();
  });
});
