/**
 * Learning that a BACKEND speaks HTTP/3, from its `Alt-Svc` header.
 *
 * ⚠ Every case here is a header arriving from somewhere else deciding which
 * HTTP client we use. The parser is the trust boundary.
 */
import { createServer, type Server } from 'node:http';
import { afterEach, describe, expect, it } from 'vitest';

import { createProxyHandler } from '../src/proxy.js';
import { defaultHooks, next } from '../src/hooks.js';

import { MAX_ALT_SVC_LIFETIME_MS, UpstreamAltSvc, parseAltSvc } from '../src/alt-svc.js';

const NOW = 1_000_000_000_000;

describe('parseAltSvc', () => {
  it('reads an h3 advertisement and its lifetime', () => {
    const got = parseAltSvc('h3=":443"; ma=3600', NOW);
    expect(got).toEqual({ authority: ':443', expiresAt: NOW + 3_600_000 });
  });

  it('defaults the lifetime when ma is absent', () => {
    // RFC 7838's default. Treating absent as 0 would discard every
    // advertisement that did not spell out a number.
    expect(parseAltSvc('h3=":443"', NOW)).toEqual({ authority: ':443', expiresAt: NOW + 86_400_000 });
  });

  it('⚠ CLAMPS a lifetime the backend asked for', () => {
    // `ma` is a maximum we impose, not a number we trust. Without this, one
    // header keeps us trying QUIC for 68 years after the backend stops
    // answering, and no deploy on our side changes it.
    const got = parseAltSvc('h3=":443"; ma=2147483647', NOW);
    expect(got).toEqual({ authority: ':443', expiresAt: NOW + MAX_ALT_SVC_LIFETIME_MS });
  });

  it('⚠ accepts ONLY h3, not the draft tokens', () => {
    // `h3-29` is a different wire format and `h3c` is not h3 at all — a prefix
    // match would accept both and we would speak neither.
    expect(parseAltSvc('h3-29=":443"; ma=3600', NOW)).toBeUndefined();
    expect(parseAltSvc('h3c=":443"', NOW)).toBeUndefined();
    expect(parseAltSvc('h2=":443"', NOW)).toBeUndefined();
  });

  it('finds h3 among several entries', () => {
    const got = parseAltSvc('h2=":443", h3-29=":443"; ma=60, h3=":8443"; ma=120', NOW);
    expect(got).toEqual({ authority: ':8443', expiresAt: NOW + 120_000 });
  });

  it('honours the `clear` directive as distinct from "no h3"', () => {
    // One invalidates what we already hold; the other leaves it alone. Folding
    // them together would make a backend unable to retract an advertisement.
    expect(parseAltSvc('clear', NOW)).toBe('clear');
    expect(parseAltSvc('CLEAR', NOW)).toBe('clear');
    expect(parseAltSvc('h2=":443"', NOW)).toBeUndefined();
  });

  it('⚠ does not split inside a quoted authority', () => {
    // A quoted value may legitimately contain a comma or semicolon; naive
    // splitting would truncate the authority and send traffic elsewhere.
    const got = parseAltSvc('h3="alt,host:443"; ma=60', NOW);
    expect(got).toEqual({ authority: 'alt,host:443', expiresAt: NOW + 60_000 });
  });

  it('⚠ falls back to the default on a malformed ma rather than expiring', () => {
    // `ma=abc` is a broken header, not an instruction to expire immediately.
    // Reading it as 0 would make a backend's typo indistinguishable from it
    // never having advertised.
    expect(parseAltSvc('h3=":443"; ma=abc', NOW))
      .toEqual({ authority: ':443', expiresAt: NOW + 86_400_000 });
    expect(parseAltSvc('h3=":443"; ma=-5', NOW))
      .toEqual({ authority: ':443', expiresAt: NOW + 86_400_000 });
  });

  it('ignores junk without throwing', () => {
    for (const junk of ['', '   ', ';;;', 'h3', 'h3=', '=', 'h3=""']) {
      expect(() => parseAltSvc(junk, NOW)).not.toThrow();
      expect(parseAltSvc(junk, NOW)).toBeUndefined();
    }
  });
});

describe('UpstreamAltSvc', () => {
  it('learns per BACKEND, never globally', () => {
    // ⚠ A header from the APM server says nothing about Prometheus. Anything
    // coarser lets one upstream move traffic that was never going to it.
    const known = new UpstreamAltSvc();
    known.record('apm', 'h3=":443"; ma=60', NOW);

    expect(known.h3For('apm', NOW)).toBe(':443');
    expect(known.h3For('metrics', NOW)).toBeUndefined();
  });

  it('expires an advertisement rather than trusting it forever', () => {
    const known = new UpstreamAltSvc();
    known.record('apm', 'h3=":443"; ma=60', NOW);

    expect(known.h3For('apm', NOW + 59_000)).toBe(':443');
    expect(known.h3For('apm', NOW + 60_001)).toBeUndefined();
    // ...and it is gone, not merely hidden.
    expect(known.liveBackends(NOW)).toEqual([]);
  });

  it('reports a DISCOVERY once, and a renewal as no news', () => {
    const known = new UpstreamAltSvc();
    expect(known.record('apm', 'h3=":443"; ma=60', NOW)).toBe(true);
    // Same authority again: the header is on every response, and logging each
    // one would bury the moment the path actually changed.
    expect(known.record('apm', 'h3=":443"; ma=60', NOW + 1000)).toBe(false);
    // A DIFFERENT authority is news again — traffic is about to move.
    expect(known.record('apm', 'h3=":8443"; ma=60', NOW + 2000)).toBe(true);
  });

  it('honours `clear` by forgetting what it knew', () => {
    const known = new UpstreamAltSvc();
    known.record('apm', 'h3=":443"; ma=60', NOW);
    expect(known.record('apm', 'clear', NOW + 1)).toBe(true);
    expect(known.h3For('apm', NOW + 2)).toBeUndefined();
  });

  it('⚠ an opted-out backend is never upgraded, whatever it advertises', () => {
    // The kill switch. Its whole value is that it beats the remote input, so
    // someone can say no during an incident without a release.
    const known = new UpstreamAltSvc(['apm']);
    expect(known.record('apm', 'h3=":443"; ma=60', NOW)).toBe(false);
    expect(known.h3For('apm', NOW)).toBeUndefined();
    expect(known.isOptedOut('apm')).toBe(true);
  });

  it('⚠ opting out at RUNTIME drops what was already learned', () => {
    // The case the constructor-only opt-out could not express, and the reason
    // `h3For` guards on reads as well as writes. Without this, a backend
    // learned BEFORE the opt-out keeps being used — which is precisely the
    // moment someone is reaching for the switch.
    //
    // A mutation removing the read-side guard passed the whole suite before
    // this existed, because nothing could ever be both known and opted out.
    const known = new UpstreamAltSvc();
    known.record('apm', 'h3=":443"; ma=3600', NOW);
    expect(known.h3For('apm', NOW)).toBe(':443');

    known.optOut('apm');

    expect(known.h3For('apm', NOW)).toBeUndefined();
    expect(known.liveBackends(NOW)).toEqual([]);
  });

  it('⚠ lifting an opt-out does not resume the old advertisement', () => {
    // It must be re-learned. Resuming would act on a decision taken before
    // whatever caused the opt-out, which is the one thing we know was wrong.
    const known = new UpstreamAltSvc();
    known.record('apm', 'h3=":443"; ma=3600', NOW);
    known.optOut('apm');
    known.allow('apm');

    expect(known.h3For('apm', NOW)).toBeUndefined();
    known.record('apm', 'h3=":443"; ma=3600', NOW);
    expect(known.h3For('apm', NOW)).toBe(':443');
  });

  it('ignores a response with no Alt-Svc at all', () => {
    const known = new UpstreamAltSvc();
    expect(known.record('apm', undefined, NOW)).toBe(false);
    expect(known.h3For('apm', NOW)).toBeUndefined();
  });
});


describe('discovery through the real forwarder', () => {
  let servers: Server[] = [];
  afterEach(() => {
    for (const s of servers) s.close();
    servers = [];
  });

  const listenOn = async (server: Server): Promise<number> => {
    servers.push(server);
    await new Promise<void>((r) => server.listen(0, r));
    return (server.address() as { port: number }).port;
  };

  async function proxyTo(backendAltSvc: string | undefined, known: UpstreamAltSvc) {
    const backend = createServer((_req, res) => {
      const headers: Record<string, string> = { 'content-type': 'text/plain' };
      if (backendAltSvc !== undefined) headers['alt-svc'] = backendAltSvc;
      res.writeHead(200, headers);
      res.end('backend');
    });
    const backendPort = await listenOn(backend);
    const handler = createProxyHandler(
      {
        port: 0,
        backends: { default: `http://127.0.0.1:${backendPort}` },
        stripPrefix: '',
        upstreamAltSvc: known,
      },
      { ...defaultHooks, onRequest: () => next } as never,
    );
    const proxy = createServer((req, res) => {
      handler(req, res).catch(() => { if (!res.headersSent) { res.writeHead(500); res.end(); } });
    });
    return listenOn(proxy);
  }

  it('learns from a real backend response', async () => {
    const known = new UpstreamAltSvc();
    const port = await proxyTo('h3=":443"; ma=3600', known);

    const res = await fetch(`http://127.0.0.1:${port}/`);
    expect(res.status).toBe(200);
    expect(await res.text()).toBe('backend');

    // ⚠ Keyed by the backend NAME the request resolved to, not the address.
    expect(known.h3For('default', Date.now())).toBe(':443');
  });

  it('learns nothing from a backend that says nothing', async () => {
    const known = new UpstreamAltSvc();
    const port = await proxyTo(undefined, known);

    const res = await fetch(`http://127.0.0.1:${port}/`);
    expect(res.status).toBe(200);
    expect(known.liveBackends(Date.now())).toEqual([]);
  });

  it('⚠ an opted-out backend stays un-upgraded through the real path', async () => {
    const known = new UpstreamAltSvc(['default']);
    const port = await proxyTo('h3=":443"; ma=3600', known);

    const res = await fetch(`http://127.0.0.1:${port}/`);
    expect(res.status).toBe(200);
    // The header arrived and was ignored — the switch works where it matters,
    // not only against a hand-built cache.
    expect(known.h3For('default', Date.now())).toBeUndefined();
  });
});
