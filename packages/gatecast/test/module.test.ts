/**
 * The module contract, TypeScript half.
 *
 * ⚠ These assertions are deliberately the SAME assertions as
 * `gatecast-native/crates/gatecast-proxy/tests/module.rs`. A module is supposed
 * to be placeable at any position in any engine, which is only true if both
 * halves agree on order, short-circuiting and the context. A divergence here is
 * a divergence in the contract, not a difference of test style.
 */
import { describe, expect, it } from 'vitest';

import { type Context, type Engine, type Flow, type Module, Pipeline, lazyBody, next, reject, respond } from '../src/module.js';

function ctx(): Context {
  return { method: 'GET', path: '/v1/thing', headers: {} };
}

function recorder(
  name: string,
  engine: Engine,
  log: string[],
  options: { request?: () => Flow; responds?: boolean } = {},
): Module {
  return {
    name,
    engine,
    hasResponsePhase: options.responds,
    onRequest() {
      log.push(`${name}:request`);
      return options.request ? options.request() : next;
    },
    onResponse() {
      log.push(`${name}:response`);
      return next;
    },
  };
}

describe('the module contract', () => {
  it('runs request modules in ARRAY ORDER', async () => {
    const log: string[] = [];
    const pipeline = new Pipeline('route', [
      recorder('auth', 'native', log),
      recorder('hook', 'native', log),
      recorder('forward', 'native', log),
    ]);

    await pipeline.run(ctx());

    // Not `toContain` — position is the whole point of an array. auth must
    // precede the hook, or a hook sees an unauthenticated principal.
    expect(log).toEqual(['auth:request', 'hook:request', 'forward:request']);
  });

  it('runs response modules in REVERSE, so a wrapper unwraps AFTER what it wrapped', async () => {
    const log: string[] = [];
    const pipeline = new Pipeline('route', [
      recorder('outer', 'native', log, { responds: true }),
      recorder('inner', 'native', log, { responds: true }),
    ]);

    await pipeline.run(ctx());

    expect(log).toEqual(['outer:request', 'inner:request', 'inner:response', 'outer:response']);
  });

  it('short-circuits later modules but still unwinds the ones that RAN', async () => {
    const log: string[] = [];
    const pipeline = new Pipeline('route', [
      recorder('ran', 'native', log, { responds: true }),
      recorder('refused', 'native', log, { responds: true, request: () => reject(403, 'no') }),
      // ⚠ Has a response phase and MUST NOT get it: it never ran, so it has
      // nothing to undo. A loop over the whole array instead of the reached
      // prefix would run cleanup for work that never happened — and that bug is
      // invisible in any test whose trailing module is response-less.
      recorder('never', 'native', log, { responds: true }),
    ]);

    const outcome = await pipeline.run(ctx());

    expect(outcome).toEqual({ kind: 'reject', status: 403, reason: 'no' });
    expect(log).toEqual(['ran:request', 'refused:request', 'refused:response', 'ran:response']);
  });

  it('carries what an EARLIER module wrote to a later one', async () => {
    let saw = 0;
    const pipeline = new Pipeline('route', [
      {
        name: 'auth',
        engine: 'native',
        onRequest(context) {
          context.principal = { id: 'user-1', claims: '{}' };
          context.backend = 'api';
          return next;
        },
      },
      {
        name: 'forward',
        engine: 'native',
        onRequest(context) {
          if (context.principal?.id === 'user-1' && context.backend === 'api') saw += 1;
          return next;
        },
      },
    ]);

    await pipeline.run(ctx());

    // The context is the contract. Without this, modules cannot compose at all.
    expect(saw).toBe(1);
  });

  it('answers a respond without running later modules', async () => {
    const log: string[] = [];
    const pipeline = new Pipeline('route', [
      recorder('cache', 'native', log, { request: () => respond(200, Buffer.from('hit')) }),
      recorder('forward', 'native', log),
    ]);

    const outcome = await pipeline.run(ctx());

    expect(outcome.kind).toBe('respond');
    // The backend must not be contacted — that is what a cache module IS.
    expect(log).toEqual(['cache:request']);
  });

  it('counts crossings as ENGINE CHANGES, not engines', () => {
    const log: string[] = [];
    const make = (name: string, engine: Engine) => recorder(name, engine, log);

    // Three TS modules in a row cross ONCE, not three times. Counting engines
    // would say 2 and mispredict the cost by the thing that dominates it.
    expect(
      new Pipeline('grouped', [make('a', 'native'), make('b', 'js'), make('c', 'js'), make('d', 'js')]).crossings(),
    ).toBe(1);

    // Same four modules, same two engines, interleaved: three times the cost.
    expect(
      new Pipeline('interleaved', [
        make('a', 'native'),
        make('b', 'js'),
        make('c', 'native'),
        make('d', 'js'),
      ]).crossings(),
    ).toBe(3);

    // ⚠ wasm and native are NOT one engine, though both are Rust. Collapsing
    // them would report 0 here and hide a real boundary.
    expect(new Pipeline('native', [make('a', 'native'), make('b', 'wasm')]).crossings()).toBe(1);

    // The single-engine fast path must cost nothing.
    expect(new Pipeline('pure', [make('a', 'native'), make('b', 'native')]).crossings()).toBe(0);

    // Degenerate shapes.
    expect(new Pipeline('one', [make('a', 'js')]).crossings()).toBe(0);
    expect(new Pipeline('none', []).crossings()).toBe(0);
  });

  describe('the lazy body', () => {
    it('is NOT read when no module asks — so the request can stream', async () => {
      let reads = 0;
      const lazy = lazyBody(async () => {
        reads += 1;
        return Buffer.from('payload');
      });

      const pipeline = new Pipeline('route', [
        { name: 'auth', engine: 'native', onRequest: () => next },
        { name: 'forward', engine: 'native', onRequest: () => next },
      ]);
      const context: Context = { method: 'POST', path: '/p', headers: {}, ...lazy };
      await pipeline.run(context);

      // ⚠ The property the whole streaming path depends on. If merely HAVING a
      // body caused a read, every upload through every route would be held in
      // memory — which is what a declared `wantsBody` flag would have done.
      expect(reads).toBe(0);
      expect(context.bodyWasRead()).toBe(false);
    });

    it('is read at most ONCE however many modules ask', async () => {
      let reads = 0;
      const lazy = lazyBody(async () => {
        reads += 1;
        return Buffer.from('payload');
      });

      const readsBody = (name: string) => ({
        name,
        engine: 'native' as const,
        async onRequest(c: Context) {
          await c.body();
          return next;
        },
      });
      const context: Context = { method: 'POST', path: '/p', headers: {}, ...lazy };
      await new Pipeline('route', [readsBody('a'), readsBody('b'), readsBody('c')]).run(context);

      // An underlying request stream can only be consumed once; a second read
      // would return empty, silently truncating whatever the second module saw.
      expect(reads).toBe(1);
      expect(context.bodyWasRead()).toBe(true);
    });

    it('REPLACING the body means the request can no longer stream', async () => {
      let reads = 0;
      const lazy = lazyBody(async () => {
        reads += 1;
        return Buffer.from('payload');
      });
      const context: Context = { method: 'POST', path: '/p', headers: {}, ...lazy };

      context.setBody(Buffer.from('rewritten'));

      // ⚠ The controller decides stream-or-buffer from `bodyWasRead`. If a
      // REPLACEMENT did not set it, the controller would pipe the ORIGINAL
      // upstream body to the backend and throw the rewrite away — a hook that
      // re-signs or redacts a payload would silently do nothing.
      expect(context.bodyWasRead()).toBe(true);
      expect((await context.body()).toString('utf8')).toBe('rewritten');
      // And the original was never read — replacing does not consume it first.
      expect(reads).toBe(0);
    });

    it('lets a replacement AFTER a read win', async () => {
      const lazy = lazyBody(async () => Buffer.from('payload'));
      const context: Context = { method: 'POST', path: '/p', headers: {}, ...lazy };

      expect((await context.body()).toString('utf8')).toBe('payload');
      context.setBody(Buffer.from('rewritten'));

      // The later writer wins. If the cached original survived a replacement,
      // two modules would disagree and the second would win only by accident.
      expect((await context.body()).toString('utf8')).toBe('rewritten');
    });

    it('does not start two reads when modules ask CONCURRENTLY', async () => {
      let reads = 0;
      const lazy = lazyBody(async () => {
        reads += 1;
        await new Promise((r) => setTimeout(r, 5));
        return Buffer.from('payload');
      });
      const context: Context = { method: 'POST', path: '/p', headers: {}, ...lazy };

      // ⚠ Caching the resolved VALUE instead of the PROMISE would pass the test
      // above and fail this one: both callers would find the cache still empty
      // and each start a read of a stream that can only be consumed once.
      await Promise.all([context.body(), context.body(), context.body()]);

      expect(reads).toBe(1);
    });
  });

  it('marks the boundaries an operator is paying for', () => {
    const log: string[] = [];
    const rendered = new Pipeline('POST /v1/publish', [
      recorder('auth', 'native', log),
      recorder('onRequest', 'js', log),
      // Matches the Rust test, which needs a wasm module here to pin the
      // rendered name. TypeScript cannot have that bug — `Engine` is a string
      // union, so the name IS the value — but the shapes stay identical so a
      // reader can diff the two files.
      recorder('topics', 'wasm', log),
      recorder('forward', 'native', log),
    ])
      .describe()
      .join('\n');

    expect(rendered).toContain('3 crossing(s)');
    // An arrow on exactly the modules that begin a different engine.
    expect(rendered).toContain('→ onRequest        js');
    expect(rendered).toContain('→ topics           wasm');
    expect(rendered).toContain('→ forward          native');
    expect(rendered).toContain('  auth             native');
  });
});

describe('a short circuit is MATERIALIZED into the context', () => {
  it('a respond flow lands in ctx.response with provenance', async () => {
    const ctx: Context = { method: 'GET', path: '/p', headers: {}, ...lazyBody(async () => Buffer.alloc(0)) };
    const pipeline = new Pipeline('route', [
      { name: 'cache', engine: 'js', onRequest: () => respond(200, Buffer.from('hit')) },
      { name: 'forward', engine: 'js', onRequest: () => next },
    ]);
    await pipeline.run(ctx);

    // ⚠ Without this, the response existed only as the returned Flow —
    // invisible to every response-phase module and to a terminal respond
    // stage, which would have had nothing to deliver.
    expect(ctx.response?.status).toBe(200);
    expect(ctx.response?.body?.toString()).toBe('hit');
    expect(ctx.respondedBy).toBe('cache');
  });

  it('⚠ a reject lands as a response whose body does NOT carry the reason', async () => {
    // The reason names the rule that fired — written for an operator, and
    // exactly what a caller probing the edge wants to learn.
    const ctx: Context = { method: 'GET', path: '/p', headers: {}, ...lazyBody(async () => Buffer.alloc(0)) };
    const pipeline = new Pipeline('route', [
      { name: 'guard', engine: 'js', onRequest: () => reject(403, 'internal rule R-17 matched') },
    ]);
    await pipeline.run(ctx);

    expect(ctx.response?.status).toBe(403);
    expect(ctx.response?.body?.toString()).not.toContain('R-17');
    expect(ctx.respondedBy).toBe('guard');
  });

  it('a response phase SEES the materialized short circuit', async () => {
    // The point of materializing: a wrapper on the way out can read what was
    // decided, whoever decided it.
    let saw: number | undefined;
    const ctx: Context = { method: 'GET', path: '/p', headers: {}, ...lazyBody(async () => Buffer.alloc(0)) };
    const pipeline = new Pipeline('route', [
      {
        name: 'observer', engine: 'js', hasResponsePhase: true,
        onRequest: () => next,
        onResponse(c: Context) { saw = c.response?.status; return next; },
      },
      { name: 'guard', engine: 'js', onRequest: () => reject(403, 'no') },
    ]);
    await pipeline.run(ctx);
    expect(saw).toBe(403);
  });
});

describe('a refusal on the way OUT', () => {
  it('⚠ replaces the response and the unwind CONTINUES, so the terminal stage still delivers it', async () => {
    // The old executor returned the moment a response-phase module rejected.
    // With `respond` as a module that is a refusal nobody delivers — a hung
    // socket. The modules outside the refusing one must still get their pass.
    const log: string[] = [];
    const ctx: Context = { method: 'GET', path: '/p', headers: {}, ...lazyBody(async () => Buffer.alloc(0)) };
    const pipeline = new Pipeline('route', [
      recorder('deliver', 'js', log, { responds: true }),
      {
        name: 'audit', engine: 'js', hasResponsePhase: true,
        onRequest: () => next,
        onResponse: () => reject(451, 'response failed audit'),
      },
      { name: 'forward', engine: 'js', onRequest: () => respond(200, Buffer.from('ok')) },
    ]);

    const outcome = await pipeline.run(ctx);

    expect(outcome.kind).toBe('reject');
    expect(ctx.response?.status).toBe(451);
    expect(ctx.respondedBy).toBe('audit');
    expect(log).toContain('deliver:response');
  });
});
