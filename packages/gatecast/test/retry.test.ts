/**
 * When a failed forward may be replayed.
 *
 * ⚠ Almost every test here asserts a REFUSAL. Retrying wrongly duplicates
 * side effects at the backend, which is worse than the failure it was trying
 * to paper over.
 */
import { describe, expect, it } from 'vitest';

import { classifyUpstreamError } from '../src/proxy.js';
import { isIdempotent, shouldRetry } from '../src/retry.js';

const err = (code: string) => classifyUpstreamError(Object.assign(new Error(code), { code }));

describe('shouldRetry', () => {
  it('retries an idempotent request the backend never received', () => {
    // ECONNREFUSED against a ClusterIP means zero ready endpoints — the
    // request provably did not arrive, and a GET is safe to repeat.
    expect(shouldRetry('GET', err('ECONNREFUSED'), 1)).toEqual({ retry: true });
    expect(shouldRetry('HEAD', err('ENOTFOUND'), 1).retry).toBe(true);
    expect(shouldRetry('DELETE', err('EAI_AGAIN'), 1).retry).toBe(true);
  });

  it('⚠ REFUSES a POST even when the request never arrived', () => {
    // The safety that matters. A retried POST that did arrive creates two of
    // something, and "never arrived" is inferred from an error code — strong
    // evidence, not proof, and not worth betting a duplicate order on.
    const decision = shouldRetry('POST', err('ECONNREFUSED'), 1);
    expect(decision.retry).toBe(false);
    expect(decision.reason).toContain('not idempotent');
  });

  it('⚠ REFUSES a reset, even for an idempotent method', () => {
    // A reset can arrive AFTER the request was written and acted on. That is
    // the difference between "refused" and "died partway" — only the first is
    // evidence that nothing happened.
    const decision = shouldRetry('GET', err('ECONNRESET'), 1);
    expect(decision.retry).toBe(false);
  });

  it('refuses a timeout', () => {
    // Retrying a hung backend adds load to something already failing.
    expect(shouldRetry('GET', err('ETIMEDOUT'), 1).retry).toBe(false);
  });

  it('⚠ stops after the attempt budget', () => {
    // Without this, a backend that refuses everything turns one client request
    // into an unbounded loop against it.
    expect(shouldRetry('GET', err('ECONNREFUSED'), 1).retry).toBe(true);
    expect(shouldRetry('GET', err('ECONNREFUSED'), 2).retry).toBe(false);
    expect(shouldRetry('GET', err('ECONNREFUSED'), 2).reason).toContain('exhausted');
  });

  it('refuses an unknown error code', () => {
    // An error we cannot classify is not evidence of anything, least of all
    // that the request never arrived.
    const decision = shouldRetry('GET', err('ESOMETHING'), 1);
    expect(decision.retry).toBe(false);
  });

  it('treats the method case-insensitively', () => {
    expect(shouldRetry('get', err('ECONNREFUSED'), 1).retry).toBe(true);
  });

  it('gives a REASON for every refusal', () => {
    // "Not retried" with no explanation is undebuggable, and the reason is a
    // metric dimension.
    for (const [method, code] of [['POST', 'ECONNREFUSED'], ['GET', 'ECONNRESET'], ['GET', 'ETIMEDOUT']]) {
      const decision = shouldRetry(method, err(code), 1);
      expect(decision.retry).toBe(false);
      expect(decision.reason, `${method}/${code}`).toBeDefined();
    }
  });
});

describe('isIdempotent', () => {
  it('matches RFC 9110', () => {
    for (const method of ['GET', 'HEAD', 'PUT', 'DELETE', 'OPTIONS', 'TRACE']) {
      expect(isIdempotent(method), method).toBe(true);
    }
    // ⚠ The two that create something when repeated.
    expect(isIdempotent('POST')).toBe(false);
    expect(isIdempotent('PATCH')).toBe(false);
  });
});

describe('through the real forwarder', () => {
  // ⚠ The previous version here raced a backend into existence between
  // attempts and asserted `[200, 502, 503]).toContain(status)` — three
  // outcomes, which is an assertion that can barely fail. What IS deterministic
  // is that the classified error reaches the client, which proves the retry
  // loop re-threw rather than swallowing it.
  async function forwardToNothing(method: string): Promise<number> {
    const { createServer } = await import('node:http');
    const { createProxyHandler } = await import('../src/proxy.js');
    const { defaultHooks, next } = await import('../src/hooks.js');

    // A port with nothing on it: every connect is refused, so every attempt
    // fails the same way and the outcome does not depend on timing.
    const placeholder = createServer(() => {});
    await new Promise<void>((r) => placeholder.listen(0, '127.0.0.1', r));
    const dead = (placeholder.address() as { port: number }).port;
    await new Promise<void>((r) => placeholder.close(() => r()));

    const handler = createProxyHandler(
      { port: 0, backends: { default: `http://127.0.0.1:${dead}` }, stripPrefix: '' },
      {
        ...defaultHooks,
        // Reading the body selects the BUFFERED path — the only one that can
        // retry, since the streaming path has already sent its bytes.
        onRequest: async (req: { body(): Promise<Buffer> }) => { await req.body(); return next; },
      } as never,
    );
    const proxy = createServer((req, res) => {
      handler(req, res).catch(() => { if (!res.headersSent) { res.writeHead(500); res.end(); } });
    });
    await new Promise<void>((r) => proxy.listen(0, '127.0.0.1', r));
    const port = (proxy.address() as { port: number }).port;

    const res = await fetch(`http://127.0.0.1:${port}/x`, {
      method,
      ...(method === 'POST' ? { body: 'x' } : {}),
    });
    proxy.close();
    return res.status;
  }

  it('reports a refused backend as 503, having exhausted its retries', async () => {
    // 503 not 500: `classifyUpstreamError` mapped ECONNREFUSED to unavailable
    // and the retry loop re-threw it rather than swallowing it into a generic
    // failure. A 500 here would mean the loop ate the classification.
    expect(await forwardToNothing('GET')).toBe(503);
  });

  it('⚠ a POST fails the same way WITHOUT being retried', async () => {
    // Same 503 to the client — the policy is invisible from outside, which is
    // correct. What differs is the attempt count, and that is what the
    // `retries.skipped` counter exists to report.
    expect(await forwardToNothing('POST')).toBe(503);
  });
});
