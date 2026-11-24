import { bench, describe } from 'vitest';
import { matchRequest, resolveRoute } from '../src/router.js';
import { createPathFilter, createAuthPathPolicy } from '../src/paths.js';
import { createOriginPolicy } from '../src/origins.js';
import { defaultHooks } from '../src/hooks.js';
import type { IncomingMessage } from 'node:http';
import type { RouteHandler } from '../src/hooks.js';

/**
 * The per-request work the proxy does BEFORE it touches a backend.
 *
 * Measured because it is the only part the proxy controls: a backend call runs
 * in milliseconds, so anything here is worth optimising only if it is a
 * meaningful fraction of that. This benchmark exists to answer that question
 * with a number rather than an intuition.
 */

const request = (url: string, headers: Record<string, string> = {}) =>
  ({ url, headers: { host: 'messages.example.com', ...headers } }) as unknown as IncomingMessage;

// Shaped like the host application's real handler set: host matchers and a path prefix.
const HANDLERS: RouteHandler[] = [
  { shouldHandle: { host: /apm\.(\w+\.)?example\.com/ }, ...defaultHooks },
  { shouldHandle: { host: /metrics\.(\w+\.)?example\.com/ }, ...defaultHooks },
  { shouldHandle: { host: /messages(\w+.)?example\.com/ }, ...defaultHooks },
];

const pathFilter = createPathFilter({
  deny: ['/_proxy/message', '/internal/**'],
  allow: [],
});
const authPaths = createAuthPathPolicy({
  require: ['/v1/**'],
  public: ['/health', '/_proxy/client'],
});
const origins = createOriginPolicy({ allow: ['https://dev.example.com', 'https://*.example.com'] });

const PATHS = ['/v1/documents/42', '/health', '/_proxy/client.js', '/some/other/path'];
let i = 0;

describe('per-request pipeline steps', () => {
  bench('route match (3 handlers, host matchers)', async () => {
    const req = request(PATHS[i++ % PATHS.length]);
    for (const handler of HANDLERS) {
      if (await matchRequest(handler.shouldHandle, req)) break;
    }
  });

  bench('resolveRoute (+ HookMask)', () => {
    resolveRoute(HANDLERS[i++ % HANDLERS.length]);
  });

  bench('path filter (allow/deny)', () => {
    pathFilter.allows(PATHS[i++ % PATHS.length]);
  });

  bench('auth path policy', () => {
    authPaths.decide(PATHS[i++ % PATHS.length]);
  });

  bench('origin check', () => {
    origins.allows('https://dev.example.com');
  });
});
