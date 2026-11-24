/**
 * The module contract, where it has to agree across the boundary.
 *
 * The behavioural agreement is asserted by MIRRORED tests — every case in
 * `test/module.test.ts` has a twin in `gatecast-proxy/tests/module.rs` under the
 * same name. What mirrored tests cannot check is a literal both halves emit:
 * a refused request's body has to be byte-identical whichever runtime refused
 * it, or a caller can tell which engine a route runs on from a 403.
 */
import { readFileSync } from 'node:fs';
import { rustSource, rustSourcesPresent } from '../support/rust-sources.js';
import { describe, expect, it } from 'vitest';

import { type Context, Pipeline, lazyBody, reject } from '../../src/module.js';

describe('the module contract — TypeScript vs Rust', () => {
  it.skipIf(!rustSourcesPresent)('⚠ refuses with the SAME body', async () => {
    const rust = readFileSync(
      rustSource('crates/gatecast-proxy/src/module.rs'),
      'utf8',
    );
    const match = rust.match(/pub const REJECT_BODY: &\[u8\] = b"((?:[^"\\]|\\.)*)";/);
    expect(match, 'REJECT_BODY not found in module.rs').not.toBeNull();
    const rustBody = match![1].replace(/\\"/g, '"');

    const ctx: Context = { method: 'GET', path: '/p', headers: {}, ...lazyBody(async () => Buffer.alloc(0)) };
    await new Pipeline('route', [
      { name: 'guard', engine: 'js', onRequest: () => reject(403, 'rule') },
    ]).run(ctx);

    expect(ctx.response?.body?.toString()).toBe(rustBody);
  });
});
