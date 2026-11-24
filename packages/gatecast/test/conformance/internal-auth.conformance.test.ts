/**
 * The `internal` auth method, TypeScript (`src/auth/plugins/internal.ts`)
 * against Rust (`gatecast_core::net::internal_principal`): who a caller is when it
 * is trusted by WHERE it came from. A disagreement is one runtime handing an
 * internal principal (and connectionless publish) to a caller the other
 * refuses, or naming a different user for it.
 */
import { describe, expect, it } from 'vitest';
import { createRequire } from 'node:module';
import type { IncomingMessage } from 'node:http';

import plugin, { type InternalAuthConfig } from '../../src/auth/plugins/internal.js';
import { parseRules } from '../../src/auth/net.js';
import type { AuthPluginContext } from '../../src/auth/types.js';
import { nativeAvailable } from '../../src/native.js';

interface NativeInternal {
  internalPrincipal(
    surface: string, trusted: boolean, remoteAddress: string | null, cidrs: string[],
    principalHeader: string | null, claimsHeader: string | null,
  ): string | null;
}
const native = (): NativeInternal => createRequire(import.meta.url)('@gatecast/native') as NativeInternal;

const SURFACES: [string, boolean][] = [['main', false], ['internal', true]];
const REMOTES = [undefined, '10.1.2.3', '::ffff:10.1.2.3', '127.0.0.1', '::1', '8.8.8.8', '192.168.1.9'];
const CIDRS = [undefined, '', 'private', '10.0.0.0/8', '8.8.8.0/24, 127.0.0.1/32', '*'];
const PRINCIPALS = [undefined, '', '  ', ' alice ', 'svc-backend'];
const CLAIMS = [undefined, '', '  ', '{"role":"svc"}', '[1]', 'not json', 'null', '"s"',
  '{"surface":"forged","matchedBy":"forged","onBehalfOf":"mallory"}'];

const silent = { debug: () => {}, info: () => {}, warn: () => {}, error: () => {} };

describe.runIf(nativeAvailable())('internal auth method — TypeScript vs Rust', () => {
  it('⚠ agrees on provenance, identity and claims for every combination', async () => {
    const disagreements: string[] = [];
    for (const [surface, trusted] of SURFACES) {
      for (const remoteAddress of REMOTES) {
        for (const cidrs of CIDRS) {
          for (const declared of PRINCIPALS) {
            for (const claims of CLAIMS) {
              const headers: Record<string, string> = {};
              if (declared !== undefined) headers['x-internal-principal'] = declared;
              if (claims !== undefined) headers['x-internal-claims'] = claims;
              const ctx = {
                config: { cidrs } as InternalAuthConfig,
                log: silent,
                connection: { surface, trusted, remoteAddress, encrypted: false, kind: 'http' },
              } as unknown as AuthPluginContext<InternalAuthConfig>;
              const ts = await plugin.authenticate({ headers } as unknown as IncomingMessage, ctx);
              const raw = native().internalPrincipal(
                surface, trusted, remoteAddress ?? null, parseRules(cidrs), declared ?? null, claims ?? null,
              );
              const rust = raw === null ? null : JSON.parse(raw) as unknown;
              const expected = ts === null ? null : JSON.parse(JSON.stringify(ts)) as unknown;
              try {
                expect(rust).toEqual(expected);
              } catch {
                disagreements.push(`${surface} ${remoteAddress} cidrs=${cidrs} p=${JSON.stringify(declared)} c=${claims}: ts=${JSON.stringify(expected)} rust=${raw}`);
              }
            }
          }
        }
      }
    }
    expect(disagreements.slice(0, 5)).toEqual([]);
  });
});
