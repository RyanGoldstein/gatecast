/**
 * The origin allowlist, TypeScript (`src/origins.ts`) against Rust
 * (`gatecast_core::origins`): which pages may open a realtime connection. A
 * disagreement is one runtime admitting a cross-site page the other refuses.
 */
import { describe, expect, it } from 'vitest';
import { createRequire } from 'node:module';

import { createOriginPolicy } from '../../src/origins.js';
import { nativeAvailable } from '../../src/native.js';

interface NativeOrigins { originAllows(rules: string[], required: boolean, origin: string | null): boolean }
const native = (): NativeOrigins => createRequire(import.meta.url)('@gatecast/native') as NativeOrigins;

const RULE_SETS = [
  [], ['*'], ['https://app.example.com'], ['https://*.example.com'], ['https://*.example.com', 'http://localhost:*'],
  ['HTTPS://App.Example.com'], ['', ' https://a.test '], ['https://a.test/*'],
];
const ORIGINS = [
  undefined, '', 'https://app.example.com', 'HTTPS://APP.EXAMPLE.COM', 'https://dev.example.com', 'https://example.com',
  'https://example.com.evil.net', 'https://evilexample.com', 'http://localhost:3000', 'http://localhost',
  'https://a.test', 'null', 'https://a.test/x',
];

describe.runIf(nativeAvailable())('origin allowlist — TypeScript vs Rust', () => {
  it('⚠ agrees on every rule set × origin × required', () => {
    const disagreements: string[] = [];
    for (const rules of RULE_SETS) {
      for (const required of [false, true]) {
        const ts = createOriginPolicy({ allow: rules, required });
        for (const origin of ORIGINS) {
          const a = ts.allows(origin);
          const b = native().originAllows(rules, required, origin ?? null);
          if (a !== b) disagreements.push(`${JSON.stringify(rules)} required=${required} ${origin}: ts=${a} rust=${b}`);
        }
      }
    }
    expect(disagreements).toEqual([]);
  });
});
