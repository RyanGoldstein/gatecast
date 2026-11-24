/**
 * Runtime reconfiguration, TypeScript (`reconfigure`) against Rust
 * (`gatecast_core::reconfigure`): the same request sequence, the same applied list,
 * overrides and refusals. An operator at 3am must get the same answer from
 * either engine — especially the refusals, which are what stop a typo from
 * silently doing nothing.
 */
import { describe, expect, it } from 'vitest';
import { createRequire } from 'node:module';

import { Overrides, reconfigure, type ReconfigureRequest } from '../../src/reconfigure.js';
import { nativeAvailable } from '../../src/native.js';

interface NativeReconfigure { reconfigureReplay(requests: string, known: string[]): string }
const native = (): NativeReconfigure => createRequire(import.meta.url)('@gatecast/native') as NativeReconfigure;

const KNOWN = ['api', 'apm', 'metrics'];
const STEPS: unknown[] = [
  {}, { http3OptOut: ['api'] }, { http3OptOut: ['apm', 'api'] }, { http3Allow: ['api'] },
  { http3OptOut: ['nope'] }, { http3OptOut: ['api'], http3Allow: ['typo'] }, { http3OptOut: 'api' },
  { http3Allow: [1] }, null, [], 5, { other: true }, { http3OptOut: ['metrics'], http3Allow: ['metrics'] },
];

describe.runIf(nativeAvailable())('reconfigure — TypeScript vs Rust', () => {
  it('⚠ the same result for every step of one session, refusals included', () => {
    const overrides = new Overrides();
    const target = { knownBackends: KNOWN, upstreamAltSvc: undefined };
    const ts = STEPS.map((step) => {
      const r = reconfigure(step as ReconfigureRequest, target, overrides);
      return 'error' in r ? { error: r.error } : { ok: r };
    });
    const rust = JSON.parse(native().reconfigureReplay(JSON.stringify(STEPS), KNOWN)) as unknown;
    expect(rust).toEqual(JSON.parse(JSON.stringify(ts)));
  });
});
