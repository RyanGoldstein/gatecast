import { describe, it, expect, afterEach } from 'vitest';
import { lazyBody } from '../../src/hooks.js';
import { createRequire } from 'node:module';
import { parseRpcEnvelope, reserveSlot, releaseSlot, inFlightCount, RPC_DEFAULTS } from '../../src/rpc.js';
import { createConnection, removeConnection, getAllConnections, getConnection } from '../../src/connections.js';
import { defaultHooks } from '../../src/hooks.js';
import { nativeAvailable } from '../../src/native.js';
import type { ResolvedRoute } from '../../src/proxy.js';
import type { Context } from '../../src/hooks.js';

/**
 * RPC envelopes and the in-flight cap, TypeScript against Rust.
 *
 * The envelope check is the interesting differential: TypeScript uses
 * `JSON.parse`, and the Rust crate parses JSON by hand — it has no dependencies
 * at all, which is what lets it build and test on a machine with no Node and no
 * network. Agreement is therefore not free, and the disagreements would be
 * *messages answered on the wrong pipeline*: a pub-sub message also carries
 * `_ref`, so anything too permissive here silently steals traffic from it.
 *
 * The cap is a stability control rather than a correctness one — without it a
 * client opens one socket and queues unbounded work against a backend — so the
 * replay compares how many requests were REFUSED as well as who holds slots.
 */

interface NativeRpc {
  rpcEnvelopeRef(body: string): string | null;
  rpcReplay(script: string[], maxInFlight: number): string[];
}

function loadNative(): NativeRpc {
  const require = createRequire(import.meta.url);
  return require('@gatecast/native') as NativeRpc;
}

const route: ResolvedRoute = { ...defaultHooks, backend: 'default' };
const ctx: Context = {
  method: 'GET', path: '/', headers: {}, backend: 'default',
  ...lazyBody(async () => Buffer.alloc(0)),
};

afterEach(() => {
  for (const entry of getAllConnections()) removeConnection(entry.connectionId);
});

/** Bodies spanning valid envelopes and every way of not being one. */
const BODIES = [
  '{"_ref":"r1","request":{"method":"GET"}}',
  '{"request":{"method":"GET"},"_ref":"r1"}',
  '{"_ref":"r1","request":{}}',
  '{"_ref":"r1"}',
  '{"request":{}}',
  '{"_ref":"","request":{}}',
  '{"_ref":null,"request":{}}',
  '{"_ref":1,"request":{}}',
  '{"_ref":true,"request":{}}',
  '{"_ref":["r1"],"request":{}}',
  '{"_ref":{"a":1},"request":{}}',
  // An array IS an object in JavaScript — the case a naive `typeof` lets past.
  '{"_ref":"r1","request":[]}',
  '{"_ref":"r1","request":[1,2]}',
  '{"_ref":"r1","request":null}',
  '{"_ref":"r1","request":"string"}',
  '{"_ref":"r1","request":1}',
  '{"_ref":"r1","request":true}',
  // A pub-sub message: carries `_ref` but no `request`.
  '{"topic":"t","_ref":"r1","action":"subscribe"}',
  // Not JSON, or not a JSON object.
  'not json', '', '{', '[]', 'null', 'true', '42', '"string"',
  '[{"_ref":"r1","request":{}}]',
  '{"_ref":"r1","request":{}} trailing',
  '  {"_ref":"r1","request":{}}  ',
  // Escapes and unicode in the ref.
  '{"_ref":"a\\"b","request":{}}',
  '{"_ref":"a\\\\b","request":{}}',
  '{"_ref":"\\u00e9","request":{}}',
  '{"_ref":"a\\nb","request":{}}',
  // Nested and awkward but valid.
  '{"_ref":"r1","request":{"a":{"b":[1,2,{"c":null}]}}}',
  '{"_ref":"r1","request":{},"extra":"ignored"}',
] as const;

describe('RPC envelope recognition — TypeScript vs Rust', () => {
  const available = nativeAvailable();

  it.skipIf(!available)('agrees on every body', () => {
    const native = loadNative();
    const disagreements: string[] = [];

    for (const body of BODIES) {
      const js = parseRpcEnvelope(Buffer.from(body))?._ref ?? null;
      const rust = native.rpcEnvelopeRef(body);
      if (js !== rust) {
        disagreements.push(`${JSON.stringify(body)}: js=${JSON.stringify(js)} rust=${JSON.stringify(rust)}`);
      }
    }

    expect(disagreements, disagreements.join('\n')).toEqual([]);
  });

  it.skipIf(!available)('agrees over a randomised corpus', () => {
    // Deterministic: a differential test that fails only sometimes is one
    // nobody trusts, and a flake here reads as a protocol bug.
    const native = loadNative();
    let seed = 0x1234_5678;
    const next = () => {
      seed = (seed * 1_103_515_245 + 12_345) & 0x7fff_ffff;
      return seed;
    };
    const pick = <T>(items: readonly T[]): T => items[next() % items.length]!;

    const refs = ['"r1"', '""', 'null', '1', '[]', '{}', 'true'];
    const requests = ['{}', '[]', 'null', '"s"', '1', '{"a":1}', 'true'];
    const extras = ['', ',"topic":"t"', ',"extra":null'];

    const disagreements: string[] = [];
    for (let i = 0; i < 2000; i += 1) {
      const body = `{"_ref":${pick(refs)},"request":${pick(requests)}${pick(extras)}}`;
      const js = parseRpcEnvelope(Buffer.from(body))?._ref ?? null;
      const rust = native.rpcEnvelopeRef(body);
      if (js !== rust) disagreements.push(`${body}: js=${js} rust=${rust}`);
    }

    expect(disagreements.slice(0, 5), disagreements.join('\n')).toEqual([]);
  });

  it.skipIf(!available)('both refuse an ARRAY request', () => {
    // Agreement on refusal specifically — `typeof [] === 'object'`, so two
    // implementations that both accepted it would agree and both be wrong.
    const native = loadNative();
    const body = '{"_ref":"r1","request":[]}';
    expect(parseRpcEnvelope(Buffer.from(body))).toBeNull();
    expect(native.rpcEnvelopeRef(body)).toBeNull();
  });

  it.skipIf(!available)('both refuse a pub-sub message that merely carries _ref', () => {
    const native = loadNative();
    const body = '{"topic":"t","_ref":"r1","action":"subscribe"}';
    expect(parseRpcEnvelope(Buffer.from(body))).toBeNull();
    expect(native.rpcEnvelopeRef(body)).toBeNull();
  });
});

/** Reserve/release/close scripts covering the cap's edges. */
const SCRIPTS: Array<{ label: string; script: string[]; cap: number }> = [
  { label: 'under-cap', script: ['reserve:c1'], cap: 2 },
  { label: 'at-cap', script: ['reserve:c1', 'reserve:c1'], cap: 2 },
  { label: 'over-cap', script: ['reserve:c1', 'reserve:c1', 'reserve:c1'], cap: 2 },
  { label: 'release-frees', script: ['reserve:c1', 'release:c1', 'reserve:c1'], cap: 1 },
  { label: 'release-unheld', script: ['release:c1'], cap: 1 },
  { label: 'release-twice', script: ['reserve:c1', 'release:c1', 'release:c1'], cap: 1 },
  { label: 'per-connection', script: ['reserve:c1', 'reserve:c2'], cap: 1 },
  { label: 'close-frees-all', script: ['reserve:c1', 'reserve:c1', 'close:c1', 'reserve:c1'], cap: 2 },
  { label: 'zero-cap', script: ['reserve:c1'], cap: 0 },
  { label: 'interleaved', script: ['reserve:c1', 'reserve:c2', 'release:c1', 'reserve:c2', 'reserve:c1'], cap: 2 },
];

describe('in-flight cap — TypeScript vs Rust', () => {
  const available = nativeAvailable();

  /** Run a script through the TypeScript, mapping logical names to real ids. */
  function runJs(script: string[], cap: number): string[] {
    const limits = { ...RPC_DEFAULTS, maxInFlight: cap };
    const idByName = new Map<string, string>();
    const seen: string[] = [];
    let refused = 0;

    const idFor = (name: string): string => {
      let id = idByName.get(name);
      if (!id) {
        id = createConnection(route, ctx, () => {}, 'sse').connectionId;
        idByName.set(name, id);
        // Deduped: a name reappears after `close` + reconnect, and counting it
        // twice would report a harness artefact as a divergence. (It did.)
        if (!seen.includes(name)) seen.push(name);
      }
      return id;
    };

    for (const op of script) {
      const [kind, name] = op.split(':');
      const id = idFor(name!);
      const entry = getConnection(id);
      if (!entry) continue;
      if (kind === 'reserve') {
        if (!reserveSlot(entry, limits)) refused += 1;
      } else if (kind === 'release') {
        releaseSlot(entry);
      } else if (kind === 'close') {
        // Closing drops the connection, so a later `reserve` makes a new one —
        // which is exactly the reconnect case the counter must not outlive.
        removeConnection(id);
        idByName.delete(name!);
      }
    }

    const rows = seen.sort().map((name) => {
      const id = idByName.get(name);
      const entry = id ? getConnection(id) : undefined;
      return `${name}=${entry ? inFlightCount(entry) : 0}`;
    });
    rows.push(`refused=${refused}`);
    return rows;
  }

  it.skipIf(!available)('agrees on every script', () => {
    const native = loadNative();
    const disagreements: string[] = [];

    for (const { label, script, cap } of SCRIPTS) {
      const js = runJs(script, cap);
      for (const entry of getAllConnections()) removeConnection(entry.connectionId);
      const rust = native.rpcReplay(script, cap);
      if (JSON.stringify(js) !== JSON.stringify(rust)) {
        disagreements.push(`${label}: js=[${js}] rust=[${rust}]`);
      }
    }

    expect(disagreements, disagreements.join('\n')).toEqual([]);
  });

  it.skipIf(!available)('both refuse past the cap rather than queueing', () => {
    const native = loadNative();
    const rust = native.rpcReplay(['reserve:c1', 'reserve:c1', 'reserve:c1'], 2);
    expect(rust).toContain('refused=1');
    expect(rust).toContain('c1=2');
  });

  it.skipIf(!available)('both keep the cap per connection', () => {
    // A global budget would let one noisy client exhaust everyone's headroom.
    const native = loadNative();
    expect(native.rpcReplay(['reserve:c1', 'reserve:c2'], 1)).toContain('refused=0');
  });
});
