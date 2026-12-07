/**
 * The `gatecast.binary.v1` frame codec against the shared corpus
 * (`fixtures/binary-frames.json`), which Rust's
 * `crates/gatecast-core/tests/binary_frames.rs` runs too: every `expect`
 * byte for byte. `BINARY_GOLDEN=write` rewrites the expectations from this
 * implementation — for a reviewed change.
 */
import { describe, expect, it } from 'vitest';
import { readFileSync, writeFileSync } from 'node:fs';
import { binaryToMessage, decodeBinaryFrame, encodeBinaryFrame, messageToBinary } from '../src/browser/protocols.js';

const FILE = new URL('./fixtures/binary-frames.json', import.meta.url);
interface Case { fn: string; args: unknown[]; expect?: unknown }
const corpus = JSON.parse(readFileSync(FILE, 'utf8')) as { about: string; cases: Case[] };
const hex = (bytes: Uint8Array) => Buffer.from(bytes).toString('hex');
const bytes = (text: string) => new Uint8Array(Buffer.from(text, 'hex'));

function run(c: Case): unknown {
  const a = c.args as never[];
  switch (c.fn) {
    case 'encode': return hex(encodeBinaryFrame(a[0], bytes(a[1])));
    case 'decode': {
      const d = decodeBinaryFrame(bytes(a[0]));
      return 'error' in d ? { error: d.error } : { header: d.header, payload: hex(d.payload) };
    }
    case 'toMessage':
      try { return { message: binaryToMessage(a[0], bytes(a[1])) }; } catch (err) { return { error: (err as Error).message }; }
    case 'toBinary': return hex(messageToBinary(a[0]));
    default: throw new Error(`unknown fn ${c.fn}`);
  }
}

if (process.env.BINARY_GOLDEN === 'write') {
  for (const c of corpus.cases) c.expect = run(c);
  writeFileSync(FILE, JSON.stringify(corpus, null, 1) + '\n');
}

describe('gatecast.binary.v1 frames — the shared corpus', () => {
  it.each(corpus.cases.map((c, i) => [`${i} ${c.fn}`, c] as const))('%s', (_name, c) => {
    expect(c.expect, 'no expectation recorded (BINARY_GOLDEN=write)').toBeDefined();
    expect(run(c)).toEqual(c.expect);
  });
});
