/**
 * Collab's payload layer (`src/browser/collab-codec.ts`; docs/LEADERSHIP.md,
 * "Payloads"): compression only when it helps, self-describing, read by
 * every client whether or not it compresses; the app's codec outermost.
 */
import { describe, expect, it } from 'vitest';
import { CollabPayloads, COLLAB_CONTENT_TYPE, COLLAB_GZIP_CONTENT_TYPE, isCompressedState } from '../src/browser/collab-codec';

const text = (n: number) => new TextEncoder().encode('All work and no play makes Jack a dull boy. '.repeat(n));
const resolve = async <T>(v: T | Promise<T>) => v;

describe('collab payloads', () => {
  it('⚠ a compressing writer and a plain reader: updates by content type, states by their marker; small payloads stay as they are', async () => {
    const writer = new CollabPayloads({}, true);
    const reader = new CollabPayloads({}, false);
    expect(reader.active).toBe(false);
    const big = text(50);
    const up = await resolve(writer.outUpdate(big));
    expect(up.contentType).toBe(COLLAB_GZIP_CONTENT_TYPE);
    expect(up.bytes.length).toBeLessThan(big.length / 4);
    expect(await resolve(reader.inUpdate(up.bytes, up.contentType))).toEqual(big);
    const small = new Uint8Array([1, 2, 3]);
    expect(await resolve(writer.outUpdate(small))).toEqual({ bytes: small, contentType: COLLAB_CONTENT_TYPE });
    // 100 random bytes do not compress: sent as they are.
    const noise = new Uint8Array(100).map((_, i) => (i * 7919 + 13) % 251);
    expect((await resolve(writer.outUpdate(noise))).contentType).toBe(COLLAB_CONTENT_TYPE);

    const state = await resolve(writer.outState(big));
    expect(isCompressedState(state)).toBe(true);
    expect(await resolve(reader.inState(state))).toEqual(big);
    // A plain state reads as itself, synchronously.
    expect(reader.inState(big)).toEqual(big);
    expect(isCompressedState(big)).toBe(false);
  });

  it('⚠ the app codec is outermost: encode after compressing, decode before decompressing; each kind is told', async () => {
    const kinds: string[] = [];
    const codec = {
      encode: async (b: Uint8Array, kind: string) => { kinds.push('e:' + kind); return b.map((x) => x ^ 0xff); },
      decode: (b: Uint8Array, kind: string) => { kinds.push('d:' + kind); return b.map((x) => x ^ 0xff); },
    };
    const a = new CollabPayloads(codec, true);
    const b = new CollabPayloads(codec, false);
    const big = text(50);
    const up = await resolve(a.outUpdate(big));
    expect(up.contentType).toBe(COLLAB_GZIP_CONTENT_TYPE);
    expect(up.bytes[0]).not.toBe(0x1f);
    expect(await resolve(b.inUpdate(up.bytes, up.contentType))).toEqual(big);
    const st = await resolve(a.outState(big));
    expect(isCompressedState(st)).toBe(false);
    expect(await resolve(b.inState(st))).toEqual(big);
    expect(kinds).toEqual(['e:update', 'd:update', 'e:state', 'd:state']);
  });
});
