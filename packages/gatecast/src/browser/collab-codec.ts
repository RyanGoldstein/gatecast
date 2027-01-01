/**
 * Collab's payload layer (docs/LEADERSHIP.md, "Collaborative editing",
 * "Payloads"): what happens to an update's or a state's bytes between the
 * CRDT and the wire. Two optional steps, innermost first:
 *
 * 1. **gzip** (`compress: true`), only when it makes the bytes smaller. A
 *    compressed update goes with the content type
 *    `application/vnd.gatecast.collab+gzip`; a compressed state starts with
 *    the 4 bytes `00 47 43 5A` ("\0GCZ") and then the gzip stream (which
 *    itself starts `1F 8B`). Every client reads both forms, whether or not it
 *    compresses: a client without `compress` still reads a compressed topic.
 * 2. **The app's `encode` / `decode`** (end-to-end encryption, a custom
 *    codec), on the bytes as they go out and come in. Every client of a topic
 *    must use the same pair.
 *
 * Replay ids, `covers` and the term are outside the bytes, and unaffected.
 */

/** An update's content type on the topic. */
export const COLLAB_CONTENT_TYPE = 'application/vnd.gatecast.collab';
/** A gzip-compressed update's content type. */
export const COLLAB_GZIP_CONTENT_TYPE = 'application/vnd.gatecast.collab+gzip';

/** What a payload is: an update (a change), or a state (the whole document). */
export type CollabPayloadKind = 'update' | 'state';

/** The app's own transform of every update and state (both ways); the same for every client of a topic. */
export interface CollabCodec {
  /** Outgoing bytes (after compression, when on) to what goes on the wire. */
  encode?(bytes: Uint8Array, kind: CollabPayloadKind): Uint8Array | Promise<Uint8Array>;
  /** The wire's bytes back (before decompression). */
  decode?(bytes: Uint8Array, kind: CollabPayloadKind): Uint8Array | Promise<Uint8Array>;
}

/** The marker in front of a gzip-compressed state. */
const STATE_MAGIC = [0x00, 0x47, 0x43, 0x5a];
/** Smaller than this, gzip's own header outweighs what it saves. */
const COMPRESS_MIN_BYTES = 64;

type Maybe<T> = T | Promise<T>;

function then<T, U>(value: Maybe<T>, next: (value: T) => Maybe<U>): Maybe<U> {
  return value instanceof Promise ? value.then(next) : next(value);
}

/** Whether gzip is available here (`CompressionStream`). */
export function canCompress(): boolean {
  return typeof CompressionStream !== 'undefined' && typeof DecompressionStream !== 'undefined';
}

async function pipe(bytes: Uint8Array, transform: CompressionStream | DecompressionStream): Promise<Uint8Array> {
  const stream = new Blob([bytes as BlobPart]).stream().pipeThrough(transform as unknown as TransformStream<Uint8Array, Uint8Array>);
  return new Uint8Array(await new Response(stream).arrayBuffer());
}

/** gzip. */
export function gzip(bytes: Uint8Array): Promise<Uint8Array> {
  return pipe(bytes, new CompressionStream('gzip'));
}

/** gunzip. */
export function gunzip(bytes: Uint8Array): Promise<Uint8Array> {
  if (typeof DecompressionStream === 'undefined') return Promise.reject(new Error('collab: a compressed payload, and no DecompressionStream here'));
  return pipe(bytes, new DecompressionStream('gzip'));
}

/** Whether a state's bytes are the compressed form. */
export function isCompressedState(bytes: Uint8Array): boolean {
  return bytes.length > 6 && STATE_MAGIC.every((b, i) => bytes[i] === b) && bytes[4] === 0x1f && bytes[5] === 0x8b;
}

/** One collab's payload layer, as its options say. */
export class CollabPayloads {
  constructor(private readonly codec: CollabCodec, private readonly compress: boolean) {}

  /** Whether any step is on: without one, everything is synchronous and unchanged. */
  get active(): boolean {
    return this.compress || Boolean(this.codec.encode || this.codec.decode);
  }

  /** An outgoing update: its bytes and content type. */
  outUpdate(raw: Uint8Array): Maybe<{ bytes: Uint8Array; contentType: string }> {
    const packed: Maybe<{ bytes: Uint8Array; contentType: string }> = this.compress && raw.length >= COMPRESS_MIN_BYTES
      ? gzip(raw).then((z) => (z.length < raw.length ? { bytes: z, contentType: COLLAB_GZIP_CONTENT_TYPE } : { bytes: raw, contentType: COLLAB_CONTENT_TYPE }))
      : { bytes: raw, contentType: COLLAB_CONTENT_TYPE };
    return then(packed, (p) => (this.codec.encode ? then(this.codec.encode(p.bytes, 'update'), (bytes) => ({ bytes, contentType: p.contentType })) : p));
  }

  /** An incoming update, by its content type: the CRDT's bytes. */
  inUpdate(bytes: Uint8Array, contentType: string): Maybe<Uint8Array> {
    const decoded = this.codec.decode ? this.codec.decode(bytes, 'update') : bytes;
    return contentType === COLLAB_GZIP_CONTENT_TYPE ? then(decoded, gunzip) : decoded;
  }

  /** An outgoing state. */
  outState(raw: Uint8Array): Maybe<Uint8Array> {
    const packed: Maybe<Uint8Array> = this.compress && raw.length >= COMPRESS_MIN_BYTES
      ? gzip(raw).then((z) => {
        if (z.length + STATE_MAGIC.length >= raw.length) return raw;
        const out = new Uint8Array(STATE_MAGIC.length + z.length);
        out.set(STATE_MAGIC, 0);
        out.set(z, STATE_MAGIC.length);
        return out;
      })
      : raw;
    return then(packed, (p) => (this.codec.encode ? this.codec.encode(p, 'state') : p));
  }

  /** An incoming state: the CRDT's bytes. */
  inState(bytes: Uint8Array): Maybe<Uint8Array> {
    const decoded = this.codec.decode ? this.codec.decode(bytes, 'state') : bytes;
    return then(decoded, (d) => (isCompressedState(d) ? gunzip(d.subarray(STATE_MAGIC.length)) : d));
  }
}
