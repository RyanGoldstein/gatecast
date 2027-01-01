/**
 * The `forward` stage running NATIVELY under a JavaScript listener.
 *
 * ⚠ This is the crossing the chunk bridge was built for. Everything the
 * TypeScript stages decided — method, path, headers, the chosen backend by
 * name, the verified principal — crosses as DATA; the bytes cross as chunks,
 * with backpressure in both directions:
 *
 * ```text
 *   req ──for await──▶ sink.write() ──mpsc(8)──▶ Rust body ──▶ backend
 *   res ◀──Readable── source.next() ◀──mpsc(8)── Rust pump ◀── backend
 * ```
 *
 * `await sink.write(chunk)` IS the backpressure: the promise resolves only
 * when Rust has accepted the chunk, so a slow backend slows the Node reader
 * exactly as `req.pipe(upstream)` would. On the way back, Node PULLS: the
 * Readable asks for the next chunk only when its consumer wants one, and the
 * Rust pump blocks until it does. Nothing is held whole on either side.
 *
 * ⚠ The two runtimes' forwarders must agree, and are held to it by
 * `test/native-forwarder.test.ts`, which runs the same requests through both
 * and compares what the backend saw and what the client got.
 */

import type { IncomingMessage } from 'node:http';
import { Readable } from 'node:stream';
import type { HttpHeaders } from './http.js';
import type { Attributes } from '@opentelemetry/api';
import type { Context } from './module.js';
import { getInstruments } from './telemetry.js';
import type { NativeChunkSink, NativeForwarder, NativeHeaderPair } from './native.js';

/** What the pipeline hands the native forwarder. */
export interface NativeForwardRequest {
  method: string;
  path: string;
  headers: HttpHeaders;
  /** The backend by configured NAME — discovery is keyed by it. */
  backend: string;
  principal?: Context['principal'];
  /** A buffered body (a hook read or replaced it) or the request to stream. */
  body: Buffer | IncomingMessage;
}

/** Node's header map, as pairs — a repeated header becomes repeated pairs. */
export function toHeaderPairs(headers: HttpHeaders): NativeHeaderPair[] {
  const pairs: NativeHeaderPair[] = [];
  for (const [name, value] of Object.entries(headers)) {
    if (value === undefined) continue;
    if (Array.isArray(value)) {
      for (const each of value) pairs.push({ name, value: each });
    } else {
      pairs.push({ name, value: String(value) });
    }
  }
  return pairs;
}

/** Pairs back into Node's map — a repeated header becomes an array. */
export function fromHeaderPairs(pairs: readonly NativeHeaderPair[]): HttpHeaders {
  const headers: HttpHeaders = {};
  for (const { name, value } of pairs) {
    const existing = headers[name];
    if (existing === undefined) headers[name] = value;
    else if (Array.isArray(existing)) existing.push(value);
    else headers[name] = [existing, value];
  }
  return headers;
}

/**
 * The declared request length, when the client sent one and nothing changed
 * the body. A buffered body reports its own length instead.
 */
function declaredLength(headers: HttpHeaders, body: Buffer | IncomingMessage): number | undefined {
  if (Buffer.isBuffer(body)) return body.length;
  const raw = headers['content-length'];
  const text = Array.isArray(raw) ? raw[0] : raw;
  if (text === undefined || text === '') {
    // ⚠ No length and no chunked encoding means NO BODY — a plain GET. Said
    // explicitly as zero, so the Rust side does not treat "unknown" as
    // "streaming" and send the backend a chunked request with nothing in it.
    return headers['transfer-encoding'] === undefined ? 0 : undefined;
  }
  const parsed = Number(text);
  return Number.isSafeInteger(parsed) && parsed >= 0 ? parsed : undefined;
}

/**
 * Forward one request natively and return the response the way `forward`
 * puts it in the context: a head plus a body STREAM.
 *
 * Throws when no backend answered (the forwarder task failed) — the caller
 * classifies that exactly as it classifies a Node socket error. A backend
 * that answered badly, or a refusal the Rust forwarder produced (a classified
 * 503 with `Retry-After`), comes back as an ordinary response.
 */
export async function forwardNatively(
  forwarder: NativeForwarder,
  request: NativeForwardRequest,
  /**
   * The crossing's `proxy.pipeline.crossing.duration` attributes, built when
   * the route was compiled. Given, the marshal (the request into the addon's
   * shape, up to the call returning) and the unmarshal (the response head
   * back) are timed apart from the backend's own time, which is the module's.
   */
  crossing?: { marshal: Attributes; unmarshal: Attributes },
): Promise<NonNullable<Context['response']>> {
  const marshalStarted = crossing === undefined ? 0 : performance.now();
  const headers = { ...request.headers };
  const contentLength = declaredLength(headers, request.body);
  // A buffered body has a known length; the inbound framing — a stale
  // Content-Length, or chunked encoding — would describe bytes that are not
  // being sent. Same rule as the JavaScript buffered path.
  if (Buffer.isBuffer(request.body)) {
    headers['content-length'] = String(request.body.length);
    delete headers['transfer-encoding'];
  }

  const buffered = Buffer.isBuffer(request.body) ? request.body : undefined;
  const call = forwarder.forward({
    method: request.method,
    path: request.path,
    headers: toHeaderPairs(headers),
    backend: request.backend,
    principalId: request.principal?.id,
    principalClaims: request.principal ? JSON.stringify(request.principal.claims ?? {}) : undefined,
    contentLength,
    // ⚠ A buffered body travels IN THE HEAD, not over the pipe: Rust can then
    // replay it, which is what makes the native retry loop possible — the
    // same buffered-only rule as the JavaScript forwarder. A stream still goes
    // chunk by chunk below.
    body: buffered,
  });

  if (buffered === undefined) {
    // ⚠ Pumped CONCURRENTLY with awaiting the head. A backend may answer
    // before it has read the whole body — a 413, an auth failure — and a pump
    // awaited first would deadlock: Rust stops accepting chunks once the
    // response is in, and Node would be waiting on a write that never
    // resolves. The pump's own failure is already reflected upstream — an
    // abort fails the request, and the response says so — so it is not
    // re-raised here. Handled BEFORE the await, or a client hanging up
    // mid-upload is an unhandled rejection for as long as the head takes.
    void pumpBody(call.sink(), request.body as IncomingMessage).catch(() => undefined);
  }
  if (crossing !== undefined) getInstruments().crossingDuration.record(performance.now() - marshalStarted, crossing.marshal);
  const head = await call.response();

  const unmarshalStarted = crossing === undefined ? 0 : performance.now();
  const response = {
    status: head.status,
    headers: fromHeaderPairs(head.headers),
    bodyStream: readableFrom(call.body()),
  };
  if (crossing !== undefined) getInstruments().crossingDuration.record(performance.now() - unmarshalStarted, crossing.unmarshal);
  return response;
}

/** Push the request stream into the pipe, chunk by chunk, awaiting each. */
async function pumpBody(sink: NativeChunkSink, body: IncomingMessage): Promise<void> {
  try {
    for await (const chunk of body) {
      await sink.write(chunk as Buffer);
    }
    sink.finish();
  } catch (err) {
    // ⚠ ABORT, not finish. The client hung up mid-upload (or Rust closed the
    // pipe). A finished pipe is a COMPLETE body as far as the backend is
    // concerned, and it would commit the truncated payload.
    sink.abort();
    throw err;
  }
}

/** A Readable that PULLS chunks from Rust one at a time. */
function readableFrom(source: { next(): Promise<Buffer | null> }): Readable {
  let pulling = false;
  return new Readable({
    read() {
      // `read()` may be called again before the previous pull resolves; one
      // pull in flight at a time keeps the chunks in order.
      if (pulling) return;
      pulling = true;
      source.next().then(
        (chunk) => {
          pulling = false;
          this.push(chunk);
        },
        (err: unknown) => {
          pulling = false;
          this.destroy(err instanceof Error ? err : new Error(String(err)));
        },
      );
    },
  });
}
