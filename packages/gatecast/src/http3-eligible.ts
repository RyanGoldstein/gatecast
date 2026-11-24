/**
 * Whether a request may be forwarded over HTTP/3.
 *
 * # ⚠ Why this exists — a correctness bug, not a tuning knob
 *
 * The HTTP/3 client is UNARY: it sends a whole request body, waits for a whole
 * response body, and hands both over as buffers. The HTTP/1.1 forwarder PIPES —
 * bytes flow through without being collected.
 *
 * For an ordinary REST call those are equivalent. For a stream they are not, and
 * the failure is silent in the worst way:
 *
 *  - A backend returning **Server-Sent Events** never finishes its response. The
 *    client waits for a body that is not coming, and the request dies on the
 *    request timeout instead of delivering events. The endpoint does not
 *    degrade — it stops working.
 *  - A **large upload** that would have been piped is held in memory on both
 *    sides of the boundary instead.
 *
 * Discovery is per BACKEND, so a backend serving both unary and streaming
 * endpoints would have its streaming ones broken by an upgrade earned by the
 * others. That is why eligibility is decided per REQUEST.
 *
 * # ⚠ Conservative by construction
 *
 * Every check answers "might this stream?" not "does it stream?". A false
 * negative costs a request the HTTP/3 path it could have used — invisible, and
 * the HTTP/1.1 path is what runs today anyway. A false positive breaks an
 * endpoint. The two are not close, so the doubt goes one way.
 */

import type { IncomingMessage } from 'node:http';

/**
 * Largest request body worth buffering to cross the boundary.
 *
 * ⚠ A limit on MEMORY, not a performance tuning value. The body is held whole
 * on the JavaScript side and copied to Rust, so two copies exist at once; a
 * concurrent burst of uploads at this size is what a pod's memory limit has to
 * absorb. 1 MiB covers API payloads and excludes file uploads, which is the
 * line that matters.
 */
export const MAX_HTTP3_BODY_BYTES = 1024 * 1024;

/**
 * Why this request must not be upgraded, or `undefined` if it may be.
 *
 * Returns a REASON rather than a boolean so the decision is loggable: "not
 * upgraded" with no explanation is the kind of thing nobody can debug at 3am.
 */
export function http3Ineligible(
  req: IncomingMessage,
  route: { messaging?: boolean } | undefined,
): string | undefined {
  // A realtime route holds a long-lived connection by definition.
  if (route?.messaging === true) return 'realtime route';

  // ⚠ The SSE case, and the one that motivated this file. A client asking for
  // an event stream is asking for a response that never ends.
  const accept = headerAll(req.headers.accept);
  if (accept !== undefined && accept.toLowerCase().includes('text/event-stream')) {
    return 'client asked for an event stream';
  }

  // An upgrade (WebSocket and friends) is not a request/response exchange at
  // all. These are normally handled before forwarding, so this is a backstop.
  if (headerAll(req.headers.upgrade) !== undefined) return 'connection upgrade';

  // ⚠ Chunked means the length is UNKNOWN, which means it can be anything. It
  // is also how a client streams an upload, so buffering it defeats the point
  // and risks the memory the limit below exists to bound.
  const encoding = headerAll(req.headers['transfer-encoding']);
  if (encoding !== undefined && encoding.toLowerCase().includes('chunked')) {
    return 'chunked request body';
  }

  const lengthHeader = req.headers['content-length'];
  // ⚠ A REPEATED Content-Length is refused outright, not resolved.
  //
  // Two lengths for one body is a request-smuggling signature: the point is
  // that two parties disagree about where the body ends, and any rule for
  // picking one — first, last, largest — is a rule an attacker can aim at. The
  // HTTP/1.1 path hands the request to Node, which applies its own framing
  // rules; what must not happen is this code silently choosing a length and
  // then buffering a body by it.
  if (Array.isArray(lengthHeader) && lengthHeader.length > 1) {
    return 'repeated content-length';
  }
  const declared = Array.isArray(lengthHeader) ? lengthHeader[0] : lengthHeader;
  if (declared !== undefined) {
    // ⚠ Trimmed and checked for emptiness BEFORE `Number`, because
    // `Number('')` is 0 — so an empty `Content-Length:` would read as a
    // zero-length body and sail through as eligible. The same coercion once
    // made the CIDR `10.0.0.0/` match every address in this codebase; it is
    // worth the two lines every time.
    const text = declared.trim();
    if (text.length === 0) return 'empty content-length';
    const length = Number(text);
    // ⚠ A malformed Content-Length is refused rather than ignored. Reading it
    // as "no length" would send exactly the request whose size we could not
    // establish down the path that must buffer it.
    if (!Number.isFinite(length) || length < 0) return 'unreadable content-length';
    if (length > MAX_HTTP3_BODY_BYTES) return `body of ${length} bytes exceeds the buffer limit`;
  }

  return undefined;
}

/**
 * Every value of a possibly-repeated header, joined.
 *
 * ⚠ JOINED rather than first-wins, and the difference is not cosmetic. These
 * are all "does this request mention X?" checks, and a repeated header means
 * the values are a SET — so `Accept: application/json` followed by
 * `Accept: text/event-stream` is a request for an event stream, and reading
 * only the first would upgrade it and break it. Taking the union is the
 * conservative reading, which is the one this file wants everywhere.
 *
 * `Content-Length` is deliberately NOT read through here: it is a quantity, not
 * a set, and a repeated one is refused above.
 */
function headerAll(value: string | string[] | undefined): string | undefined {
  if (value === undefined) return undefined;
  return Array.isArray(value) ? value.join(',') : value;
}
