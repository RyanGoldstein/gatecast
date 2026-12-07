import type { ConnectionEntry } from './connections.js';

/**
 * Request/response over a persistent connection.
 *
 * The proxy has always been able to forward a client message to a backend and
 * push the reply back down the same socket. What it could not do is tell the
 * client *which* reply belonged to which message: the response was pushed as a
 * bare body with nothing identifying it. One request in flight at a time worked;
 * two did not, and the client had no way to know it had them confused.
 *
 * This adds the missing half — a correlation id the client chooses and the proxy
 * echoes — plus the two things a request/response channel needs in order to be
 * safe: a per-connection concurrency cap and a timeout. Without them a client can
 * open one socket and queue unbounded work against the backend, which the bare
 * form allowed.
 *
 * The envelope is deliberately shaped like the pub-sub one, which already uses
 * `_ref` for exactly this purpose.
 *
 * Client → proxy:
 *   { "_ref": "a1", "request": { "method": "GET", "path": "/v1/docs/42" } }
 *
 * Proxy → client:
 *   { "_ref": "a1", "response": { "status": 200, "headers": {…}, "body": {…} } }
 *   { "_ref": "a1", "error":    { "status": 504, "message": "…" } }
 *
 * A message WITHOUT `_ref` + `request` keeps the old behaviour untouched, so
 * existing clients are unaffected.
 */

export interface RpcRequest {
  /** Default: POST — what the bare form has always used. */
  method?: string;
  /** Default: the path the connection was opened on. */
  path?: string;
  headers?: Record<string, string>;
  /** Object or string. Objects are JSON-encoded; strings are sent as-is. */
  body?: unknown;
  /** The body as bytes, base64 — sent untouched; takes the place of `body`. */
  bodyBase64?: string;
  /** Named backend, resolved exactly as a route's `backend` is. */
  backend?: string;
}

export interface RpcEnvelope {
  _ref: string;
  request: RpcRequest;
}

export interface RpcLimits {
  /** Maximum requests in flight on ONE connection. Default 32. */
  maxInFlight: number;
  /** Milliseconds before a forwarded request is abandoned. Default 30000. */
  timeoutMs: number;
}

export const RPC_DEFAULTS: RpcLimits = { maxInFlight: 32, timeoutMs: 30_000 };

/** Resolve limits from options, then the environment, then the defaults. */
export function resolveRpcLimits(options?: Partial<RpcLimits>): RpcLimits {
  return {
    maxInFlight:
      options?.maxInFlight ?? RPC_DEFAULTS.maxInFlight,
    timeoutMs: options?.timeoutMs ?? RPC_DEFAULTS.timeoutMs,
  };
}

/**
 * Recognise an RPC envelope.
 *
 * Requires BOTH a string `_ref` and an object `request`. A pub-sub message also
 * carries `_ref`, so keying on that alone would capture messages that belong to
 * a different pipeline — and pub-sub is checked first anyway, which makes the
 * narrow test a second line of defence rather than the only one.
 */
export function parseRpcEnvelope(body: Buffer): RpcEnvelope | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(body.toString());
  } catch {
    return null;
  }
  if (typeof parsed !== 'object' || parsed === null) return null;

  const candidate = parsed as Record<string, unknown>;
  if (typeof candidate._ref !== 'string' || candidate._ref === '') return null;
  if (typeof candidate.request !== 'object' || candidate.request === null) return null;
  if (Array.isArray(candidate.request)) return null;

  return { _ref: candidate._ref, request: candidate.request as RpcRequest };
}

/** Encode an RPC request body for forwarding. */
export function encodeRpcBody(body: unknown): Buffer {
  if (body === undefined || body === null) return Buffer.alloc(0);
  if (Buffer.isBuffer(body)) return body;
  if (typeof body === 'string') return Buffer.from(body);
  return Buffer.from(JSON.stringify(body));
}

/**
 * Build the success frame.
 *
 * A JSON body is embedded as a value rather than a string, so the client reads
 * `msg.response.body.id` instead of parsing twice. Anything else is base64'd
 * under an explicit content type, matching `formatResponseForPush`.
 */
export function rpcResponseFrame(
  ref: string,
  status: number,
  headers: Record<string, unknown>,
  body: Buffer,
): string {
  const contentType = typeof headers['content-type'] === 'string' ? headers['content-type'] : '';
  let payload: unknown;
  if (contentType.includes('application/json')) {
    try {
      payload = body.length > 0 ? JSON.parse(body.toString()) : null;
    } catch {
      // A backend that declares JSON and sends something else is a backend bug,
      // but losing the body would make it invisible. Pass the text through.
      payload = body.toString();
    }
  } else if (contentType.startsWith('text/') || contentType === '') {
    payload = body.toString();
  } else {
    payload = { contentType, data: body.toString('base64') };
  }
  return JSON.stringify({ _ref: ref, response: { status, headers, body: payload } });
}

/** Build the failure frame. */
export function rpcErrorFrame(ref: string, status: number, message: string): string {
  return JSON.stringify({ _ref: ref, error: { status, message } });
}

// ── Per-connection concurrency ────────────────────────────────────────

const inFlight = new WeakMap<ConnectionEntry, number>();

/**
 * Reserve a slot, or return false when the connection is already at its cap.
 *
 * Keyed on the connection object via a WeakMap rather than stored on it, so a
 * closed connection's counter is collected with it and nothing has to remember
 * to clean up.
 */
export function reserveSlot(entry: ConnectionEntry, limits: RpcLimits): boolean {
  const current = inFlight.get(entry) ?? 0;
  if (current >= limits.maxInFlight) return false;
  inFlight.set(entry, current + 1);
  return true;
}

export function releaseSlot(entry: ConnectionEntry): void {
  const current = inFlight.get(entry) ?? 0;
  if (current <= 1) inFlight.delete(entry);
  else inFlight.set(entry, current - 1);
}

/** How many requests are in flight on this connection. Exposed for tests. */
export function inFlightCount(entry: ConnectionEntry): number {
  return inFlight.get(entry) ?? 0;
}
