/**
 * `logUpstream` on a route: one log line for each backend answer with a chosen
 * status, carrying what the backend sent back — for a backend that refuses
 * requests without logging why. ⇄ Rust `gatecast_core::upstream_log`; both are
 * held to `test/fixtures/upstream-log.json`.
 *
 * What a line carries: the time, the route, the method and path (no query: a
 * query can carry credentials), the status, which backend answered (and the
 * address of the connection, behind a Service name), the request's
 * `content-type`, `content-encoding` and `content-length` (no other request
 * header, never its body), the response headers except `set-cookie`, the first
 * `bodyBytes` of the response body and its whole length. The body still streams
 * to the client untouched: the first bytes are copied as they pass.
 */
import { Transform, type Readable } from 'node:stream';

/** Statuses to log: exact (`500`) or a class (`'5xx'`). */
export type UpstreamStatus = number | '1xx' | '2xx' | '3xx' | '4xx' | '5xx';

export interface UpstreamLogOption {
  /** Default `['5xx']`. */
  statuses?: readonly UpstreamStatus[];
  /** How much of the response body to log, 0–65536. Default 1024. */
  bodyBytes?: number;
}

/** `true` is `{}`: every 5xx, the first 1024 bytes of its body. */
export type UpstreamLogSetting = true | UpstreamLogOption;

export interface UpstreamLog {
  logs(status: number): boolean;
  bodyBytes: number;
}

export const DEFAULT_UPSTREAM_LOG_BODY_BYTES = 1024;
export const MAX_UPSTREAM_LOG_BODY_BYTES = 65_536;

/** Check and compile the option; throws naming what is wrong. */
export function compileUpstreamLog(option: unknown): UpstreamLog {
  const given: Record<string, unknown> = option === true ? {} : (option !== null && typeof option === 'object' && !Array.isArray(option) ? option as Record<string, unknown> : (() => { throw new Error('logUpstream: true or { statuses, bodyBytes }'); })());
  for (const key of Object.keys(given)) {
    if (key !== 'statuses' && key !== 'bodyBytes') throw new Error(`logUpstream: unknown field ${JSON.stringify(key)}`);
  }
  const rawStatuses = given.statuses ?? ['5xx'];
  if (!Array.isArray(rawStatuses) || rawStatuses.length === 0) throw new Error('logUpstream.statuses: a non-empty list');
  const exact = new Set<number>();
  const classes = new Set<number>();
  for (const status of rawStatuses) {
    if (typeof status === 'number' && Number.isInteger(status) && status >= 100 && status <= 599) exact.add(status);
    else if (typeof status === 'string' && /^[1-5]xx$/.test(status)) classes.add(Number(status[0]));
    else throw new Error(`logUpstream.statuses: ${JSON.stringify(status)} is neither a status (100–599) nor a class ("1xx"–"5xx")`);
  }
  const bodyBytes = given.bodyBytes ?? DEFAULT_UPSTREAM_LOG_BODY_BYTES;
  if (typeof bodyBytes !== 'number' || !Number.isInteger(bodyBytes) || bodyBytes < 0 || bodyBytes > MAX_UPSTREAM_LOG_BODY_BYTES) {
    throw new Error(`logUpstream.bodyBytes: an integer from 0 to ${MAX_UPSTREAM_LOG_BODY_BYTES}`);
  }
  return { logs: (status) => exact.has(status) || classes.has(Math.floor(status / 100)), bodyBytes };
}

/** What one logged answer is made of. */
export interface UpstreamCapture {
  prefix: string;
  /** Milliseconds since the epoch. */
  at: number;
  route: string;
  method: string;
  /** Path and query, as sent; the query is left out of the line. */
  path: string;
  status: number;
  /** `upstreamOf`'s answer: the backend's host, and the connection's address when it differs. */
  upstream: string | undefined;
  requestHeaders: Readonly<Record<string, string | readonly string[] | undefined>>;
  responseHeaders: Readonly<Record<string, string | readonly string[] | undefined>>;
  /** The first bytes of the body. */
  body: Uint8Array;
  /** The body's whole length, as it passed. */
  bodyLength: number;
}

const REQUEST_HEADERS = ['content-type', 'content-encoding', 'content-length'] as const;

function jsonObject(pairs: readonly (readonly [string, string])[]): string {
  return `{${pairs.map(([k, v]) => `${JSON.stringify(k)}:${JSON.stringify(v)}`).join(',')}}`;
}

function headerValue(value: string | readonly string[] | undefined): string | undefined {
  return value === undefined ? undefined : typeof value === 'string' ? value : value.join(', ');
}

/** The line. ⇄ Rust `gatecast_core::upstream_log::line`. */
export function upstreamLogLine(c: UpstreamCapture): string {
  const at = c.path.indexOf('?');
  const path = at < 0 ? c.path : c.path.slice(0, at);
  const lower = (headers: UpstreamCapture['requestHeaders']) => {
    const out = new Map<string, string>();
    for (const [name, value] of Object.entries(headers)) {
      const text = headerValue(value);
      if (text !== undefined) out.set(name.toLowerCase(), out.has(name.toLowerCase()) ? `${out.get(name.toLowerCase())}, ${text}` : text);
    }
    return out;
  };
  const request = lower(c.requestHeaders);
  const requestPairs = REQUEST_HEADERS.flatMap((name) => request.has(name) ? [[name, request.get(name)!] as const] : []);
  const responsePairs = [...lower(c.responseHeaders)].filter(([name]) => name !== 'set-cookie').sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
  const body = Buffer.from(c.body.buffer, c.body.byteOffset, c.body.byteLength).toString('utf8');
  return `${c.prefix}: upstream answered ${c.status} at=${new Date(c.at).toISOString()} route=${c.route} ${c.method} ${path}`
    + ` upstream=${c.upstream ?? '-'} request=${jsonObject(requestPairs)} response=${jsonObject(responsePairs)}`
    + ` bodyLength=${c.bodyLength} body=${JSON.stringify(body)}`;
}

/**
 * Pass `stream` through unchanged, keeping its first `bodyBytes`; `done` is
 * called once with them and the whole length, when the body ends or the
 * stream closes early.
 */
export function tapUpstreamBody(stream: NodeJS.ReadableStream, bodyBytes: number, done: (body: Buffer, length: number) => void): Readable {
  const kept: Buffer[] = [];
  let keptLength = 0;
  let length = 0;
  let reported = false;
  const report = () => {
    if (reported) return;
    reported = true;
    done(Buffer.concat(kept, keptLength), length);
  };
  const tap = new Transform({
    transform(chunk: Buffer, _encoding, callback) {
      length += chunk.length;
      if (keptLength < bodyBytes) {
        const part = chunk.subarray(0, bodyBytes - keptLength);
        kept.push(Buffer.from(part));
        keptLength += part.length;
      }
      callback(null, chunk);
    },
    flush(callback) {
      report();
      callback();
    },
  });
  tap.on('close', report);
  stream.on('error', (err) => tap.destroy(err));
  stream.pipe(tap);
  return tap;
}
