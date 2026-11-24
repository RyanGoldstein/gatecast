import { validateHeaderName, validateHeaderValue } from 'node:http';
import type { OutgoingHttpHeaders, ServerResponse } from 'node:http';

/**
 * Headers the proxy sets on EVERY response it writes — `ServerOptions.responseHeaders`.
 *
 * The host application's own identity on the wire (the host application stamps its build as
 * `fd-build-version`). Same contract as gatecast-native's
 * `ServerOptions::response_headers`: every response — forwarded, answered by a
 * route, a control endpoint, a refusal, the last-resort 500 — carries them, and
 * a same-named header from a backend or a route is REPLACED, not merged.
 *
 * ⚠ HTTP responses only. A WebSocket upgrade's `101` is written to the socket
 * (by `ws`, or by the backend through a tunnel) and is not stamped.
 */
export type ResponseHeaders = ReadonlyArray<readonly [name: string, value: string]>;

/**
 * Validate the configured headers once, at start, so a bad name or value fails
 * the server's start rather than every response. The error names the header.
 */
export function compileResponseHeaders(input: Readonly<Record<string, string>> | undefined): ResponseHeaders {
  const compiled: Array<readonly [string, string]> = [];
  for (const [name, value] of Object.entries(input ?? {})) {
    try {
      validateHeaderName(name);
      validateHeaderValue(name, value);
    } catch (err) {
      throw new Error(`responseHeaders: invalid header '${name}': ${(err as Error).message}`);
    }
    compiled.push([name.toLowerCase(), value]);
  }
  return compiled;
}

/**
 * Stamp `headers` on `res`, whatever later writes its head.
 *
 * `setHeader` alone is not enough: `writeHead`'s own headers win a collision,
 * and a forwarded response passes the backend's headers to `writeHead`. So
 * `writeHead` is wrapped to drop the configured names from what it is given.
 */
export function stampResponseHeaders(res: ServerResponse, headers: ResponseHeaders): void {
  if (headers.length === 0) return;
  for (const [name, value] of headers) res.setHeader(name, value);
  const names = new Set(headers.map(([name]) => name));
  const writeHead = res.writeHead;
  res.writeHead = function (this: ServerResponse, statusCode: number, ...rest: unknown[]) {
    const last = rest.length - 1;
    if (last >= 0 && rest[last] !== null && typeof rest[last] === 'object') {
      rest[last] = withoutNames(rest[last] as OutgoingHttpHeaders | unknown[], names);
    }
    return (writeHead as (...args: unknown[]) => ServerResponse).call(this, statusCode, ...rest);
  } as ServerResponse['writeHead'];
}

/** `headers` minus every entry named in `names` (lower-case). */
function withoutNames(headers: OutgoingHttpHeaders | unknown[], names: ReadonlySet<string>): OutgoingHttpHeaders | unknown[] {
  if (!Array.isArray(headers)) {
    return Object.fromEntries(Object.entries(headers).filter(([name]) => !names.has(name.toLowerCase())));
  }
  // Pairs (`[[name, value], …]`) or Node's flat raw form (`[name, value, …]`).
  if (headers.every((entry) => Array.isArray(entry))) {
    return headers.filter((entry) => !names.has(String((entry as unknown[])[0]).toLowerCase()));
  }
  const kept: unknown[] = [];
  for (let i = 0; i < headers.length; i += 2) {
    if (!names.has(String(headers[i]).toLowerCase())) kept.push(headers[i], headers[i + 1]);
  }
  return kept;
}
