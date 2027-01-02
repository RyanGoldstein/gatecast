/**
 * What a plugin may hand back, and where its outgoing HTTP may go — the
 * checks both hosts apply. ⇄ Rust `gatecast_core::plugin_values` (pinned by
 * `test/fixtures/plugin-values.json`) and `gatecast_components::http_allowed`
 * (pinned by `test/fixtures/plugin-http-allow.json`).
 *
 * A value that fails is a plugin failure (500), never passed on: Node and
 * hyper refuse different header bytes, so both hosts refuse the same stricter
 * set.
 */

const TOKEN = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;

/** A header name: a token (the host lower-cases it). */
export function headerNameValid(name: string): boolean {
  return TOKEN.test(name);
}

/** A header value: visible ASCII, space and tab only. */
export function headerValueValid(value: string): boolean {
  return /^[\t\x20-\x7e]*$/.test(value);
}

/** A status a plugin may answer with. */
export function statusValid(status: number): boolean {
  return Number.isInteger(status) && status >= 100 && status <= 599;
}

/** A request method: a token. */
export function methodValid(method: string): boolean {
  return TOKEN.test(method);
}

/** A request target: non-empty visible ASCII, no spaces. */
export function pathValid(path: string): boolean {
  return /^[\x21-\x7e]+$/.test(path);
}

/** A principal's claims: the text of a JSON object. */
export function claimsValid(claims: string): boolean {
  try {
    const parsed: unknown = JSON.parse(claims);
    return parsed !== null && typeof parsed === 'object' && !Array.isArray(parsed);
  } catch {
    return false;
  }
}

function hasPort(authority: string): boolean {
  const end = authority.lastIndexOf(']');
  return end >= 0 ? authority.slice(end).includes(':') : authority.includes(':');
}

function hostOf(authority: string): string {
  return hasPort(authority) ? authority.slice(0, authority.lastIndexOf(':')) : authority;
}

/**
 * Whether outgoing HTTP to `authority` (`host[:port]`) is allowed: an entry
 * `host:port` allows that authority exactly, an entry `host` the host on any
 * port. Case-insensitive; IPv6 in brackets.
 */
export function pluginHttpAllowed(allow: readonly string[], authority: string): boolean {
  const wanted = authority.trim().toLowerCase();
  if (wanted === '') return false;
  const host = hostOf(wanted);
  return allow.some((raw) => {
    const entry = raw.trim().toLowerCase();
    if (entry === '') return false;
    return hasPort(entry) ? entry === wanted : entry === host;
  });
}

/**
 * gatecast-server's refusal of a JavaScript plugin. ⇄ Rust
 * `gatecast_components::js_plugin_refusal`.
 */
export function jsPluginRefusal(file: string): string {
  const base = file.split('/').pop() ?? file;
  const stem = base.includes('.') ? base.slice(0, base.lastIndexOf('.')) : base;
  return `plugin ${file} is JavaScript, which runs only when gatecast runs under Node — compile it to a component with \`gatecast compile ${file} -o ${stem}.wasm\``;
}
