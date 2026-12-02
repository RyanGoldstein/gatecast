/**
 * The client's address, for limits, IP lists and logs (`docs/LIMITS.md` §1).
 *
 * ⚠ NEVER for auth or provenance: those read the socket's peer only. A
 * forwarding header is written by whoever sent the request; this trusts the
 * part of it that proxies we were told about wrote, and nothing else.
 *
 * The SAME algorithm as Rust's `gatecast_core::client_address`, held to the
 * shared corpus `test/fixtures/client-address.json`.
 */
import { isIPv6 } from 'node:net';
import { matchesAny, normalizeAddress } from './auth/net.js';

/** Which header the trusted proxies write. Default `x-forwarded-for`. */
export type ClientHeader = 'x-forwarded-for' | 'forwarded';

export interface ClientAddressOptions {
  /**
   * Peers whose forwarding header is believed: IPv4 addresses or CIDRs, IPv6
   * addresses, or `private`. Empty (the default): the socket peer is the client.
   * ⚠ Only proxies that WRITE the header: a load balancer that passes
   * connections through from the same ranges makes every client's own header
   * believed (`docs/LIMITS.md` §1).
   */
  trustedProxies?: string | readonly string[];
  /** Default `x-forwarded-for`. */
  header?: ClientHeader;
}

/**
 * Check a `trustedProxies` list. ⚠ `*` is refused: trusting every peer lets
 * every client choose its own address.
 */
export function checkTrustedProxies(rules: readonly string[]): void {
  for (const raw of rules) {
    const rule = raw.trim();
    if (rule === '*') throw new Error('trustedProxies: `*` would let every client choose its own address');
    if (rule === 'private') continue;
    const slash = rule.indexOf('/');
    const valid = slash >= 0
      ? isIPv4(rule.slice(0, slash)) && /^\d+$/.test(rule.slice(slash + 1)) && Number(rule.slice(slash + 1)) <= 32
      : ipLiteral(rule) !== undefined;
    if (!valid) throw new Error(`trustedProxies: ${JSON.stringify(rule)} is not an IPv4 address or CIDR, or an IPv6 address`);
  }
}

function isIPv4(value: string): boolean {
  const parts = value.split('.');
  return parts.length === 4 && parts.every((p) => /^\d{1,3}$/.test(p) && Number(p) <= 255);
}

/** An IP literal, normalised; undefined for anything else (a name, `unknown`, an obfuscated identifier, a zone index). */
function ipLiteral(value: string): string | undefined {
  if (value.includes('%')) return undefined;
  if (isIPv4(value)) return value;
  return isIPv6(value) ? normalizeAddress(value) : undefined;
}

/** One hop's address: an IP, with an optional port (`1.2.3.4:80`, `[2001:db8::1]:80`) or brackets. */
function hopAddress(raw: string): string | undefined {
  const value = raw.trim();
  if (value.startsWith('[')) {
    const close = value.indexOf(']');
    if (close < 0) return undefined;
    const inside = value.slice(1, close);
    const after = value.slice(close + 1);
    if (!(after === '' || /^:\d+$/.test(after))) return undefined;
    return !inside.includes('%') && isIPv6(inside) ? normalizeAddress(inside) : undefined;
  }
  const colon = value.indexOf(':');
  if (colon >= 0) {
    const port = value.slice(colon + 1);
    // One colon: IPv4 with a port. More: a bare IPv6 address.
    if (!port.includes(':')) {
      const host = value.slice(0, colon);
      return isIPv4(host) && /^\d+$/.test(port) ? host : undefined;
    }
  }
  return ipLiteral(value);
}

/** The hops a header lists, left to right; undefined for a hop that is not an address. */
function hops(header: ClientHeader, values: readonly string[]): (string | undefined)[] {
  const elements = values.join(',').split(',').map((e) => e.trim()).filter((e) => e !== '');
  if (header === 'x-forwarded-for') return elements.map(hopAddress);
  return elements.map((element) => {
    for (const pair of element.split(';')) {
      const eq = pair.indexOf('=');
      if (eq < 0 || pair.slice(0, eq).trim().toLowerCase() !== 'for') continue;
      let v = pair.slice(eq + 1).trim();
      if (v.length >= 2 && v.startsWith('"') && v.endsWith('"')) v = v.slice(1, -1);
      return hopAddress(v);
    }
    return undefined;
  });
}

/**
 * The client's address: the socket peer, unless the peer is a trusted proxy;
 * then the header's hops are read from the RIGHT, and the first one that is not
 * itself trusted is the client. A hop that is not an address stops the walk at
 * the last trusted hop: nothing to its left was written by a proxy we trust.
 * `trusted` is expanded (`expandRules`).
 */
export function clientAddress(peer: string | undefined, trusted: readonly string[], header: ClientHeader, values: readonly string[]): string | undefined {
  if (peer === undefined) return undefined;
  let current = normalizeAddress(peer);
  if (trusted.length === 0 || !matchesAny(current, trusted)) return current;
  const list = hops(header, values);
  for (let i = list.length - 1; i >= 0; i--) {
    const address = list[i];
    if (address === undefined) return current;
    current = address;
    if (!matchesAny(current, trusted)) break;
  }
  return current;
}
