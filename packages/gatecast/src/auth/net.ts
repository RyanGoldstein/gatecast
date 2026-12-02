/**
 * Minimal CIDR matching for provenance checks.
 *
 * Deliberately small: this answers "did this connection come from inside" for a
 * cluster, not "parse arbitrary network config". IPv4 CIDRs, bare IPv4 and IPv6
 * literals, and IPv4-mapped IPv6 (`::ffff:10.0.0.1`, which is what a dual-stack
 * Node socket reports for an IPv4 peer) are what that needs.
 */

/** Strip the IPv4-mapped IPv6 prefix a dual-stack socket reports. */
export function normalizeAddress(address: string): string {
  const lower = address.toLowerCase();
  if (lower.startsWith('::ffff:')) {
    const mapped = lower.slice(7);
    if (/^\d{1,3}(\.\d{1,3}){3}$/.test(mapped)) return mapped;
  }
  // Trim a zone index (fe80::1%eth0).
  const zone = lower.indexOf('%');
  return zone === -1 ? lower : lower.slice(0, zone);
}

/** Parse dotted-quad IPv4 to a 32-bit integer, or null if it is not IPv4. */
function toIPv4(address: string): number | null {
  const parts = address.split('.');
  if (parts.length !== 4) return null;
  let value = 0;
  for (const part of parts) {
    if (!/^\d{1,3}$/.test(part)) return null;
    const octet = Number(part);
    if (octet > 255) return null;
    value = (value << 8) | octet;
  }
  return value >>> 0;
}

/**
 * Test an address against one rule: an IPv4 CIDR (`10.0.0.0/8`), a bare address
 * (matched exactly, after normalisation), or `*` for any.
 */
export function matchesRule(address: string, rule: string): boolean {
  const trimmed = rule.trim();
  if (trimmed === '') return false;
  if (trimmed === '*') return true;

  const normalized = normalizeAddress(address);
  const slash = trimmed.indexOf('/');

  if (slash === -1) {
    return normalizeAddress(trimmed) === normalized;
  }

  const base = toIPv4(normalizeAddress(trimmed.slice(0, slash)));
  const target = toIPv4(normalized);
  if (base === null || target === null) return false;

  // ⚠ The prefix must be DIGITS, not merely something `Number` will accept.
  //
  // `Number('')` is 0, so `10.0.0.0/` — a trailing slash, a truncated value, a
  // config line cut short — fell through to the `bits === 0` branch and matched
  // EVERY address. A typo in `INTERNAL_CIDRS` therefore trusted the entire
  // internet, and an internal caller may assert any identity.
  //
  // `Number` is lenient in more ways than one: `' 8'` is 8 and `'0x10'` is 16,
  // so a rule could also silently mean something other than it appears to.
  // Found 2026-09-22 by the Rust differential suite, which refused all three.
  //
  // Same shape as the `Number('') === 0 === GrpcStatus.OK` bug that once made a
  // failed call report success.
  const bitsRaw = trimmed.slice(slash + 1);
  if (!/^\d+$/.test(bitsRaw)) return false;
  const bits = Number(bitsRaw);
  if (bits > 32) return false;
  if (bits === 0) return true;

  const mask = (0xffffffff << (32 - bits)) >>> 0;
  return (base & mask) === (target & mask);
}

/** Test an address against a comma-separated rule list. */
export function matchesAny(address: string | undefined, rules: readonly string[]): boolean {
  if (!address) return false;
  return rules.some((rule) => matchesRule(address, rule));
}

/** Split a comma-separated rule list, dropping blanks. */
export function parseRules(raw: string | undefined): string[] {
  if (!raw) return [];
  return raw.split(',').map((part) => part.trim()).filter((part) => part.length > 0);
}

/** Loopback plus the RFC1918 ranges — the default notion of "inside". */
export const PRIVATE_RANGES: readonly string[] = [
  '127.0.0.0/8',
  '10.0.0.0/8',
  '172.16.0.0/12',
  '192.168.0.0/16',
  '::1',
];

/** Expand the `private` shorthand into the ranges everyone means by "inside". */
export function expandRules(rules: readonly string[]): string[] {
  return rules.flatMap((rule) => (rule === 'private' ? [...PRIVATE_RANGES] : [rule]));
}
