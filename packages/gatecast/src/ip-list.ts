/**
 * IP allow and deny lists (`docs/LIMITS.md` §6), checked against the client
 * address (`client-address.ts`). ⇄ Rust `gatecast_core::ip_list`.
 */
import { checkTrustedProxies } from './client-address.js';
import { expandRules, matchesAny, normalizeAddress } from './auth/net.js';

/** `allowCidrs` / `denyCidrs`: deny first; with an allow list, an address must be on it. */
export interface IpList {
  allow: readonly string[];
  deny: readonly string[];
}

/**
 * Checked (IPv4 addresses or CIDRs, IPv6 addresses, `private`; ⚠ `*` is
 * refused) and expanded; undefined when both are empty.
 */
export function resolveIpList(allow: unknown, deny: unknown, what: string): IpList | undefined {
  const check = (rules: unknown, field: string): string[] => {
    if (rules === undefined) return [];
    if (!Array.isArray(rules) || !rules.every((r) => typeof r === 'string')) throw new Error(`${what}.${field} must be a list of strings`);
    try {
      checkTrustedProxies(rules);
    } catch (err) {
      throw new Error((err as Error).message.replace('trustedProxies', `${what}.${field}`));
    }
    return expandRules(rules.map((r: string) => r.trim()));
  };
  const list = { allow: check(allow, 'allowCidrs'), deny: check(deny, 'denyCidrs') };
  return list.allow.length > 0 || list.deny.length > 0 ? list : undefined;
}

/** Whether a request from `address` may proceed. */
export function ipPermits(list: IpList, address: string | undefined): boolean {
  const normalized = address === undefined ? undefined : normalizeAddress(address);
  if (matchesAny(normalized, list.deny)) return false;
  return list.allow.length === 0 || matchesAny(normalized, list.allow);
}
