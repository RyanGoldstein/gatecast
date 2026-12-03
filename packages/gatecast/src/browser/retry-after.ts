/**
 * `Retry-After` (RFC 9110 §10.2.3) as milliseconds from now: delay-seconds or
 * an HTTP-date. Undefined when absent or unreadable; never negative.
 */
export function retryAfterMs(header: string | null | undefined, now: number = Date.now()): number | undefined {
  if (header == null) return undefined;
  const value = header.trim();
  if (/^\d+$/.test(value)) return Number(value) * 1000;
  const at = Date.parse(value);
  if (Number.isNaN(at)) return undefined;
  return Math.max(0, at - now);
}
