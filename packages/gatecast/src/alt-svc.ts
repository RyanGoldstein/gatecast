/**
 * Upstream `Alt-Svc` discovery — learning that a BACKEND speaks HTTP/3.
 *
 * A backend advertises HTTP/3 the same way we do: an `Alt-Svc` header on an
 * ordinary HTTP/1.1 or /2 response. If we notice, later requests to that
 * backend can go over QUIC instead — fewer round trips to establish, no
 * head-of-line blocking across streams.
 *
 * ## ⚠ This is remote input changing our data path
 *
 * A header from a backend decides which HTTP client we use for it. That is the
 * whole feature, and it is also the reason for every restriction below:
 *
 *  - **Per backend, never global.** A header from the APM server says nothing
 *    about Prometheus. Keying by anything coarser would let one upstream move
 *    traffic that was never going to it.
 *  - **`h3` only.** The draft tokens (`h3-29` and friends) name wire formats we
 *    do not implement; accepting them would mean advertising a capability by
 *    someone else's spelling.
 *  - **Bounded lifetime**, and `ma` is a MAXIMUM we clamp, not a value we
 *    trust. `ma=2147483647` from a backend is not a reason to keep trying QUIC
 *    for 68 years after it stops answering.
 *  - **Opt-out per backend**, because the blast radius of a bad QUIC path is
 *    "that backend is down" and someone has to be able to say no without a
 *    release.
 *
 * None of this is hypothetical caution about a hostile backend — ours are
 * trusted. It is that a BUG in a backend's config, or a shared CDN in front of
 * one, can flip our forwarding path with no deploy on our side, and the failure
 * would look like the proxy breaking.
 */

/** How long an advertisement may live, whatever the backend asked for. */
export const MAX_ALT_SVC_LIFETIME_MS = 24 * 60 * 60 * 1000;

/** RFC 7838's default when `ma` is absent. */
const DEFAULT_MA_SECONDS = 86_400;

export interface AltSvcAdvertisement {
  /** The alt-authority to reach HTTP/3 on, e.g. `":443"` or `"h3.example.com:443"`. */
  readonly authority: string;
  /** Epoch milliseconds after which this must not be used. */
  readonly expiresAt: number;
}

/**
 * Parse an `Alt-Svc` header value, returning the HTTP/3 advertisement if any.
 *
 * Returns `'clear'` for the `clear` directive, which RFC 7838 defines as
 * "forget everything you know about me" — distinct from "no h3 here", because
 * one invalidates what we already hold and the other leaves it alone.
 */
export function parseAltSvc(value: string, now: number): AltSvcAdvertisement | 'clear' | undefined {
  const trimmed = value.trim();
  // ⚠ `clear` is the WHOLE field value when present, not one entry among many.
  if (trimmed.toLowerCase() === 'clear') return 'clear';

  // Entries are comma-separated; parameters within an entry are semicolon-separated.
  for (const entry of splitTopLevel(trimmed, ',')) {
    const parts = splitTopLevel(entry, ';').map((p) => p.trim()).filter((p) => p.length > 0);
    if (parts.length === 0) continue;

    const eq = parts[0].indexOf('=');
    if (eq < 0) continue;
    const protocol = parts[0].slice(0, eq).trim();
    // ⚠ EXACTLY `h3`. `h3-29` is a draft with a different wire format, and
    // `h3c` is not h3 at all — a prefix match would accept both.
    if (protocol !== 'h3') continue;

    const authority = unquote(parts[0].slice(eq + 1).trim());
    if (authority.length === 0) continue;

    let maxAgeSeconds = DEFAULT_MA_SECONDS;
    for (const param of parts.slice(1)) {
      const pEq = param.indexOf('=');
      if (pEq < 0) continue;
      if (param.slice(0, pEq).trim().toLowerCase() !== 'ma') continue;
      const parsed = Number(unquote(param.slice(pEq + 1).trim()));
      // ⚠ A malformed or negative `ma` falls back to the default rather than
      // being treated as 0. `ma=abc` is a broken header, not an instruction to
      // expire immediately, and silently reading it as "expired" would make a
      // backend's typo look like it never advertised at all.
      if (Number.isFinite(parsed) && parsed > 0) maxAgeSeconds = parsed;
    }

    const lifetime = Math.min(maxAgeSeconds * 1000, MAX_ALT_SVC_LIFETIME_MS);
    return { authority, expiresAt: now + lifetime };
  }
  return undefined;
}

/** Split on a separator, ignoring separators inside double quotes. */
function splitTopLevel(value: string, separator: string): string[] {
  const out: string[] = [];
  let current = '';
  let inQuotes = false;
  for (let i = 0; i < value.length; i += 1) {
    const ch = value[i];
    if (ch === '"' && value[i - 1] !== '\\') inQuotes = !inQuotes;
    if (ch === separator && !inQuotes) {
      out.push(current);
      current = '';
      continue;
    }
    current += ch;
  }
  out.push(current);
  return out;
}

function unquote(value: string): string {
  return value.startsWith('"') && value.endsWith('"') && value.length >= 2
    ? value.slice(1, -1)
    : value;
}

/**
 * What the proxy has learned about its backends, keyed by backend NAME.
 *
 * Keyed by name rather than resolved URL deliberately: a backend that
 * re-resolves to a new address is still the same configured upstream, and
 * losing the advertisement on every DNS change would mean never using it.
 */
export class UpstreamAltSvc {
  private readonly known = new Map<string, AltSvcAdvertisement>();
  /** Backends that must never be upgraded, whatever they advertise. */
  private readonly optedOut: Set<string>;

  constructor(optOut: Iterable<string> = []) {
    this.optedOut = new Set(optOut);
  }

  /**
   * Stop using HTTP/3 for a backend, now, without a restart.
   *
   * ⚠ Mutable on purpose. The opt-out was constructor-only, which made it
   * useless in the situation it exists for: an operator watching a backend fail
   * over QUIC cannot wait for a release, and by then the advertisement is
   * already learned. It also made the read-side guard in `h3For` unreachable —
   * a mutation removing that guard passed every test, because nothing could
   * ever be both known and opted out.
   *
   * Forgetting what we learned is deliberate too: if the opt-out is lifted
   * later, the backend has to advertise again before we trust it, rather than
   * resuming from a decision taken before whatever went wrong.
   */
  optOut(backend: string): void {
    this.optedOut.add(backend);
    this.known.delete(backend);
  }

  /** Allow HTTP/3 for a backend again. It must re-advertise before anything changes. */
  allow(backend: string): void {
    this.optedOut.delete(backend);
  }

  /**
   * Record what a backend response said. Returns true when this CHANGED what we
   * know — which is what the caller reports, because an unchanged header on
   * every response is not news.
   */
  record(backend: string, headerValue: string | undefined, now: number): boolean {
    if (this.optedOut.has(backend)) return false;
    if (headerValue === undefined) return false;

    const parsed = parseAltSvc(headerValue, now);
    if (parsed === 'clear') return this.known.delete(backend);
    if (parsed === undefined) return false;

    const existing = this.known.get(backend);
    this.known.set(backend, parsed);
    // A refreshed expiry on the same authority is a renewal, not a discovery.
    return existing === undefined || existing.authority !== parsed.authority;
  }

  /**
   * The live HTTP/3 authority for a backend, or undefined.
   *
   * ⚠ Does NOT re-check the opt-out, and that is deliberate rather than an
   * omission. The invariant is enforced on the two WRITE paths — `record`
   * refuses an opted-out backend, `optOut` forgets what was already learned —
   * so an opted-out backend cannot be in `known` to begin with.
   *
   * A read-side check was here and was removed as unreachable: mutation
   * testing deleted it and every test still passed, twice, because nothing can
   * construct the state it guarded against. A guard no test can reach is one
   * that will be wrong by the time it matters, and its presence invites the
   * next person to rely on it instead of checking at the write site. If a third
   * way to populate `known` is ever added, it checks `optedOut` — here is the
   * note saying so.
   */
  h3For(backend: string, now: number): string | undefined {
    const entry = this.known.get(backend);
    if (entry === undefined) return undefined;
    if (entry.expiresAt <= now) {
      // ⚠ Dropped on read rather than swept on a timer: a backend we stopped
      // talking to should not keep a timer alive, and the only moment the
      // answer matters is when it is asked for.
      this.known.delete(backend);
      return undefined;
    }
    return entry.authority;
  }

  /** Every backend currently known to speak HTTP/3 — for the startup summary and tests. */
  liveBackends(now: number): string[] {
    return [...this.known.keys()].filter((name) => this.h3For(name, now) !== undefined).sort();
  }

  isOptedOut(backend: string): boolean {
    return this.optedOut.has(backend);
  }
}
