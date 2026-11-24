/**
 * The Rust half, when it is checked out beside this repo.
 *
 * Conformance tests read `gatecast-native`'s SOURCES and FIXTURES — a
 * constant in `auth.rs`, the reject body in `module.rs`, the OIDC token
 * fixtures — so the two halves are held to the same literal, not just the same
 * behaviour. Those files live in the sibling repository, which a developer
 * has (`../gatecast-native`) and CI does not. ⚠ Absent means SKIPPED,
 * not failed: the runtime agreement is still proven by the differential suites
 * against the published addon, and a CI that cannot see the other repo's source
 * has nothing to compare. A developer running the full suite locally gets the
 * literal checks; that is where a drift would be introduced anyway.
 */
import { existsSync } from 'node:fs';

/** The sibling checkout — the same relative path the split left behind. */
export const RUST_ROOT = new URL('../../../../', import.meta.url);

export const rustSourcesPresent = existsSync(RUST_ROOT);

export function rustSource(relativePath: string): URL {
  return new URL(relativePath, RUST_ROOT);
}
