import { describe, it, expect } from 'vitest';
import { rustSource, rustSourcesPresent } from '../support/rust-sources.js';
import { createRequire } from 'node:module';
import { readFileSync } from 'node:fs';
import { createLocalJWKSet, jwtVerify } from 'jose';
import { nativeAvailable } from '../../src/native.js';

/**
 * JWT verification, Rust against `jose`.
 *
 * ⚠ The highest-stakes comparison in this suite. Every other conformance test
 * guards a routing or policy decision; getting this one wrong is an
 * authentication bypass — an attacker-chosen principal on every route that
 * requires a credential.
 *
 * A second implementation of a verifier is a second chance to make the classic
 * mistakes, which is exactly why it gets COMPARED rather than reviewed. The
 * fixtures are minted by `jose` itself: tokens produced by our own encoder would
 * agree with our own decoder about anything we got wrong.
 *
 * The comparison is on the VERDICT — accepted with which principal, or refused —
 * not on the reason. The two implementations legitimately describe a refusal
 * differently; what may never differ is whether a token gets in.
 */

interface NativeOidc {
  oidcVerify(
    token: string,
    jwksJson: string,
    issuer: string | undefined | null,
    audience: string | undefined | null,
    userClaim: string | undefined | null,
    leewaySecs: number,
    nowSecs: number,
  ): string;
}

const loadNative = (): NativeOidc =>
  createRequire(import.meta.url)('@gatecast/native') as NativeOidc;

interface OidcFixtures {
  now: number;
  rs256Jwk: Record<string, unknown>;
  es256Jwk: Record<string, unknown>;
  octJwk: Record<string, unknown>;
  tokens: Record<string, string>;
}

// The fixtures are the Rust crate's own (`gatecast-core/tests/fixtures/oidc.json`),
// so both halves verify the same tokens. Without the sibling checkout every
// suite below is skipped — see test/support/rust-sources.ts.
const FIXTURES: OidcFixtures = rustSourcesPresent
  ? (JSON.parse(readFileSync(rustSource('crates/gatecast-core/tests/fixtures/oidc.json'), 'utf8')) as OidcFixtures)
  : { now: 0, rs256Jwk: {}, es256Jwk: {}, octJwk: {}, tokens: {} };

const JWKS = { keys: [FIXTURES.rs256Jwk, FIXTURES.es256Jwk] };
const JWKS_JSON = JSON.stringify(JWKS);
const available = nativeAvailable();

/** What `jose` concludes, reduced to accepted-as-whom or refused. */
async function joseVerdict(
  token: string,
  options: { issuer?: string; audience?: string; userClaim?: string } = {},
): Promise<string> {
  const keys = createLocalJWKSet(JWKS as Parameters<typeof createLocalJWKSet>[0]);
  try {
    const { payload } = await jwtVerify(token, keys, {
      issuer: options.issuer,
      audience: options.audience,
      // Judge expiry against the fixtures' instant, not the wall clock, so the
      // suite cannot pass or fail depending on when it runs.
      currentDate: new Date(FIXTURES.now * 1000),
      clockTolerance: 60,
    });
    const id = payload[options.userClaim ?? 'uid'];
    return typeof id === 'string' && id.length > 0 ? `ok:${id}` : 'reject';
  } catch {
    return 'reject';
  }
}

/** What Rust concludes, reduced the same way. */
function rustVerdict(
  token: string,
  options: { issuer?: string; audience?: string; userClaim?: string } = {},
): string {
  const verdict = loadNative().oidcVerify(
    token,
    JWKS_JSON,
    options.issuer ?? null,
    options.audience ?? null,
    options.userClaim ?? null,
    60,
    FIXTURES.now,
  );
  return verdict.startsWith('ok:') ? verdict : 'reject';
}

describe.skipIf(!rustSourcesPresent)('OIDC verification — jose vs Rust', () => {
  const NAMES = Object.keys(FIXTURES.tokens);

  it.skipIf(!available)('agrees on every fixture token', async () => {
    const disagreements: string[] = [];
    for (const name of NAMES) {
      const token = FIXTURES.tokens[name];
      const [mine, theirs] = [rustVerdict(token), await joseVerdict(token)];
      if (mine !== theirs) disagreements.push(`${name}: rust=${mine} jose=${theirs}`);
    }
    expect(disagreements).toEqual([]);
  });

  it.skipIf(!available)('agrees when an ISSUER is required', async () => {
    const options = { issuer: 'https://okta.example.com' };
    for (const name of NAMES) {
      const token = FIXTURES.tokens[name];
      expect(rustVerdict(token, options), name).toBe(await joseVerdict(token, options));
    }
  });

  it.skipIf(!available)('agrees when an AUDIENCE is required', async () => {
    const options = { audience: 'fd-web' };
    for (const name of NAMES) {
      const token = FIXTURES.tokens[name];
      expect(rustVerdict(token, options), name).toBe(await joseVerdict(token, options));
    }
  });

  it.skipIf(!available)('BOTH refuse the algorithm-confusion forgery', async () => {
    // ⚠ Stated as its own test rather than left inside the sweep, because
    // "they agree" would also be satisfied if both ACCEPTED it. The forgery is
    // signed with HS256 using the RSA public key — a public document — as the
    // HMAC secret.
    const token = FIXTURES.tokens.alg_confusion_hs256;
    expect(rustVerdict(token)).toBe('reject');
    expect(await joseVerdict(token)).toBe('reject');
  });

  it.skipIf(!available)('BOTH refuse an unsigned `alg: none` token', async () => {
    const token = FIXTURES.tokens.alg_none;
    expect(rustVerdict(token)).toBe('reject');
    expect(await joseVerdict(token)).toBe('reject');
  });

  it.skipIf(!available)('BOTH refuse a token signed with a PUBLISHED secret', async () => {
    // A symmetric key in a JWKS is a shared secret that is no longer secret:
    // anyone who can fetch the document can mint tokens with it.
    //
    // ⚠ Written first as a deliberate divergence from `jose` — and it is not
    // one. `jose` refuses these too (`ERR_JOSE_NOT_SUPPORTED`). Kept as a
    // comparison rather than a Rust-only assertion precisely because the
    // agreement was the surprise.
    const octJwks = JSON.stringify({ keys: [FIXTURES.octJwk] });
    const token = FIXTURES.tokens.signed_with_published_secret;

    const rust = loadNative().oidcVerify(token, octJwks, null, null, null, 60, FIXTURES.now);
    expect(rust.startsWith('ok:')).toBe(false);

    const keys = createLocalJWKSet({ keys: [FIXTURES.octJwk] } as Parameters<typeof createLocalJWKSet>[0]);
    await expect(
      jwtVerify(token, keys, { currentDate: new Date(FIXTURES.now * 1000) }),
    ).rejects.toThrow();
  });

  it.skipIf(!available)('BOTH accept the valid token — the suite is not vacuous', async () => {
    // Without this, every test above passes if both implementations reject
    // everything, which is the failure mode an agreement test cannot see.
    expect(rustVerdict(FIXTURES.tokens.valid)).toBe('ok:user-42');
    expect(await joseVerdict(FIXTURES.tokens.valid)).toBe('ok:user-42');
    expect(rustVerdict(FIXTURES.tokens.valid_es256)).toBe('ok:user-42');
  });
});
