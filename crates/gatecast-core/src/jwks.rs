//! When to fetch a JWKS, and when to refuse — the decisions, not the fetch.
//!
//! Pure, with an injected clock. The HTTP lives in `gatecast-proxy`; what is worth
//! testing is *when* the network gets touched, because the two ways to get that
//! wrong are both serious and neither shows up in a happy-path test:
//!
//! - ⚠ **Refetching on every unknown `kid` turns the proxy into a DoS
//!   amplifier** aimed at the identity provider. An attacker sends tokens with
//!   random `kid`s — which cost nothing to generate and need no valid signature
//!   — and each one becomes an outbound request. One cheap client becomes a
//!   flood against the IdP, and when the IdP throttles, **every real login
//!   fails**. [`CachePolicy::cooldown_secs`] bounds it to one refetch per
//!   window however many unknown kids arrive.
//! - ⚠ **A failed refresh must never widen what is accepted.** The tempting
//!   shortcut — "the IdP is down, let this one through" — converts an outage
//!   into an authentication bypass, and it is the failure mode nobody tests
//!   because it only fires on the worst day.
//!
//! ## Parity with `jose`
//!
//! The TypeScript side uses `jose`'s `createRemoteJWKSet`, so its defaults are
//! the targets rather than numbers invented here: `cacheMaxAge` 600s,
//! `cooldownDuration` 30s. `jose` also **fails closed** — if the cache is beyond
//! `cacheMaxAge` and the reload throws, verification fails rather than falling
//! back on stale keys. This matches that, deliberately: a stale cache can hold a
//! key that has since been REVOKED, and serving one to stay available is exactly
//! the trade an authenticator must not make on its own initiative.
//!
//! Single-flight (`jose`'s `pendingFetch`) is concurrency, so it belongs with
//! the fetch in `gatecast-proxy` — but it matters for the same reason the cooldown
//! does: a cold start under load must produce one fetch, not one per request.

/// How long a fetched key set is trusted, and how often a miss may re-ask.
#[derive(Debug, Clone, Copy)]
pub struct CachePolicy {
    /// How long a fetched JWKS stays fresh.
    pub cache_max_age_secs: u64,
    /// ⚠ The amplification guard: the shortest interval between fetches
    /// triggered by an unknown `kid`.
    pub cooldown_secs: u64,
}

impl Default for CachePolicy {
    fn default() -> Self {
        // `jose`'s defaults, so the two pipelines age keys identically.
        CachePolicy { cache_max_age_secs: 600, cooldown_secs: 30 }
    }
}

/// What is cached for one JWKS URI.
#[derive(Debug, Clone)]
pub struct CacheEntry {
    /// When the current key set was successfully fetched.
    pub fetched_at: u64,
    /// When a fetch was last ATTEMPTED, successful or not.
    ///
    /// ⚠ Separate from `fetched_at` on purpose, and this is where the Rust
    /// pipeline deliberately improves on `jose`. `jose` cools down on its
    /// success timestamp only, so while the identity provider is failing, every
    /// unknown-`kid` request starts another fetch — the attacker-triggered
    /// amplifier, reopened through the failure path, aimed at a provider that
    /// is ALREADY struggling. Cooling down on attempts bounds it either way.
    pub attempted_at: u64,
    /// The `kid`s it contains, for deciding whether a token could match.
    pub key_ids: Vec<String>,
    /// Whether a fetch has ever SUCCEEDED for this URI.
    ///
    /// ⚠ Distinct from "has key ids": a JWKS holding one anonymous key is
    /// legitimate and yields none, so an empty `key_ids` cannot stand in for
    /// "we have nothing". Conflating them would make every anonymous-key
    /// deployment look like a permanent failure.
    pub succeeded: bool,
}

impl CacheEntry {
    pub fn knows(&self, kid: Option<&str>) -> bool {
        match kid {
            // A token naming no kid cannot be shown to be unknown, so it is not
            // grounds for a refetch — otherwise every kid-less token would ask.
            None => true,
            Some(kid) => self.key_ids.iter().any(|known| known == kid),
        }
    }

    fn is_fresh(&self, now: u64, policy: &CachePolicy) -> bool {
        now.saturating_sub(self.fetched_at) < policy.cache_max_age_secs
    }

    /// ⚠ Measured from the last ATTEMPT, so a failing provider is not asked
    /// again on every request.
    fn cooled_down(&self, now: u64, policy: &CachePolicy) -> bool {
        now.saturating_sub(self.attempted_at) >= policy.cooldown_secs
    }
}

/// What the caller should do before verifying.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    /// Verify against what is cached. No network.
    UseCached,
    /// Fetch first. ⚠ If the fetch fails there is nothing usable, and the only
    /// correct answer is to refuse — never to fall through to accepting.
    FetchRequired,
    /// The `kid` is unknown and the cooldown has passed, so the key set may have
    /// rotated. Refetch, but the cached set stays usable if the fetch fails —
    /// an unknown kid is far more often a forged token than a rotation.
    RefetchOpportunistic,
    /// Nothing usable is cached AND a fetch was attempted too recently.
    ///
    /// ⚠ Refuse WITHOUT touching the network. The outcome for the caller is the
    /// same as trying and failing — the request is refused either way, because
    /// there are no keys — so the fetch would buy nothing and cost a connection
    /// attempt and its full timeout. Against a provider that is down, that is
    /// the difference between one attempt per cooldown and one per REQUEST,
    /// each hanging for the timeout. `jose` does not do this: it has no cache
    /// to cool down on until a fetch has succeeded at least once.
    RefuseCoolingDown,
}

/// Decide what to do for one token against one cached key set.
pub fn decide(
    entry: Option<&CacheEntry>,
    kid: Option<&str>,
    now: u64,
    policy: &CachePolicy,
) -> Decision {
    // Never attempted: the first request must try, or nothing ever starts.
    let Some(entry) = entry else {
        return Decision::FetchRequired;
    };

    // Nothing usable — either no fetch has ever succeeded, or what we have has
    // aged out. Either way the caller will be refused unless a fetch succeeds
    // now, so the only question is whether a fetch is worth attempting.
    if !entry.succeeded || !entry.is_fresh(now, policy) {
        return if entry.cooled_down(now, policy) {
            Decision::FetchRequired
        } else {
            // ⚠ Refusing here costs the caller nothing it was not already going
            // to lose, and saves the provider a request it cannot serve.
            Decision::RefuseCoolingDown
        };
    }

    if entry.knows(kid) {
        return Decision::UseCached;
    }

    // ⚠ Unknown kid. Refetching every time is the amplification hole: the
    // trigger is attacker-controlled and free to produce.
    if entry.cooled_down(now, policy) {
        Decision::RefetchOpportunistic
    } else {
        // Verification will fail against the cached set, which is the right
        // outcome — a forged kid should cost the attacker a 401, not the
        // identity provider a request.
        Decision::UseCached
    }
}

/// Why a fetched body was not allowed to replace the cache.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplacementRefusal {
    /// Not JSON, or not a JWKS.
    NotAJwks,
    /// Parsed, but holds no keys.
    NoKeys,
}

impl std::fmt::Display for ReplacementRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReplacementRefusal::NotAJwks => f.write_str("response is not a JWKS"),
            ReplacementRefusal::NoKeys => f.write_str("JWKS contains no keys"),
        }
    }
}

/// May this response replace what is cached?
///
/// ⚠ Validated BEFORE replacing, not after. An identity provider serving an
/// HTML error page — or a maintenance page, or an empty `{"keys":[]}` during a
/// botched rotation — with HTTP 200 would otherwise overwrite a working key set
/// with nothing, and **every request would start failing authentication because
/// the proxy threw its own keys away.** Keeping the old set is strictly better:
/// the worst case is that keys are stale, which the freshness rules already
/// bound.
///
/// Returns the `kid`s found, so the caller can build a [`CacheEntry`].
pub fn acceptable_replacement(body: &str) -> Result<Vec<String>, ReplacementRefusal> {
    let parsed: serde_json::Value =
        serde_json::from_str(body).map_err(|_| ReplacementRefusal::NotAJwks)?;
    let keys = parsed
        .get("keys")
        .and_then(|k| k.as_array())
        .ok_or(ReplacementRefusal::NotAJwks)?;
    if keys.is_empty() {
        return Err(ReplacementRefusal::NoKeys);
    }
    Ok(keys
        .iter()
        .filter_map(|k| k.get("kid").and_then(|v| v.as_str()).map(str::to_string))
        .collect())
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;

    fn entry(fetched_at: u64, kids: &[&str]) -> CacheEntry {
        CacheEntry {
            fetched_at,
            attempted_at: fetched_at,
            key_ids: kids.iter().map(|k| k.to_string()).collect(),
            succeeded: true,
        }
    }

    fn policy() -> CachePolicy {
        CachePolicy::default()
    }

    const T0: u64 = 1_700_000_000;

    // ── the ordinary path ─────────────────────────────────────────────

    #[test]
    fn a_known_kid_against_a_fresh_cache_touches_NO_network() {
        let cached = entry(T0, &["k1"]);
        assert_eq!(decide(Some(&cached), Some("k1"), T0 + 10, &policy()), Decision::UseCached);
    }

    #[test]
    fn nothing_cached_means_fetch_first() {
        assert_eq!(decide(None, Some("k1"), T0, &policy()), Decision::FetchRequired);
    }

    #[test]
    fn a_cache_past_its_max_age_is_refetched() {
        let cached = entry(T0, &["k1"]);
        let p = policy();
        assert_eq!(
            decide(Some(&cached), Some("k1"), T0 + p.cache_max_age_secs - 1, &p),
            Decision::UseCached
        );
        assert_eq!(
            decide(Some(&cached), Some("k1"), T0 + p.cache_max_age_secs, &p),
            Decision::FetchRequired,
            "the boundary is inclusive of expiry"
        );
    }

    #[test]
    fn a_provider_that_has_NEVER_answered_is_asked_once_per_cooldown() {
        // ⚠ The gap `jose` has: with no successful fetch there is no cache to
        // cool down on, so every request against a dead provider starts another
        // attempt — each hanging for the full timeout. Recording the ATTEMPT
        // bounds it.
        let p = policy();
        let failed = CacheEntry {
            fetched_at: 0,
            attempted_at: T0,
            key_ids: vec![],
            succeeded: false,
        };
        for offset in [0u64, 1, 10, 29] {
            assert_eq!(
                decide(Some(&failed), Some("k1"), T0 + offset, &p),
                Decision::RefuseCoolingDown,
                "+{offset}s after a failed first attempt"
            );
        }
        assert_eq!(
            decide(Some(&failed), Some("k1"), T0 + p.cooldown_secs, &p),
            Decision::FetchRequired,
            "one attempt is allowed per cooldown, so an outage still recovers"
        );
    }

    #[test]
    fn refusing_while_cooling_down_costs_the_caller_NOTHING_extra() {
        // The property that makes the refusal safe rather than merely cheap: a
        // stale cache with a dead provider refuses either way. Skipping the
        // fetch changes only who waits for the timeout.
        let p = policy();
        let mut stale = entry(T0, &["k1"]);
        stale.attempted_at = T0 + p.cache_max_age_secs;
        assert_eq!(
            decide(Some(&stale), Some("k1"), T0 + p.cache_max_age_secs, &p),
            Decision::RefuseCoolingDown
        );
        // ...and once the cooldown passes it tries again, so this is a delay,
        // never a permanent refusal.
        assert_eq!(
            decide(Some(&stale), Some("k1"), T0 + p.cache_max_age_secs + p.cooldown_secs, &p),
            Decision::FetchRequired
        );
    }

    #[test]
    fn an_entry_that_never_SUCCEEDED_is_unusable_however_fresh_it_looks() {
        // ⚠ Found by mutation: dropping the `succeeded` check changed nothing,
        // because every failure marker also carries `fetched_at: 0` and so
        // fails the staleness test anyway. The flag was load-bearing only by
        // coincidence of how the marker happens to be built — and `fetched_at:
        // 0` is a magic-value convention one careless edit away from being
        // `now`. This pins the invariant to the flag rather than to the
        // convention.
        let p = policy();
        let lying = CacheEntry {
            fetched_at: T0,     // looks perfectly fresh...
            attempted_at: T0,
            key_ids: vec!["k1".into()],
            succeeded: false,   // ...but no fetch ever succeeded
        };
        assert_eq!(
            decide(Some(&lying), Some("k1"), T0 + 1, &p),
            Decision::RefuseCoolingDown,
            "a fresh-looking entry that never succeeded must not be served"
        );
    }

    #[test]
    fn an_ANONYMOUS_key_set_is_not_mistaken_for_a_failure() {
        // ⚠ `key_ids` is empty for a JWKS holding one key with no `kid`, which
        // is legitimate. Using emptiness as the failure signal would make every
        // such deployment look permanently broken.
        let anonymous = CacheEntry {
            fetched_at: T0,
            attempted_at: T0,
            key_ids: vec![],
            succeeded: true,
        };
        assert_eq!(decide(Some(&anonymous), None, T0 + 1, &policy()), Decision::UseCached);
    }

    #[test]
    fn a_token_naming_NO_kid_never_triggers_a_refetch() {
        // It cannot be shown to be unknown, so treating it as a miss would make
        // every kid-less token an outbound request.
        let cached = entry(T0, &["k1"]);
        assert_eq!(decide(Some(&cached), None, T0 + 60, &policy()), Decision::UseCached);
    }

    // ── ⚠ the amplification guard ─────────────────────────────────────

    #[test]
    fn an_unknown_kid_refetches_ONCE_per_cooldown_however_many_arrive() {
        // ⚠ THE amplification guard. An attacker mints tokens with random kids
        // — free to generate, no valid signature needed. Refetching on each one
        // turns one cheap client into a flood against the identity provider,
        // and when the IdP throttles, every REAL login fails.
        let p = policy();
        let cached = entry(T0, &["k1"]);

        // Inside the cooldown: no request, whatever the attacker sends.
        for (offset, kid) in [(0u64, "x"), (1, "y"), (5, "z"), (29, "w")] {
            assert_eq!(
                decide(Some(&cached), Some(kid), T0 + offset, &p),
                Decision::UseCached,
                "kid {kid} at +{offset}s must not reach the network"
            );
        }

        // Once the cooldown has passed, one refetch is allowed — a real
        // rotation has to be discoverable.
        assert_eq!(
            decide(Some(&cached), Some("x"), T0 + p.cooldown_secs, &p),
            Decision::RefetchOpportunistic
        );
    }

    #[test]
    fn an_unknown_kid_is_OPPORTUNISTIC_not_required() {
        // The distinction matters on the failure path: an unknown kid is far
        // more often a forged token than a rotation, so a failed refetch must
        // leave the cached set usable rather than break verification for
        // everybody.
        let cached = entry(T0, &["k1"]);
        assert_eq!(
            decide(Some(&cached), Some("rotated"), T0 + 60, &policy()),
            Decision::RefetchOpportunistic
        );
        assert_ne!(
            decide(Some(&cached), Some("rotated"), T0 + 60, &policy()),
            Decision::FetchRequired
        );
    }

    #[test]
    fn a_STALE_cache_is_FetchRequired_even_for_an_unknown_kid() {
        // Staleness dominates: the answer is "fetch, and refuse if you cannot",
        // not the softer opportunistic refresh.
        let p = policy();
        let cached = entry(T0, &["k1"]);
        assert_eq!(
            decide(Some(&cached), Some("unknown"), T0 + p.cache_max_age_secs + 1, &p),
            Decision::FetchRequired
        );
    }

    #[test]
    fn a_ZERO_cooldown_still_bounds_nothing_but_is_representable() {
        // A deployment may opt out; the default must not be this.
        let p = CachePolicy { cooldown_secs: 0, ..CachePolicy::default() };
        let cached = entry(T0, &["k1"]);
        assert_eq!(
            decide(Some(&cached), Some("x"), T0, &p),
            Decision::RefetchOpportunistic
        );
        assert_ne!(
            CachePolicy::default().cooldown_secs,
            0,
            "the DEFAULT must bound refetches — asserting the default itself"
        );
    }

    #[test]
    fn a_FAILING_provider_is_not_re_asked_on_every_request() {
        // ⚠ Where this improves on `jose`, which cools down on its SUCCESS
        // timestamp only: while the provider is failing, every unknown-kid
        // request starts another fetch — the amplifier reopened through the
        // failure path, aimed at a provider that is already struggling.
        let p = policy();
        let mut cached = entry(T0, &["k1"]);

        // A refetch is attempted once the cooldown passes...
        assert_eq!(
            decide(Some(&cached), Some("x"), T0 + p.cooldown_secs, &p),
            Decision::RefetchOpportunistic
        );

        // ...it FAILS, so `fetched_at` stays put while `attempted_at` moves.
        cached.attempted_at = T0 + p.cooldown_secs;

        // The next request must not try again immediately, however many
        // unknown kids arrive.
        for offset in [0u64, 1, 10, 29] {
            assert_eq!(
                decide(Some(&cached), Some("y"), T0 + p.cooldown_secs + offset, &p),
                Decision::UseCached,
                "+{offset}s after a failed attempt"
            );
        }
        // And one more attempt is allowed a cooldown later.
        assert_eq!(
            decide(Some(&cached), Some("y"), T0 + 2 * p.cooldown_secs, &p),
            Decision::RefetchOpportunistic
        );
    }

    #[test]
    fn a_STALE_cache_REFUSES_while_attempts_are_cooling_down() {
        // ⚠ This reverses an earlier decision in this same increment, which was
        // that staleness is clock-driven and so should not be rate-limited at
        // all. The argument that changed it: a stale cache with a failing
        // provider refuses the caller EITHER WAY, so the fetch buys nothing and
        // costs a connection plus its full timeout. Rate-limiting it is the
        // same answer, sooner, without the load. The original reasoning was
        // about who can TRIGGER the fetch; what matters here is whether the
        // fetch can change the outcome.
        let p = policy();
        let mut cached = entry(T0, &["k1"]);
        cached.attempted_at = T0 + p.cache_max_age_secs; // an attempt just failed
        assert_eq!(
            decide(Some(&cached), Some("k1"), T0 + p.cache_max_age_secs, &p),
            Decision::RefuseCoolingDown,
            "a stale cache refuses either way, so the fetch would buy nothing"
        );
    }

    #[test]
    fn the_DEFAULTS_match_jose() {
        // Not arbitrary numbers: the TypeScript pipeline uses `jose`'s
        // createRemoteJWKSet, so the two must age keys identically or the same
        // token is live on one pipeline and expired on the other.
        let p = CachePolicy::default();
        assert_eq!(p.cache_max_age_secs, 600, "jose cacheMaxAge");
        assert_eq!(p.cooldown_secs, 30, "jose cooldownDuration");
    }

    // ── ⚠ what may replace the cache ──────────────────────────────────

    #[test]
    fn a_real_JWKS_is_accepted_and_yields_its_kids() {
        let body = r#"{"keys":[{"kty":"RSA","kid":"a"},{"kty":"EC","kid":"b"}]}"#;
        assert_eq!(acceptable_replacement(body), Ok(vec!["a".to_string(), "b".to_string()]));
    }

    #[test]
    fn an_HTML_error_page_served_with_200_may_NOT_replace_the_cache() {
        // ⚠ The outage amplifier. An IdP returning a maintenance page with
        // HTTP 200 would otherwise overwrite a working key set with nothing,
        // and every request would start failing authentication because the
        // proxy threw its own keys away.
        assert_eq!(
            acceptable_replacement("<html><body>502 Bad Gateway</body></html>"),
            Err(ReplacementRefusal::NotAJwks)
        );
    }

    #[test]
    fn an_EMPTY_key_set_may_not_replace_the_cache() {
        // A botched rotation publishing `{"keys":[]}` is valid JSON and a valid
        // JWKS, and accepting it would deauthenticate everyone.
        assert_eq!(
            acceptable_replacement(r#"{"keys":[]}"#),
            Err(ReplacementRefusal::NoKeys)
        );
    }

    #[test]
    fn a_JSON_document_that_is_not_a_JWKS_may_not_replace_the_cache() {
        for body in [
            r#"{"error":"unauthorized"}"#,
            r#"{"keys":"not-an-array"}"#,
            "[]",
            "null",
            "",
        ] {
            assert!(
                acceptable_replacement(body).is_err(),
                "{body:?} was accepted as a key set"
            );
        }
    }

    #[test]
    fn keys_WITHOUT_a_kid_are_kept_but_contribute_no_id() {
        // A single anonymous key is an ordinary JWKS. It must not be discarded,
        // and it must not make every token look like an unknown-kid miss —
        // `knows` answers that separately.
        let body = r#"{"keys":[{"kty":"RSA"}]}"#;
        assert_eq!(acceptable_replacement(body), Ok(vec![]));
        let cached = entry(T0, &[]);
        assert!(cached.knows(None), "a kid-less token matches a kid-less set");
        assert!(!cached.knows(Some("k1")));
    }
}
