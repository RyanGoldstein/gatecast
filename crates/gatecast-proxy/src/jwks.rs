//! Fetching a JWKS: the I/O half, wrapped around `gatecast_core::jwks`'s decisions.
//!
//! The state machine says *whether* to touch the network; this does it, and
//! holds the three properties that only exist once there is a real socket:
//!
//! - ⚠ **HTTPS only.** Keys fetched over plain HTTP can be substituted by
//!   anyone on the path, and substituted keys mean forged tokens verify — a
//!   total authentication bypass with no trace in this service's logs. `jose`
//!   does NOT restrict the scheme (checked, not assumed), so this is a genuine
//!   divergence: loopback is allowed for local development, nothing else is.
//! - ⚠ **Single-flight per URI.** A cold start under load must produce ONE
//!   fetch, not one per in-flight request. Without it, the first burst after a
//!   deploy is an unintentional stampede against the identity provider —
//!   exactly when the fleet is least able to absorb the latency.
//! - ⚠ **A bounded response.** A JWKS is a few kilobytes; anything claiming to
//!   be one and arriving by the megabyte is either broken or hostile, and
//!   reading it to completion first is how a proxy runs out of memory on
//!   somebody else's behalf.
//!
//! Every attempt updates `attempted_at` whether or not it succeeds, which is
//! what keeps a failing provider from being re-asked on every request.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use gatecast_core::jwks::{acceptable_replacement, decide, CacheEntry, CachePolicy, Decision};
use http_body_util::{BodyExt, Empty, Limited};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use tokio::sync::Mutex;

/// `jose`'s `timeoutDuration` default, so neither pipeline hangs longer than
/// the other on an unresponsive provider.
const FETCH_TIMEOUT: Duration = Duration::from_secs(5);

/// Generous for a document that holds a handful of public keys.
const MAX_JWKS_BYTES: usize = 512 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JwksError {
    /// ⚠ The URI is not one keys may be trusted from.
    InsecureUri(String),
    Unreachable(String),
    /// Reached, but the response may not replace what is cached.
    Unusable(String),
    /// Nothing cached and the fetch failed. ⚠ The ONLY correct response is to
    /// refuse the request — never to proceed unauthenticated.
    NoKeysAvailable,
    /// Nothing usable and a fetch was attempted too recently to try again.
    ///
    /// A distinct variant so an operator can tell "the provider is down" from
    /// "we are deliberately not asking right now" — the second is this cache
    /// protecting the first.
    CoolingDown,
}

impl std::fmt::Display for JwksError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JwksError::InsecureUri(uri) => {
                write!(f, "refusing to fetch keys over an untrusted transport: {uri}")
            }
            JwksError::Unreachable(why) => write!(f, "JWKS unreachable: {why}"),
            JwksError::Unusable(why) => write!(f, "JWKS unusable: {why}"),
            JwksError::NoKeysAvailable => f.write_str("no verification keys available"),
            JwksError::CoolingDown => {
                f.write_str("no verification keys available; not re-asking the provider yet")
            }
        }
    }
}

/// ⚠ May keys be trusted from this URI?
///
/// HTTPS, or loopback for local development. Anything else means an on-path
/// attacker chooses the verification keys, and therefore chooses who you think
/// the caller is.
pub fn is_trustworthy_uri(uri: &str) -> bool {
    if uri.starts_with("https://") {
        return true;
    }
    let Some(rest) = uri.strip_prefix("http://") else {
        return false;
    };
    // ⚠ An IPv6 literal is bracketed and full of colons, so splitting on `:`
    // first turns `[::1]:8080` into `[`. The brackets are the delimiter.
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let host = if let Some(rest) = authority.strip_prefix('[') {
        match rest.split_once(']') {
            Some((inside, _port)) => inside,
            None => return false, // unterminated bracket
        }
    } else {
        authority.split(':').next().unwrap_or("")
    };
    // Exact hosts only — `localhost.evil.com` is not loopback.
    matches!(host, "localhost" | "127.0.0.1" | "::1")
}

type HttpsClient = Client<
    hyper_rustls::HttpsConnector<hyper_util::client::legacy::connect::HttpConnector>,
    Empty<Bytes>,
>;

/// One URI's cached key set, and the lock that serialises fetches for it.
#[derive(Default)]
struct Slot {
    entry: Option<CacheEntry>,
    body: Option<String>,
}

pub struct JwksCache {
    slots: std::sync::Mutex<HashMap<String, Arc<Mutex<Slot>>>>,
    policy: CachePolicy,
    client: HttpsClient,
}

impl JwksCache {
    pub fn new(policy: CachePolicy) -> Self {
        let connector = { crate::ensure_crypto_provider(); hyper_rustls::HttpsConnectorBuilder::new() }
            .with_webpki_roots()
            .https_or_http()
            .enable_http1()
            .build();
        JwksCache {
            slots: std::sync::Mutex::new(HashMap::new()),
            policy,
            client: Client::builder(TokioExecutor::new()).build(connector),
        }
    }

    /// The key set to verify a token carrying `kid` against.
    ///
    /// ⚠ Returns an error rather than an empty key set when nothing is
    /// available. An empty JWKS would make every token fail with
    /// "no matching key", which reads like a forgery in the logs and hides an
    /// outage behind what looks like an attack.
    pub async fn keys_for(
        &self,
        uri: &str,
        kid: Option<&str>,
        now: u64,
    ) -> Result<String, JwksError> {
        if !is_trustworthy_uri(uri) {
            return Err(JwksError::InsecureUri(uri.to_string()));
        }

        let slot = {
            let mut slots = self.slots.lock().expect("jwks slot map");
            Arc::clone(slots.entry(uri.to_string()).or_default())
        };

        // ⚠ Single-flight: held across the fetch, so concurrent callers for the
        // same URI wait for one request rather than starting their own. They
        // re-read the decision afterwards and normally find a fresh cache.
        let mut slot = slot.lock().await;

        match decide(slot.entry.as_ref(), kid, now, &self.policy) {
            Decision::UseCached => {
                slot.body.clone().ok_or(JwksError::NoKeysAvailable)
            }
            // ⚠ Refused without a request. The caller would be refused anyway,
            // so the fetch could not change the outcome — it would only cost a
            // connection attempt and its timeout, against a provider already
            // known to be failing.
            Decision::RefuseCoolingDown => Err(JwksError::CoolingDown),
            Decision::FetchRequired => {
                match self.fetch_into(&mut slot, uri, now).await {
                    Ok(()) => slot.body.clone().ok_or(JwksError::NoKeysAvailable),
                    // Nothing usable is cached, so there is no fallback and no
                    // question about what to do: refuse.
                    Err(err) => Err(err),
                }
            }
            Decision::RefetchOpportunistic => {
                // An unknown kid is far more often a forged token than a
                // rotation, so a failed refresh must not break verification for
                // everybody else — the cached set stays in play.
                let _ = self.fetch_into(&mut slot, uri, now).await;
                slot.body.clone().ok_or(JwksError::NoKeysAvailable)
            }
        }
    }

    /// Fetch, validate, and replace the slot's contents only if it is usable.
    async fn fetch_into(&self, slot: &mut Slot, uri: &str, now: u64) -> Result<(), JwksError> {
        // ⚠ Recorded BEFORE the attempt and whatever the outcome: the cooldown
        // has to bound attempts, not successes, or a failing provider is asked
        // again on every request. A URI that has NEVER succeeded gets a marker
        // entry for the same reason — otherwise there is nothing to cool down
        // on, and a dead provider is asked by every request that arrives.
        match slot.entry.as_mut() {
            Some(entry) => entry.attempted_at = now,
            None => {
                slot.entry = Some(CacheEntry {
                    fetched_at: 0,
                    attempted_at: now,
                    key_ids: Vec::new(),
                    succeeded: false,
                })
            }
        }

        let body = self.get(uri).await?;
        let key_ids = acceptable_replacement(&body)
            .map_err(|why| JwksError::Unusable(why.to_string()))?;

        // Only now is the old set replaced. A maintenance page served with 200
        // must not deauthenticate everybody.
        slot.entry =
            Some(CacheEntry { fetched_at: now, attempted_at: now, key_ids, succeeded: true });
        slot.body = Some(body);
        Ok(())
    }

    async fn get(&self, uri: &str) -> Result<String, JwksError> {
        let request = http::Request::builder()
            .uri(uri)
            .header("accept", "application/json")
            .body(Empty::<Bytes>::new())
            .map_err(|err| JwksError::Unreachable(err.to_string()))?;

        let response = tokio::time::timeout(FETCH_TIMEOUT, self.client.request(request))
            .await
            .map_err(|_| JwksError::Unreachable("timed out".into()))?
            .map_err(|err| JwksError::Unreachable(err.to_string()))?;

        if !response.status().is_success() {
            return Err(JwksError::Unreachable(format!("status {}", response.status())));
        }

        // ⚠ Bounded before it is read, not after.
        let bytes = Limited::new(response.into_body(), MAX_JWKS_BYTES)
            .collect()
            .await
            .map_err(|_| JwksError::Unusable(format!("larger than {MAX_JWKS_BYTES} bytes")))?
            .to_bytes();

        String::from_utf8(bytes.to_vec())
            .map_err(|_| JwksError::Unusable("response is not UTF-8".into()))
    }
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;

    #[test]
    fn HTTPS_is_trusted_and_plain_HTTP_is_not() {
        // ⚠ Keys fetched over plain HTTP can be substituted by anyone on the
        // path, and substituted keys mean forged tokens verify.
        assert!(is_trustworthy_uri("https://idp.example.com/.well-known/jwks.json"));
        assert!(!is_trustworthy_uri("http://idp.example.com/jwks"));
        assert!(!is_trustworthy_uri("ftp://idp.example.com/jwks"));
        assert!(!is_trustworthy_uri("file:///etc/keys.json"));
        assert!(!is_trustworthy_uri("//idp.example.com/jwks"));
        assert!(!is_trustworthy_uri(""));
    }

    #[test]
    fn LOOPBACK_over_http_is_allowed_for_local_development() {
        assert!(is_trustworthy_uri("http://localhost:8080/jwks"));
        assert!(is_trustworthy_uri("http://127.0.0.1:8080/jwks"));
        assert!(is_trustworthy_uri("http://[::1]:8080/jwks"));
        assert!(is_trustworthy_uri("http://[::1]/jwks"));
    }

    #[test]
    fn an_IPv6_literal_is_parsed_by_its_BRACKETS_not_its_colons() {
        // ⚠ Found by the loopback test itself: splitting the authority on `:`
        // turns `[::1]:8080` into `[`, so every IPv6 URL was misread. A
        // non-loopback IPv6 host must still be refused over http.
        assert!(!is_trustworthy_uri("http://[2001:db8::1]:8080/jwks"));
        assert!(is_trustworthy_uri("https://[2001:db8::1]:8080/jwks"));
        // An unterminated bracket is not a host anybody should be trusted from.
        assert!(!is_trustworthy_uri("http://[::1:8080/jwks"));
    }

    #[test]
    fn a_host_that_merely_STARTS_WITH_localhost_is_not_loopback() {
        // ⚠ `localhost.evil.com` resolves to whatever its owner wants. A prefix
        // test here would hand key selection to an attacker who can register a
        // subdomain.
        assert!(!is_trustworthy_uri("http://localhost.evil.com/jwks"));
        assert!(!is_trustworthy_uri("http://127.0.0.1.evil.com/jwks"));
        assert!(!is_trustworthy_uri("http://notlocalhost/jwks"));
    }

    #[tokio::test]
    async fn an_INSECURE_uri_is_refused_before_any_request_is_made() {
        let cache = JwksCache::new(CachePolicy::default());
        // The host does not exist; if this returned `Unreachable` it would mean
        // a connection had been attempted before the scheme was checked.
        let err = cache
            .keys_for("http://idp.invalid/jwks", Some("k1"), 1_700_000_000)
            .await
            .unwrap_err();
        assert!(matches!(err, JwksError::InsecureUri(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn an_unreachable_provider_yields_an_error_NOT_an_empty_key_set() {
        // ⚠ An empty JWKS would make every token fail with "no matching key",
        // which reads like a forgery in the logs and hides an outage behind
        // what looks like an attack.
        let cache = JwksCache::new(CachePolicy::default());
        let err = cache
            .keys_for("https://idp.invalid./jwks", Some("k1"), 1_700_000_000)
            .await
            .unwrap_err();
        assert!(
            matches!(err, JwksError::Unreachable(_) | JwksError::NoKeysAvailable),
            "got {err:?}"
        );
    }
}

#[cfg(test)]
#[allow(non_snake_case)]
mod server_tests {
    use super::*;
    use std::convert::Infallible;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A JWKS endpoint that counts hits and can be told what to serve.
    ///
    /// Counting is the point: most of what this module promises is about how
    /// OFTEN the network is touched, which no assertion on a return value can
    /// show.
    async fn start_jwks(body: &'static str, status: u16) -> (String, Arc<AtomicUsize>) {
        let hits = Arc::new(AtomicUsize::new(0));
        let listener =
            tokio::net::TcpListener::bind::<std::net::SocketAddr>("127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
        let addr = listener.local_addr().unwrap();
        let counter = Arc::clone(&hits);
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else { continue };
                let counter = Arc::clone(&counter);
                tokio::spawn(async move {
                    let service = hyper::service::service_fn(move |_req| {
                        let counter = Arc::clone(&counter);
                        async move {
                            counter.fetch_add(1, Ordering::SeqCst);
                            Ok::<_, Infallible>(
                                http::Response::builder()
                                    .status(status)
                                    .body(http_body_util::Full::new(Bytes::from(body)))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                        .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        // Loopback, so `http://` is permitted — the one exemption.
        (format!("http://127.0.0.1:{}/jwks", addr.port()), hits)
    }

    const KEYS: &str = r#"{"keys":[{"kty":"RSA","kid":"k1","n":"x","e":"AQAB"}]}"#;
    const T0: u64 = 1_700_000_000;

    #[tokio::test]
    async fn a_known_kid_is_fetched_ONCE_however_many_requests_arrive() {
        let (uri, hits) = start_jwks(KEYS, 200).await;
        let cache = JwksCache::new(CachePolicy::default());

        for offset in 0..50u64 {
            assert!(cache.keys_for(&uri, Some("k1"), T0 + offset).await.is_ok());
        }
        assert_eq!(hits.load(Ordering::SeqCst), 1, "50 requests, one fetch");
    }

    #[tokio::test]
    async fn CONCURRENT_cold_requests_produce_ONE_fetch() {
        // ⚠ Single-flight. Without it the first burst after a deploy is a
        // stampede against the identity provider, exactly when the fleet is
        // least able to absorb the latency.
        let (uri, hits) = start_jwks(KEYS, 200).await;
        let cache = Arc::new(JwksCache::new(CachePolicy::default()));

        let mut tasks = Vec::new();
        for _ in 0..25 {
            let cache = Arc::clone(&cache);
            let uri = uri.clone();
            tasks.push(tokio::spawn(
                async move { cache.keys_for(&uri, Some("k1"), T0).await.is_ok() },
            ));
        }
        for task in tasks {
            assert!(task.await.unwrap());
        }
        assert_eq!(hits.load(Ordering::SeqCst), 1, "25 concurrent cold requests, one fetch");
    }

    #[tokio::test]
    async fn an_UNKNOWN_kid_flood_is_bounded_by_the_cooldown() {
        // ⚠ The amplifier. Unknown kids are free for an attacker to generate
        // and need no valid signature.
        let (uri, hits) = start_jwks(KEYS, 200).await;
        let cache = JwksCache::new(CachePolicy::default());

        cache.keys_for(&uri, Some("k1"), T0).await.unwrap();
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        // 100 forged kids inside one cooldown window.
        for i in 0..100u64 {
            let kid = format!("forged-{i}");
            let _ = cache.keys_for(&uri, Some(&kid), T0 + (i % 30)).await;
        }
        assert_eq!(
            hits.load(Ordering::SeqCst),
            1,
            "100 forged kids must not become 100 requests to the provider"
        );

        // A real rotation is still discoverable once the window passes.
        let _ = cache.keys_for(&uri, Some("rotated"), T0 + 30).await;
        assert_eq!(hits.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn an_OVERSIZED_response_is_refused_and_does_not_replace_the_cache() {
        // ⚠ Found by mutation: nothing exercised the size cap, so raising it to
        // `usize::MAX` passed every test. A JWKS is a few kilobytes; anything
        // arriving by the megabyte is broken or hostile, and reading it to
        // completion first is how a proxy runs out of memory on somebody
        // else's behalf.
        const HUGE: &str = "";
        // Built at runtime rather than as a literal: 512 KiB of source is not
        // a reasonable thing to put in a file.
        let body: &'static str = Box::leak(
            format!(r#"{{"keys":[{{"kty":"RSA","kid":"k1","n":"{}"}}]}}"#, "A".repeat(600 * 1024))
                .into_boxed_str(),
        );
        let _ = HUGE;
        let (uri, _) = start_jwks(body, 200).await;
        let cache = JwksCache::new(CachePolicy::default());

        let err = cache.keys_for(&uri, Some("k1"), T0).await.unwrap_err();
        assert!(matches!(err, JwksError::Unusable(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn an_oversized_response_does_not_evict_a_GOOD_key_set() {
        // The cap must refuse the body, not the cache.
        let (good_uri, _) = start_jwks(KEYS, 200).await;
        let cache = JwksCache::new(CachePolicy::default());
        let keys = cache.keys_for(&good_uri, Some("k1"), T0).await.unwrap();

        let body: &'static str = Box::leak(
            format!(r#"{{"keys":[{{"kty":"RSA","kid":"k1","n":"{}"}}]}}"#, "A".repeat(600 * 1024))
                .into_boxed_str(),
        );
        let (big_uri, _) = start_jwks(body, 200).await;
        assert!(cache.keys_for(&big_uri, Some("k1"), T0).await.is_err());
        assert_eq!(cache.keys_for(&good_uri, Some("k1"), T0 + 1).await.unwrap(), keys);
    }

    #[tokio::test]
    async fn a_MAINTENANCE_PAGE_does_not_replace_a_working_key_set() {
        // ⚠ Served with 200. Replacing the cache with it would deauthenticate
        // everybody because the proxy threw its own keys away.
        let (good_uri, _) = start_jwks(KEYS, 200).await;
        let cache = JwksCache::new(CachePolicy::default());
        let keys = cache.keys_for(&good_uri, Some("k1"), T0).await.unwrap();
        assert!(keys.contains("k1"));

        let (bad_uri, _) = start_jwks("<html>we'll be right back</html>", 200).await;
        let err = cache.keys_for(&bad_uri, Some("k1"), T0).await.unwrap_err();
        assert!(matches!(err, JwksError::Unusable(_)), "got {err:?}");

        // The good URI's cache is untouched and still serving.
        assert_eq!(cache.keys_for(&good_uri, Some("k1"), T0 + 1).await.unwrap(), keys);
    }

    #[tokio::test]
    async fn a_FAILING_provider_is_asked_once_per_cooldown_not_once_per_request() {
        // ⚠ Where this improves on `jose` twice over. `jose` cools down on its
        // SUCCESS timestamp, and has no cache at all until a fetch has
        // succeeded once — so a provider that is simply DOWN is asked again by
        // every request that arrives, each hanging for the full timeout.
        //
        // An earlier version of this test asserted the gap ("a URI that never
        // succeeded has no cache to cool down on"). It is kept, inverted,
        // because the gap is what motivated the fix.
        let (dead_uri, dead_hits) = start_jwks("nope", 500).await;
        let cache = JwksCache::new(CachePolicy::default());

        for i in 0..30u64 {
            let err = cache.keys_for(&dead_uri, Some("k1"), T0 + (i % 20)).await.unwrap_err();
            assert!(
                matches!(err, JwksError::Unreachable(_) | JwksError::CoolingDown),
                "got {err:?}"
            );
        }
        assert_eq!(
            dead_hits.load(Ordering::SeqCst),
            1,
            "30 requests against a dead provider must produce ONE attempt"
        );

        // The outage still recovers: one more attempt is allowed per cooldown.
        let _ = cache.keys_for(&dead_uri, Some("k1"), T0 + 30).await;
        assert_eq!(dead_hits.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_healthy_provider_is_UNAFFECTED_by_another_one_failing() {
        // The cooldown is per URI. One bad identity provider must not stop
        // another from serving.
        let (dead_uri, _) = start_jwks("nope", 500).await;
        let (good_uri, good_hits) = start_jwks(KEYS, 200).await;
        let cache = JwksCache::new(CachePolicy::default());

        for i in 0..10u64 {
            let _ = cache.keys_for(&dead_uri, Some("k1"), T0 + i).await;
            assert!(cache.keys_for(&good_uri, Some("k1"), T0 + i).await.is_ok());
        }
        assert_eq!(good_hits.load(Ordering::SeqCst), 1);
    }
}
