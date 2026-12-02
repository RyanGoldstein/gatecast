#![allow(non_snake_case)]
//! The fleet store (`limits.store: "redis"`, `docs/LIMITS.md` §2), as
//! TypeScript's `test/rate-store.test.ts`:
//! - ⚠ with Redis unreachable, this process's buckets decide (the limit still
//!   holds);
//! - live (set RATE_REDIS_URL): two instances share one bucket.
//!
//! `RATE_REDIS_URL=redis://127.0.0.1:16379 cargo test -p gatecast-proxy --test rate_store`

use gatecast_core::rate_limit::{Caller, Counted, Limiter, RateLimit};
use gatecast_proxy::rate_store::RateLimiter;

fn limiter() -> Limiter {
    let limit = RateLimit::from_json(&serde_json::json!({ "name": "n", "count": "requests", "key": "global", "rate": "1/min", "burst": 2 })).unwrap();
    Limiter::new(vec![limit]).unwrap()
}

async fn allowed(limiter: &RateLimiter) -> bool {
    let buckets = {
        let header = |_: &str| None;
        let caller = Caller { address: Some("198.51.100.1"), user: None, route: "r", header: &header };
        limiter.limiter.buckets(Counted::Requests, "/", &caller)
    };
    limiter.check(buckets).await.is_none()
}

#[tokio::test]
async fn redis_unreachable_the_local_bucket_decides() {
    let limiter = RateLimiter::fleet(limiter(), "redis://127.0.0.1:1", Some("gc")).unwrap();
    let mut decisions = Vec::new();
    for _ in 0..4 {
        decisions.push(allowed(&limiter).await);
    }
    assert_eq!(decisions, vec![true, true, false, false]);
}

#[tokio::test]
async fn LIVE_two_instances_draw_from_one_bucket() {
    let Ok(url) = std::env::var("RATE_REDIS_URL") else { return };
    let prefix = format!("gc-test-{}", gatecast_core::rate_limit::now_us());
    let a = RateLimiter::fleet(limiter(), &url, Some(&prefix)).unwrap();
    let b = RateLimiter::fleet(limiter(), &url, Some(&prefix)).unwrap();
    let decisions = vec![allowed(&a).await, allowed(&b).await, allowed(&a).await, allowed(&b).await];
    assert_eq!(decisions, vec![true, true, false, false]);
}
