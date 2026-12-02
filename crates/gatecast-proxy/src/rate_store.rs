//! Where rate-limit buckets live (`docs/LIMITS.md` §2): this process, or Redis
//! for the whole fleet (`store: "redis"`), falling back to this process when
//! Redis cannot answer in time. ⇄ TypeScript `rate-store.ts`.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use gatecast_core::rate_limit::{now_us, retry_after_secs, Bucket, Decision, Limited, Limiter};

use crate::pubsub::redis::RedisLists;

/// How long one Redis step may take before the local bucket answers instead.
pub const FLEET_STEP: Duration = Duration::from_millis(50);
/// After a Redis failure, how long the local buckets answer alone.
pub const FLEET_RETRY: Duration = Duration::from_secs(5);

struct Fleet {
    redis: RedisLists,
    key_base: String,
    down_until: Mutex<Option<Instant>>,
}

/// The configured limits, with their store.
pub struct RateLimiter {
    pub limiter: Limiter,
    fleet: Option<Fleet>,
}

impl RateLimiter {
    /// Buckets in this process only.
    pub fn local(limiter: Limiter) -> Self {
        RateLimiter { limiter, fleet: None }
    }

    /// Buckets in Redis (`url`, keys under `redis_key_base(key_prefix)`).
    pub fn fleet(limiter: Limiter, url: &str, key_prefix: Option<&str>) -> Result<Self, String> {
        Ok(RateLimiter {
            limiter,
            fleet: Some(Fleet {
                redis: RedisLists::new(url)?,
                key_base: gatecast_core::broadcast::redis_key_base(key_prefix),
                down_until: Mutex::new(None),
            }),
        })
    }

    /// The same store, with `more` limits (a route's own) beside these.
    pub fn with_limits(self, more: Vec<gatecast_core::rate_limit::RateLimit>) -> Result<Self, String> {
        if more.is_empty() {
            return Ok(self);
        }
        let mut all = self.limiter.limits().to_vec();
        all.extend(more);
        Ok(RateLimiter { limiter: Limiter::new(all)?, fleet: self.fleet })
    }

    pub fn counts(&self, counted: gatecast_core::rate_limit::Counted) -> bool {
        self.limiter.counts(counted)
    }

    /// Draw from each bucket in order; the first refusal wins. Take the
    /// buckets with `limiter.buckets(…)` first: they are owned, so nothing
    /// borrowed from the request is held across the store's await.
    pub async fn check(&self, buckets: Vec<Bucket>) -> Option<Limited> {
        for bucket in buckets {
            let decision = match &self.fleet {
                None => self.limiter.check_local(&bucket, now_us()),
                Some(fleet) => match fleet.check(&bucket).await {
                    Ok(decision) => decision,
                    Err(why) => {
                        if let Some(why) = why {
                            gatecast_core::dp_error!("gatecast-proxy: rate-limit store: {why}; local buckets answer for {}s", FLEET_RETRY.as_secs());
                            crate::telemetry::instruments().limits_store_errors.add(1, &[]);
                        }
                        self.limiter.check_local(&bucket, now_us())
                    }
                },
            };
            if let Decision::Refuse { retry_after_us } = decision {
                return Some(Limited { name: bucket.name, retry_after_secs: retry_after_secs(retry_after_us) });
            }
        }
        None
    }
}

impl Fleet {
    /// `Err(Some(why))`: Redis failed now; `Err(None)`: it is resting after a failure.
    async fn check(&self, bucket: &Bucket) -> Result<Decision, Option<String>> {
        if self.down_until.lock().expect("fleet").is_some_and(|until| Instant::now() < until) {
            return Err(None);
        }
        let key = format!("{}:ratelimit:{}", self.key_base, bucket.id);
        match self.redis.gcra(&key, bucket.interval_us, bucket.burst, FLEET_STEP).await {
            Ok(None) => Ok(Decision::Allow { tat: 0 }),
            Ok(Some(retry_after_us)) => Ok(Decision::Refuse { retry_after_us }),
            Err(why) => {
                *self.down_until.lock().expect("fleet") = Some(Instant::now() + FLEET_RETRY);
                Err(Some(why))
            }
        }
    }
}

/// The limiter for a `limits` block: `None` without rate limits. `redis`: the
/// pub-sub transport's Redis (`url`, key prefix), which `store: "redis"` needs.
pub fn build(
    limiter: Option<Limiter>,
    store: gatecast_core::rate_limit::Store,
    redis: Option<(&str, Option<&str>)>,
) -> Result<Option<std::sync::Arc<RateLimiter>>, String> {
    let Some(limiter) = limiter else { return Ok(None) };
    Ok(Some(std::sync::Arc::new(match store {
        gatecast_core::rate_limit::Store::Local => RateLimiter::local(limiter),
        gatecast_core::rate_limit::Store::Redis => {
            let (url, prefix) = redis.ok_or("limits.store \"redis\" needs the pub-sub transport's Redis (its url)")?;
            RateLimiter::fleet(limiter, url, prefix)?
        }
    })))
}
