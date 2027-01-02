//! The connection registry's Redis calls (`docs/REGISTRY.md`): per principal,
//! the set of callback URLs of their live connections. The key and the
//! setting are `gatecast_core::registry`; this makes the calls, best effort
//! (a failure is logged, the connection served anyway). ⇄ TypeScript
//! `ConnectionRegistry` (`src/registry.ts`).
//!
//!   connect     SADD <key> <callbackUrl>; EXPIRE <key> <ttl>
//!   disconnect  SREM <key> <callbackUrl>; SCARD <key>; DEL <key> when 0
//!   lookup      SMEMBERS <key>

use gatecast_core::registry::{registry_key, RegistryRule};

/// One registry over one Redis.
pub struct ConnectionRegistry {
    key_prefix: Option<String>,
    ttl_secs: u64,
    redis: crate::pubsub::redis::RedisLists,
}

impl ConnectionRegistry {
    /// `url` and `key_prefix` are the rule's, else the pub-sub Redis's
    /// (`default_url`, `default_prefix`). No URL at all is an error.
    pub fn new(rule: &RegistryRule, default_url: Option<&str>, default_prefix: Option<&str>) -> Result<Self, String> {
        let url = rule.url.as_deref().or(default_url).ok_or("connectionRegistry needs a Redis: its url, or the pub-sub Redis")?;
        Ok(ConnectionRegistry {
            key_prefix: rule.key_prefix.clone().or_else(|| default_prefix.map(str::to_string)),
            ttl_secs: rule.ttl_secs,
            redis: crate::pubsub::redis::RedisLists::new(url)?,
        })
    }

    pub fn key(&self, principal_id: &str) -> String {
        registry_key(self.key_prefix.as_deref(), principal_id)
    }

    /// A connection opened.
    pub async fn connected(&self, principal_id: &str, callback_url: &str) -> Result<(), String> {
        self.redis.sadd_expire(&self.key(principal_id), callback_url, self.ttl_secs).await
    }

    /// A connection closed.
    pub async fn disconnected(&self, principal_id: &str, callback_url: &str) -> Result<(), String> {
        self.redis.srem_or_del(&self.key(principal_id), callback_url).await
    }

    /// The callback URLs of a principal's live connections (any instance).
    pub async fn lookup(&self, principal_id: &str) -> Result<Vec<String>, String> {
        self.redis.smembers(&self.key(principal_id)).await
    }
}
