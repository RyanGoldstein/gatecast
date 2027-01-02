//! The connection registry's rules (`docs/REGISTRY.md`): per principal, the
//! set of callback URLs of their live connections, in Redis, so a backend can
//! push to a user's connections. Pure: the key and the setting. The Redis
//! calls are `gatecast_proxy::registry`. ⇄ TypeScript `src/registry.ts`.
//!
//!   connect     SADD <key> <callbackUrl>; EXPIRE <key> <ttl>
//!   disconnect  SREM <key> <callbackUrl>; SCARD <key>; DEL <key> when 0
//!   lookup      SMEMBERS <key>
//!
//! `<key>` is `<base>:<principal id>`, `<base>` being
//! [`redis_key_base`](crate::broadcast::redis_key_base) of the key prefix —
//! the pub-sub transport's, unless the route names its own — so keys and the
//! transport's channels agree, and both runtimes write the same bytes.

/// A set's lifetime when the route names none: a day.
pub const DEFAULT_TTL_SECS: u64 = 86_400;

/// A route's `connectionRegistry`, checked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegistryRule {
    /// `None`: the pub-sub Redis's prefix, else `proxy:connections`.
    pub key_prefix: Option<String>,
    pub ttl_secs: u64,
    /// `None`: the pub-sub Redis's URL.
    pub url: Option<String>,
}

impl RegistryRule {
    /// `true`, `false`/absent (`None`) or `{ keyPrefix?, ttlSeconds?, url? }`.
    pub fn from_json(value: Option<&serde_json::Value>) -> Result<Option<Self>, String> {
        match value {
            None | Some(serde_json::Value::Bool(false)) | Some(serde_json::Value::Null) => Ok(None),
            Some(serde_json::Value::Bool(true)) => Ok(Some(RegistryRule { key_prefix: None, ttl_secs: DEFAULT_TTL_SECS, url: None })),
            Some(serde_json::Value::Object(o)) => {
                if let Some(unknown) = o.keys().find(|k| !["keyPrefix", "ttlSeconds", "url"].contains(&k.as_str())) {
                    return Err(format!("connectionRegistry: unknown field {unknown:?}"));
                }
                let text = |name: &str| -> Result<Option<String>, String> {
                    match o.get(name) {
                        None => Ok(None),
                        Some(serde_json::Value::String(s)) if !s.is_empty() => Ok(Some(s.clone())),
                        Some(_) => Err(format!("connectionRegistry.{name} must be a non-empty string")),
                    }
                };
                let ttl_secs = match o.get("ttlSeconds") {
                    None => DEFAULT_TTL_SECS,
                    Some(v) => v.as_u64().filter(|t| *t > 0).ok_or("connectionRegistry.ttlSeconds must be a positive whole number")?,
                };
                Ok(Some(RegistryRule { key_prefix: text("keyPrefix")?, ttl_secs, url: text("url")? }))
            }
            Some(_) => Err("connectionRegistry must be true or an object".into()),
        }
    }
}

/// The Redis key of one principal's set.
pub fn registry_key(prefix: Option<&str>, principal_id: &str) -> String {
    format!("{}:{principal_id}", crate::broadcast::redis_key_base(prefix))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_follow_the_transport_prefix_rule() {
        assert_eq!(registry_key(None, "u1"), "proxy:connections:u1");
        assert_eq!(registry_key(Some(""), "u1"), "proxy:connections:u1");
        assert_eq!(registry_key(Some("app:dev:"), "u1"), "app:dev:u1");
        assert_eq!(registry_key(Some("app:dev"), "u1"), "app:dev:u1");
        assert_eq!(registry_key(Some("a::"), "u1"), "a::u1");
    }
}
