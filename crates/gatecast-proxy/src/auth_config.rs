//! The built-in auth methods' settings as JSON — TypeScript's `authConfig`
//! shape (camelCase, keyed by plugin name) — read onto a `ProxyConfig`.
//!
//! The native listener in a TypeScript server serves a route with `auth` in
//! Rust only when Rust decides it EXACTLY as the TypeScript plugin would. So
//! this reads each method's settings strictly and says, per method, whether it
//! can: an unknown field, a value of the wrong type, or a setting Rust reads
//! differently makes that method unservable here, and every route naming it is
//! handed to TypeScript. ⚠ Never the reverse — a setting Rust cannot read must
//! never become a route served with less checking than TypeScript would do.
//!
//! What each method needs, as the TypeScript plugin decides it:
//!
//! - `oidc` — a `jwksUri` (without one TypeScript refuses every request).
//!   No clock leeway: TypeScript's verifier allows none, where `gatecast-server`
//!   defaults to 60 s.
//! - `signed` — `keys` and an `audience` (without both, TypeScript refuses).
//! - `internal`, `mtls` — nothing; their defaults are a policy.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::Value;

use crate::auth::{
    InternalAuthConfig, MtlsSettings, OidcConfig, OidcSettings, SignedSettings, INTERNAL_METHOD,
    MTLS_METHOD, OIDC_METHOD, SIGNED_METHOD,
};

/// TypeScript's `OidcConfig`.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct OidcFile {
    jwks_uri: Option<String>,
    issuer: Option<String>,
    audience: Option<String>,
    user_claim: Option<String>,
    token_sources: Option<Vec<String>>,
    cookie_name: Option<String>,
    query_param: Option<String>,
    header_name: Option<String>,
    subprotocol_prefix: Option<String>,
}

/// TypeScript's `InternalAuthConfig`.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct InternalFile {
    /// Comma-separated; `private` is loopback plus RFC 1918.
    cidrs: Option<String>,
    principal_header: Option<String>,
    claims_header: Option<String>,
}

/// TypeScript's `SignedConfig`.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct SignedFile {
    keys: Option<Vec<Value>>,
    audience: Option<String>,
    max_lifetime_sec: Option<u64>,
    leeway_sec: Option<u64>,
    user_claim: Option<String>,
    cookie_name: Option<String>,
}

/// TypeScript's `MtlsConfig`.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct MtlsFile {
    header: Option<String>,
    allowed_subjects: Option<Vec<String>>,
    allowed_issuers: Option<Vec<String>>,
    principal_from: Option<String>,
}

/// The settings read, and which methods Rust can perform with them.
#[derive(Debug, Default)]
pub struct AuthPluginConfig {
    oidc: Option<OidcSettings>,
    internal: Option<(Vec<String>, InternalAuthConfig)>,
    signed: Option<SignedSettings>,
    mtls: Option<MtlsSettings>,
    /// Every built-in method, with why it cannot be served here when it cannot.
    pub methods: BTreeMap<&'static str, Result<(), String>>,
}

impl AuthPluginConfig {
    /// Read `{ oidc?, internal?, signed?, mtls? }`. Other keys (custom plugins'
    /// settings) are ignored — a route naming a custom plugin is handed over
    /// anyway. Never fails: what cannot be read is a method marked unservable.
    pub fn from_json(json: &str) -> AuthPluginConfig {
        let mut out = AuthPluginConfig::default();
        let all: serde_json::Map<String, Value> = match serde_json::from_str(json) {
            Ok(Value::Object(map)) => map,
            other => {
                let why = match other {
                    Ok(_) => "authConfig is not an object".to_string(),
                    Err(err) => format!("authConfig: {err}"),
                };
                for method in [OIDC_METHOD, INTERNAL_METHOD, SIGNED_METHOD, MTLS_METHOD] {
                    out.methods.insert(method, Err(why.clone()));
                }
                return out;
            }
        };
        let section = |name: &str| all.get(name).cloned().unwrap_or(Value::Object(Default::default()));

        let oidc = read::<OidcFile>(section(OIDC_METHOD)).and_then(|file| {
            if let Some(names) = &file.token_sources {
                let refs: Vec<&str> = names.iter().map(String::as_str).collect();
                let unknown = gatecast_core::token::unknown_token_sources(&refs);
                if !unknown.is_empty() {
                    return Err(format!("unknown token sources: {}", unknown.join(", ")));
                }
            }
            // TypeScript reads an empty cookie, query or header name as unset
            // (the default applies); an empty issuer, audience, claim or prefix
            // it reads some other way — not modelled, so not served here.
            let named = |value: Option<String>| value.filter(|v| !v.is_empty());
            for (field, value) in [
                ("jwksUri", &file.jwks_uri),
                ("issuer", &file.issuer),
                ("audience", &file.audience),
                ("userClaim", &file.user_claim),
                ("subprotocolPrefix", &file.subprotocol_prefix),
            ] {
                if value.as_deref() == Some("") {
                    return Err(format!("{field} is empty"));
                }
            }
            let config = OidcConfig {
                jwks_uri: file.jwks_uri,
                issuer: file.issuer,
                audience: file.audience,
                user_claim: file.user_claim,
                token_sources: file.token_sources,
                cookie_name: named(file.cookie_name),
                query_param: named(file.query_param),
                header_name: named(file.header_name),
                subprotocol_prefix: file.subprotocol_prefix,
                // TypeScript's verifier allows no clock skew.
                leeway_secs: Some(0),
            };
            OidcSettings::from_config(&config)?.ok_or_else(|| "no jwksUri".to_string())
        });
        out.methods.insert(OIDC_METHOD, oidc.as_ref().map(|_| ()).map_err(Clone::clone));
        out.oidc = oidc.ok();

        let internal = read::<InternalFile>(section(INTERNAL_METHOD)).map(|file| {
            let rules = gatecast_core::config::split_list(file.cidrs.as_deref());
            (
                gatecast_core::net::expand_rules(&rules),
                InternalAuthConfig { principal_header: file.principal_header, claims_header: file.claims_header },
            )
        });
        out.methods.insert(INTERNAL_METHOD, internal.as_ref().map(|_| ()).map_err(Clone::clone));
        out.internal = internal.ok();

        let signed = read::<SignedFile>(section(SIGNED_METHOD)).and_then(|file| {
            let keys = file.keys.filter(|k| !k.is_empty()).ok_or("no keys")?;
            let audience = file.audience.filter(|a| !a.is_empty()).ok_or("no audience")?;
            Ok(SignedSettings {
                jwks_json: serde_json::json!({ "keys": keys }).to_string(),
                policy: gatecast_core::oidc::SignedPolicy {
                    audience,
                    max_lifetime_secs: file.max_lifetime_sec.unwrap_or(gatecast_core::oidc::SIGNED_DEFAULT_LIFETIME_SECS),
                    leeway_secs: file.leeway_sec.unwrap_or(60),
                    user_claim: file.user_claim.filter(|c| !c.is_empty()),
                },
                cookie_name: file.cookie_name.filter(|c| !c.is_empty()),
            })
        });
        out.methods.insert(SIGNED_METHOD, signed.as_ref().map(|_| ()).map_err(Clone::clone));
        out.signed = signed.ok();

        let mtls = read::<MtlsFile>(section(MTLS_METHOD)).map(|file| MtlsSettings {
            header: file.header,
            accept: gatecast_core::mtls::MtlsConfig {
                principal_from: gatecast_core::mtls::PrincipalFrom::parse(file.principal_from.as_deref()),
                allowed_subjects: file.allowed_subjects.unwrap_or_default(),
                allowed_issuers: file.allowed_issuers.unwrap_or_default(),
            },
        });
        out.methods.insert(MTLS_METHOD, mtls.as_ref().map(|_| ()).map_err(Clone::clone));
        out.mtls = mtls.ok();
        out
    }

    /// The methods Rust can perform with these settings.
    pub fn servable(&self) -> Vec<String> {
        self.methods.iter().filter(|(_, ok)| ok.is_ok()).map(|(m, _)| m.to_string()).collect()
    }

    /// Put the servable methods' settings on `config`. A method that is not
    /// servable is left unconfigured, so a route reaching it is refused — but
    /// the caller hands such routes to TypeScript before that can happen.
    pub fn apply(self, config: &mut crate::ProxyConfig) {
        config.oidc = self.oidc;
        if let Some((cidrs, internal)) = self.internal {
            config.internal_cidrs = cidrs;
            config.internal_auth = internal;
        }
        config.signed = self.signed;
        if let Some(mtls) = self.mtls {
            config.mtls = mtls;
        }
    }
}

/// One method's section, strictly. `null` reads as absent, as in TypeScript.
fn read<T: for<'de> Deserialize<'de> + Default>(value: Value) -> Result<T, String> {
    if value.is_null() {
        return Ok(T::default());
    }
    serde_json::from_value(value).map_err(|err| err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn servable(json: &str) -> Vec<String> {
        AuthPluginConfig::from_json(json).servable()
    }

    #[test]
    fn defaults_serve_internal_and_mtls_only() {
        assert_eq!(servable("{}"), vec!["internal", "mtls"]);
    }

    #[test]
    fn oidc_needs_a_trustworthy_jwks_uri_and_has_no_leeway() {
        let config = AuthPluginConfig::from_json(r#"{"oidc":{"jwksUri":"https://idp.example/keys","audience":"a"}}"#);
        assert!(config.methods[OIDC_METHOD].is_ok());
        assert_eq!(config.oidc.as_ref().unwrap().policy.leeway_secs, 0);
        assert!(servable(r#"{"oidc":{"jwksUri":"http://idp.example/keys"}}"#).iter().all(|m| m != "oidc"));
        assert!(servable(r#"{"oidc":{"jwksUri":"http://127.0.0.1:9/keys"}}"#).iter().any(|m| m == "oidc"));
    }

    #[test]
    fn an_unknown_field_or_token_source_makes_the_method_unservable() {
        assert!(servable(r#"{"oidc":{"jwksUri":"https://x/k","clockTolerance":30}}"#).iter().all(|m| m != "oidc"));
        assert!(servable(r#"{"oidc":{"jwksUri":"https://x/k","tokenSources":["header","bogus"]}}"#).iter().all(|m| m != "oidc"));
        assert!(servable(r#"{"mtls":{"header":5}}"#).iter().all(|m| m != "mtls"));
        assert!(servable(r#"{"internal":{"cidrs":["10.0.0.0/8"]}}"#).iter().all(|m| m != "internal"));
        assert!(servable(r#"{"oidc":{"jwksUri":"https://x/k","issuer":""}}"#).iter().all(|m| m != "oidc"));
        let config = AuthPluginConfig::from_json(r#"{"oidc":{"jwksUri":"https://x/k","cookieName":""}}"#);
        assert_eq!(config.oidc.unwrap().cookie_name, gatecast_core::token::DEFAULT_COOKIE_NAME);
    }

    #[test]
    fn signed_needs_keys_and_an_audience() {
        assert!(servable(r#"{"signed":{"keys":[{"kty":"OKP"}]}}"#).iter().all(|m| m != "signed"));
        assert!(servable(r#"{"signed":{"keys":[],"audience":"a"}}"#).iter().all(|m| m != "signed"));
        assert!(servable(r#"{"signed":{"keys":[{"kty":"OKP"}],"audience":"a"}}"#).iter().any(|m| m == "signed"));
    }

    #[test]
    fn not_an_object_serves_nothing() {
        assert!(servable("[]").is_empty());
        assert!(servable("nope").is_empty());
    }

    #[test]
    fn internal_cidrs_expand_private() {
        let config = AuthPluginConfig::from_json(r#"{"internal":{"cidrs":"private, 192.0.2.0/24"}}"#);
        let (cidrs, _) = config.internal.as_ref().unwrap();
        assert!(cidrs.contains(&"10.0.0.0/8".to_string()));
        assert!(cidrs.contains(&"192.0.2.0/24".to_string()));
    }
}
