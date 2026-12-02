//! A route's `cors` option (`docs/CORS.md`): which origins may call it from a
//! browser, and the headers that say so. gatecast answers a CORS preflight
//! itself, before authentication (a preflight never carries credentials), and
//! adds the response headers for an allowed origin. The pure part, ⇄
//! TypeScript `cors-core.ts`, held to `packages/gatecast/test/fixtures/cors.json`.
//! Hostname lists only: RegExp and custom origin checks are TypeScript's.

/// The methods a preflight allows when `methods` is not set.
pub const DEFAULT_METHODS: &[&str] = &["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CorsPolicy {
    /// Hostnames (exact, or `*.suffix`) an `https://` origin may have.
    pub origins: Vec<String>,
    pub methods: Vec<String>,
    /// Request headers a preflight allows; `None`: those it asks for.
    pub headers: Option<Vec<String>>,
    pub expose_headers: Vec<String>,
    pub credentials: bool,
    pub max_age: Option<u64>,
}

impl CorsPolicy {
    /// `{ origins, methods?, headers?, exposeHeaders?, credentials?, maxAge? }`,
    /// checked. `origins` must be hostnames here (no scheme, no path).
    pub fn from_json(value: &serde_json::Value) -> Result<Self, String> {
        let object = value.as_object().ok_or("cors must be an object")?;
        if let Some(unknown) = object.keys().find(|k| !["origins", "methods", "headers", "exposeHeaders", "credentials", "maxAge"].contains(&k.as_str())) {
            return Err(format!("cors: unknown field {unknown:?}"));
        }
        let list = |field: &str| -> Result<Option<Vec<String>>, String> {
            match object.get(field) {
                None => Ok(None),
                Some(v) => v
                    .as_array()
                    .and_then(|a| a.iter().map(|s| s.as_str().map(str::to_string)).collect::<Option<Vec<_>>>())
                    .map(Some)
                    .ok_or_else(|| format!("cors.{field} must be a list of strings")),
            }
        };
        let origins = list("origins")?.ok_or("cors.origins is required")?;
        check_hostnames(&origins)?;
        Ok(CorsPolicy {
            origins,
            methods: list("methods")?.unwrap_or_else(|| DEFAULT_METHODS.iter().map(|m| m.to_string()).collect()).into_iter().map(|m| m.to_ascii_uppercase()).collect(),
            headers: list("headers")?,
            expose_headers: list("exposeHeaders")?.unwrap_or_default(),
            credentials: match object.get("credentials") {
                None => false,
                Some(serde_json::Value::Bool(b)) => *b,
                Some(_) => return Err("cors.credentials must be true or false".into()),
            },
            max_age: match object.get("maxAge") {
                None => None,
                Some(v) => Some(v.as_u64().ok_or("cors.maxAge must be whole seconds")?),
            },
        })
    }
}

/// Every entry a hostname or `*.suffix`: no scheme, port, path or wildcard
/// elsewhere. ⚠ `*` alone is refused: it would allow every site.
pub fn check_hostnames(origins: &[String]) -> Result<(), String> {
    for origin in origins {
        let host = origin.strip_prefix("*.").unwrap_or(origin);
        let valid = !host.is_empty()
            && host.split('.').all(|label| !label.is_empty() && label.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'));
        if !valid {
            return Err(format!("cors.origins: {origin:?} is not a hostname or *.suffix"));
        }
    }
    Ok(())
}

/// Whether `origin` (an `Origin` header) is `https://` on one of `hostnames`.
pub fn origin_allowed(origin: &str, hostnames: &[String]) -> bool {
    let Some(rest) = origin.strip_prefix("https://") else { return false };
    // An origin is scheme://host[:port], nothing after.
    if rest.contains('/') || rest.contains('?') || rest.contains('#') || rest.contains('@') {
        return false;
    }
    let host = rest.split(':').next().unwrap_or("");
    !host.is_empty() && hostnames.iter().any(|pattern| crate::session::host_matches(pattern, host))
}

/// A CORS preflight: OPTIONS, with an `Origin` and the method it asks about.
pub fn is_preflight(method: &str, origin: Option<&str>, request_method: Option<&str>) -> bool {
    method == "OPTIONS" && origin.is_some() && request_method.is_some()
}

/// The preflight answer's headers for an ALLOWED origin (a refused one gets none).
pub fn preflight_headers(policy: &CorsPolicy, origin: &str, requested_headers: Option<&str>) -> Vec<(&'static str, String)> {
    let mut out = vec![
        ("access-control-allow-origin", origin.to_string()),
        ("vary", "Origin".to_string()),
        ("access-control-allow-methods", policy.methods.join(", ")),
    ];
    let headers = match &policy.headers {
        Some(list) => (!list.is_empty()).then(|| list.join(", ")),
        None => requested_headers.map(str::trim).filter(|h| !h.is_empty()).map(str::to_string),
    };
    if let Some(headers) = headers {
        out.push(("access-control-allow-headers", headers));
    }
    if policy.credentials {
        out.push(("access-control-allow-credentials", "true".to_string()));
    }
    if let Some(max_age) = policy.max_age {
        out.push(("access-control-max-age", max_age.to_string()));
    }
    out
}

/// An ordinary response's headers for an ALLOWED origin.
pub fn response_headers(policy: &CorsPolicy, origin: &str) -> Vec<(&'static str, String)> {
    let mut out = vec![("access-control-allow-origin", origin.to_string()), ("vary", "Origin".to_string())];
    if policy.credentials {
        out.push(("access-control-allow-credentials", "true".to_string()));
    }
    if !policy.expose_headers.is_empty() {
        out.push(("access-control-expose-headers", policy.expose_headers.join(", ")));
    }
    out
}
