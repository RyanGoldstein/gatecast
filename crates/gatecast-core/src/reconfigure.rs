//! Runtime reconfiguration — TypeScript's `src/reconfigure.ts`.
//!
//! ⚠ Ephemeral by design: overrides live in memory and are gone on restart,
//! so the manifest stays the only source of truth and a mistake heals when the
//! pod next rolls. Only settings that are safe mid-flight and mean the same on
//! every pod: HTTP/3 upstream opt-out / allow. Backends, auth and TLS are
//! deliberately absent. Gated on REACHABILITY — served only where a surface
//! hosts the `config` endpoint, which no default list contains.
//!
//! The decision is here (pure); applying it to the Alt-Svc state is the
//! caller's. Pinned against TypeScript by
//! `test/conformance/reconfigure.conformance.test.ts`.

use std::collections::{BTreeMap, BTreeSet};

use crate::json::Value;

/// The overrides applied since startup — tracked apart from the state they
/// changed, so drift can be reported.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Overrides {
    opted_out: BTreeSet<String>,
}

impl Overrides {
    /// `{"http3OptOut": [...sorted]}`.
    pub fn snapshot(&self) -> Value {
        let mut o = BTreeMap::new();
        o.insert(
            "http3OptOut".to_string(),
            Value::Array(self.opted_out.iter().cloned().map(Value::String).collect()),
        );
        Value::Object(o)
    }
}

/// One change to apply to the upstream Alt-Svc state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    OptOut(String),
    Allow(String),
}

fn names(request: &BTreeMap<String, Value>, key: &str) -> Result<Vec<String>, String> {
    match request.get(key) {
        None => Ok(Vec::new()),
        Some(Value::Array(items)) => items
            .iter()
            .map(|v| match v {
                Value::String(s) => Ok(s.clone()),
                _ => Err(format!("{key} must be an array of backend names")),
            })
            .collect(),
        Some(_) => Err(format!("{key} must be an array of backend names")),
    }
}

/// Decide a request: the actions to apply and the response body
/// (`{applied, overrides}`), or the error message. Unknown backend names are
/// REFUSED — a typo that silently did nothing is the worst outcome here.
pub fn reconfigure(
    request: &Value,
    known: &[String],
    overrides: &mut Overrides,
) -> Result<(Vec<Action>, Value), String> {
    let Value::Object(request) = request else {
        return Err("body must be a JSON object".into());
    };
    let opt_out = names(request, "http3OptOut")?;
    let allow = names(request, "http3Allow")?;
    let unknown: Vec<&String> = opt_out
        .iter()
        .chain(allow.iter())
        .filter(|n| !known.contains(n))
        .collect();
    if !unknown.is_empty() {
        return Err(format!(
            "unknown backend(s): {}",
            unknown
                .iter()
                .map(|s| s.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    let mut actions = Vec::new();
    let mut applied = Vec::new();
    for backend in opt_out {
        overrides.opted_out.insert(backend.clone());
        applied.push(Value::String(format!("http3OptOut:{backend}")));
        actions.push(Action::OptOut(backend));
    }
    for backend in allow {
        overrides.opted_out.remove(&backend);
        applied.push(Value::String(format!("http3Allow:{backend}")));
        actions.push(Action::Allow(backend));
    }
    let mut body = BTreeMap::new();
    body.insert("applied".to_string(), Value::Array(applied));
    body.insert("overrides".to_string(), overrides.snapshot());
    Ok((actions, Value::Object(body)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn opt_out_then_allow_and_unknown_or_malformed_is_refused() {
        let known = vec!["api".to_string(), "apm".to_string()];
        let mut o = Overrides::default();
        let req = crate::json::parse(r#"{"http3OptOut":["api"]}"#).unwrap();
        let (actions, body) = reconfigure(&req, &known, &mut o).unwrap();
        assert_eq!(actions, vec![Action::OptOut("api".into())]);
        assert_eq!(
            body.to_string(),
            r#"{"applied":["http3OptOut:api"],"overrides":{"http3OptOut":["api"]}}"#
        );
        let req = crate::json::parse(r#"{"http3Allow":["api"]}"#).unwrap();
        assert_eq!(
            reconfigure(&req, &known, &mut o).unwrap().1.to_string(),
            r#"{"applied":["http3Allow:api"],"overrides":{"http3OptOut":[]}}"#
        );
        assert_eq!(
            reconfigure(
                &crate::json::parse(r#"{"http3OptOut":["nope"]}"#).unwrap(),
                &known,
                &mut o
            ),
            Err("unknown backend(s): nope".into())
        );
        assert!(reconfigure(
            &crate::json::parse(r#"{"http3OptOut":"api"}"#).unwrap(),
            &known,
            &mut o
        )
        .is_err());
        assert!(reconfigure(&Value::Null, &known, &mut o).is_err());
    }
}
