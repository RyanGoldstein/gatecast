//! What a plugin may hand back — the checks both hosts apply to a context,
//! reply or principal a WebAssembly component (or a JavaScript plugin)
//! returns. ⇄ TypeScript `plugins/values.ts`; pinned by
//! `packages/gatecast/test/fixtures/plugin-values.json`.
//!
//! A value that fails is a plugin failure (500), never passed on: a header
//! with a newline in it would be a response-splitting bug, and Node and hyper
//! refuse different things, so both hosts refuse the same stricter set.

/// RFC 9110 token characters.
fn token(text: &str) -> bool {
    !text.is_empty()
        && text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
}

/// A header name: a token (the host lower-cases it).
pub fn header_name_valid(name: &str) -> bool {
    token(name)
}

/// A header value: visible ASCII, space and tab only.
pub fn header_value_valid(value: &str) -> bool {
    value.bytes().all(|b| b == b'\t' || (0x20..=0x7e).contains(&b))
}

/// A status a plugin may answer with.
pub fn status_valid(status: u16) -> bool {
    (100..=599).contains(&status)
}

/// A request method: a token.
pub fn method_valid(method: &str) -> bool {
    token(method)
}

/// A request target: non-empty visible ASCII, no spaces.
pub fn path_valid(path: &str) -> bool {
    !path.is_empty() && path.bytes().all(|b| (0x21..=0x7e).contains(&b))
}

/// A principal's claims: the text of a JSON object.
pub fn claims_valid(claims: &str) -> bool {
    matches!(crate::json::parse(claims), Some(crate::json::Value::Object(_)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_the_shared_fixture() {
        let raw = include_str!("../../../packages/gatecast/test/fixtures/plugin-values.json");
        let Some(crate::json::Value::Object(cases)) = crate::json::parse(raw) else { panic!("fixture") };
        let list = |key: &str| match cases.get(key) {
            Some(crate::json::Value::Array(items)) => items.clone(),
            _ => panic!("{key}"),
        };
        for case in list("headerName") {
            let (value, valid) = pair(&case);
            assert_eq!(header_name_valid(&value), valid, "headerName {value:?}");
        }
        for case in list("headerValue") {
            let (value, valid) = pair(&case);
            assert_eq!(header_value_valid(&value), valid, "headerValue {value:?}");
        }
        for case in list("method") {
            let (value, valid) = pair(&case);
            assert_eq!(method_valid(&value), valid, "method {value:?}");
        }
        for case in list("path") {
            let (value, valid) = pair(&case);
            assert_eq!(path_valid(&value), valid, "path {value:?}");
        }
        for case in list("claims") {
            let (value, valid) = pair(&case);
            assert_eq!(claims_valid(&value), valid, "claims {value:?}");
        }
        for case in list("status") {
            let crate::json::Value::Array(pair) = case else { panic!() };
            let (crate::json::Value::Number(n), crate::json::Value::Bool(valid)) = (&pair[0], &pair[1]) else { panic!() };
            let status: u16 = n.parse().expect("a whole number");
            assert_eq!(status_valid(status), *valid, "status {n}");
        }
    }

    fn pair(case: &crate::json::Value) -> (String, bool) {
        let crate::json::Value::Array(pair) = case else { panic!("a pair") };
        match (&pair[0], &pair[1]) {
            (crate::json::Value::String(s), crate::json::Value::Bool(b)) => (s.clone(), *b),
            _ => panic!("a [string, bool] pair"),
        }
    }
}
