//! JavaScript's URI and string conversions, where transcoding depends on
//! their exact behaviour: `encodeURIComponent`, `decodeURIComponent` (which
//! THROWS on a malformed escape), `URLSearchParams` serialisation, and
//! `String(value)`.

use serde_json::Value;

/// `encodeURIComponent`.
pub fn encode_uri_component(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// `decodeURIComponent`: `Err` where JavaScript throws `URIError` — a `%` not
/// followed by two hex digits, or escapes that are not UTF-8.
pub fn decode_uri_component(s: &str) -> Result<String, String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = s.get(i + 1..i + 3).filter(|h| h.bytes().all(|c| c.is_ascii_hexdigit()));
            let Some(hex) = hex else { return Err("URI malformed".to_string()) };
            out.push(u8::from_str_radix(hex, 16).map_err(|_| "URI malformed".to_string())?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| "URI malformed".to_string())
}

/// `URLSearchParams.toString()` for one pair list:
/// `application/x-www-form-urlencoded`, space as `+`.
pub fn form_urlencode(pairs: &[(String, String)]) -> String {
    let enc = |s: &str| {
        let mut out = String::new();
        for b in s.bytes() {
            match b {
                b' ' => out.push('+'),
                b if b.is_ascii_alphanumeric() || b"*-._".contains(&b) => out.push(b as char),
                b => out.push_str(&format!("%{b:02X}")),
            }
        }
        out
    };
    pairs.iter().map(|(k, v)| format!("{}={}", enc(k), enc(v))).collect::<Vec<_>>().join("&")
}

/// JavaScript's `String(value)` for a JSON value.
pub fn js_string(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => js_number(n),
        Value::String(s) => s.clone(),
        // `[1,[2,3]]` → "1,2,3"; `null` elements → "".
        Value::Array(items) => items
            .iter()
            .map(|v| if v.is_null() { String::new() } else { js_string(v) })
            .collect::<Vec<_>>()
            .join(","),
        Value::Object(_) => "[object Object]".to_string(),
    }
}

/// A JSON number as JavaScript prints it: integers without a fraction.
pub fn js_number(n: &serde_json::Number) -> String {
    if let Some(i) = n.as_i64() {
        return i.to_string();
    }
    if let Some(u) = n.as_u64() {
        return u.to_string();
    }
    let f = n.as_f64().unwrap_or(0.0);
    if f.fract() == 0.0 && f.abs() < 1e21 {
        format!("{f:.0}")
    } else {
        f.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_javascript() {
        assert_eq!(encode_uri_component("a b/ü!"), "a%20b%2F%C3%BC!");
        assert_eq!(decode_uri_component("a%2Fb%C3%BC").unwrap(), "a/bü");
        assert!(decode_uri_component("%zz").is_err());
        assert!(decode_uri_component("%C3").is_err());
        assert_eq!(form_urlencode(&[("q".into(), "a b&c".into())]), "q=a+b%26c");
        assert_eq!(js_string(&serde_json::json!([1, [2, null], "x"])), "1,2,,x");
        assert_eq!(js_string(&serde_json::json!(2.0)), "2");
    }
}
