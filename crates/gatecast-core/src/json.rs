//! A minimal JSON reader.
//!
//! Hand-rolled rather than pulling in `serde_json`, because the two things that
//! read JSON here — the RPC envelope check and the server's own configuration —
//! need only "is this an object, and what are these fields". Anything
//! structurally valid is accepted and anything else rejected, which is exactly
//! what both callers want.
//!
//! ⚠ It must agree with `JSON.parse` on what is VALID, because the envelope
//! check decides which pipeline a message belongs to. That agreement is fuzzed
//! by `test/conformance/rpc.conformance.test.ts` over a 2,000-case corpus.
/// A JSON object: keys in insertion order, as JavaScript keeps them. A
/// repeated key keeps its first position and takes the last value, as
/// `JSON.parse` does. Equality ignores order.
pub type Map = indexmap::IndexMap<String, Value>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    Null,
    Bool(bool),
    Number(String),
    String(String),
    Array(Vec<Value>),
    Object(Map),
}

impl Value {
    pub fn as_object(&self) -> Option<&Map> {
        match self {
            Value::Object(map) => Some(map),
            _ => None,
        }
    }

    /// Re-serialise, in `JSON.stringify`'s key order: array-index keys
    /// (`"0"`…`"4294967294"`) first, ascending, then the rest in insertion
    /// order — so a message re-encoded here is byte-identical to one
    /// re-encoded by the TypeScript runtime.
    ///
    /// Inherent rather than a `Display` impl: this is a JSON writer, not a
    /// human-readable rendering, and making it `Display` would let a `Value`
    /// land in a `format!` or a log line as JSON by accident.
    #[allow(clippy::inherent_to_string)]
    pub fn to_string(&self) -> String {
        match self {
            Value::Null => "null".into(),
            Value::Bool(b) => b.to_string(),
            Value::Number(n) => n.clone(),
            Value::String(s) => format!("\"{}\"", escape(s)),
            Value::Array(items) => format!(
                "[{}]",
                items.iter().map(Value::to_string).collect::<Vec<_>>().join(",")
            ),
            Value::Object(map) => {
                let mut indices: Vec<(u32, &String, &Value)> =
                    map.iter().filter_map(|(k, v)| array_index(k).map(|i| (i, k, v))).collect();
                indices.sort_by_key(|(i, _, _)| *i);
                let rest = map.iter().filter(|(k, _)| array_index(k).is_none());
                format!(
                    "{{{}}}",
                    indices
                        .into_iter()
                        .map(|(_, k, v)| (k, v))
                        .chain(rest)
                        .map(|(k, v)| format!("\"{}\":{}", escape(k), v.to_string()))
                        .collect::<Vec<_>>()
                        .join(",")
                )
            }
        }
    }
}

/// An ECMAScript array index: the canonical decimal form of 0..=2^32-2.
/// Objects list these keys first, ascending, whatever order they arrived in.
fn array_index(key: &str) -> Option<u32> {
    if key.is_empty() || (key.len() > 1 && key.starts_with('0')) || !key.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    key.parse::<u32>().ok().filter(|n| *n != u32::MAX)
}

fn escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

pub fn parse(text: &str) -> Option<Value> {
    let bytes: Vec<char> = text.chars().collect();
    let mut i = 0;
    let value = parse_value(&bytes, &mut i)?;
    skip_ws(&bytes, &mut i);
    // Trailing content means this was not a single JSON document.
    if i != bytes.len() {
        return None;
    }
    Some(value)
}

fn skip_ws(b: &[char], i: &mut usize) {
    while *i < b.len() && matches!(b[*i], ' ' | '\t' | '\n' | '\r') {
        *i += 1;
    }
}

fn parse_value(b: &[char], i: &mut usize) -> Option<Value> {
    skip_ws(b, i);
    match b.get(*i)? {
        '{' => parse_object(b, i),
        '[' => parse_array(b, i),
        '"' => parse_string(b, i).map(Value::String),
        't' => literal(b, i, "true").then_some(Value::Bool(true)),
        'f' => literal(b, i, "false").then_some(Value::Bool(false)),
        'n' => literal(b, i, "null").then_some(Value::Null),
        _ => parse_number(b, i),
    }
}

fn literal(b: &[char], i: &mut usize, word: &str) -> bool {
    let chars: Vec<char> = word.chars().collect();
    if b.len() < *i + chars.len() || b[*i..*i + chars.len()] != chars[..] {
        return false;
    }
    *i += chars.len();
    true
}

fn parse_object(b: &[char], i: &mut usize) -> Option<Value> {
    *i += 1; // `{`
    let mut map = Map::new();
    skip_ws(b, i);
    if b.get(*i) == Some(&'}') {
        *i += 1;
        return Some(Value::Object(map));
    }
    loop {
        skip_ws(b, i);
        let key = parse_string(b, i)?;
        skip_ws(b, i);
        if b.get(*i) != Some(&':') {
            return None;
        }
        *i += 1;
        let value = parse_value(b, i)?;
        map.insert(key, value);
        skip_ws(b, i);
        match b.get(*i) {
            Some(',') => *i += 1,
            Some('}') => {
                *i += 1;
                return Some(Value::Object(map));
            }
            _ => return None,
        }
    }
}

fn parse_array(b: &[char], i: &mut usize) -> Option<Value> {
    *i += 1; // `[`
    let mut items = Vec::new();
    skip_ws(b, i);
    if b.get(*i) == Some(&']') {
        *i += 1;
        return Some(Value::Array(items));
    }
    loop {
        items.push(parse_value(b, i)?);
        skip_ws(b, i);
        match b.get(*i) {
            Some(',') => *i += 1,
            Some(']') => {
                *i += 1;
                return Some(Value::Array(items));
            }
            _ => return None,
        }
    }
}

fn parse_string(b: &[char], i: &mut usize) -> Option<String> {
    if b.get(*i) != Some(&'"') {
        return None;
    }
    *i += 1;
    let mut out = String::new();
    while let Some(&c) = b.get(*i) {
        *i += 1;
        match c {
            '"' => return Some(out),
            '\\' => {
                let escaped = *b.get(*i)?;
                *i += 1;
                match escaped {
                    'n' => out.push('\n'),
                    't' => out.push('\t'),
                    'r' => out.push('\r'),
                    'b' => out.push('\u{8}'),
                    'f' => out.push('\u{c}'),
                    'u' => {
                        let hex: String = b.get(*i..*i + 4)?.iter().collect();
                        *i += 4;
                        let code = u32::from_str_radix(&hex, 16).ok()?;
                        out.push(char::from_u32(code)?);
                    }
                    other => out.push(other),
                }
            }
            c => out.push(c),
        }
    }
    None
}

fn parse_number(b: &[char], i: &mut usize) -> Option<Value> {
    let start = *i;
    if b.get(*i) == Some(&'-') {
        *i += 1;
    }
    while matches!(b.get(*i), Some(c) if c.is_ascii_digit() || matches!(c, '.' | 'e' | 'E' | '+' | '-'))
    {
        *i += 1;
    }
    if *i == start {
        return None;
    }
    let text: String = b[start..*i].iter().collect();
    // Must actually be a number, not merely number-shaped characters.
    text.parse::<f64>().ok()?;
    Some(Value::Number(text))
}

#[cfg(test)]
#[allow(non_snake_case)]
mod key_order {
    use super::parse;

    /// Each pair: input, and `JSON.stringify(JSON.parse(input))` from Node.
    const NODE: &[(&str, &str)] = &[
        (r#"{"b":1,"a":2}"#, r#"{"b":1,"a":2}"#),
        (r#"{"b":1,"10":2,"a":3,"2":4}"#, r#"{"2":4,"10":2,"b":1,"a":3}"#),
        (r#"{"a":1,"b":2,"a":3}"#, r#"{"a":3,"b":2}"#),
        (r#"{"01":1,"1":2,"4294967295":3,"4294967294":4}"#, r#"{"1":2,"4294967294":4,"01":1,"4294967295":3}"#),
    ];

    #[test]
    fn re_encoding_matches_JSON_stringify_byte_for_byte() {
        for (input, node) in NODE {
            assert_eq!(parse(input).unwrap().to_string(), *node, "{input}");
        }
    }
}
