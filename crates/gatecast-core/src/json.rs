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
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    Null,
    Bool(bool),
    Number(String),
    String(String),
    Array(Vec<Value>),
    Object(BTreeMap<String, Value>),
}

impl Value {
    pub fn as_object(&self) -> Option<&BTreeMap<String, Value>> {
        match self {
            Value::Object(map) => Some(map),
            _ => None,
        }
    }

    /// Re-serialise. Key order is the map's, which is why the conformance
    /// suite compares PARSED values rather than these strings.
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
            Value::Object(map) => format!(
                "{{{}}}",
                map.iter()
                    .map(|(k, v)| format!("\"{}\":{}", escape(k), v.to_string()))
                    .collect::<Vec<_>>()
                    .join(",")
            ),
        }
    }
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
    let mut map = BTreeMap::new();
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
