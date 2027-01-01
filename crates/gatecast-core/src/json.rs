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

/// `JSON.stringify` of what `JSON.parse` would make of `value`: as
/// [`Value::to_string`], with every number written as JavaScript writes it
/// (`1.0` → `1`, `1e2` → `100`, `1e21` → `1e+21`), since JavaScript keeps no
/// number's original spelling.
pub fn stringify_js(value: &Value) -> String {
    fn normalize(value: &Value) -> Value {
        match value {
            Value::Number(n) => Value::Number(n.parse::<f64>().map(js_number).unwrap_or_else(|_| n.clone())),
            Value::Array(items) => Value::Array(items.iter().map(normalize).collect()),
            Value::Object(map) => Value::Object(map.iter().map(|(k, v)| (k.clone(), normalize(v))).collect()),
            other => other.clone(),
        }
    }
    normalize(value).to_string()
}

/// ECMAScript's `Number::toString` for a finite number (ECMA-262 §6.1.6.1.20):
/// the shortest digits that round-trip, written fixed between 1e-7 and 1e21
/// and exponential (`1e+21`, `1.5e-7`) outside.
pub fn js_number(x: f64) -> String {
    if !x.is_finite() {
        // JSON has no Infinity or NaN; `JSON.stringify` writes null.
        return "null".into();
    }
    if x == 0.0 {
        return "0".into();
    }
    let sign = if x < 0.0 { "-" } else { "" };
    // Rust's `{:e}` is the shortest round-trip form: `d.ddde±x`.
    let sci = format!("{:e}", x.abs());
    let (mantissa, exp) = sci.split_once('e').expect("{:e} has an exponent");
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    let k = digits.len() as i64;
    let n = exp.parse::<i64>().expect("{:e} exponent") + 1;
    let body = if k <= n && n <= 21 {
        format!("{digits}{}", "0".repeat((n - k) as usize))
    } else if 0 < n && n <= 21 {
        format!("{}.{}", &digits[..n as usize], &digits[n as usize..])
    } else if -6 < n && n <= 0 {
        format!("0.{}{digits}", "0".repeat((-n) as usize))
    } else {
        let e = n - 1;
        let e = if e >= 0 { format!("+{e}") } else { e.to_string() };
        if k == 1 {
            format!("{digits}e{e}")
        } else {
            format!("{}.{}e{e}", &digits[..1], &digits[1..])
        }
    };
    format!("{sign}{body}")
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
            // As `JSON.stringify` writes them.
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

/// How deeply arrays and objects may nest: deeper is refused as not JSON.
/// The reader recurses once per level, and a client's frame 2,000 levels deep
/// (4 KB) overflowed a worker thread's stack and aborted the server. ⚠
/// `JSON.parse` has no such limit; a document deeper than this is the one
/// thing the two disagree on (PARITY.md).
pub const MAX_DEPTH: usize = 256;

pub fn parse(text: &str) -> Option<Value> {
    let bytes: Vec<char> = text.chars().collect();
    let mut i = 0;
    let value = parse_value(&bytes, &mut i, 0)?;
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

fn parse_value(b: &[char], i: &mut usize, depth: usize) -> Option<Value> {
    skip_ws(b, i);
    match b.get(*i)? {
        '{' | '[' if depth >= MAX_DEPTH => None,
        '{' => parse_object(b, i, depth + 1),
        '[' => parse_array(b, i, depth + 1),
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

fn parse_object(b: &[char], i: &mut usize, depth: usize) -> Option<Value> {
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
        let value = parse_value(b, i, depth)?;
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

fn parse_array(b: &[char], i: &mut usize, depth: usize) -> Option<Value> {
    *i += 1; // `[`
    let mut items = Vec::new();
    skip_ws(b, i);
    if b.get(*i) == Some(&']') {
        *i += 1;
        return Some(Value::Array(items));
    }
    loop {
        items.push(parse_value(b, i, depth)?);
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
                        let mut code = u32::from_str_radix(&hex, 16).ok()?;
                        // A surrogate PAIR (`\ud83d\ude00`) is one character, as
                        // JSON.parse reads it — escaped emoji are common. A lone
                        // surrogate cannot be held by a Rust string and is refused.
                        if (0xD800..0xDC00).contains(&code) && b.get(*i) == Some(&'\\') && b.get(*i + 1) == Some(&'u') {
                            let low: String = b.get(*i + 2..*i + 6)?.iter().collect();
                            let low = u32::from_str_radix(&low, 16).ok()?;
                            if (0xDC00..0xE000).contains(&low) {
                                *i += 6;
                                code = 0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00);
                            }
                        }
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

    #[test]
    fn js_number_writes_numbers_as_javascript_does() {
        for (x, s) in [
            (1.0, "1"), (100.0, "100"), (0.5, "0.5"), (-0.0, "0"), (1e21, "1e+21"), (1e20, "100000000000000000000"),
            (1.5e-7, "1.5e-7"), (1e-6, "0.000001"), (123.456, "123.456"), (12345678901234567890.0, "12345678901234567000"),
            (-2.5e30, "-2.5e+30"), (0.1 + 0.2, "0.30000000000000004"),
        ] {
            assert_eq!(super::js_number(x), s, "{x}");
        }
    }

    #[test]
    fn an_escaped_surrogate_pair_is_one_character_and_a_lone_one_is_refused() {
        assert_eq!(super::parse(r#""\ud83d\ude00""#), Some(super::Value::String("😀".into())));
        assert_eq!(super::parse(r#""\ud800""#), None);
        assert_eq!(super::parse(r#""\ud800\u0041""#), None);
    }
}


#[cfg(test)]
mod depth {
    use super::{parse, MAX_DEPTH};

    fn nested(depth: usize) -> String {
        format!("{}{}", "[".repeat(depth), "]".repeat(depth))
    }

    #[test]
    fn nesting_up_to_the_limit_is_read_and_deeper_is_refused() {
        assert!(parse(&nested(MAX_DEPTH)).is_some());
        assert!(parse(&nested(MAX_DEPTH + 1)).is_none());
        let objects = format!("{}1{}", r#"{"a":"#.repeat(MAX_DEPTH + 1), "}".repeat(MAX_DEPTH + 1));
        assert!(parse(&objects).is_none());
        assert!(parse(&format!(r#"{{"data":{}}}"#, nested(MAX_DEPTH - 1))).is_some());
    }

    #[test]
    fn a_very_deep_document_is_refused_without_overflowing_a_small_stack() {
        // A client's 4 KB frame 2,000 levels deep aborted the server before the limit (half a
        // worker thread's 2 MB stack here, unoptimized).
        let text = nested(200_000);
        let refused = std::thread::Builder::new().stack_size(1024 * 1024).spawn(move || parse(&text).is_none()).unwrap().join().unwrap();
        assert!(refused);
    }
}
