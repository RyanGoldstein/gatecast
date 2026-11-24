//! JSON with JavaScript's object semantics, for the OpenAPI compiler — whose
//! field numbers, diagnostics and chosen response all follow
//! `Object.entries` order: integer-like keys ascending FIRST, then the rest in
//! insertion order. A duplicate key keeps its first position and last value,
//! as `JSON.parse` does.

use serde::de::{Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};

#[derive(Debug, Clone, PartialEq)]
pub enum J {
    Null,
    Bool(bool),
    Num(f64),
    Str(String),
    Arr(Vec<J>),
    Obj(Vec<(String, J)>),
}

static NULL: J = J::Null;

/// An array index: a canonical decimal below 2^32 − 1.
fn array_index(key: &str) -> Option<u32> {
    if key.is_empty() || (key.len() > 1 && key.starts_with('0')) || !key.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    key.parse::<u64>().ok().filter(|n| *n < u64::from(u32::MAX)).map(|n| n as u32)
}

impl J {
    pub fn parse(text: &str) -> Result<J, String> {
        serde_json::from_str(text).map_err(|e| e.to_string())
    }

    /// `Object.entries` — empty for anything but an object.
    pub fn entries(&self) -> Vec<(&str, &J)> {
        let J::Obj(fields) = self else { return Vec::new() };
        let mut indexed: Vec<(u32, &str, &J)> =
            fields.iter().filter_map(|(k, v)| array_index(k).map(|i| (i, k.as_str(), v))).collect();
        indexed.sort_by_key(|(i, _, _)| *i);
        indexed
            .into_iter()
            .map(|(_, k, v)| (k, v))
            .chain(fields.iter().filter(|(k, _)| array_index(k).is_none()).map(|(k, v)| (k.as_str(), v)))
            .collect()
    }

    /// `obj[key]`, `undefined` as `None`.
    pub fn get(&self, key: &str) -> Option<&J> {
        match self {
            J::Obj(fields) => fields.iter().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }

    /// `obj[key] ?? null`-style access that never fails.
    pub fn at(&self, key: &str) -> &J {
        self.get(key).unwrap_or(&NULL)
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            J::Str(s) => Some(s),
            _ => None,
        }
    }

    pub fn as_array(&self) -> Option<&[J]> {
        match self {
            J::Arr(a) => Some(a),
            _ => None,
        }
    }

    /// JavaScript truthiness.
    pub fn truthy(&self) -> bool {
        match self {
            J::Null => false,
            J::Bool(b) => *b,
            J::Num(n) => *n != 0.0 && !n.is_nan(),
            J::Str(s) => !s.is_empty(),
            J::Arr(_) | J::Obj(_) => true,
        }
    }

    /// `typeof x === 'object' && x !== null` (arrays included).
    pub fn is_object_like(&self) -> bool {
        matches!(self, J::Arr(_) | J::Obj(_))
    }

    /// `JSON.stringify`, in JavaScript's key order.
    pub fn stringify(&self) -> String {
        match self {
            J::Null => "null".into(),
            J::Bool(b) => b.to_string(),
            J::Num(n) => js_number(*n),
            J::Str(s) => serde_json::Value::String(s.clone()).to_string(),
            J::Arr(items) => format!("[{}]", items.iter().map(J::stringify).collect::<Vec<_>>().join(",")),
            J::Obj(_) => format!(
                "{{{}}}",
                self.entries()
                    .iter()
                    .map(|(k, v)| format!("{}:{}", serde_json::Value::String(k.to_string()), v.stringify()))
                    .collect::<Vec<_>>()
                    .join(",")
            ),
        }
    }

    /// JavaScript's `String(x)`.
    pub fn js_string(&self) -> String {
        match self {
            J::Null => "null".into(),
            J::Str(s) => s.clone(),
            J::Arr(items) => items
                .iter()
                .map(|v| if matches!(v, J::Null) { String::new() } else { v.js_string() })
                .collect::<Vec<_>>()
                .join(","),
            J::Obj(_) => "[object Object]".into(),
            other => other.stringify(),
        }
    }
}

fn js_number(n: f64) -> String {
    if n.fract() == 0.0 && n.abs() < 1e21 {
        format!("{n:.0}")
    } else {
        n.to_string()
    }
}

impl<'de> Deserialize<'de> for J {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<J, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = J;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("JSON")
            }
            fn visit_unit<E>(self) -> Result<J, E> {
                Ok(J::Null)
            }
            fn visit_bool<E>(self, b: bool) -> Result<J, E> {
                Ok(J::Bool(b))
            }
            fn visit_i64<E>(self, n: i64) -> Result<J, E> {
                Ok(J::Num(n as f64))
            }
            fn visit_u64<E>(self, n: u64) -> Result<J, E> {
                Ok(J::Num(n as f64))
            }
            fn visit_f64<E>(self, n: f64) -> Result<J, E> {
                Ok(J::Num(n))
            }
            fn visit_str<E>(self, s: &str) -> Result<J, E> {
                Ok(J::Str(s.to_string()))
            }
            fn visit_string<E>(self, s: String) -> Result<J, E> {
                Ok(J::Str(s))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<J, A::Error> {
                let mut items = Vec::new();
                while let Some(item) = seq.next_element()? {
                    items.push(item);
                }
                Ok(J::Arr(items))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<J, A::Error> {
                let mut fields: Vec<(String, J)> = Vec::new();
                while let Some((k, v)) = map.next_entry::<String, J>()? {
                    match fields.iter_mut().find(|(key, _)| *key == k) {
                        Some(slot) => slot.1 = v,
                        None => fields.push((k, v)),
                    }
                }
                Ok(J::Obj(fields))
            }
        }
        deserializer.deserialize_any(V)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integer_keys_come_first_like_object_entries() {
        let j = J::parse(r#"{"b":1,"201":2,"a":3,"200":4,"01":5}"#).unwrap();
        let keys: Vec<&str> = j.entries().iter().map(|(k, _)| *k).collect();
        assert_eq!(keys, ["200", "201", "b", "a", "01"]);
    }

    #[test]
    fn a_duplicate_key_keeps_its_place_and_the_last_value() {
        let j = J::parse(r#"{"a":1,"b":2,"a":3}"#).unwrap();
        assert_eq!(j.stringify(), r#"{"a":3,"b":2}"#);
    }

    #[test]
    fn strings_like_javascript() {
        assert_eq!(J::parse(r#"["string",null]"#).unwrap().js_string(), "string,");
        assert_eq!(J::Num(2.0).js_string(), "2");
    }
}
