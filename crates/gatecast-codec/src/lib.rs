//! REST JSON ↔ protobuf, driven by a descriptor set.
//!
//! The Rust half of the transcoder. Reads the **same** `FileDescriptorSet` the
//! TypeScript codec does, which is the property that keeps the two from drifting
//! — and which the differential test in `gatecast` checks by encoding the
//! same JSON through both and comparing bytes.
//!
//! Conversion goes through `prost-reflect`'s serde support, which implements
//! protobuf's **canonical proto3 JSON mapping**: `jsonName` for field names,
//! strings for 64-bit integers, base64 for `bytes`. Reimplementing that mapping
//! by hand is how the two sides would disagree in the corners.

use prost_reflect::{DescriptorPool, DynamicMessage, SerializeOptions};

pub mod annotate;
pub mod grpc;
pub mod openapi;
pub mod print;
mod ordered;
pub mod grpc_web;
pub mod streaming;
pub mod transcode;
pub mod uri;

#[derive(Debug)]
pub enum CodecError {
    BadDescriptorSet(String),
    UnknownType(String),
    Decode(String),
    Encode(String),
}

impl std::fmt::Display for CodecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CodecError::BadDescriptorSet(m) => write!(f, "invalid descriptor set: {m}"),
            CodecError::UnknownType(name) => {
                write!(f, "unknown message type \"{name}\" in this descriptor set")
            }
            CodecError::Decode(m) => write!(f, "decode failed: {m}"),
            CodecError::Encode(m) => write!(f, "encode failed: {m}"),
        }
    }
}

impl std::error::Error for CodecError {}

pub struct Codec {
    pool: DescriptorPool,
}

impl Codec {
    /// Build from an encoded `FileDescriptorSet` — the artifact the OpenAPI
    /// compiler emits.
    pub fn from_descriptor_set(bytes: &[u8]) -> Result<Self, CodecError> {
        let pool = DescriptorPool::decode(bytes)
            .map_err(|err| CodecError::BadDescriptorSet(err.to_string()))?;
        Ok(Codec { pool })
    }

    /// Every message type the set defines, fully qualified.
    pub fn message_names(&self) -> Vec<String> {
        self.pool
            .all_messages()
            .map(|m| m.full_name().to_string())
            .collect()
    }

    /// REST JSON → protobuf wire bytes.
    pub fn encode(&self, type_name: &str, json: &str) -> Result<Vec<u8>, CodecError> {
        let descriptor = self
            .pool
            .get_message_by_name(type_name)
            .ok_or_else(|| CodecError::UnknownType(type_name.to_string()))?;

        // `from_str` refuses trailing garbage — `{"a":1} nonsense` is not `{"a":1}`.
        let mut value: serde_json::Value =
            serde_json::from_str(json).map_err(|err| CodecError::Decode(err.to_string()))?;
        strip_nulls(&descriptor, &mut value);
        let message = DynamicMessage::deserialize(descriptor.clone(), value)
            .map_err(|err| CodecError::Decode(err.to_string()))?;

        let mut buf = Vec::new();
        prost::Message::encode(&message, &mut buf)
            .map_err(|err| CodecError::Encode(err.to_string()))?;
        canonical(&descriptor, &buf).map_err(CodecError::Encode)
    }

    /// The kind of the field a REST key names on `type_name` — `(is bool,
    /// repeats)` — for query values, which arrive as text (⇄ TypeScript
    /// `DescriptorCodec.fieldShape`).
    pub fn field_shape(&self, type_name: &str, key: &str) -> Option<(bool, bool)> {
        let message = self.pool.get_message_by_name(type_name)?;
        let field = message.get_field_by_name(key).or_else(|| message.get_field_by_json_name(key))?;
        Some((matches!(field.kind(), prost_reflect::Kind::Bool), field.is_list()))
    }

    /// protobuf wire bytes → REST JSON.
    pub fn decode(&self, type_name: &str, bytes: &[u8]) -> Result<String, CodecError> {
        let descriptor = self
            .pool
            .get_message_by_name(type_name)
            .ok_or_else(|| CodecError::UnknownType(type_name.to_string()))?;

        let message = DynamicMessage::decode(descriptor, bytes)
            .map_err(|err| CodecError::Decode(err.to_string()))?;

        // `skip_default_fields` keeps absent absent. Emitting defaults would make
        // every response carry every field the schema mentions, and a REST client
        // cannot tell that from "explicitly zero" — the same choice the
        // TypeScript codec makes by disabling `defaults`/`arrays`/`objects`.
        let options = SerializeOptions::new()
            .skip_default_fields(true)
            .use_proto_field_name(false);

        let mut serializer = serde_json::Serializer::new(Vec::new());
        message
            .serialize_with_options(&mut serializer, &options)
            .map_err(|err| CodecError::Encode(err.to_string()))?;

        let text = String::from_utf8(serializer.into_inner())
            .map_err(|err| CodecError::Encode(err.to_string()))?;
        let mut value: serde_json::Value =
            serde_json::from_str(&text).map_err(|err| CodecError::Encode(err.to_string()))?;
        js_numbers(&mut value);
        js_key_order(&mut value);
        Ok(value.to_string())
    }
}

/// The key order a JavaScript object has — and so `JSON.stringify`, and the
/// TypeScript codec: integer-like keys (array indices: `0`, `9`, `10`, no
/// leading zero) first, ascending by value; every other key after, in its
/// order. Shows in a `google.protobuf.Struct` with keys like `"9"`, `"10"`.
fn js_key_order(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Array(items) => items.iter_mut().for_each(js_key_order),
        serde_json::Value::Object(fields) => {
            fields.values_mut().for_each(js_key_order);
            let index = |key: &str| -> Option<u32> {
                let n: u32 = key.parse().ok()?;
                (n.to_string() == key && n < u32::MAX).then_some(n)
            };
            if fields.keys().any(|k| index(k).is_some()) {
                let mut entries: Vec<(String, serde_json::Value)> = std::mem::take(fields).into_iter().collect();
                // Stable: the non-index keys keep their order.
                entries.sort_by_key(|(k, _)| match index(k) {
                    Some(n) => (0, n),
                    None => (1, 0),
                });
                fields.extend(entries);
            }
        }
        _ => {}
    }
}


/// Write an integer-valued double as `JSON.stringify` does: `0`, not `0.0`
/// (and `-0` as `0`). Below 1e19, where it fits an `i64`/`u64` exactly.
fn js_numbers(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Number(n) if n.is_f64() => {
            if let Some(f) = n.as_f64().filter(|f| f.is_finite() && f.fract() == 0.0 && f.abs() < 1e19) {
                *value = if f >= 0.0 { serde_json::Value::from(f as u64) } else { serde_json::Value::from(f as i64) };
            }
        }
        serde_json::Value::Array(items) => items.iter_mut().for_each(js_numbers),
        serde_json::Value::Object(fields) => fields.values_mut().for_each(js_numbers),
        _ => {}
    }
}

/// How map entries sort: by key, as protobuf's deterministic mode does —
/// strings by their UTF-8 bytes, integers by value.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum SortKey {
    Signed(i64),
    Unsigned(u64),
    Bytes(Vec<u8>),
}

fn sort_key(entry: &prost_reflect::MessageDescriptor, bytes: &[u8]) -> Result<SortKey, String> {
    use prost_reflect::Kind;
    let kind = entry.get_field(1).map(|f| f.kind()).ok_or("map entry without a key")?;
    let mut buf = bytes;
    let mut raw: Option<(u64, &[u8])> = None;
    while !buf.is_empty() {
        let tag = prost::encoding::decode_varint(&mut buf).map_err(|e| e.to_string())?;
        let (number, wire) = (tag >> 3, tag & 7);
        let (scalar, payload): (u64, &[u8]) = match wire {
            0 => (prost::encoding::decode_varint(&mut buf).map_err(|e| e.to_string())?, &[]),
            1 => { let (v, rest) = buf.split_at_checked(8).ok_or("truncated")?; buf = rest; (u64::from_le_bytes(v.try_into().unwrap()), &[]) }
            5 => { let (v, rest) = buf.split_at_checked(4).ok_or("truncated")?; buf = rest; (u64::from(u32::from_le_bytes(v.try_into().unwrap())), &[]) }
            2 => {
                let len = prost::encoding::decode_varint(&mut buf).map_err(|e| e.to_string())? as usize;
                let (v, rest) = buf.split_at_checked(len).ok_or("truncated")?;
                buf = rest;
                (0, v)
            }
            other => return Err(format!("wire type {other} in a map entry")),
        };
        if number == 1 {
            raw = Some((scalar, payload));
        }
    }
    let (n, payload) = raw.unwrap_or((0, &[]));
    Ok(match kind {
        Kind::String | Kind::Bytes => SortKey::Bytes(payload.to_vec()),
        Kind::Int32 | Kind::Int64 => SortKey::Signed(n as i64),
        Kind::Sint32 | Kind::Sint64 => SortKey::Signed(((n >> 1) as i64) ^ -((n & 1) as i64)),
        Kind::Sfixed32 => SortKey::Signed(i64::from(n as u32 as i32)),
        Kind::Sfixed64 => SortKey::Signed(n as i64),
        _ => SortKey::Unsigned(n),
    })
}

/// Consecutive entries of one map field: (field number, (sort key, entry bytes)).
type MapRun = (u64, Vec<(SortKey, Vec<u8>)>);

/// Deterministic serialization: every map's entries sorted by key, at every
/// depth. `prost-reflect` writes a map in hash order, so one message could
/// encode two ways; TypeScript canonicalizes the same way (`codec.ts`
/// `canonical`), so both write the same bytes. Everything else is copied as
/// encoded.
fn canonical(desc: &prost_reflect::MessageDescriptor, bytes: &[u8]) -> Result<Vec<u8>, String> {
    use prost_reflect::Kind;
    let mut out = Vec::with_capacity(bytes.len());
    let mut run: Option<MapRun> = None;
    let flush = |run: &mut Option<MapRun>, out: &mut Vec<u8>| {
        if let Some((number, mut entries)) = run.take() {
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            for (_, entry) in entries {
                prost::encoding::encode_varint((number << 3) | 2, out);
                prost::encoding::encode_varint(entry.len() as u64, out);
                out.extend_from_slice(&entry);
            }
        }
    };
    let mut buf = bytes;
    while !buf.is_empty() {
        let start = buf;
        let tag = prost::encoding::decode_varint(&mut buf).map_err(|e| e.to_string())?;
        let (number, wire) = (tag >> 3, tag & 7);
        let field = u32::try_from(number).ok().and_then(|n| desc.get_field(n));
        match wire {
            2 => {
                let len = prost::encoding::decode_varint(&mut buf).map_err(|e| e.to_string())? as usize;
                let (payload, rest) = buf.split_at_checked(len).ok_or("truncated")?;
                buf = rest;
                match field.as_ref().map(|f| (f.is_map(), f.kind())) {
                    Some((true, Kind::Message(entry))) => {
                        let canon = canonical(&entry, payload)?;
                        let key = sort_key(&entry, &canon)?;
                        if run.as_ref().is_some_and(|(n, _)| *n != number) {
                            flush(&mut run, &mut out);
                        }
                        run.get_or_insert_with(|| (number, Vec::new())).1.push((key, canon));
                        continue;
                    }
                    Some((false, Kind::Message(inner))) => {
                        flush(&mut run, &mut out);
                        let canon = canonical(&inner, payload)?;
                        prost::encoding::encode_varint(tag, &mut out);
                        prost::encoding::encode_varint(canon.len() as u64, &mut out);
                        out.extend_from_slice(&canon);
                        continue;
                    }
                    _ => {}
                }
            }
            0 => { prost::encoding::decode_varint(&mut buf).map_err(|e| e.to_string())?; }
            1 => buf = buf.get(8..).ok_or("truncated")?,
            5 => buf = buf.get(4..).ok_or("truncated")?,
            other => return Err(format!("wire type {other} is not supported")),
        }
        flush(&mut run, &mut out);
        out.extend_from_slice(&start[..start.len() - buf.len()]);
    }
    flush(&mut run, &mut out);
    Ok(out)
}

/// `null` is ABSENT — as Google's reference parsers and the TypeScript codec
/// read it, and as a REST `null` means. `prost-reflect` instead sets a field
/// with explicit presence to its default, so `{"locked": null}` arrived as a
/// present `false`. Removed before parsing, except where `null` IS the value:
/// a `google.protobuf.Value` (and its `NullValue`).
fn strip_nulls(message: &prost_reflect::MessageDescriptor, value: &mut serde_json::Value) {
    use prost_reflect::Kind;
    if matches!(message.full_name(), "google.protobuf.Struct" | "google.protobuf.Value" | "google.protobuf.ListValue") {
        return;
    }
    let serde_json::Value::Object(fields) = value else { return };
    let keeps_null = |kind: &Kind| match kind {
        Kind::Message(m) => m.full_name() == "google.protobuf.Value",
        Kind::Enum(e) => e.full_name() == "google.protobuf.NullValue",
        _ => false,
    };
    fields.retain(|key, v| {
        let field = message.get_field_by_json_name(key).or_else(|| message.get_field_by_name(key));
        !v.is_null() || field.is_some_and(|f| !f.is_list() && !f.is_map() && keeps_null(&f.kind()))
    });
    for (key, v) in fields.iter_mut() {
        let Some(field) = message.get_field_by_json_name(key).or_else(|| message.get_field_by_name(key)) else { continue };
        if field.is_map() {
            if let (Kind::Message(entry), serde_json::Value::Object(entries)) = (field.kind(), v) {
                if let Kind::Message(inner) = entry.map_entry_value_field().kind() {
                    for item in entries.values_mut() {
                        strip_nulls(&inner, item);
                    }
                }
            }
            continue;
        }
        let Kind::Message(inner) = field.kind() else { continue };
        match v {
            serde_json::Value::Array(items) if field.is_list() => items.iter_mut().for_each(|item| strip_nulls(&inner, item)),
            other => strip_nulls(&inner, other),
        }
    }
}

/// A descriptor set as plain JSON, by MEANING — every message (map entries
/// folded into their field), field (number, kind, list/map, effective json
/// name, presence, oneof) and rpc, sorted. Two compilers agree when this does,
/// whatever file layout or field order each chose to emit.
pub fn describe(descriptor_set: &[u8]) -> Result<serde_json::Value, CodecError> {
    use prost_reflect::Kind;
    use serde_json::json;
    let pool = DescriptorPool::decode(descriptor_set).map_err(|e| CodecError::BadDescriptorSet(e.to_string()))?;
    let kind = |k: Kind| match k {
        Kind::Message(m) => m.full_name().to_string(),
        Kind::Enum(e) => e.full_name().to_string(),
        other => format!("{other:?}").to_lowercase(),
    };
    let mut messages: Vec<_> = pool.all_messages().filter(|m| !m.is_map_entry()).collect();
    messages.sort_by(|a, b| a.full_name().cmp(b.full_name()));
    let messages: Vec<_> = messages
        .iter()
        .map(|m| {
            let mut fields: Vec<_> = m.fields().collect();
            fields.sort_by_key(|f| f.number());
            let fields: Vec<_> = fields
                .iter()
                .map(|f| {
                    let map = f.is_map().then(|| match f.kind() {
                        Kind::Message(entry) => json!([kind(entry.map_entry_key_field().kind()), kind(entry.map_entry_value_field().kind())]),
                        _ => serde_json::Value::Null,
                    });
                    json!({
                        "name": f.name(), "number": f.number(),
                        "kind": if f.is_map() { "map".to_string() } else { kind(f.kind()) },
                        "map": map, "list": f.is_list(), "jsonName": f.json_name(),
                        "presence": f.supports_presence(),
                        "oneof": f.containing_oneof().map(|o| o.name().to_string()),
                    })
                })
                .collect();
            json!({ "name": m.full_name(), "fields": fields })
        })
        .collect();
    let mut services: Vec<_> = pool
        .services()
        .map(|s| {
            json!({
                "name": s.full_name(),
                "methods": s.methods().map(|m| json!({
                    "name": m.name(), "input": m.input().full_name(), "output": m.output().full_name(),
                    "clientStreaming": m.is_client_streaming(), "serverStreaming": m.is_server_streaming(),
                })).collect::<Vec<_>>(),
            })
        })
        .collect();
    services.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    Ok(json!({ "messages": messages, "services": services }))
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;

    /// A descriptor set built by hand, mirroring what the OpenAPI compiler emits
    /// for `{ id: string, pageCount: int64 }` — including the snake_case field
    /// name with a camelCase `json_name`, which is the whole difficulty.
    fn descriptor_set() -> Vec<u8> {
        use prost_types::field_descriptor_proto::{Label, Type};
        use prost_types::{DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet};

        let field = |name: &str, json: &str, number: i32, ty: Type| FieldDescriptorProto {
            name: Some(name.to_string()),
            json_name: Some(json.to_string()),
            number: Some(number),
            label: Some(Label::Optional as i32),
            r#type: Some(ty as i32),
            ..Default::default()
        };

        let set = FileDescriptorSet {
            file: vec![FileDescriptorProto {
                name: Some("test.proto".to_string()),
                package: Some("openapi".to_string()),
                syntax: Some("proto3".to_string()),
                message_type: vec![DescriptorProto {
                    name: Some("Document".to_string()),
                    field: vec![
                        field("id", "id", 1, Type::String),
                        field("page_count", "pageCount", 2, Type::Int64),
                    ],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let mut buf = Vec::new();
        prost::Message::encode(&set, &mut buf).unwrap();
        buf
    }

    #[test]
    fn round_trips_a_camel_case_payload() {
        let codec = Codec::from_descriptor_set(&descriptor_set()).unwrap();
        let json = r#"{"id":"d1","pageCount":"42"}"#;
        let bytes = codec.encode("openapi.Document", json).unwrap();
        assert!(!bytes.is_empty());
        let back = codec.decode("openapi.Document", &bytes).unwrap();
        assert!(back.contains("\"pageCount\""), "got {back}");
        assert!(back.contains("\"d1\""), "got {back}");
    }

    #[test]
    fn does_not_silently_drop_the_camel_case_field() {
        // The failure the TypeScript side had: encoding to nothing and losing the
        // field with no error anywhere.
        let codec = Codec::from_descriptor_set(&descriptor_set()).unwrap();
        let with = codec.encode("openapi.Document", r#"{"id":"d1","pageCount":"42"}"#).unwrap();
        let without = codec.encode("openapi.Document", r#"{"id":"d1"}"#).unwrap();
        assert!(with.len() > without.len(), "the field was not encoded");
    }

    #[test]
    fn keeps_absent_fields_absent() {
        let codec = Codec::from_descriptor_set(&descriptor_set()).unwrap();
        let bytes = codec.encode("openapi.Document", r#"{"id":"d1"}"#).unwrap();
        let back = codec.decode("openapi.Document", &bytes).unwrap();
        assert!(!back.contains("pageCount"), "an unset field was materialised: {back}");
    }

    #[test]
    fn carries_int64_precision_that_a_double_would_lose() {
        // 2^53 + 1 — not representable as an f64, which is why the canonical
        // mapping uses a string.
        let codec = Codec::from_descriptor_set(&descriptor_set()).unwrap();
        let bytes = codec
            .encode("openapi.Document", r#"{"pageCount":"9007199254740993"}"#)
            .unwrap();
        let back = codec.decode("openapi.Document", &bytes).unwrap();
        assert!(back.contains("9007199254740993"), "precision lost: {back}");
    }

    #[test]
    fn rejects_an_unknown_type_by_name() {
        let codec = Codec::from_descriptor_set(&descriptor_set()).unwrap();
        let err = codec.encode("openapi.Nope", "{}").unwrap_err();
        assert!(err.to_string().contains("openapi.Nope"), "got {err}");
    }

    #[test]
    fn null_is_ABSENT_even_on_a_field_with_presence() {
        // prost-reflect alone sets it to a present default; Google's parsers
        // and the TypeScript codec leave it unset.
        let codec = Codec::from_descriptor_set(&descriptor_set()).unwrap();
        assert_eq!(codec.encode("openapi.Document", r#"{"id":null,"pageCount":null}"#).unwrap(), Vec::<u8>::new());
    }

    #[test]
    fn trailing_garbage_is_refused() {
        let codec = Codec::from_descriptor_set(&descriptor_set()).unwrap();
        assert!(codec.encode("openapi.Document", r#"{"id":"a"} nonsense"#).is_err());
    }

    #[test]
    fn rejects_malformed_json_rather_than_encoding_nothing() {
        let codec = Codec::from_descriptor_set(&descriptor_set()).unwrap();
        assert!(codec.encode("openapi.Document", "{not json").is_err());
    }
}
