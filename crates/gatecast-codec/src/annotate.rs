//! `google.api.http` annotations in a compiled descriptor set — TypeScript's
//! `annotateHttpRules` (`src/schema/annotate.ts`), byte for byte.
//!
//! The compilers return their HTTP rules beside the descriptor; tools such as
//! Envoy's transcoder, gRPC-Gateway and `buf` read them only from the standard
//! place, the `google.api.http` option (field 72295728) on each method. Neither
//! prost nor protobufjs can hold that extension in a typed `MethodOptions`, so
//! this works on the ENCODED set: it appends an `options` field to each annotated
//! method (a second `options` merges with any first, so appending is valid
//! protobuf), adds the `google/api/annotations.proto` dependency to the file, and
//! puts the vendored `google/*` files ahead of it. Small and deterministic, so
//! both runtimes produce identical bytes.

use crate::openapi::snake;
use crate::transcode::HttpRule;

/// `google/protobuf/descriptor.proto`, `google/api/http.proto` and
/// `google/api/annotations.proto`, as one encoded `FileDescriptorSet`
/// (`cargo run -p gatecast-codec --example gen_google_api`).
pub const GOOGLE_API_DESCRIPTORS: &[u8] = include_bytes!("../data/google-api.binpb");

/// The `google.api.http` extension's field number on `MethodOptions`.
pub const HTTP_RULE_FIELD: u64 = 72_295_728;
const ANNOTATIONS_PROTO: &str = "google/api/annotations.proto";

// ── Minimal protobuf wire handling ───────────────────────────────────────

fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn put_len(out: &mut Vec<u8>, field: u64, bytes: &[u8]) {
    put_varint(out, (field << 3) | 2);
    put_varint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

fn get_varint(buf: &[u8], at: &mut usize) -> Option<u64> {
    let mut v = 0u64;
    for shift in (0..64).step_by(7) {
        let b = *buf.get(*at)?;
        *at += 1;
        v |= u64::from(b & 0x7f) << shift;
        if b < 0x80 {
            return Some(v);
        }
    }
    None
}

/// One field: its number, wire type, the whole encoded field, and (for
/// length-delimited fields) the payload.
struct Field<'a> {
    number: u64,
    raw: &'a [u8],
    payload: Option<&'a [u8]>,
}

fn fields(buf: &[u8]) -> Option<Vec<Field<'_>>> {
    let mut out = Vec::new();
    let mut at = 0;
    while at < buf.len() {
        let start = at;
        let key = get_varint(buf, &mut at)?;
        let payload = match key & 7 {
            0 => {
                get_varint(buf, &mut at)?;
                None
            }
            1 => {
                at = at.checked_add(8).filter(|&e| e <= buf.len())?;
                None
            }
            2 => {
                let len = get_varint(buf, &mut at)? as usize;
                let end = at.checked_add(len).filter(|&e| e <= buf.len())?;
                let p = &buf[at..end];
                at = end;
                Some(p)
            }
            5 => {
                at = at.checked_add(4).filter(|&e| e <= buf.len())?;
                None
            }
            _ => return None,
        };
        out.push(Field { number: key >> 3, raw: &buf[start..at], payload });
    }
    Some(out)
}

fn string_field(buf: &[u8], number: u64) -> Option<String> {
    fields(buf)?
        .into_iter()
        .find(|f| f.number == number)
        .and_then(|f| f.payload)
        .map(|p| String::from_utf8_lossy(p).into_owned())
}

// ── The annotation ───────────────────────────────────────────────────────

/// The rule's path with each `{param}` renamed to its request FIELD
/// (`{docId}` → `{doc_id}`): `google.api.http` variables are field paths.
fn template(rule: &HttpRule) -> String {
    let mut path = rule.path.clone();
    for param in &rule.path_params {
        path = path.replace(&format!("{{{param}}}"), &format!("{{{}}}", snake(param)));
    }
    path
}

/// One `google.api.HttpRule`, encoded.
pub fn encode_http_rule(rule: &HttpRule) -> Vec<u8> {
    let mut out = Vec::new();
    let path = template(rule);
    match rule.method.as_str() {
        "GET" => put_len(&mut out, 2, path.as_bytes()),
        "PUT" => put_len(&mut out, 3, path.as_bytes()),
        "POST" => put_len(&mut out, 4, path.as_bytes()),
        "DELETE" => put_len(&mut out, 5, path.as_bytes()),
        "PATCH" => put_len(&mut out, 6, path.as_bytes()),
        other => {
            let mut custom = Vec::new();
            put_len(&mut custom, 1, other.as_bytes());
            put_len(&mut custom, 2, path.as_bytes());
            put_len(&mut out, 8, &custom);
        }
    }
    if let Some(body) = rule.body.as_deref().filter(|b| !b.is_empty()) {
        put_len(&mut out, 7, body.as_bytes());
    }
    out
}

fn annotate_service(service: &[u8], rules: &[HttpRule]) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(service.len() + 64 * rules.len());
    for f in fields(service)? {
        match (f.number, f.payload) {
            (2, Some(method)) => {
                let name = string_field(method, 1).unwrap_or_default();
                match rules.iter().find(|r| r.rpc == name) {
                    Some(rule) => {
                        let mut options = Vec::new();
                        put_len(&mut options, HTTP_RULE_FIELD, &encode_http_rule(rule));
                        let mut annotated = method.to_vec();
                        put_len(&mut annotated, 4, &options);
                        put_len(&mut out, 2, &annotated);
                    }
                    None => out.extend_from_slice(f.raw),
                }
            }
            _ => out.extend_from_slice(f.raw),
        }
    }
    Some(out)
}

fn annotate_file(file: &[u8], service_name: &str, rules: &[HttpRule]) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(file.len() + 128);
    let mut has_dependency = false;
    for f in fields(file)? {
        match (f.number, f.payload) {
            (3, Some(dep)) if dep == ANNOTATIONS_PROTO.as_bytes() => {
                has_dependency = true;
                out.extend_from_slice(f.raw);
            }
            (6, Some(service)) if string_field(service, 1).as_deref() == Some(service_name) => {
                put_len(&mut out, 6, &annotate_service(service, rules)?);
            }
            _ => out.extend_from_slice(f.raw),
        }
    }
    if !has_dependency {
        put_len(&mut out, 3, ANNOTATIONS_PROTO.as_bytes());
    }
    Some(out)
}

/// The descriptor set with every rule as a `google.api.http` option on its
/// method, and the files that option needs. Unchanged when there are no rules
/// or the set cannot be read.
pub fn annotate_http_rules(set: &[u8], rules: &[HttpRule]) -> Vec<u8> {
    let Some(first) = rules.first() else { return set.to_vec() };
    let (package, service_name) = match first.service.rsplit_once('.') {
        Some((p, s)) => (p.to_string(), s.to_string()),
        None => (String::new(), first.service.clone()),
    };
    let Some(files) = fields(set) else { return set.to_vec() };
    // Idempotent: a set that already carries the annotations file was annotated.
    if files.iter().any(|f| f.number == 1 && f.payload.and_then(|p| string_field(p, 1)).as_deref() == Some(ANNOTATIONS_PROTO)) {
        return set.to_vec();
    }
    let mut out = GOOGLE_API_DESCRIPTORS.to_vec();
    for f in files {
        match (f.number, f.payload) {
            (1, Some(file)) if string_field(file, 2).unwrap_or_default() == package => match annotate_file(file, &service_name, rules) {
                Some(annotated) => put_len(&mut out, 1, &annotated),
                None => return set.to_vec(),
            },
            _ => out.extend_from_slice(f.raw),
        }
    }
    out
}

#[cfg(test)]
#[allow(non_snake_case)]
mod tests {
    use super::*;
    use prost_reflect::{DescriptorPool, DynamicMessage, Value};

    fn rule(rpc: &str, method: &str, path: &str, params: &[&str], body: Option<&str>) -> HttpRule {
        HttpRule {
            rpc: rpc.into(),
            service: "shop.Orders".into(),
            method: method.into(),
            path: path.into(),
            body: body.map(Into::into),
            path_params: params.iter().map(|p| p.to_string()).collect(),
            query_params: vec![],
            request_type: format!("shop.{rpc}Request"),
            response_type: "shop.Order".into(),
            streaming: "none".into(),
        }
    }

    fn compiled() -> crate::openapi::CompileResult {
        let doc = r##"{"openapi":"3.0.0","info":{"title":"t","version":"1"},"paths":{
          "/v1/orders/{orderId}":{"get":{"operationId":"getOrder","parameters":[{"name":"orderId","in":"path"}],
            "responses":{"200":{"description":"","content":{"application/json":{"schema":{"$ref":"#/components/schemas/Order"}}}}}},
          "patch":{"operationId":"patchOrder","parameters":[{"name":"orderId","in":"path"}],
            "requestBody":{"content":{"application/json":{"schema":{"$ref":"#/components/schemas/Order"}}}},"responses":{}}},
          "/v1/orders":{"head":{"operationId":"probe","responses":{}}}},
          "components":{"schemas":{"Order":{"type":"object","properties":{"orderId":{"type":"string"}}}}}}"##;
        crate::openapi::compile_openapi(
            doc,
            &crate::openapi::CompileOptions { package_name: Some("shop".into()), service_name: Some("Orders".into()), ..Default::default() },
        )
        .unwrap()
    }

    #[test]
    fn the_vendored_descriptors_form_a_valid_pool_with_the_http_extension() {
        let pool = DescriptorPool::decode(GOOGLE_API_DESCRIPTORS).expect("vendored set decodes and links");
        let ext = pool.get_extension_by_name("google.api.http").expect("google.api.http");
        assert_eq!(ext.number(), HTTP_RULE_FIELD as u32);
        assert_eq!(ext.containing_message().full_name(), "google.protobuf.MethodOptions");
    }

    #[test]
    fn an_annotated_set_DECODES_and_carries_each_rule_on_its_method() {
        // The compiler annotates its own output.
        let c = compiled();
        let pool = DescriptorPool::decode(c.descriptor_set.as_slice()).expect("annotated set decodes and links");
        let ext = pool.get_extension_by_name("google.api.http").unwrap();
        let service = pool.get_service_by_name("shop.Orders").unwrap();
        let rule_of = |name: &str| -> DynamicMessage {
            let method = service.methods().find(|m| m.name() == name).unwrap();
            let options = method.options();
            match options.get_extension(&ext).as_ref() {
                Value::Message(m) => m.clone(),
                other => panic!("{name}: {other:?}"),
            }
        };
        let get = rule_of("GetOrder");
        assert_eq!(get.get_field_by_name("get").unwrap().as_str(), Some("/v1/orders/{order_id}"));
        let patch = rule_of("PatchOrder");
        assert_eq!(patch.get_field_by_name("patch").unwrap().as_str(), Some("/v1/orders/{order_id}"));
        assert!(patch.get_field_by_name("body").unwrap().as_str().is_some_and(|b| !b.is_empty()));
        let probe = rule_of("Probe");
        let custom = probe.get_field_by_name("custom").unwrap();
        let custom = custom.as_message().unwrap();
        assert_eq!(custom.get_field_by_name("kind").unwrap().as_str(), Some("HEAD"));
    }

    #[test]
    fn the_codec_still_reads_an_annotated_set() {
        let c = compiled();
        assert!(crate::transcode::Transcoder::from(&c.descriptor_set, &c.http_rules).is_ok());
    }

    #[test]
    fn no_rules_leaves_the_set_UNCHANGED() {
        let plain = b"\x0a\x04\x0a\x02ab".to_vec();
        assert_eq!(annotate_http_rules(&plain, &[]), plain);
    }

    #[test]
    fn annotating_again_is_a_NO_OP() {
        let c = compiled();
        assert_eq!(annotate_http_rules(&c.descriptor_set, &c.http_rules), c.descriptor_set);
        let pool = DescriptorPool::decode(c.descriptor_set.as_slice()).unwrap();
        let file = pool.get_file_by_name("shop.proto").unwrap();
        let deps: Vec<_> = file.dependencies().map(|d| d.name().to_string()).collect();
        assert_eq!(deps.iter().filter(|d| *d == ANNOTATIONS_PROTO).count(), 1);
    }

    #[test]
    fn encode_http_rule_renames_path_variables_to_fields() {
        let r = rule("getOrder", "GET", "/v1/orders/{orderId}", &["orderId"], None);
        let bytes = encode_http_rule(&r);
        assert!(String::from_utf8_lossy(&bytes).contains("/v1/orders/{order_id}"));
    }
}
