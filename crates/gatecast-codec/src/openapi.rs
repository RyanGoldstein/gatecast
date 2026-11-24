//! OpenAPI 3.x → protobuf `FileDescriptorSet` + HTTP rules — TypeScript's
//! `compileOpenApi` (`src/schema/openapi.ts`), so either engine can compile
//! the artifact both transcoders read.
//!
//! Faithful to the TypeScript in what is observable: field numbers follow
//! `Object.entries` order (`crate::ordered`), diagnostics are the same codes,
//! pointers and messages in the same order, and a name protobufjs would refuse
//! as a duplicate is refused with protobufjs's words. OpenAPI → proto is the
//! lossy direction; every construct protobuf cannot express is a diagnostic,
//! never a silent drop.

use std::collections::{HashMap, HashSet};

use prost_types::field_descriptor_proto::{Label, Type as PbType};
use prost_types::{
    DescriptorProto, EnumDescriptorProto, EnumValueDescriptorProto, FieldDescriptorProto, FileDescriptorProto,
    FileDescriptorSet, MessageOptions, MethodDescriptorProto, OneofDescriptorProto, ServiceDescriptorProto,
};
use serde::Serialize;

use crate::ordered::J;
use crate::transcode::HttpRule;

#[derive(Debug, Clone, Default)]
pub struct CompileOptions {
    /// Default `openapi`.
    pub package_name: Option<String>,
    /// Default `Api`.
    pub service_name: Option<String>,
    /// Lossy constructs become errors.
    pub strict: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Diagnostic {
    pub severity: &'static str,
    pub code: &'static str,
    pub pointer: String,
    pub message: String,
}

#[derive(Debug, Clone)]
pub struct CompileResult {
    pub descriptor_set: Vec<u8>,
    pub http_rules: Vec<HttpRule>,
    pub diagnostics: Vec<Diagnostic>,
    pub ok: bool,
}

/// `pascal` — non-alphanumeric runs split words; each word's first letter up.
pub fn pascal(input: &str) -> String {
    let spaced: String = input.chars().map(|c| if c.is_ascii_alphanumeric() { c } else { ' ' }).collect();
    spaced
        .split_whitespace()
        .map(|w| {
            let mut chars = w.chars();
            chars.next().map(|f| f.to_ascii_uppercase().to_string() + chars.as_str()).unwrap_or_default()
        })
        .collect()
}

/// `snake` — `aB` → `a_b`, non-alphanumeric runs → `_`, lower-cased, trimmed.
pub fn snake(input: &str) -> String {
    let chars: Vec<char> = input.chars().collect();
    let mut split = String::new();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if (c.is_ascii_lowercase() || c.is_ascii_digit()) && chars.get(i + 1).is_some_and(|n| n.is_ascii_uppercase()) {
            split.push(c);
            split.push('_');
            split.push(chars[i + 1]);
            i += 2;
        } else {
            split.push(c);
            i += 1;
        }
    }
    let mut out = String::new();
    let mut in_run = false;
    for c in split.chars() {
        if c.is_ascii_alphanumeric() {
            out.push(c.to_ascii_lowercase());
            in_run = false;
        } else if !in_run {
            out.push('_');
            in_run = true;
        }
    }
    out.trim_matches('_').to_string()
}

fn escape_pointer(segment: &str) -> String {
    segment.replace('~', "~0").replace('/', "~1")
}

fn ref_name(r: &str) -> Option<&str> {
    r.strip_prefix("#/components/schemas/").filter(|n| !n.is_empty())
}

fn scalar_type(ty: &J, format: Option<&str>) -> Option<&'static str> {
    match ty.as_str()? {
        "string" => Some(if format == Some("byte") { "bytes" } else { "string" }),
        "integer" => Some(if format == Some("int64") { "int64" } else { "int32" }),
        "number" => Some(if format == Some("float") { "float" } else { "double" }),
        "boolean" => Some("bool"),
        _ => None,
    }
}

const STRUCT: &str = "google.protobuf.Struct";

#[derive(Debug, Clone)]
enum FieldTy {
    Scalar(&'static str),
    Message(String),
}

#[derive(Debug, Clone)]
struct Resolved {
    ty: FieldTy,
    repeated: bool,
}

impl Resolved {
    fn of(ty: FieldTy) -> Self {
        Resolved { ty, repeated: false }
    }
    fn structure() -> Self {
        Self::of(FieldTy::Message(STRUCT.into()))
    }
}

#[derive(Debug, Clone)]
struct Field {
    name: String,
    number: i32,
    ty: FieldTy,
    repeated: bool,
    /// `map<string, V>`.
    map: bool,
    json_name: Option<String>,
    optional: bool,
}

#[derive(Debug, Clone, Default)]
struct Message {
    name: String,
    fields: Vec<Field>,
}

struct Compiler<'a> {
    pkg: String,
    strict: bool,
    schemas: &'a J,
    diagnostics: Vec<Diagnostic>,
    /// Names in the package namespace (messages and the service), for
    /// protobufjs's duplicate refusal.
    names: HashSet<String>,
    messages: Vec<Message>,
    built: HashMap<String, usize>,
}

type Fail = String;

impl<'a> Compiler<'a> {
    fn report(&mut self, severity: &'static str, code: &'static str, pointer: &str, message: String) {
        let severity = if self.strict && severity == "warning" { "error" } else { severity };
        self.diagnostics.push(Diagnostic { severity, code, pointer: pointer.to_string(), message });
    }

    /// `ns.add(type)` — protobufjs refuses a name already in the namespace.
    fn add_message(&mut self, name: &str) -> Result<usize, Fail> {
        if !self.names.insert(name.to_string()) {
            return Err(format!("duplicate name '{name}' in Namespace .{}", self.pkg));
        }
        self.messages.push(Message { name: name.to_string(), fields: Vec::new() });
        Ok(self.messages.len() - 1)
    }

    /// `type.add(field)`.
    fn add_field(&mut self, message: usize, field: Field) -> Result<(), Fail> {
        let m = &mut self.messages[message];
        if m.fields.iter().any(|f| f.name == field.name) {
            return Err(format!("duplicate name '{}' in Type .{}.{}", field.name, self.pkg, m.name));
        }
        m.fields.push(field);
        Ok(())
    }

    fn has_field(&self, message: usize, name: &str) -> bool {
        self.messages[message].fields.iter().any(|f| f.name == name)
    }

    fn ensure_schema_message(&mut self, name: &str, pointer: &str) -> Result<usize, Fail> {
        if let Some(&existing) = self.built.get(name) {
            return Ok(existing);
        }
        // Registered BEFORE its fields, so a self-reference terminates.
        let index = self.add_message(&pascal(name))?;
        self.built.insert(name.to_string(), index);
        let schema = self.schemas.at(name).clone();
        if !schema.truthy() {
            self.report("error", "unresolved-ref", pointer, format!("schema \"{name}\" is not defined"));
            return Ok(index);
        }
        self.populate(index, &schema, pointer)?;
        Ok(index)
    }

    fn populate(&mut self, message: usize, schema: &J, pointer: &str) -> Result<(), Fail> {
        let flattened = self.flatten_all_of(schema, pointer);
        let required = required_set(flattened.at("required"));
        let type_name = self.messages[message].name.clone();
        let mut index = 1;
        for (prop_name, prop) in flattened.at("properties").entries() {
            let prop_pointer = format!("{pointer}/properties/{prop_name}");
            let resolved = self.resolve_type(prop, &prop_pointer, &format!("{type_name}_{}", pascal(prop_name)))?;
            let field_name = snake(prop_name);
            let optional = !required.contains(prop_name) && !resolved.repeated;
            self.add_field(message, Field {
                name: field_name,
                number: index,
                ty: resolved.ty,
                repeated: resolved.repeated,
                map: false,
                json_name: Some(prop_name.to_string()),
                optional,
            })?;
            index += 1;
        }
        let additional = flattened.at("additionalProperties");
        if additional.truthy() && additional.is_object_like() {
            let value =
                self.resolve_type(additional, &format!("{pointer}/additionalProperties"), &format!("{type_name}_Value"))?;
            self.add_field(message, Field {
                name: snake("additional"),
                number: index,
                ty: value.ty,
                repeated: false,
                map: true,
                json_name: None,
                optional: false,
            })?;
            self.report(
                "warning",
                "map-key-stringified",
                pointer,
                "additionalProperties became map<string, V>: protobuf maps only admit string keys".into(),
            );
        }
        Ok(())
    }

    fn deref_schema(&mut self, schema: &J, pointer: &str) -> Option<J> {
        let r = schema.at("$ref").as_str()?;
        match ref_name(r) {
            None => {
                self.report("error", "unresolved-ref", pointer, format!("cannot resolve $ref \"{r}\""));
                None
            }
            Some(name) => self.schemas.get(name).filter(|s| !matches!(s, J::Null)).cloned(),
        }
    }

    /// Merge `allOf` members. A property defined twice, differently, is an
    /// ERROR — picking one silently would corrupt every message carrying it.
    fn flatten_all_of(&mut self, schema: &J, pointer: &str) -> J {
        let Some(all_of) = schema.at("allOf").as_array() else { return schema.clone() };
        let J::Obj(fields) = schema else { return schema.clone() };
        let mut merged: Vec<(String, J)> = fields.iter().filter(|(k, _)| k != "allOf").cloned().collect();
        let mut properties: Vec<(String, J)> =
            schema.at("properties").entries().into_iter().map(|(k, v)| (k.to_string(), v.clone())).collect();
        let mut required: Vec<String> = required_list(schema.at("required"));
        for (i, member) in all_of.iter().enumerate() {
            let member_pointer = format!("{pointer}/allOf/{i}");
            let resolved = self.deref_schema(member, &member_pointer).unwrap_or_else(|| member.clone());
            let flat = self.flatten_all_of(&resolved, &member_pointer);
            for (key, value) in flat.at("properties").entries() {
                match properties.iter_mut().find(|(k, _)| k == key) {
                    Some((_, existing)) if existing.truthy() && existing.stringify() != value.stringify() => {
                        self.report(
                            "error",
                            "allof-conflict",
                            &format!("{member_pointer}/properties/{key}"),
                            format!(
                                "allOf members disagree on \"{key}\" — protobuf cannot express the union, so one \
                                 definition would have to be discarded"
                            ),
                        );
                    }
                    Some((_, existing)) => *existing = value.clone(),
                    None => properties.push((key.to_string(), value.clone())),
                }
            }
            for name in required_list(flat.at("required")) {
                if !required.contains(&name) {
                    required.push(name);
                }
            }
        }
        set_key(&mut merged, "properties", J::Obj(properties));
        if !required.is_empty() {
            set_key(&mut merged, "required", J::Arr(required.into_iter().map(J::Str).collect()));
        }
        J::Obj(merged)
    }

    fn resolve_type(&mut self, schema: &J, pointer: &str, inline_name: &str) -> Result<Resolved, Fail> {
        if let Some(r) = schema.at("$ref").as_str() {
            let Some(name) = ref_name(r) else {
                self.report("error", "unresolved-ref", pointer, format!("cannot resolve $ref \"{r}\""));
                return Ok(Resolved::structure());
            };
            let name = name.to_string();
            self.ensure_schema_message(&name, &format!("#/components/schemas/{name}"))?;
            return Ok(Resolved::of(FieldTy::Message(format!("{}.{}", self.pkg, pascal(&name)))));
        }
        if schema.at("oneOf").as_array().is_some() {
            self.report(
                "warning",
                "anyof-erased",
                pointer,
                "oneOf became Struct: proto `oneof` is a field grouping, not a type, so expressing it needs a \
                 synthesised wrapper message"
                    .into(),
            );
            return Ok(Resolved::structure());
        }
        if schema.at("anyOf").as_array().is_some() {
            self.report(
                "warning",
                "anyof-erased",
                pointer,
                "anyOf became Struct: protobuf has no equivalent, so the variant types are lost".into(),
            );
            return Ok(Resolved::structure());
        }
        let ty = schema.get("type");
        if ty.and_then(J::as_str) == Some("array") {
            let items = schema.get("items").filter(|i| !matches!(i, J::Null)).cloned().unwrap_or(J::Obj(Vec::new()));
            let inner = self.resolve_type(&items, &format!("{pointer}/items"), &format!("{inline_name}Item"))?;
            if inner.repeated {
                self.report(
                    "warning",
                    "unsupported-type",
                    pointer,
                    "array of arrays became Struct: protobuf has no nested repeated field".into(),
                );
                return Ok(Resolved::structure());
            }
            return Ok(Resolved { ty: inner.ty, repeated: true });
        }
        if ty.and_then(J::as_str) == Some("object") || schema.at("properties").truthy() {
            let index = self.add_message(inline_name)?;
            self.populate(index, schema, pointer)?;
            return Ok(Resolved::of(FieldTy::Message(format!("{}.{inline_name}", self.pkg))));
        }
        let Some(ty) = ty else {
            self.report(
                "warning",
                "freeform-erased",
                pointer,
                "schema has no `type` and became Struct: the shape is unconstrained, so nothing more specific can \
                 be generated"
                    .into(),
            );
            return Ok(Resolved::structure());
        };
        match scalar_type(ty, schema.at("format").as_str()) {
            Some(scalar) => Ok(Resolved::of(FieldTy::Scalar(scalar))),
            None => {
                self.report("warning", "unsupported-type", pointer, format!("unsupported type \"{}\" became Struct", ty.js_string()));
                Ok(Resolved::structure())
            }
        }
    }
}

fn required_list(value: &J) -> Vec<String> {
    match value {
        J::Arr(items) => {
            let mut out: Vec<String> = Vec::new();
            for item in items {
                let s = item.js_string();
                if !out.contains(&s) {
                    out.push(s);
                }
            }
            out
        }
        _ => Vec::new(),
    }
}

fn required_set(value: &J) -> HashSet<String> {
    required_list(value).into_iter().collect()
}

fn set_key(fields: &mut Vec<(String, J)>, key: &str, value: J) {
    match fields.iter_mut().find(|(k, _)| k == key) {
        Some(slot) => slot.1 = value,
        None => fields.push((key.to_string(), value)),
    }
}

const METHODS: [&str; 7] = ["get", "put", "post", "delete", "patch", "head", "options"];

/// Parameters for one operation: path-level first, an operation-level one
/// with the same name AND location replacing it in place (OpenAPI §4.8.10).
fn merged_parameters<'j>(item: &'j J, op: &'j J) -> Vec<&'j J> {
    let mut out: Vec<&J> = item.at("parameters").as_array().map(|a| a.iter().collect()).unwrap_or_default();
    for param in op.at("parameters").as_array().into_iter().flatten() {
        let same = |p: &&J| p.at("name") == param.at("name") && p.at("in") == param.at("in");
        match out.iter().position(same) {
            Some(i) => out[i] = param,
            None => out.push(param),
        }
    }
    out
}

/// Compile an OpenAPI document (JSON text). `Err` where TypeScript throws —
/// a name protobufjs refuses as a duplicate, or text that is not JSON.
pub fn compile_openapi(doc: &str, options: &CompileOptions) -> Result<CompileResult, String> {
    let doc = J::parse(doc)?;
    let pkg = options.package_name.clone().unwrap_or_else(|| "openapi".into());
    let service_name = options.service_name.clone().unwrap_or_else(|| "Api".into());
    let schemas = doc.at("components").at("schemas").clone();
    let mut c = Compiler {
        pkg: pkg.clone(),
        strict: options.strict,
        schemas: &schemas,
        diagnostics: Vec::new(),
        names: HashSet::new(),
        messages: Vec::new(),
        built: HashMap::new(),
    };
    // The service is in the namespace before any message is built.
    c.names.insert(service_name.clone());
    let mut methods: Vec<MethodDescriptorProto> = Vec::new();
    let mut rules: Vec<HttpRule> = Vec::new();
    let mut seen_rpc: HashSet<String> = HashSet::new();

    for (path_template, item) in doc.at("paths").entries() {
        for method in METHODS {
            let op = item.at(method);
            if !op.truthy() || !op.is_object_like() {
                continue;
            }
            let pointer = format!("#/paths/{}/{method}", escape_pointer(path_template));
            let mut rpc = op.at("operationId").as_str().map(pascal).unwrap_or_default();
            if rpc.is_empty() {
                let flat: String = path_template.chars().map(|ch| if "{}/".contains(ch) { '_' } else { ch }).collect();
                rpc = pascal(&format!("{method}_{flat}"));
                c.report(
                    "warning",
                    "missing-operation-id",
                    &pointer,
                    format!("no operationId; the rpc was named \"{rpc}\" from the path, which changes whenever the path does"),
                );
            }
            if !seen_rpc.insert(rpc.clone()) {
                c.report("error", "duplicate-rpc", &pointer, format!("two operations produce the rpc \"{rpc}\""));
                continue;
            }

            let request = c.add_message(&format!("{rpc}Request"))?;
            let mut index = 1;
            let mut path_params = Vec::new();
            let mut query_params = Vec::new();
            for param in merged_parameters(item, op) {
                let Some(name) = param.at("name").as_str().filter(|n| !n.is_empty()) else { continue };
                let schema = param.get("schema").filter(|s| !matches!(s, J::Null)).cloned().unwrap_or_else(|| {
                    J::Obj(vec![("type".into(), J::Str("string".into()))])
                });
                let resolved =
                    c.resolve_type(&schema, &format!("{pointer}/parameters/{name}"), &format!("{rpc}_{}", pascal(name)))?;
                c.add_field(request, Field {
                    name: snake(name),
                    number: index,
                    ty: resolved.ty,
                    repeated: resolved.repeated,
                    map: false,
                    json_name: Some(name.to_string()),
                    optional: false,
                })?;
                index += 1;
                match param.at("in").as_str() {
                    Some("path") => path_params.push(name.to_string()),
                    Some("query") => query_params.push(name.to_string()),
                    _ => {}
                }
            }

            let mut body_field = None;
            let body_schema = op.at("requestBody").at("content").at("application/json").at("schema").clone();
            if body_schema.truthy() {
                let body_pointer = format!("{pointer}/requestBody");
                let dereferenced = c.deref_schema(&body_schema, &body_pointer).unwrap_or_else(|| body_schema.clone());
                let flattened = c.flatten_all_of(&dereferenced, &body_pointer);
                let properties = flattened.at("properties").entries();
                if !properties.is_empty() {
                    let required = required_set(flattened.at("required"));
                    for (prop_name, prop) in properties {
                        let field_name = snake(prop_name);
                        // A path or query parameter already claimed it: the URL wins.
                        if c.has_field(request, &field_name) {
                            continue;
                        }
                        let resolved = c.resolve_type(
                            prop,
                            &format!("{body_pointer}/properties/{prop_name}"),
                            &format!("{rpc}_{}", pascal(prop_name)),
                        )?;
                        let optional = !required.contains(prop_name) && !resolved.repeated;
                        c.add_field(request, Field {
                            name: field_name,
                            number: index,
                            ty: resolved.ty,
                            repeated: resolved.repeated,
                            map: false,
                            json_name: Some(prop_name.to_string()),
                            optional,
                        })?;
                        index += 1;
                    }
                    body_field = Some("*".to_string());
                } else {
                    let resolved = c.resolve_type(&body_schema, &body_pointer, &format!("{rpc}Body"))?;
                    c.add_field(request, Field {
                        name: "body".into(),
                        number: index,
                        ty: resolved.ty,
                        repeated: resolved.repeated,
                        map: false,
                        json_name: Some("body".into()),
                        optional: false,
                    })?;
                    body_field = Some("body".to_string());
                }
            }

            let responses = op.at("responses");
            let success = responses.entries().into_iter().find(|(code, _)| {
                code.len() == 3 && code.starts_with('2') && code.bytes().all(|b| b.is_ascii_digit())
            });
            let mut response_type = STRUCT.to_string();
            match success {
                Some((code, response)) => {
                    let schema = response.at("content").at("application/json").at("schema").clone();
                    if schema.truthy() {
                        let wrapper = c.add_message(&format!("{rpc}Response"))?;
                        let resolved =
                            c.resolve_type(&schema, &format!("{pointer}/responses/{code}"), &format!("{rpc}Result"))?;
                        c.add_field(wrapper, Field {
                            name: "result".into(),
                            number: 1,
                            ty: resolved.ty,
                            repeated: resolved.repeated,
                            map: false,
                            json_name: Some("result".into()),
                            optional: false,
                        })?;
                        response_type = format!("{pkg}.{rpc}Response");
                    }
                }
                None => c.report(
                    "warning",
                    "no-success-response",
                    &pointer,
                    "no 2xx response with a JSON schema; the reply type became Struct".into(),
                ),
            }

            let streaming = op
                .at("x-grpc-streaming")
                .as_str()
                .filter(|s| matches!(*s, "server" | "client" | "bidi"))
                .unwrap_or("none");
            methods.push(MethodDescriptorProto {
                name: Some(rpc.clone()),
                input_type: Some(format!(".{pkg}.{rpc}Request")),
                output_type: Some(format!(".{response_type}")),
                client_streaming: Some(matches!(streaming, "client" | "bidi")),
                server_streaming: Some(matches!(streaming, "server" | "bidi")),
                ..Default::default()
            });
            rules.push(HttpRule {
                rpc: rpc.clone(),
                service: format!("{pkg}.{service_name}"),
                method: method.to_uppercase(),
                path: path_template.to_string(),
                body: body_field,
                path_params,
                query_params,
                request_type: format!("{pkg}.{rpc}Request"),
                response_type,
                streaming: streaming.to_string(),
            });
        }
    }

    let file = FileDescriptorProto {
        name: Some(format!("{pkg}.proto")),
        package: Some(pkg.clone()),
        dependency: vec!["google/protobuf/struct.proto".into()],
        message_type: c.messages.iter().map(|m| message_descriptor(&pkg, m)).collect(),
        service: vec![ServiceDescriptorProto { name: Some(service_name), method: methods, ..Default::default() }],
        syntax: Some("proto3".into()),
        ..Default::default()
    };
    let set = FileDescriptorSet { file: vec![struct_proto(), file] };
    let mut descriptor_set = Vec::new();
    prost::Message::encode(&set, &mut descriptor_set).map_err(|e| e.to_string())?;
    // The rules as `google.api.http` options too, so other tools can read them
    // (`annotate.rs`; byte-identical to TypeScript's `annotateHttpRules`).
    let descriptor_set = crate::annotate::annotate_http_rules(&descriptor_set, &rules);
    let ok = !c.diagnostics.iter().any(|d| d.severity == "error");
    Ok(CompileResult { descriptor_set, http_rules: rules, diagnostics: c.diagnostics, ok })
}

fn type_fields(ty: &FieldTy) -> (PbType, Option<String>) {
    match ty {
        FieldTy::Message(name) => (PbType::Message, Some(format!(".{name}"))),
        FieldTy::Scalar(s) => (
            match *s {
                "string" => PbType::String,
                "bytes" => PbType::Bytes,
                "int64" => PbType::Int64,
                "int32" => PbType::Int32,
                "float" => PbType::Float,
                "double" => PbType::Double,
                _ => PbType::Bool,
            },
            None,
        ),
    }
}

fn message_descriptor(pkg: &str, m: &Message) -> DescriptorProto {
    let mut out = DescriptorProto { name: Some(m.name.clone()), ..Default::default() };
    for f in &m.fields {
        if f.map {
            // protobufjs's shape: a nested `<Name>Entry` with `map_entry`.
            let entry = format!("{}Entry", pascal(&f.name));
            let (vt, vname) = type_fields(&f.ty);
            out.nested_type.push(DescriptorProto {
                name: Some(entry.clone()),
                field: vec![
                    scalar_field("key", 1, PbType::String, None, Label::Optional),
                    scalar_field("value", 2, vt, vname, Label::Optional),
                ],
                options: Some(MessageOptions { map_entry: Some(true), ..Default::default() }),
                ..Default::default()
            });
            out.field.push(FieldDescriptorProto {
                json_name: f.json_name.clone(),
                ..scalar_field(&f.name, f.number, PbType::Message, Some(format!(".{pkg}.{}.{entry}", m.name)), Label::Repeated)
            });
            continue;
        }
        let (ty, type_name) = type_fields(&f.ty);
        let label = if f.repeated { Label::Repeated } else { Label::Optional };
        let mut field = scalar_field(&f.name, f.number, ty, type_name, label);
        field.json_name = f.json_name.clone();
        out.field.push(field);
    }
    // Explicit presence: a synthetic oneof per optional field, AFTER any real
    // ones — the wire-level encoding of presence, not a mere flag.
    for f in m.fields.iter().filter(|f| f.optional) {
        out.oneof_decl.push(OneofDescriptorProto { name: Some(format!("_{}", f.name)), ..Default::default() });
        let index = out.oneof_decl.len() as i32 - 1;
        if let Some(field) = out.field.iter_mut().find(|x| x.name.as_deref() == Some(&f.name)) {
            field.oneof_index = Some(index);
            field.proto3_optional = Some(true);
        }
    }
    out
}

fn scalar_field(name: &str, number: i32, ty: PbType, type_name: Option<String>, label: Label) -> FieldDescriptorProto {
    FieldDescriptorProto {
        name: Some(name.into()),
        number: Some(number),
        label: Some(label as i32),
        r#type: Some(ty as i32),
        type_name,
        ..Default::default()
    }
}

/// `google/protobuf/struct.proto`, where every construct protobuf cannot
/// express exactly lands.
fn struct_proto() -> FileDescriptorProto {
    let f = |name: &str, json: &str, number: i32, ty: PbType, type_name: Option<&str>, label: Label| FieldDescriptorProto {
        json_name: Some(json.into()),
        ..scalar_field(name, number, ty, type_name.map(str::to_string), label)
    };
    let in_kind = |mut field: FieldDescriptorProto| {
        field.oneof_index = Some(0);
        field
    };
    FileDescriptorProto {
        name: Some("google/protobuf/struct.proto".into()),
        package: Some("google.protobuf".into()),
        message_type: vec![
            DescriptorProto {
                name: Some("Struct".into()),
                field: vec![f("fields", "fields", 1, PbType::Message, Some(".google.protobuf.Struct.FieldsEntry"), Label::Repeated)],
                nested_type: vec![DescriptorProto {
                    name: Some("FieldsEntry".into()),
                    field: vec![
                        f("key", "key", 1, PbType::String, None, Label::Optional),
                        f("value", "value", 2, PbType::Message, Some(".google.protobuf.Value"), Label::Optional),
                    ],
                    options: Some(MessageOptions { map_entry: Some(true), ..Default::default() }),
                    ..Default::default()
                }],
                ..Default::default()
            },
            DescriptorProto {
                name: Some("Value".into()),
                field: vec![
                    in_kind(f("null_value", "nullValue", 1, PbType::Enum, Some(".google.protobuf.NullValue"), Label::Optional)),
                    in_kind(f("number_value", "numberValue", 2, PbType::Double, None, Label::Optional)),
                    in_kind(f("string_value", "stringValue", 3, PbType::String, None, Label::Optional)),
                    in_kind(f("bool_value", "boolValue", 4, PbType::Bool, None, Label::Optional)),
                    in_kind(f("struct_value", "structValue", 5, PbType::Message, Some(".google.protobuf.Struct"), Label::Optional)),
                    in_kind(f("list_value", "listValue", 6, PbType::Message, Some(".google.protobuf.ListValue"), Label::Optional)),
                ],
                oneof_decl: vec![OneofDescriptorProto { name: Some("kind".into()), ..Default::default() }],
                ..Default::default()
            },
            DescriptorProto {
                name: Some("ListValue".into()),
                field: vec![f("values", "values", 1, PbType::Message, Some(".google.protobuf.Value"), Label::Repeated)],
                ..Default::default()
            },
        ],
        enum_type: vec![EnumDescriptorProto {
            name: Some("NullValue".into()),
            value: vec![EnumValueDescriptorProto { name: Some("NULL_VALUE".into()), number: Some(0), ..Default::default() }],
            ..Default::default()
        }],
        syntax: Some("proto3".into()),
        ..Default::default()
    }
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;

    #[test]
    fn names_match_the_typescript_helpers() {
        assert_eq!(pascal("get_document-by id"), "GetDocumentById");
        assert_eq!(pascal("!!!"), "");
        assert_eq!(snake("pageCount"), "page_count");
        assert_eq!(snake("aBCd"), "a_bcd");
        assert_eq!(snake("a1B2C"), "a1_b2_c");
        assert_eq!(snake("__X-Y__"), "x_y");
    }

    #[test]
    fn a_document_compiles_and_the_codec_reads_it() {
        let doc = r##"{"paths":{"/d/{id}":{"post":{"operationId":"saveDoc",
            "parameters":[{"name":"id","in":"path"}],
            "requestBody":{"content":{"application/json":{"schema":{"$ref":"#/components/schemas/Doc"}}}},
            "responses":{"201":{"content":{"application/json":{"schema":{"$ref":"#/components/schemas/Doc"}}}}}}}},
            "components":{"schemas":{"Doc":{"type":"object","properties":{"page_count":{"type":"integer","format":"int64"},"isLocked":{"type":"boolean"},"meta":{}}}}}}"##;
        let result = compile_openapi(doc, &CompileOptions::default()).unwrap();
        assert!(result.ok, "{:?}", result.diagnostics);
        // Once for `Doc.meta`, once for the flattened request body's `meta`.
        assert_eq!(result.diagnostics.iter().map(|d| d.code).collect::<Vec<_>>(), ["freeform-erased", "freeform-erased"]);
        let rule = &result.http_rules[0];
        assert_eq!((rule.rpc.as_str(), rule.body.as_deref(), rule.response_type.as_str()), ("SaveDoc", Some("*"), "openapi.SaveDocResponse"));
        let codec = crate::Codec::from_descriptor_set(&result.descriptor_set).unwrap();
        // ⚠ The OpenAPI spelling survives, even when it is already snake_case —
        // a descriptor without jsonName would have prost-reflect camelCase it.
        let bytes = codec.encode("openapi.Doc", r#"{"page_count":"3","isLocked":false}"#).unwrap();
        let back = codec.decode("openapi.Doc", &bytes).unwrap();
        assert_eq!(back, r#"{"page_count":"3","isLocked":false}"#);
    }

    #[test]
    fn duplicates_are_refused_in_protobufjs_words() {
        let err = compile_openapi(
            r##"{"paths":{"/a":{"get":{"operationId":"x","responses":{"200":{"content":{"application/json":{"schema":{"$ref":"#/components/schemas/Api"}}}}}}}},"components":{"schemas":{"Api":{"type":"object"}}}}"##,
            &CompileOptions::default(),
        )
        .unwrap_err();
        assert_eq!(err, "duplicate name 'Api' in Namespace .openapi");
    }

    #[test]
    fn an_operation_parameter_OVERRIDES_the_path_level_one() {
        let doc = r#"{"paths":{"/a/{id}":{"parameters":[{"name":"id","in":"path"}],
            "get":{"operationId":"x","parameters":[{"name":"id","in":"path","schema":{"type":"integer"}}],"responses":{}}}}}"#;
        let result = compile_openapi(doc, &CompileOptions::default()).unwrap();
        assert_eq!(result.http_rules[0].path_params, ["id"]);
    }
}
