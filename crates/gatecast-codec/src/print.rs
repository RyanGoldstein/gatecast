//! `.proto` source from a compiled descriptor set — TypeScript's
//! `schema/proto-print.ts` (`descriptorSetToProto`), byte for byte (shared
//! corpus `packages/gatecast/test/fixtures/proto-print.json`).
//!
//! Read from the encoded set with a small wire reader, as TypeScript reads it,
//! so the `google.api.http` option (an extension on `MethodOptions`) is seen
//! and both printers see the same thing. See the TypeScript module for what is
//! printed and what is left out.

/// One field of an encoded message.
struct Field<'a> {
    number: u64,
    raw: &'a [u8],
    payload: Option<&'a [u8]>,
}

/// TypeScript's `readVarint`: up to ten bytes.
fn read_varint(buf: &[u8], at: &mut usize) -> Option<u64> {
    let mut v: u64 = 0;
    for n in 0..10 {
        let b = *buf.get(*at)?;
        *at += 1;
        v |= u64::from(b & 0x7f).checked_shl(7 * n).unwrap_or(0);
        if b < 0x80 {
            return Some(v);
        }
    }
    None
}

fn fields(buf: &[u8]) -> Result<Vec<Field<'_>>, String> {
    let malformed = || "descriptor_set_to_proto: the descriptor set is malformed".to_string();
    let mut out = Vec::new();
    let mut at = 0;
    while at < buf.len() {
        let start = at;
        let key = read_varint(buf, &mut at).ok_or_else(malformed)?;
        let mut payload = None;
        match key % 8 {
            0 => {
                read_varint(buf, &mut at).ok_or_else(malformed)?;
            }
            1 => at += 8,
            2 => {
                let len = usize::try_from(read_varint(buf, &mut at).ok_or_else(malformed)?).map_err(|_| malformed())?;
                let end = at.checked_add(len).filter(|e| *e <= buf.len()).ok_or_else(malformed)?;
                payload = Some(&buf[at..end]);
                at = end;
            }
            5 => at += 4,
            _ => return Err(malformed()),
        }
        if at > buf.len() {
            return Err(malformed());
        }
        out.push(Field { number: key / 8, raw: &buf[start..at], payload });
    }
    Ok(out)
}

fn utf8(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn varint_of(f: &Field<'_>) -> u64 {
    let mut at = 0;
    read_varint(f.raw, &mut at);
    read_varint(f.raw, &mut at).unwrap_or(0)
}

fn string(fs: &[Field<'_>], n: u64) -> Option<String> {
    fs.iter().find(|f| f.number == n && f.payload.is_some()).and_then(|f| f.payload).map(utf8)
}

fn number(fs: &[Field<'_>], n: u64) -> Option<u64> {
    fs.iter().find(|f| f.number == n && f.payload.is_none()).map(varint_of)
}

fn all<'a>(fs: &[Field<'a>], n: u64) -> Result<Vec<Vec<Field<'a>>>, String> {
    fs.iter().filter(|f| f.number == n).filter_map(|f| f.payload).map(fields).collect()
}

/// An int32 field: a negative value is ten bytes of two's complement.
fn int32(fs: &[Field<'_>], n: u64) -> i64 {
    match fs.iter().find(|f| f.number == n && f.payload.is_none()) {
        Some(f) => i64::from(varint_of(f) as u32 as i32),
        None => 0,
    }
}

// ── Descriptor shapes (only what is printed) ────────────────────────

struct FieldDesc {
    name: String,
    number: u64,
    label: u64,
    kind: u64,
    type_name: String,
    json_name: Option<String>,
    oneof_index: Option<u64>,
    proto3_optional: bool,
}

struct EnumDesc {
    name: String,
    values: Vec<(String, i64)>,
}

struct MessageDesc {
    name: String,
    fields: Vec<FieldDesc>,
    nested: Vec<MessageDesc>,
    enums: Vec<EnumDesc>,
    oneofs: Vec<String>,
    map_entry: bool,
}

#[derive(Default)]
struct HttpRuleDesc {
    pattern: Option<(String, String)>,
    body: Option<String>,
    response_body: Option<String>,
    additional: Vec<HttpRuleDesc>,
}

struct MethodDesc {
    name: String,
    input: String,
    output: String,
    client_streaming: bool,
    server_streaming: bool,
    http: Option<HttpRuleDesc>,
}

struct FileDesc {
    name: String,
    pkg: String,
    deps: Vec<String>,
    messages: Vec<MessageDesc>,
    enums: Vec<EnumDesc>,
    services: Vec<(String, Vec<MethodDesc>)>,
    syntax: String,
}

fn read_enum(fs: &[Field<'_>]) -> Result<EnumDesc, String> {
    Ok(EnumDesc {
        name: string(fs, 1).unwrap_or_default(),
        values: all(fs, 2)?.iter().map(|v| (string(v, 1).unwrap_or_default(), int32(v, 2))).collect(),
    })
}

fn read_message(fs: &[Field<'_>]) -> Result<MessageDesc, String> {
    let options = all(fs, 7)?;
    let mut field_descs = Vec::new();
    for f in all(fs, 2)? {
        field_descs.push(FieldDesc {
            name: string(&f, 1).unwrap_or_default(),
            number: number(&f, 3).unwrap_or(0),
            label: number(&f, 4).unwrap_or(1),
            kind: number(&f, 5).unwrap_or(0),
            type_name: string(&f, 6).unwrap_or_default(),
            json_name: string(&f, 10),
            oneof_index: number(&f, 9),
            proto3_optional: number(&f, 17) == Some(1),
        });
    }
    Ok(MessageDesc {
        name: string(fs, 1).unwrap_or_default(),
        fields: field_descs,
        nested: all(fs, 3)?.iter().map(|n| read_message(n)).collect::<Result<_, _>>()?,
        enums: all(fs, 4)?.iter().map(|e| read_enum(e)).collect::<Result<_, _>>()?,
        oneofs: all(fs, 8)?.iter().map(|o| string(o, 1).unwrap_or_default()).collect(),
        map_entry: options.first().is_some_and(|o| number(o, 7) == Some(1)),
    })
}

fn pattern_name(n: u64) -> Option<&'static str> {
    match n {
        2 => Some("get"),
        3 => Some("put"),
        4 => Some("post"),
        5 => Some("delete"),
        6 => Some("patch"),
        _ => None,
    }
}

fn read_http_rule(fs: &[Field<'_>]) -> Result<HttpRuleDesc, String> {
    let mut rule = HttpRuleDesc::default();
    for f in fs {
        let Some(payload) = f.payload else { continue };
        if let Some(kind) = pattern_name(f.number) {
            rule.pattern = Some((kind.to_string(), utf8(payload)));
        } else if f.number == 8 {
            let c = fields(payload)?;
            rule.pattern = Some((format!("custom:{}", string(&c, 1).unwrap_or_default()), string(&c, 2).unwrap_or_default()));
        } else if f.number == 7 {
            rule.body = Some(utf8(payload));
        } else if f.number == 12 {
            rule.response_body = Some(utf8(payload));
        } else if f.number == 11 {
            rule.additional.push(read_http_rule(&fields(payload)?)?);
        }
    }
    Ok(rule)
}

/// The `google.api.http` extension's field number on `MethodOptions`.
const HTTP_RULE_FIELD: u64 = 72_295_728;

fn read_method(fs: &[Field<'_>]) -> Result<MethodDesc, String> {
    // `options` may repeat (annotate appends one); repeated messages merge.
    let mut http = None;
    for options in all(fs, 4)? {
        for rule in all(&options, HTTP_RULE_FIELD)? {
            http = Some(read_http_rule(&rule)?);
        }
    }
    Ok(MethodDesc {
        name: string(fs, 1).unwrap_or_default(),
        input: string(fs, 2).unwrap_or_default(),
        output: string(fs, 3).unwrap_or_default(),
        client_streaming: number(fs, 5) == Some(1),
        server_streaming: number(fs, 6) == Some(1),
        http,
    })
}

fn read_file(fs: &[Field<'_>]) -> Result<FileDesc, String> {
    let mut services = Vec::new();
    for s in all(fs, 6)? {
        services.push((string(&s, 1).unwrap_or_default(), all(&s, 2)?.iter().map(|m| read_method(m)).collect::<Result<_, _>>()?));
    }
    Ok(FileDesc {
        name: string(fs, 1).unwrap_or_default(),
        pkg: string(fs, 2).unwrap_or_default(),
        deps: fs.iter().filter(|f| f.number == 3).filter_map(|f| f.payload).map(utf8).collect(),
        messages: all(fs, 4)?.iter().map(|m| read_message(m)).collect::<Result<_, _>>()?,
        enums: all(fs, 5)?.iter().map(|e| read_enum(e)).collect::<Result<_, _>>()?,
        services,
        syntax: string(fs, 12).unwrap_or_else(|| "proto2".into()),
    })
}

// ── Printing ────────────────────────────────────────────────────────

fn scalar(kind: u64) -> Option<&'static str> {
    Some(match kind {
        1 => "double",
        2 => "float",
        3 => "int64",
        4 => "uint64",
        5 => "int32",
        6 => "fixed64",
        7 => "fixed32",
        8 => "bool",
        9 => "string",
        12 => "bytes",
        13 => "uint32",
        15 => "sfixed32",
        16 => "sfixed64",
        17 => "sint32",
        18 => "sint64",
        _ => return None,
    })
}

/// A string literal: `"` and `\` escaped, control characters as octal; other text as itself.
fn quote(text: &str) -> String {
    let mut out = String::from("\"");
    for c in text.chars() {
        let code = c as u32;
        if c == '"' {
            out.push_str("\\\"");
        } else if c == '\\' {
            out.push_str("\\\\");
        } else if code < 0x20 || code == 0x7f {
            out.push_str(&format!("\\{code:03o}"));
        } else {
            out.push(c);
        }
    }
    out.push('"');
    out
}

/// protoc's default `json_name`.
fn default_json_name(name: &str) -> String {
    let mut out = String::new();
    let mut upper = false;
    for c in name.chars() {
        if c == '_' {
            upper = true;
            continue;
        }
        if upper {
            out.extend(c.to_uppercase());
        } else {
            out.push(c);
        }
        upper = false;
    }
    out
}

type Scope = Vec<std::collections::HashSet<String>>;

/// A type reference as written in `scope`. ⇄ TypeScript `typeRef`.
fn type_ref(full: &str, pkg: &str, scope: &Scope) -> String {
    let prefix = if pkg.is_empty() { ".".to_string() } else { format!(".{pkg}.") };
    let Some(relative) = full.strip_prefix(&prefix) else {
        return full.strip_prefix('.').unwrap_or(full).to_string();
    };
    let first = relative.split('.').next().unwrap_or("");
    if scope.iter().any(|names| names.contains(first)) {
        full.to_string()
    } else {
        relative.to_string()
    }
}

fn print_http_rule(rule: &HttpRuleDesc, indent: &str, out: &mut Vec<String>) {
    if let Some((kind, path)) = &rule.pattern {
        match kind.strip_prefix("custom:") {
            Some(custom) => out.push(format!("{indent}custom {{ kind: {} path: {} }}", quote(custom), quote(path))),
            None => out.push(format!("{indent}{kind}: {}", quote(path))),
        }
    }
    if let Some(body) = &rule.body {
        out.push(format!("{indent}body: {}", quote(body)));
    }
    if let Some(body) = &rule.response_body {
        out.push(format!("{indent}response_body: {}", quote(body)));
    }
    for extra in &rule.additional {
        out.push(format!("{indent}additional_bindings {{"));
        print_http_rule(extra, &format!("{indent}  "), out);
        out.push(format!("{indent}}}"));
    }
}

fn print_enum(e: &EnumDesc, indent: &str, out: &mut Vec<String>) {
    out.push(format!("{indent}enum {} {{", e.name));
    for (name, n) in &e.values {
        out.push(format!("{indent}  {name} = {n};"));
    }
    out.push(format!("{indent}}}"));
}

fn print_message(m: &MessageDesc, indent: &str, file: &FileDesc, scope: &Scope, out: &mut Vec<String>) {
    let mut inner = scope.clone();
    inner.push(m.nested.iter().map(|n| n.name.clone()).chain(m.enums.iter().map(|e| e.name.clone())).collect());
    let entries: std::collections::HashMap<&str, &MessageDesc> = m.nested.iter().filter(|n| n.map_entry).map(|n| (n.name.as_str(), n)).collect();
    let proto3 = file.syntax == "proto3";
    let field_line = |f: &FieldDesc, pad: &str| -> String {
        let entry_name = f.type_name.rsplit('.').next().unwrap_or("");
        let entry = if f.kind == 11 && f.label == 3 { entries.get(entry_name) } else { None };
        let t = |x: &FieldDesc| scalar(x.kind).map(str::to_string).unwrap_or_else(|| type_ref(&x.type_name, &file.pkg, &inner));
        let map_types = entry.and_then(|e| Some((e.fields.iter().find(|x| x.number == 1)?, e.fields.iter().find(|x| x.number == 2)?)));
        let (label, kind) = match map_types {
            Some((key, value)) => ("", format!("map<{}, {}>", t(key), t(value))),
            None => {
                let label = if f.label == 3 {
                    "repeated "
                } else if f.label == 2 {
                    "required "
                } else if (proto3 && f.proto3_optional) || (!proto3 && f.oneof_index.is_none()) {
                    "optional "
                } else {
                    ""
                };
                (label, t(f))
            }
        };
        let json = match &f.json_name {
            Some(j) if *j != default_json_name(&f.name) => format!(" [json_name = {}]", quote(j)),
            _ => String::new(),
        };
        format!("{pad}{label}{kind} {} = {}{json};", f.name, f.number)
    };
    out.push(format!("{indent}message {} {{", m.name));
    // A proto3 optional field's oneof is synthetic: not printed.
    let real: Vec<bool> = (0..m.oneofs.len() as u64).map(|i| !m.fields.iter().any(|f| f.oneof_index == Some(i) && f.proto3_optional)).collect();
    let mut printed = std::collections::HashSet::new();
    let pad = format!("{indent}  ");
    for f in &m.fields {
        if let Some(index) = f.oneof_index.filter(|i| real.get(*i as usize).copied().unwrap_or(false)) {
            if !printed.insert(index) {
                continue;
            }
            out.push(format!("{indent}  oneof {} {{", m.oneofs[index as usize]));
            for x in m.fields.iter().filter(|x| x.oneof_index == Some(index)) {
                out.push(field_line(x, &format!("{indent}    ")));
            }
            out.push(format!("{indent}  }}"));
            continue;
        }
        out.push(field_line(f, &pad));
    }
    for n in m.nested.iter().filter(|n| !n.map_entry) {
        print_message(n, &pad, file, &inner, out);
    }
    for e in &m.enums {
        print_enum(e, &pad, out);
    }
    out.push(format!("{indent}}}"));
}

/// The file each well-known type is defined in.
fn well_known_home(name: &str) -> Option<&'static str> {
    Some(match name {
        "Struct" | "Value" | "ListValue" | "NullValue" => "struct",
        "Timestamp" => "timestamp",
        "Duration" => "duration",
        "Empty" => "empty",
        "Any" => "any",
        "FieldMask" => "field_mask",
        "DoubleValue" | "FloatValue" | "Int64Value" | "UInt64Value" | "Int32Value" | "UInt32Value" | "BoolValue" | "StringValue" | "BytesValue" => "wrappers",
        _ => return None,
    })
}

fn referenced(file: &FileDesc) -> Vec<String> {
    fn walk(m: &MessageDesc, out: &mut Vec<String>) {
        out.extend(m.fields.iter().filter(|f| !f.type_name.is_empty()).map(|f| f.type_name.clone()));
        for n in &m.nested {
            walk(n, out);
        }
    }
    let mut out = Vec::new();
    for m in &file.messages {
        walk(m, &mut out);
    }
    for (_, methods) in &file.services {
        for m in methods {
            out.push(m.input.clone());
            out.push(m.output.clone());
        }
    }
    out
}

fn is_well_known(file: &FileDesc) -> bool {
    file.name.starts_with("google/") || file.pkg == "google" || file.pkg.starts_with("google.")
}

fn imports_of(file: &FileDesc, skipped: &std::collections::HashSet<String>) -> Vec<String> {
    let mut out: Vec<String> = file.deps.iter().filter(|d| !skipped.contains(*d) || d.starts_with("google/")).cloned().collect();
    let annotations = "google/api/annotations.proto".to_string();
    if file.services.iter().any(|(_, ms)| ms.iter().any(|m| m.http.is_some())) && !out.contains(&annotations) {
        out.push(annotations);
    }
    for name in referenced(file) {
        let short = name.strip_prefix('.').unwrap_or(&name);
        let Some(rest) = short.strip_prefix("google.protobuf.") else { continue };
        if rest.is_empty() || !rest.chars().all(|c| c.is_ascii_alphanumeric()) {
            continue;
        }
        if let Some(home) = well_known_home(rest) {
            let path = format!("google/protobuf/{home}.proto");
            if !out.contains(&path) {
                out.push(path);
            }
        }
    }
    out
}

fn print_file(file: &FileDesc, skipped: &std::collections::HashSet<String>) -> String {
    let mut out = vec![format!("// {}: printed by gatecast from a compiled descriptor (descriptorSetToProto).", file.name), String::new(), format!("syntax = {};", quote(&file.syntax))];
    if !file.pkg.is_empty() {
        out.push(String::new());
        out.push(format!("package {};", file.pkg));
    }
    let imports = imports_of(file, skipped);
    if !imports.is_empty() {
        out.push(String::new());
        out.extend(imports.iter().map(|d| format!("import {};", quote(d))));
    }
    for m in &file.messages {
        out.push(String::new());
        print_message(m, "", file, &Vec::new(), &mut out);
    }
    for e in &file.enums {
        out.push(String::new());
        print_enum(e, "", &mut out);
    }
    for (name, methods) in &file.services {
        out.push(String::new());
        out.push(format!("service {name} {{"));
        for m in methods {
            let input = format!("{}{}", if m.client_streaming { "stream " } else { "" }, type_ref(&m.input, &file.pkg, &Vec::new()));
            let output = format!("{}{}", if m.server_streaming { "stream " } else { "" }, type_ref(&m.output, &file.pkg, &Vec::new()));
            match &m.http {
                None => out.push(format!("  rpc {}({input}) returns ({output});", m.name)),
                Some(rule) => {
                    out.push(format!("  rpc {}({input}) returns ({output}) {{", m.name));
                    out.push("    option (google.api.http) = {".into());
                    print_http_rule(rule, "      ", &mut out);
                    out.push("    };".into());
                    out.push("  }".into());
                }
            }
        }
        out.push("}".into());
    }
    out.join("\n") + "\n"
}

/// `.proto` source for each file of an encoded `FileDescriptorSet`, as
/// `(file name, source)` in the set's order; files of well-known types are
/// left out (the others import their standard files). ⇄ TypeScript
/// `descriptorSetToProto`.
pub fn descriptor_set_to_proto(descriptor_set: &[u8]) -> Result<Vec<(String, String)>, String> {
    let files: Vec<FileDesc> = all(&fields(descriptor_set)?, 1)?.iter().map(|f| read_file(f)).collect::<Result<_, _>>()?;
    let skipped: std::collections::HashSet<String> = files.iter().filter(|f| is_well_known(f)).map(|f| f.name.clone()).collect();
    Ok(files.iter().filter(|f| !skipped.contains(&f.name)).map(|f| (f.name.clone(), print_file(f, &skipped))).collect())
}
