//! GraphQL: a parser for executable documents and the guard built on it
//! (`docs/GRAPHQL.md`).
//!
//! ⚠ The SAME algorithm as TypeScript's `src/graphql/` — lexer, parser,
//! analysis, request reading and every message — so both runtimes refuse
//! exactly the same requests with exactly the same words. Held to the shared
//! corpus `packages/gatecast/test/fixtures/graphql/guard.json`
//! (`tests/graphql_guard.rs` and `test/graphql-guard.test.ts`).
//!
//! Only what the guard needs is kept: operations, fragments and selections.
//! Arguments, directives, variables and values are parsed (so a malformed
//! document is refused) and dropped.

use std::collections::HashMap;

/// Parsing nests no deeper than this, whatever the limits: a recursive
/// descent parser is a stack, and the stack is not a limit to hand to a
/// client.
pub const MAX_NESTING: usize = 256;

// ── Refusals ──────────────────────────────────────────────────────────

/// Why a request is refused, as the client is told.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    pub status: u16,
    pub code: &'static str,
    pub message: String,
}

impl Refusal {
    fn new(status: u16, code: &'static str, message: impl Into<String>) -> Refusal {
        Refusal { status, code, message: message.into() }
    }

    fn bad(message: impl Into<String>) -> Refusal {
        Refusal::new(400, "GRAPHQL_BAD_REQUEST", message)
    }

    fn invalid(message: impl Into<String>) -> Refusal {
        Refusal::new(400, "GRAPHQL_INVALID", message)
    }

    /// The response body: GraphQL's error form.
    pub fn body(&self) -> String {
        format!(
            r#"{{"errors":[{{"message":{},"extensions":{{"code":"{}"}}}}]}}"#,
            crate::json::Value::String(self.message.clone()).to_string(),
            self.code
        )
    }
}

// ── Lexer ─────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Punct(&'static str),
    Name(String),
    Number,
    Str,
    Eof,
}

#[derive(Debug, Clone, Copy)]
struct Pos {
    line: usize,
    column: usize,
}

struct Lexer {
    chars: Vec<char>,
    i: usize,
    line: usize,
    line_start: usize,
    tokens: usize,
    max_tokens: usize,
}

fn syntax(pos: Pos) -> Refusal {
    Refusal::new(400, "GRAPHQL_PARSE_FAILED", format!("Syntax error at line {}, column {}", pos.line, pos.column))
}

fn name_start(c: char) -> bool {
    c == '_' || c.is_ascii_alphabetic()
}

fn name_continue(c: char) -> bool {
    c == '_' || c.is_ascii_alphanumeric()
}

impl Lexer {
    fn new(text: &str, max_tokens: usize) -> Lexer {
        Lexer { chars: text.chars().collect(), i: 0, line: 1, line_start: 0, tokens: 0, max_tokens }
    }

    fn pos(&self) -> Pos {
        Pos { line: self.line, column: self.i - self.line_start + 1 }
    }

    fn peek(&self, ahead: usize) -> Option<char> {
        self.chars.get(self.i + ahead).copied()
    }

    /// Past one character, counting a line terminator (`\n`, `\r\n`, `\r`).
    fn bump(&mut self) {
        let c = self.chars[self.i];
        self.i += 1;
        if c == '\n' || (c == '\r' && self.peek(0) != Some('\n')) {
            self.line += 1;
            self.line_start = self.i;
        }
    }

    /// The next token and where it starts.
    fn next(&mut self) -> Result<(Tok, Pos), Refusal> {
        // Ignored: BOM, white space, line terminators, commas, comments.
        while let Some(c) = self.peek(0) {
            match c {
                '\u{feff}' | ' ' | '\t' | '\n' | '\r' | ',' => self.bump(),
                '#' => {
                    while let Some(c) = self.peek(0) {
                        if c == '\n' || c == '\r' {
                            break;
                        }
                        self.bump();
                    }
                }
                _ => break,
            }
        }
        let pos = self.pos();
        let Some(c) = self.peek(0) else { return Ok((Tok::Eof, pos)) };
        self.tokens += 1;
        if self.tokens > self.max_tokens {
            return Err(Refusal::new(400, "GRAPHQL_TOO_LARGE", format!("query of more than {} tokens", self.max_tokens)));
        }
        let punct: Option<&'static str> = match c {
            '!' => Some("!"),
            '$' => Some("$"),
            '&' => Some("&"),
            '(' => Some("("),
            ')' => Some(")"),
            ':' => Some(":"),
            '=' => Some("="),
            '@' => Some("@"),
            '[' => Some("["),
            ']' => Some("]"),
            '{' => Some("{"),
            '|' => Some("|"),
            '}' => Some("}"),
            _ => None,
        };
        if let Some(p) = punct {
            self.bump();
            return Ok((Tok::Punct(p), pos));
        }
        if c == '.' {
            if self.peek(1) == Some('.') && self.peek(2) == Some('.') {
                self.bump();
                self.bump();
                self.bump();
                return Ok((Tok::Punct("..."), pos));
            }
            return Err(syntax(pos));
        }
        if name_start(c) {
            let mut name = String::new();
            while let Some(c) = self.peek(0).filter(|c| name_continue(*c)) {
                name.push(c);
                self.bump();
            }
            return Ok((Tok::Name(name), pos));
        }
        if c == '-' || c.is_ascii_digit() {
            return self.number(pos);
        }
        if c == '"' {
            return self.string(pos);
        }
        Err(syntax(pos))
    }

    fn digits(&mut self) -> Result<(), Refusal> {
        if !self.peek(0).is_some_and(|c| c.is_ascii_digit()) {
            return Err(syntax(self.pos()));
        }
        while self.peek(0).is_some_and(|c| c.is_ascii_digit()) {
            self.bump();
        }
        Ok(())
    }

    fn number(&mut self, pos: Pos) -> Result<(Tok, Pos), Refusal> {
        if self.peek(0) == Some('-') {
            self.bump();
        }
        if self.peek(0) == Some('0') {
            self.bump();
            if self.peek(0).is_some_and(|c| c.is_ascii_digit()) {
                return Err(syntax(self.pos()));
            }
        } else {
            self.digits()?;
        }
        if self.peek(0) == Some('.') {
            self.bump();
            self.digits()?;
        }
        if matches!(self.peek(0), Some('e') | Some('E')) {
            self.bump();
            if matches!(self.peek(0), Some('+') | Some('-')) {
                self.bump();
            }
            self.digits()?;
        }
        // A number runs straight into neither a name nor a dot (`1x`, `1.2.3`).
        if self.peek(0).is_some_and(|c| c == '.' || name_start(c)) {
            return Err(syntax(self.pos()));
        }
        Ok((Tok::Number, pos))
    }

    fn string(&mut self, pos: Pos) -> Result<(Tok, Pos), Refusal> {
        if self.peek(1) == Some('"') && self.peek(2) == Some('"') {
            // Block string: up to `"""`, with `\"""` as an escape.
            self.bump();
            self.bump();
            self.bump();
            loop {
                match self.peek(0) {
                    None => return Err(syntax(self.pos())),
                    Some('"') if self.peek(1) == Some('"') && self.peek(2) == Some('"') => {
                        self.bump();
                        self.bump();
                        self.bump();
                        return Ok((Tok::Str, pos));
                    }
                    Some('\\') if self.peek(1) == Some('"') && self.peek(2) == Some('"') && self.peek(3) == Some('"') => {
                        for _ in 0..4 {
                            self.bump();
                        }
                    }
                    Some(c) if (c as u32) < 0x20 && !matches!(c, '\t' | '\n' | '\r') => return Err(syntax(self.pos())),
                    Some(_) => self.bump(),
                }
            }
        }
        self.bump();
        loop {
            match self.peek(0) {
                None | Some('\n') | Some('\r') => return Err(syntax(self.pos())),
                Some('"') => {
                    self.bump();
                    return Ok((Tok::Str, pos));
                }
                Some('\\') => {
                    self.bump();
                    match self.peek(0) {
                        Some('"' | '\\' | '/' | 'b' | 'f' | 'n' | 'r' | 't') => self.bump(),
                        Some('u') => {
                            self.bump();
                            for _ in 0..4 {
                                if !self.peek(0).is_some_and(|c| c.is_ascii_hexdigit()) {
                                    return Err(syntax(self.pos()));
                                }
                                self.bump();
                            }
                        }
                        _ => return Err(syntax(self.pos())),
                    }
                }
                Some(c) if (c as u32) < 0x20 && c != '\t' => return Err(syntax(self.pos())),
                Some(_) => self.bump(),
            }
        }
    }
}

// ── Parser ────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub enum Selection {
    Field { name: String, aliased: bool, selections: Vec<Selection> },
    Spread(String),
    Inline(Vec<Selection>),
}

#[derive(Debug, Clone)]
pub struct Operation {
    /// `query`, `mutation` or `subscription`.
    pub kind: String,
    pub name: Option<String>,
    pub selections: Vec<Selection>,
}

#[derive(Debug, Clone, Default)]
pub struct Document {
    pub operations: Vec<Operation>,
    /// In the order defined.
    pub fragments: Vec<(String, Vec<Selection>)>,
}

const SCHEMA_KEYWORDS: &[&str] = &["schema", "scalar", "type", "interface", "union", "enum", "input", "directive", "extend"];

struct Parser {
    lexer: Lexer,
    tok: Tok,
    pos: Pos,
    nesting: usize,
}

impl Parser {
    fn advance(&mut self) -> Result<(), Refusal> {
        let (tok, pos) = self.lexer.next()?;
        self.tok = tok;
        self.pos = pos;
        Ok(())
    }

    fn is(&self, p: &str) -> bool {
        matches!(&self.tok, Tok::Punct(q) if *q == p)
    }

    fn is_name(&self, n: &str) -> bool {
        matches!(&self.tok, Tok::Name(m) if m == n)
    }

    fn expect(&mut self, p: &str) -> Result<(), Refusal> {
        if !self.is(p) {
            return Err(syntax(self.pos));
        }
        self.advance()
    }

    fn name(&mut self) -> Result<String, Refusal> {
        let Tok::Name(name) = &self.tok else { return Err(syntax(self.pos)) };
        let name = name.clone();
        self.advance()?;
        Ok(name)
    }

    fn enter(&mut self) -> Result<(), Refusal> {
        self.nesting += 1;
        if self.nesting > MAX_NESTING {
            return Err(Refusal::new(400, "GRAPHQL_TOO_DEEP", format!("query nests more than {MAX_NESTING} levels")));
        }
        Ok(())
    }

    fn document(&mut self) -> Result<Document, Refusal> {
        let mut doc = Document::default();
        if self.tok == Tok::Eof {
            return Err(syntax(self.pos));
        }
        while self.tok != Tok::Eof {
            if self.is("{") {
                let selections = self.selection_set()?;
                doc.operations.push(Operation { kind: "query".into(), name: None, selections });
                continue;
            }
            let Tok::Name(keyword) = self.tok.clone() else { return Err(syntax(self.pos)) };
            match keyword.as_str() {
                "query" | "mutation" | "subscription" => {
                    self.advance()?;
                    let name = if matches!(self.tok, Tok::Name(_)) { Some(self.name()?) } else { None };
                    if self.is("(") {
                        self.variable_definitions()?;
                    }
                    self.directives()?;
                    let selections = self.selection_set()?;
                    doc.operations.push(Operation { kind: keyword, name, selections });
                }
                "fragment" => {
                    self.advance()?;
                    if self.is_name("on") {
                        return Err(syntax(self.pos));
                    }
                    let name = self.name()?;
                    if !self.is_name("on") {
                        return Err(syntax(self.pos));
                    }
                    self.advance()?;
                    self.name()?;
                    self.directives()?;
                    let selections = self.selection_set()?;
                    doc.fragments.push((name, selections));
                }
                k if SCHEMA_KEYWORDS.contains(&k) => {
                    return Err(Refusal::invalid("the document defines a schema, not an operation"));
                }
                _ => return Err(syntax(self.pos)),
            }
        }
        Ok(doc)
    }

    fn variable_definitions(&mut self) -> Result<(), Refusal> {
        self.expect("(")?;
        if self.is(")") {
            return Err(syntax(self.pos));
        }
        while !self.is(")") {
            self.expect("$")?;
            self.name()?;
            self.expect(":")?;
            self.type_ref()?;
            if self.is("=") {
                self.advance()?;
                self.value()?;
            }
            self.directives()?;
        }
        self.advance()
    }

    fn type_ref(&mut self) -> Result<(), Refusal> {
        if self.is("[") {
            self.enter()?;
            self.advance()?;
            self.type_ref()?;
            self.expect("]")?;
            self.nesting -= 1;
        } else {
            self.name()?;
        }
        if self.is("!") {
            self.advance()?;
        }
        Ok(())
    }

    fn directives(&mut self) -> Result<(), Refusal> {
        while self.is("@") {
            self.advance()?;
            self.name()?;
            if self.is("(") {
                self.arguments()?;
            }
        }
        Ok(())
    }

    fn arguments(&mut self) -> Result<(), Refusal> {
        self.expect("(")?;
        if self.is(")") {
            return Err(syntax(self.pos));
        }
        while !self.is(")") {
            self.name()?;
            self.expect(":")?;
            self.value()?;
        }
        self.advance()
    }

    fn value(&mut self) -> Result<(), Refusal> {
        match &self.tok {
            Tok::Punct("$") => {
                self.advance()?;
                self.name()?;
            }
            Tok::Number | Tok::Str | Tok::Name(_) => self.advance()?,
            Tok::Punct("[") => {
                self.enter()?;
                self.advance()?;
                while !self.is("]") {
                    if self.tok == Tok::Eof {
                        return Err(syntax(self.pos));
                    }
                    self.value()?;
                }
                self.advance()?;
                self.nesting -= 1;
            }
            Tok::Punct("{") => {
                self.enter()?;
                self.advance()?;
                while !self.is("}") {
                    self.name()?;
                    self.expect(":")?;
                    self.value()?;
                }
                self.advance()?;
                self.nesting -= 1;
            }
            _ => return Err(syntax(self.pos)),
        }
        Ok(())
    }

    fn selection_set(&mut self) -> Result<Vec<Selection>, Refusal> {
        self.enter()?;
        self.expect("{")?;
        if self.is("}") {
            return Err(syntax(self.pos));
        }
        let mut out = Vec::new();
        while !self.is("}") {
            out.push(self.selection()?);
        }
        self.advance()?;
        self.nesting -= 1;
        Ok(out)
    }

    fn selection(&mut self) -> Result<Selection, Refusal> {
        if self.is("...") {
            self.advance()?;
            if matches!(&self.tok, Tok::Name(n) if n != "on") {
                let name = self.name()?;
                self.directives()?;
                return Ok(Selection::Spread(name));
            }
            if self.is_name("on") {
                self.advance()?;
                self.name()?;
            }
            self.directives()?;
            return Ok(Selection::Inline(self.selection_set()?));
        }
        let first = self.name()?;
        let (name, aliased) = if self.is(":") {
            self.advance()?;
            (self.name()?, true)
        } else {
            (first, false)
        };
        if self.is("(") {
            self.arguments()?;
        }
        self.directives()?;
        let selections = if self.is("{") { self.selection_set()? } else { Vec::new() };
        Ok(Selection::Field { name, aliased, selections })
    }
}

/// Parse an executable document, reading at most `max_tokens` tokens.
pub fn parse(query: &str, max_tokens: usize) -> Result<Document, Refusal> {
    let mut parser = Parser {
        lexer: Lexer::new(query, max_tokens),
        tok: Tok::Eof,
        pos: Pos { line: 1, column: 1 },
        nesting: 0,
    };
    parser.advance()?;
    parser.document()
}

// ── Analysis ──────────────────────────────────────────────────────────

/// What running an operation would select, fragments expanded.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    pub depth: u64,
    pub fields: u64,
    pub aliases: u64,
    pub introspection: bool,
}

struct Analyzer<'a> {
    fragments: HashMap<&'a str, &'a [Selection]>,
    done: HashMap<&'a str, Stats>,
    visiting: Vec<&'a str>,
}

impl<'a> Analyzer<'a> {
    fn selections(&mut self, selections: &'a [Selection]) -> Result<Stats, Refusal> {
        let mut out = Stats::default();
        for selection in selections {
            let s = match selection {
                Selection::Field { name, aliased, selections } => {
                    let child = self.selections(selections)?;
                    Stats {
                        depth: 1 + child.depth,
                        fields: 1u64.saturating_add(child.fields),
                        aliases: u64::from(*aliased).saturating_add(child.aliases),
                        introspection: name == "__schema" || name == "__type" || child.introspection,
                    }
                }
                Selection::Spread(name) => self.fragment(name)?,
                Selection::Inline(selections) => self.selections(selections)?,
            };
            out.depth = out.depth.max(s.depth);
            out.fields = out.fields.saturating_add(s.fields);
            out.aliases = out.aliases.saturating_add(s.aliases);
            out.introspection |= s.introspection;
        }
        Ok(out)
    }

    fn fragment(&mut self, name: &'a str) -> Result<Stats, Refusal> {
        if let Some(stats) = self.done.get(name) {
            return Ok(*stats);
        }
        if self.visiting.contains(&name) {
            return Err(Refusal::invalid("fragment spreads form a cycle"));
        }
        let Some(selections) = self.fragments.get(name).copied() else {
            return Err(Refusal::invalid("the query spreads a fragment it does not define"));
        };
        self.visiting.push(name);
        let stats = self.selections(selections)?;
        self.visiting.pop();
        self.done.insert(name, stats);
        Ok(stats)
    }
}

/// The operation `operation_name` selects, and what running it selects.
pub fn analyze<'a>(doc: &'a Document, operation_name: Option<&str>) -> Result<(&'a Operation, Stats), Refusal> {
    let mut fragments = HashMap::new();
    for (name, selections) in &doc.fragments {
        if fragments.insert(name.as_str(), selections.as_slice()).is_some() {
            return Err(Refusal::invalid("a fragment is defined more than once"));
        }
    }
    let operation = match operation_name {
        Some(name) => doc
            .operations
            .iter()
            .find(|op| op.name.as_deref() == Some(name))
            .ok_or_else(|| Refusal::invalid("operationName names no operation in the query"))?,
        None => match doc.operations.as_slice() {
            [only] => only,
            [] => return Err(Refusal::invalid("the query has no operation")),
            _ => return Err(Refusal::invalid("operationName is required when the query has several operations")),
        },
    };
    let mut analyzer = Analyzer { fragments, done: HashMap::new(), visiting: Vec::new() };
    let stats = analyzer.selections(&operation.selections)?;
    Ok((operation, stats))
}

// ── The guard ─────────────────────────────────────────────────────────

/// A route's `graphql` option.
#[derive(Debug, Clone)]
pub struct GuardPolicy {
    pub path: Option<String>,
    pub max_depth: u64,
    pub max_fields: u64,
    pub max_aliases: u64,
    pub max_query_bytes: usize,
    pub max_tokens: usize,
    pub max_batch: usize,
    pub max_body_bytes: usize,
    pub introspection: bool,
    /// sha256 (lower-case hex) → query.
    pub persisted: Option<HashMap<String, String>>,
    pub persisted_only: bool,
}

impl Default for GuardPolicy {
    fn default() -> Self {
        GuardPolicy {
            path: None,
            max_depth: 15,
            max_fields: 500,
            max_aliases: 30,
            max_query_bytes: 100_000,
            max_tokens: 10_000,
            max_batch: 10,
            max_body_bytes: 1_048_576,
            introspection: true,
            persisted: None,
            persisted_only: false,
        }
    }
}

impl GuardPolicy {
    /// The option as TypeScript spells it (`GraphqlGuardOption`), JSON.
    pub fn from_json(value: &serde_json::Value) -> Result<GuardPolicy, String> {
        let object = value.as_object().ok_or("graphql must be an object")?;
        let mut policy = GuardPolicy::default();
        for (key, v) in object {
            let count = || v.as_u64().filter(|n| *n > 0).ok_or(format!("graphql.{key} must be a positive integer"));
            match key.as_str() {
                "path" => policy.path = Some(v.as_str().ok_or("graphql.path must be a string")?.to_string()),
                "maxDepth" => policy.max_depth = count()?,
                "maxFields" => policy.max_fields = count()?,
                "maxAliases" => policy.max_aliases = v.as_u64().ok_or("graphql.maxAliases must be a non-negative integer")?,
                "maxQueryBytes" => policy.max_query_bytes = count()? as usize,
                "maxTokens" => policy.max_tokens = count()? as usize,
                "maxBatch" => policy.max_batch = count()? as usize,
                "maxBodyBytes" => policy.max_body_bytes = count()? as usize,
                "introspection" => policy.introspection = v.as_bool().ok_or("graphql.introspection must be a boolean")?,
                "persisted" => {
                    let p = v.as_object().ok_or("graphql.persisted must be an object")?;
                    let mut queries = HashMap::new();
                    for (k, q) in p.get("queries").and_then(|q| q.as_object()).ok_or("graphql.persisted.queries must be an object")? {
                        let q = q.as_str().ok_or("graphql.persisted.queries values must be strings")?;
                        if k.len() != 64 || !k.chars().all(|c| c.is_ascii_hexdigit()) {
                            return Err(format!("graphql.persisted.queries: {k:?} is not a SHA-256 hex digest"));
                        }
                        queries.insert(k.to_ascii_lowercase(), q.to_string());
                    }
                    policy.persisted_only = match p.get("only") {
                        None => false,
                        Some(o) => o.as_bool().ok_or("graphql.persisted.only must be a boolean")?,
                    };
                    for k in p.keys() {
                        if k != "queries" && k != "only" {
                            return Err(format!("graphql.persisted: unknown field {k:?}"));
                        }
                    }
                    policy.persisted = Some(queries);
                }
                other => return Err(format!("graphql: unknown field {other:?}")),
            }
        }
        Ok(policy)
    }
}

/// One GraphQL request, as read from HTTP.
#[derive(Debug, Clone, Default)]
pub struct Request {
    pub query: Option<String>,
    pub operation_name: Option<String>,
    pub hash: Option<String>,
}

/// What the guard decided for a request it lets through.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Passed {
    /// Operation types and names, one per request (none for a hash-only
    /// request forwarded unchecked), for telemetry.
    pub operations: Vec<(String, Option<String>)>,
    /// The body (POST) or query string (GET) to forward instead, when a
    /// persisted query was filled in.
    pub rewritten: Option<String>,
}

fn sha256_hex(text: &str) -> String {
    use sha2::Digest;
    sha2::Sha256::digest(text.as_bytes()).iter().map(|b| format!("{b:02x}")).collect()
}

/// `application/x-www-form-urlencoded` decoding (`+` is a space); `None` for
/// a malformed `%` escape or bytes that are not UTF-8.
fn form_decode(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => out.push(b' '),
            b'%' => {
                let hex = std::str::from_utf8(bytes.get(i + 1..i + 3)?).ok()?;
                out.push(u8::from_str_radix(hex, 16).ok()?);
                i += 2;
            }
            b => out.push(b),
        }
        i += 1;
    }
    String::from_utf8(out).ok()
}

/// JavaScript's `encodeURIComponent`.
fn encode_component(text: &str) -> String {
    let mut out = String::new();
    for b in text.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn persisted_hash(extensions: Option<&crate::json::Value>) -> Result<Option<String>, Refusal> {
    let Some(ext) = extensions else { return Ok(None) };
    let crate::json::Value::Object(ext) = ext else {
        if matches!(ext, crate::json::Value::Null) {
            return Ok(None);
        }
        return Err(Refusal::bad("extensions must be an object"));
    };
    match ext.get("persistedQuery") {
        None | Some(crate::json::Value::Null) => Ok(None),
        Some(crate::json::Value::Object(pq)) => match pq.get("sha256Hash") {
            Some(crate::json::Value::String(h)) => Ok(Some(h.to_ascii_lowercase())),
            _ => Err(Refusal::bad("persistedQuery needs a sha256Hash")),
        },
        Some(_) => Err(Refusal::bad("persistedQuery needs a sha256Hash")),
    }
}

fn not_graphql() -> Refusal {
    Refusal::bad("the request body is not a GraphQL request")
}

fn read_object(value: &crate::json::Value) -> Result<Request, Refusal> {
    let crate::json::Value::Object(o) = value else { return Err(not_graphql()) };
    let text = |key: &str| -> Result<Option<String>, Refusal> {
        match o.get(key) {
            None | Some(crate::json::Value::Null) => Ok(None),
            Some(crate::json::Value::String(s)) => Ok(Some(s.clone())),
            Some(_) => Err(not_graphql()),
        }
    };
    Ok(Request {
        query: text("query")?,
        // Empty is absent: a GET form sends `operationName=` for none.
        operation_name: text("operationName")?.filter(|n| !n.is_empty()),
        hash: persisted_hash(o.get("extensions"))?,
    })
}

/// The requests read, and the JSON body they came from (`None` for a GET or
/// `application/graphql`), which a filled-in persisted query is written back into.
type Read = (Vec<Request>, Option<crate::json::Value>);

/// GraphQL's request parameters, as they may appear in a URL.
const URL_PARAMS: &[&str] = &["query", "operationName", "variables", "extensions"];

/// The GraphQL requests an HTTP request carries; `Ok(None)` when it is not a
/// GraphQL request at all (it passes untouched).
fn read(method: &str, content_type: Option<&str>, query_string: &str, body: &[u8], policy: &GuardPolicy) -> Result<Option<Read>, Refusal> {
    match method {
        "GET" => {
            let mut req = Request::default();
            let mut seen = false;
            let mut named: Vec<String> = Vec::new();
            for pair in query_string.split('&').filter(|p| !p.is_empty()) {
                let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
                let (Some(k), Some(v)) = (form_decode(k), form_decode(v)) else {
                    return Err(Refusal::bad("the query string is malformed"));
                };
                // ⚠ Once each: with `query=cheap&query=costly` this guard
                // would read one and a backend might run the other.
                if URL_PARAMS.contains(&k.as_str()) {
                    if named.contains(&k) {
                        return Err(Refusal::bad("the query string repeats a GraphQL parameter"));
                    }
                    named.push(k.clone());
                }
                match k.as_str() {
                    "query" => {
                        req.query = Some(v);
                        seen = true;
                    }
                    "operationName" => req.operation_name = Some(v).filter(|n| !n.is_empty()),
                    "extensions" => {
                        let ext = crate::json::parse(&v).ok_or_else(|| Refusal::bad("extensions is not JSON"))?;
                        req.hash = persisted_hash(Some(&ext))?;
                        seen = true;
                    }
                    _ => {}
                }
            }
            Ok(seen.then(|| (vec![req], None)))
        }
        "POST" => {
            // ⚠ A POST's request is its body. Some servers also read `query`
            // (and the rest) from the URL — preferring it — so a cheap query
            // in the body and a costly one in the URL would pass here and run
            // there.
            for pair in query_string.split('&').filter(|p| !p.is_empty()) {
                let k = pair.split_once('=').map_or(pair, |(k, _)| k);
                if form_decode(k).is_some_and(|k| URL_PARAMS.contains(&k.as_str())) {
                    return Err(Refusal::bad("a POST carries its GraphQL request in the body, not the URL"));
                }
            }
            let media = content_type.unwrap_or("").split(';').next().unwrap_or("").trim().to_ascii_lowercase();
            match media.as_str() {
                "application/graphql" => {
                    let query = String::from_utf8(body.to_vec()).map_err(|_| not_graphql())?;
                    Ok(Some((vec![Request { query: Some(query), ..Default::default() }], None)))
                }
                "application/json" => {
                    let text = std::str::from_utf8(body).map_err(|_| not_graphql())?;
                    let value = crate::json::parse(text).ok_or_else(not_graphql)?;
                    let requests = match &value {
                        crate::json::Value::Array(items) => {
                            if items.is_empty() {
                                return Err(Refusal::bad("an empty batch"));
                            }
                            if items.len() > policy.max_batch {
                                return Err(Refusal::bad(format!("a batch of {} operations exceeds the limit of {}", items.len(), policy.max_batch)));
                            }
                            items.iter().map(read_object).collect::<Result<Vec<_>, _>>()?
                        }
                        other => vec![read_object(other)?],
                    };
                    Ok(Some((requests, Some(value))))
                }
                _ => Err(Refusal::new(415, "GRAPHQL_BAD_REQUEST", "a GraphQL request is application/json or application/graphql")),
            }
        }
        _ => Ok(None),
    }
}

/// Decide one HTTP request against `policy`. `Ok(None)`: not a GraphQL
/// request, passed untouched. `body` is the whole request body (the caller
/// enforces `max_body_bytes` while reading it).
pub fn guard(method: &str, content_type: Option<&str>, query_string: &str, body: &[u8], policy: &GuardPolicy) -> Result<Option<Passed>, Refusal> {
    if body.len() > policy.max_body_bytes {
        return Err(Refusal::new(413, "GRAPHQL_BAD_REQUEST", format!("the request body exceeds {} bytes", policy.max_body_bytes)));
    }
    let Some((requests, json)) = read(method, content_type, query_string, body, policy)? else { return Ok(None) };
    let mut passed = Passed::default();
    let mut filled: Vec<Option<String>> = Vec::new();
    for req in &requests {
        let mut fill = None;
        let query = match (&req.query, &req.hash) {
            (None, None) => return Err(Refusal::bad("a GraphQL request needs a query")),
            (None, Some(hash)) => match policy.persisted.as_ref() {
                // The backend's own cache: it can only hold queries that
                // passed this guard when they were sent in full.
                None => {
                    filled.push(None);
                    continue;
                }
                Some(known) => match known.get(hash) {
                    Some(q) => {
                        fill = Some(q.clone());
                        q.clone()
                    }
                    None => return Err(Refusal::new(200, "PERSISTED_QUERY_NOT_FOUND", "PersistedQueryNotFound")),
                },
            },
            (Some(q), hash) => {
                if hash.is_some() || policy.persisted_only {
                    let digest = sha256_hex(q);
                    if hash.as_ref().is_some_and(|h| *h != digest) {
                        return Err(Refusal::bad("the persisted query hash does not match the query"));
                    }
                    if policy.persisted_only && !policy.persisted.as_ref().is_some_and(|p| p.contains_key(&digest)) {
                        return Err(Refusal::new(400, "PERSISTED_QUERY_NOT_ALLOWED", "the query is not on the persisted-query list"));
                    }
                }
                q.clone()
            }
        };
        if query.len() > policy.max_query_bytes {
            return Err(Refusal::new(400, "GRAPHQL_TOO_LARGE", format!("query of {} bytes exceeds the limit of {}", query.len(), policy.max_query_bytes)));
        }
        let doc = parse(&query, policy.max_tokens)?;
        let (operation, stats) = analyze(&doc, req.operation_name.as_deref())?;
        if method == "GET" && operation.kind == "mutation" {
            return Err(Refusal::new(405, "GRAPHQL_BAD_REQUEST", "a mutation needs POST"));
        }
        if stats.depth > policy.max_depth {
            return Err(Refusal::new(400, "GRAPHQL_TOO_DEEP", format!("query depth {} exceeds the limit of {}", stats.depth, policy.max_depth)));
        }
        if stats.fields > policy.max_fields {
            return Err(Refusal::new(400, "GRAPHQL_TOO_MANY_FIELDS", format!("query selects {} fields, more than the limit of {}", stats.fields, policy.max_fields)));
        }
        if stats.aliases > policy.max_aliases {
            return Err(Refusal::new(400, "GRAPHQL_TOO_MANY_ALIASES", format!("query uses {} aliases, more than the limit of {}", stats.aliases, policy.max_aliases)));
        }
        if stats.introspection && !policy.introspection {
            return Err(Refusal::new(400, "GRAPHQL_INTROSPECTION_DISABLED", "introspection is disabled"));
        }
        passed.operations.push((operation.kind.clone(), operation.name.clone()));
        filled.push(fill);
    }
    if filled.iter().any(Option::is_some) {
        passed.rewritten = Some(match json {
            None => {
                // GET: the query string with `query` added.
                let q = filled[0].as_deref().unwrap_or_default();
                let sep = if query_string.is_empty() { "" } else { "&" };
                format!("{query_string}{sep}query={}", encode_component(q))
            }
            Some(mut value) => {
                let objects: Vec<&mut crate::json::Value> = match &mut value {
                    crate::json::Value::Array(items) => items.iter_mut().collect(),
                    other => vec![other],
                };
                for (object, fill) in objects.into_iter().zip(&filled) {
                    if let (crate::json::Value::Object(map), Some(q)) = (object, fill) {
                        map.insert("query".into(), crate::json::Value::String(q.clone()));
                    }
                }
                crate::json::stringify_js(&value)
            }
        });
    }
    Ok(Some(passed))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stats(q: &str) -> Result<Stats, Refusal> {
        let doc = parse(q, 10_000)?;
        analyze(&doc, None).map(|(_, s)| s)
    }

    #[test]
    fn depth_fields_aliases_with_fragments_counted_per_use() {
        let s = stats("query { a { b { c } } x: d ...F ...F } fragment F on T { e { f } }").unwrap();
        assert_eq!(s, Stats { depth: 3, fields: 8, aliases: 1, introspection: false });
    }

    #[test]
    fn a_fragment_cycle_and_an_unknown_fragment_are_invalid() {
        assert_eq!(stats("{ ...A } fragment A on T { ...B } fragment B on T { ...A }").unwrap_err().code, "GRAPHQL_INVALID");
        assert_eq!(stats("{ ...Nope }").unwrap_err().code, "GRAPHQL_INVALID");
    }

    #[test]
    fn syntax_errors_name_the_line_and_column() {
        assert_eq!(parse("{\n  a(\n}", 100).unwrap_err().message, "Syntax error at line 3, column 1");
        assert_eq!(parse("", 100).unwrap_err().message, "Syntax error at line 1, column 1");
    }

    #[test]
    fn nesting_is_bounded_before_the_stack() {
        let q = format!("{}{}", "{ a ".repeat(300), "}".repeat(300));
        assert_eq!(parse(&q, 100_000).unwrap_err().code, "GRAPHQL_TOO_DEEP");
    }
}
