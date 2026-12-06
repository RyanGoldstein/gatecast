/**
 * GraphQL: a parser for executable documents and the guard built on it
 * (`docs/GRAPHQL.md`).
 *
 * ⚠ The SAME algorithm as Rust's `gatecast_core::graphql` — lexer, parser,
 * analysis, request reading and every message — so both runtimes refuse
 * exactly the same requests with exactly the same words. Held to the shared
 * corpus `test/fixtures/graphql/guard.json` (`test/graphql-guard.test.ts` and
 * `crates/gatecast-core/tests/graphql_guard.rs`).
 *
 * Only what the guard needs is kept: operations, fragments and selections.
 * Arguments, directives, variables and values are parsed (so a malformed
 * document is refused) and dropped.
 */
import { createHash } from 'node:crypto';

/** Parsing nests no deeper than this, whatever the limits. */
export const MAX_NESTING = 256;

// ── Refusals ──────────────────────────────────────────────────────────

/** Why a request is refused, as the client is told. */
export class GraphqlRefusal extends Error {
  constructor(readonly status: number, readonly code: string, message: string) {
    super(message);
  }

  /** The response body: GraphQL's error form. */
  body(): string {
    return `{"errors":[{"message":${JSON.stringify(this.message)},"extensions":{"code":"${this.code}"}}]}`;
  }
}

const bad = (message: string) => new GraphqlRefusal(400, 'GRAPHQL_BAD_REQUEST', message);
const invalid = (message: string) => new GraphqlRefusal(400, 'GRAPHQL_INVALID', message);

// ── Lexer ─────────────────────────────────────────────────────────────

type Tok =
  | { kind: 'punct'; value: string }
  | { kind: 'name'; value: string }
  /** As written, and whether it is a float. */
  | { kind: 'number'; text: string; float: boolean }
  /** The value: escapes decoded, a block string dedented. */
  | { kind: 'string'; value: string }
  | { kind: 'eof' };

interface Pos { line: number; column: number }

const syntax = (pos: Pos) => new GraphqlRefusal(400, 'GRAPHQL_PARSE_FAILED', `Syntax error at line ${pos.line}, column ${pos.column}`);
const isDigit = (c: string | undefined) => c !== undefined && c >= '0' && c <= '9';
const isAlpha = (c: string | undefined) => c !== undefined && ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z'));
const nameStart = (c: string | undefined) => c === '_' || isAlpha(c);
const nameContinue = (c: string | undefined) => c === '_' || isAlpha(c) || isDigit(c);
const isHex = (c: string | undefined) => c !== undefined && /^[0-9a-fA-F]$/.test(c);
const PUNCT = new Set(['!', '$', '&', '(', ')', ':', '=', '@', '[', ']', '{', '|', '}']);

class Lexer {
  /** Code points, as Rust's `chars()`: a column counts characters, not UTF-16 units. */
  private readonly chars: string[];
  private i = 0;
  private line = 1;
  private lineStart = 0;
  private tokens = 0;

  constructor(text: string, private readonly maxTokens: number) {
    this.chars = Array.from(text);
  }

  pos(): Pos {
    return { line: this.line, column: this.i - this.lineStart + 1 };
  }

  private peek(ahead = 0): string | undefined {
    return this.chars[this.i + ahead];
  }

  /** Past one character, counting a line terminator (`\n`, `\r\n`, `\r`). */
  private bump(): void {
    const c = this.chars[this.i];
    this.i += 1;
    if (c === '\n' || (c === '\r' && this.peek() !== '\n')) {
      this.line += 1;
      this.lineStart = this.i;
    }
  }

  next(): [Tok, Pos] {
    for (;;) {
      const c = this.peek();
      if (c === '﻿' || c === ' ' || c === '\t' || c === '\n' || c === '\r' || c === ',') this.bump();
      else if (c === '#') {
        while (this.peek() !== undefined && this.peek() !== '\n' && this.peek() !== '\r') this.bump();
      } else break;
    }
    const pos = this.pos();
    const c = this.peek();
    if (c === undefined) return [{ kind: 'eof' }, pos];
    this.tokens += 1;
    if (this.tokens > this.maxTokens) throw new GraphqlRefusal(400, 'GRAPHQL_TOO_LARGE', `query of more than ${this.maxTokens} tokens`);
    if (PUNCT.has(c)) {
      this.bump();
      return [{ kind: 'punct', value: c }, pos];
    }
    if (c === '.') {
      if (this.peek(1) === '.' && this.peek(2) === '.') {
        this.bump(); this.bump(); this.bump();
        return [{ kind: 'punct', value: '...' }, pos];
      }
      throw syntax(pos);
    }
    if (nameStart(c)) {
      let name = '';
      while (nameContinue(this.peek())) { name += this.peek(); this.bump(); }
      return [{ kind: 'name', value: name }, pos];
    }
    if (c === '-' || isDigit(c)) return this.number(pos);
    if (c === '"') return this.string(pos);
    throw syntax(pos);
  }

  private digits(): void {
    if (!isDigit(this.peek())) throw syntax(this.pos());
    while (isDigit(this.peek())) this.bump();
  }

  private number(pos: Pos): [Tok, Pos] {
    const start = this.i;
    let float = false;
    if (this.peek() === '-') this.bump();
    if (this.peek() === '0') {
      this.bump();
      if (isDigit(this.peek())) throw syntax(this.pos());
    } else this.digits();
    if (this.peek() === '.') { float = true; this.bump(); this.digits(); }
    if (this.peek() === 'e' || this.peek() === 'E') {
      float = true;
      this.bump();
      if (this.peek() === '+' || this.peek() === '-') this.bump();
      this.digits();
    }
    // A number runs straight into neither a name nor a dot (`1x`, `1.2.3`).
    if (this.peek() === '.' || nameStart(this.peek())) throw syntax(this.pos());
    return [{ kind: 'number', text: this.chars.slice(start, this.i).join(''), float }, pos];
  }

  private string(pos: Pos): [Tok, Pos] {
    const control = (c: string) => c.codePointAt(0)! < 0x20;
    if (this.peek(1) === '"' && this.peek(2) === '"') {
      this.bump(); this.bump(); this.bump();
      let raw = '';
      for (;;) {
        const c = this.peek();
        if (c === undefined) throw syntax(this.pos());
        if (c === '"' && this.peek(1) === '"' && this.peek(2) === '"') {
          this.bump(); this.bump(); this.bump();
          return [{ kind: 'string', value: blockStringValue(raw) }, pos];
        }
        if (c === '\\' && this.peek(1) === '"' && this.peek(2) === '"' && this.peek(3) === '"') {
          for (let n = 0; n < 4; n++) this.bump();
          raw += '"""';
          continue;
        }
        if (control(c) && c !== '\t' && c !== '\n' && c !== '\r') throw syntax(this.pos());
        raw += c;
        this.bump();
      }
    }
    this.bump();
    let value = '';
    for (;;) {
      const c = this.peek();
      if (c === undefined || c === '\n' || c === '\r') throw syntax(this.pos());
      if (c === '"') { this.bump(); return [{ kind: 'string', value }, pos]; }
      if (c === '\\') {
        const escape = this.pos();
        this.bump();
        const e = this.peek();
        if (e !== undefined && '"\\/bfnrt'.includes(e)) {
          value += ({ b: '\b', f: '\f', n: '\n', r: '\r', t: '\t' } as Record<string, string>)[e] ?? e;
          this.bump();
        } else if (e === 'u') {
          this.bump();
          let code = this.hex4();
          // A surrogate pair is one character; a lone surrogate is no
          // character at all.
          if (code >= 0xd800 && code < 0xdc00 && this.peek() === '\\' && this.peek(1) === 'u') {
            const save = [this.i, this.line, this.lineStart];
            this.bump(); this.bump();
            const low = this.hex4();
            if (low >= 0xdc00 && low < 0xe000) code = 0x10000 + ((code - 0xd800) << 10) + (low - 0xdc00);
            else [this.i, this.line, this.lineStart] = save;
          }
          if (code >= 0xd800 && code < 0xe000) throw syntax(escape);
          value += String.fromCodePoint(code);
        } else throw syntax(this.pos());
        continue;
      }
      if (control(c) && c !== '\t') throw syntax(this.pos());
      value += c;
      this.bump();
    }
  }

  /** Four hex digits, as a code unit. */
  private hex4(): number {
    let code = 0;
    for (let n = 0; n < 4; n++) {
      const c = this.peek();
      if (!isHex(c)) throw syntax(this.pos());
      code = code * 16 + parseInt(c!, 16);
      this.bump();
    }
    return code;
  }
}

/**
 * A block string's value (the spec's `BlockStringValue`): the common
 * indentation of every line but the first removed, then leading and trailing
 * blank lines. ⇄ Rust `block_string_value`.
 */
function blockStringValue(raw: string): string {
  const lines = raw.split(/\r\n|\n|\r/);
  const indent = (l: string) => Array.from(l).findIndex((c) => c !== ' ' && c !== '\t') === -1 ? Array.from(l).length : Array.from(l).findIndex((c) => c !== ' ' && c !== '\t');
  const blank = (l: string) => indent(l) === Array.from(l).length;
  let common: number | undefined;
  for (const l of lines.slice(1)) if (!blank(l)) common = common === undefined ? indent(l) : Math.min(common, indent(l));
  const out = lines.map((l, i) => (common !== undefined && i > 0 ? Array.from(l).slice(common).join('') : l));
  while (out.length > 0 && blank(out[0])) out.shift();
  while (out.length > 0 && blank(out[out.length - 1])) out.pop();
  return out.join('\n');
}

// ── Parser ────────────────────────────────────────────────────────────

/** An argument's value, as written. */
export type GraphqlValue =
  | { kind: 'variable'; name: string }
  | { kind: 'int' | 'float' | 'enum'; text: string }
  | { kind: 'string'; value: string }
  | { kind: 'boolean'; value: boolean }
  | { kind: 'null' }
  | { kind: 'list'; items: GraphqlValue[] }
  | { kind: 'object'; fields: [string, GraphqlValue][] };

export type Selection =
  /** `alias` only when the field was aliased. */
  | { kind: 'field'; name: string; alias?: string; arguments: [string, GraphqlValue][]; selections: Selection[] }
  | { kind: 'spread'; name: string }
  | { kind: 'inline'; selections: Selection[] };

export interface Operation {
  /** `query`, `mutation` or `subscription`. */
  kind: string;
  name?: string;
  selections: Selection[];
}

export interface GraphqlDocument {
  operations: Operation[];
  /** In the order defined. */
  fragments: [string, Selection[]][];
}

const SCHEMA_KEYWORDS = new Set(['schema', 'scalar', 'type', 'interface', 'union', 'enum', 'input', 'directive', 'extend']);

class Parser {
  tok: Tok = { kind: 'eof' };
  pos: Pos = { line: 1, column: 1 };
  private nesting = 0;

  constructor(private readonly lexer: Lexer) {}

  advance(): void {
    [this.tok, this.pos] = this.lexer.next();
  }

  private is(p: string): boolean {
    return this.tok.kind === 'punct' && this.tok.value === p;
  }

  private isName(n: string): boolean {
    return this.tok.kind === 'name' && this.tok.value === n;
  }

  private expect(p: string): void {
    if (!this.is(p)) throw syntax(this.pos);
    this.advance();
  }

  private name(): string {
    if (this.tok.kind !== 'name') throw syntax(this.pos);
    const name = this.tok.value;
    this.advance();
    return name;
  }

  private enter(): void {
    this.nesting += 1;
    if (this.nesting > MAX_NESTING) throw new GraphqlRefusal(400, 'GRAPHQL_TOO_DEEP', `query nests more than ${MAX_NESTING} levels`);
  }

  document(): GraphqlDocument {
    const doc: GraphqlDocument = { operations: [], fragments: [] };
    if (this.tok.kind === 'eof') throw syntax(this.pos);
    // (A cast: `advance()` changes `tok`, which narrowing cannot see.)
    while ((this.tok as Tok).kind !== 'eof') {
      if (this.is('{')) {
        doc.operations.push({ kind: 'query', selections: this.selectionSet() });
        continue;
      }
      if (this.tok.kind !== 'name') throw syntax(this.pos);
      const keyword = this.tok.value;
      if (keyword === 'query' || keyword === 'mutation' || keyword === 'subscription') {
        this.advance();
        const name = this.tok.kind === 'name' ? this.name() : undefined;
        if (this.is('(')) this.variableDefinitions();
        this.directives();
        const selections = this.selectionSet();
        doc.operations.push({ kind: keyword, ...(name !== undefined ? { name } : {}), selections });
      } else if (keyword === 'fragment') {
        this.advance();
        if (this.isName('on')) throw syntax(this.pos);
        const name = this.name();
        if (!this.isName('on')) throw syntax(this.pos);
        this.advance();
        this.name();
        this.directives();
        doc.fragments.push([name, this.selectionSet()]);
      } else if (SCHEMA_KEYWORDS.has(keyword)) {
        throw invalid('the document defines a schema, not an operation');
      } else throw syntax(this.pos);
    }
    return doc;
  }

  private variableDefinitions(): void {
    this.expect('(');
    if (this.is(')')) throw syntax(this.pos);
    while (!this.is(')')) {
      this.expect('$');
      this.name();
      this.expect(':');
      this.typeRef();
      if (this.is('=')) { this.advance(); this.value(); }
      this.directives();
    }
    this.advance();
  }

  private typeRef(): void {
    if (this.is('[')) {
      this.enter();
      this.advance();
      this.typeRef();
      this.expect(']');
      this.nesting -= 1;
    } else this.name();
    if (this.is('!')) this.advance();
  }

  private directives(): void {
    while (this.is('@')) {
      this.advance();
      this.name();
      if (this.is('(')) this.arguments();
    }
  }

  private arguments(): [string, GraphqlValue][] {
    this.expect('(');
    if (this.is(')')) throw syntax(this.pos);
    const out: [string, GraphqlValue][] = [];
    while (!this.is(')')) {
      const name = this.name();
      this.expect(':');
      out.push([name, this.value()]);
    }
    this.advance();
    return out;
  }

  private value(): GraphqlValue {
    if (this.is('$')) { this.advance(); return { kind: 'variable', name: this.name() }; }
    const tok = this.tok;
    if (tok.kind === 'number') { this.advance(); return { kind: tok.float ? 'float' : 'int', text: tok.text }; }
    if (tok.kind === 'string') { this.advance(); return { kind: 'string', value: tok.value }; }
    if (tok.kind === 'name') {
      this.advance();
      if (tok.value === 'true' || tok.value === 'false') return { kind: 'boolean', value: tok.value === 'true' };
      if (tok.value === 'null') return { kind: 'null' };
      return { kind: 'enum', text: tok.value };
    }
    if (this.is('[')) {
      this.enter();
      this.advance();
      const items: GraphqlValue[] = [];
      while (!this.is(']')) {
        if (this.tok.kind === 'eof') throw syntax(this.pos);
        items.push(this.value());
      }
      this.advance();
      this.nesting -= 1;
      return { kind: 'list', items };
    }
    if (this.is('{')) {
      this.enter();
      this.advance();
      const fields: [string, GraphqlValue][] = [];
      while (!this.is('}')) {
        const name = this.name();
        this.expect(':');
        fields.push([name, this.value()]);
      }
      this.advance();
      this.nesting -= 1;
      return { kind: 'object', fields };
    }
    throw syntax(this.pos);
  }

  private selectionSet(): Selection[] {
    this.enter();
    this.expect('{');
    if (this.is('}')) throw syntax(this.pos);
    const out: Selection[] = [];
    while (!this.is('}')) out.push(this.selection());
    this.advance();
    this.nesting -= 1;
    return out;
  }

  private selection(): Selection {
    if (this.is('...')) {
      this.advance();
      if (this.tok.kind === 'name' && this.tok.value !== 'on') {
        const name = this.name();
        this.directives();
        return { kind: 'spread', name };
      }
      if (this.isName('on')) { this.advance(); this.name(); }
      this.directives();
      return { kind: 'inline', selections: this.selectionSet() };
    }
    const first = this.name();
    let name = first;
    let alias: string | undefined;
    if (this.is(':')) { this.advance(); name = this.name(); alias = first; }
    const args = this.is('(') ? this.arguments() : [];
    this.directives();
    const selections = this.is('{') ? this.selectionSet() : [];
    return { kind: 'field', name, ...(alias !== undefined ? { alias } : {}), arguments: args, selections };
  }
}

/** Parse an executable document, reading at most `maxTokens` tokens. */
export function parseGraphql(query: string, maxTokens: number): GraphqlDocument {
  const parser = new Parser(new Lexer(query, maxTokens));
  parser.advance();
  return parser.document();
}

// ── Analysis ──────────────────────────────────────────────────────────

/** What running an operation would select, fragments expanded. */
export interface GraphqlStats { depth: number; fields: number; aliases: number; introspection: boolean }

/** Rust's `saturating_add` on u64, so a fragment bomb counts the same. */
const MAX = 2 ** 64 - 1;
const add = (a: number, b: number) => Math.min(a + b, MAX);

/** The operation `operationName` selects, and what running it selects. */
export function analyzeGraphql(doc: GraphqlDocument, operationName: string | undefined): { operation: Operation; stats: GraphqlStats } {
  const fragments = new Map<string, Selection[]>();
  for (const [name, selections] of doc.fragments) {
    if (fragments.has(name)) throw invalid('a fragment is defined more than once');
    fragments.set(name, selections);
  }
  let operation: Operation | undefined;
  if (operationName !== undefined) {
    operation = doc.operations.find((op) => op.name === operationName);
    if (!operation) throw invalid('operationName names no operation in the query');
  } else if (doc.operations.length === 1) operation = doc.operations[0];
  else if (doc.operations.length === 0) throw invalid('the query has no operation');
  else throw invalid('operationName is required when the query has several operations');

  const done = new Map<string, GraphqlStats>();
  const visiting: string[] = [];
  const fragment = (name: string): GraphqlStats => {
    const known = done.get(name);
    if (known) return known;
    if (visiting.includes(name)) throw invalid('fragment spreads form a cycle');
    const selections = fragments.get(name);
    if (!selections) throw invalid('the query spreads a fragment it does not define');
    visiting.push(name);
    const stats = selectionStats(selections);
    visiting.pop();
    done.set(name, stats);
    return stats;
  };
  const selectionStats = (selections: Selection[]): GraphqlStats => {
    const out: GraphqlStats = { depth: 0, fields: 0, aliases: 0, introspection: false };
    for (const selection of selections) {
      let s: GraphqlStats;
      if (selection.kind === 'field') {
        const child = selectionStats(selection.selections);
        s = {
          depth: 1 + child.depth,
          fields: add(1, child.fields),
          aliases: add(selection.alias !== undefined ? 1 : 0, child.aliases),
          introspection: selection.name === '__schema' || selection.name === '__type' || child.introspection,
        };
      } else if (selection.kind === 'spread') s = fragment(selection.name);
      else s = selectionStats(selection.selections);
      out.depth = Math.max(out.depth, s.depth);
      out.fields = add(out.fields, s.fields);
      out.aliases = add(out.aliases, s.aliases);
      out.introspection ||= s.introspection;
    }
    return out;
  };
  return { operation, stats: selectionStats(operation.selections) };
}

// ── The guard ─────────────────────────────────────────────────────────

/** A route's `graphql` option (`docs/GRAPHQL.md`). */
export interface GraphqlGuardOption {
  /** Guard only this path (exact). Default: every request on the route. */
  path?: string;
  maxDepth?: number;
  maxFields?: number;
  maxAliases?: number;
  maxQueryBytes?: number;
  maxTokens?: number;
  maxBatch?: number;
  maxBodyBytes?: number;
  /** `false` refuses `__schema` and `__type`. Default `true`. */
  introspection?: boolean;
  /** `queries`: SHA-256 (hex) → query. `only`: refuse every other query. */
  persisted?: { queries: Readonly<Record<string, string>>; only?: boolean };
  /** Subscription field → `{ topic }` template (`room.{room}`): GraphQL subscriptions served from gatecast topics. */
  subscriptions?: Readonly<Record<string, { topic: string }>>;
  /**
   * Operation types that need a signed-in caller — on a route whose auth is
   * optional, say `['mutation']` keeps queries open. A caller without a
   * principal is refused 401 (`UNAUTHENTICATED`); a subscription over the
   * socket, `Forbidden`. A persisted-query hash forwarded unchecked counts as
   * needing it: its type is unknown.
   */
  requireAuth?: readonly OperationType[];
}

export type OperationType = 'query' | 'mutation' | 'subscription';
const OPERATION_TYPES: readonly string[] = ['query', 'mutation', 'subscription'];

export interface GraphqlGuardPolicy {
  path?: string;
  maxDepth: number;
  maxFields: number;
  maxAliases: number;
  maxQueryBytes: number;
  maxTokens: number;
  maxBatch: number;
  maxBodyBytes: number;
  introspection: boolean;
  persisted?: ReadonlyMap<string, string>;
  persistedOnly: boolean;
  /** Subscription field → topic template. */
  subscriptions: [string, string][];
  /** Operation types that need a signed-in caller. */
  requireAuth: OperationType[];
}

const NAME = /^[_A-Za-z][_0-9A-Za-z]*$/;

/** The placeholders of a topic template; throws if it is malformed. ⇄ Rust `template_names`. */
export function templateNames(template: string): string[] {
  const names: string[] = [];
  let rest = template;
  for (;;) {
    const open = rest.search(/[{}]/);
    if (open < 0) return names;
    if (rest[open] === '}') throw new Error(`topic ${JSON.stringify(template)} has an unmatched }`);
    const close = rest.indexOf('}', open);
    if (close < 0) throw new Error(`topic ${JSON.stringify(template)} has an unmatched {`);
    const name = rest.slice(open + 1, close);
    if (!NAME.test(name)) throw new Error(`topic ${JSON.stringify(template)}: {${name}} is not an argument name`);
    names.push(name);
    rest = rest.slice(close + 1);
  }
}

/** The option, checked and with its defaults (⇄ `GuardPolicy::from_json`). */
export function graphqlGuardPolicy(option: GraphqlGuardOption): GraphqlGuardPolicy {
  if (!option || typeof option !== 'object') throw new Error('graphql must be an object');
  const policy: GraphqlGuardPolicy = {
    maxDepth: 15, maxFields: 500, maxAliases: 30, maxQueryBytes: 100_000, maxTokens: 10_000, maxBatch: 10,
    maxBodyBytes: 1_048_576, introspection: true, persistedOnly: false, subscriptions: [], requireAuth: [],
  };
  const count = (key: string, v: unknown, min = 1) => {
    if (!Number.isInteger(v) || (v as number) < min) throw new Error(`graphql.${key} must be a ${min === 1 ? 'positive' : 'non-negative'} integer`);
    return v as number;
  };
  for (const [key, v] of Object.entries(option)) {
    switch (key) {
      case 'path':
        if (typeof v !== 'string') throw new Error('graphql.path must be a string');
        policy.path = v;
        break;
      case 'maxDepth': case 'maxFields': case 'maxQueryBytes': case 'maxTokens': case 'maxBatch': case 'maxBodyBytes':
        policy[key] = count(key, v);
        break;
      case 'maxAliases':
        policy.maxAliases = count(key, v, 0);
        break;
      case 'introspection':
        if (typeof v !== 'boolean') throw new Error('graphql.introspection must be a boolean');
        policy.introspection = v;
        break;
      case 'persisted': {
        const p = v as GraphqlGuardOption['persisted'];
        if (!p || typeof p !== 'object') throw new Error('graphql.persisted must be an object');
        if (!p.queries || typeof p.queries !== 'object') throw new Error('graphql.persisted.queries must be an object');
        const queries = new Map<string, string>();
        for (const [k, q] of Object.entries(p.queries)) {
          if (typeof q !== 'string') throw new Error('graphql.persisted.queries values must be strings');
          if (!/^[0-9a-fA-F]{64}$/.test(k)) throw new Error(`graphql.persisted.queries: ${JSON.stringify(k)} is not a SHA-256 hex digest`);
          queries.set(k.toLowerCase(), q);
        }
        if (p.only !== undefined && typeof p.only !== 'boolean') throw new Error('graphql.persisted.only must be a boolean');
        for (const k of Object.keys(p)) if (k !== 'queries' && k !== 'only') throw new Error(`graphql.persisted: unknown field ${JSON.stringify(k)}`);
        policy.persisted = queries;
        policy.persistedOnly = p.only === true;
        break;
      }
      case 'subscriptions': {
        if (!v || typeof v !== 'object' || Array.isArray(v)) throw new Error('graphql.subscriptions must be an object');
        for (const [field, spec] of Object.entries(v as Record<string, unknown>)) {
          if (!NAME.test(field)) throw new Error(`graphql.subscriptions: ${JSON.stringify(field)} is not a field name`);
          if (!spec || typeof spec !== 'object' || Array.isArray(spec)) throw new Error(`graphql.subscriptions.${field} must be an object`);
          for (const k of Object.keys(spec)) if (k !== 'topic') throw new Error(`graphql.subscriptions.${field}: unknown field ${JSON.stringify(k)}`);
          const topic = (spec as { topic?: unknown }).topic;
          if (typeof topic !== 'string' || topic === '') throw new Error(`graphql.subscriptions.${field}.topic must be a non-empty string`);
          try { templateNames(topic); } catch (err) { throw new Error(`graphql.subscriptions.${field}: ${(err as Error).message}`); }
          policy.subscriptions.push([field, topic]);
        }
        break;
      }
      case 'requireAuth': {
        if (!Array.isArray(v)) throw new Error("graphql.requireAuth must be a list of operation types ('query', 'mutation', 'subscription')");
        for (const t of v) {
          if (typeof t !== 'string' || !OPERATION_TYPES.includes(t)) throw new Error(`graphql.requireAuth: ${JSON.stringify(t)} is not an operation type ('query', 'mutation', 'subscription')`);
          if (!policy.requireAuth.includes(t as OperationType)) policy.requireAuth.push(t as OperationType);
        }
        break;
      }
      default:
        throw new Error(`graphql: unknown field ${JSON.stringify(key)}`);
    }
  }
  return policy;
}

/** One GraphQL request, as read from HTTP. */
export interface GraphqlRequest { query?: string; operationName?: string; hash?: string }

/** What the guard decided for a request it lets through. */
export interface GraphqlPassed {
  /** Operation types and names, one per checked request, for telemetry. */
  operations: [string, string | undefined][];
  /** The body (POST) or query string (GET) to forward instead, when a persisted query was filled in. */
  rewritten?: string;
  /** Requests forwarded unchecked: a persisted-query hash with no list here. */
  unchecked: number;
}

/** Whether what passed needs a signed-in caller (`requireAuth`). ⇄ Rust `needs_auth`. */
export function needsAuth(passed: GraphqlPassed, policy: GraphqlGuardPolicy): boolean {
  if (policy.requireAuth.length === 0) return false;
  return passed.unchecked > 0 || passed.operations.some(([kind]) => policy.requireAuth.includes(kind as OperationType));
}

const sha256Hex = (text: string) => createHash('sha256').update(text, 'utf8').digest('hex');
const utf8Length = (text: string) => Buffer.byteLength(text, 'utf8');

/** `application/x-www-form-urlencoded` decoding; undefined for a malformed escape or bytes that are not UTF-8. */
function formDecode(text: string): string | undefined {
  const bytes: number[] = [];
  const raw = Buffer.from(text, 'utf8');
  for (let i = 0; i < raw.length; i++) {
    const b = raw[i];
    if (b === 0x2b) bytes.push(0x20);
    else if (b === 0x25) {
      const hex = raw.subarray(i + 1, i + 3).toString('latin1');
      if (!/^[0-9a-fA-F]{2}$/.test(hex)) return undefined;
      bytes.push(parseInt(hex, 16));
      i += 2;
    } else bytes.push(b);
  }
  try {
    return new TextDecoder('utf-8', { fatal: true }).decode(Buffer.from(bytes));
  } catch {
    return undefined;
  }
}

/**
 * `JSON.parse`, refusing what Rust's reader cannot hold: a lone surrogate in
 * any string or key (a Rust string is UTF-8, and `\ud800` alone is not).
 */
const LONE_SURROGATE = /[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/;

function parseJson(text: string): unknown {
  let wellFormed = true;
  const value: unknown = JSON.parse(text, function (key, v) {
    if (LONE_SURROGATE.test(key) || (typeof v === 'string' && LONE_SURROGATE.test(v))) wellFormed = false;
    return v;
  });
  if (!wellFormed) throw new Error('lone surrogate');
  return value;
}

function persistedHash(extensions: unknown): string | undefined {
  if (extensions === undefined || extensions === null) return undefined;
  if (typeof extensions !== 'object' || Array.isArray(extensions)) throw bad('extensions must be an object');
  const pq = (extensions as Record<string, unknown>).persistedQuery;
  if (pq === undefined || pq === null) return undefined;
  if (typeof pq !== 'object' || Array.isArray(pq)) throw bad('persistedQuery needs a sha256Hash');
  const hash = (pq as Record<string, unknown>).sha256Hash;
  if (typeof hash !== 'string') throw bad('persistedQuery needs a sha256Hash');
  return hash.toLowerCase();
}

const notGraphql = () => bad('the request body is not a GraphQL request');

function readObject(value: unknown): GraphqlRequest {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw notGraphql();
  const o = value as Record<string, unknown>;
  const text = (key: string): string | undefined => {
    const v = o[key];
    if (v === undefined || v === null) return undefined;
    if (typeof v !== 'string') throw notGraphql();
    return v;
  };
  // Empty is absent: a GET form sends `operationName=` for none.
  return { query: text('query'), operationName: text('operationName') || undefined, hash: persistedHash(o.extensions) };
}

/** GraphQL's request parameters, as they may appear in a URL. */
const URL_PARAMS = new Set(['query', 'operationName', 'variables', 'extensions']);

function read(method: string, contentType: string | undefined, queryString: string, body: Buffer, policy: GraphqlGuardPolicy):
  { requests: GraphqlRequest[]; json?: unknown } | undefined {
  if (method === 'GET') {
    const req: GraphqlRequest = {};
    let seen = false;
    const named = new Set<string>();
    for (const pair of queryString.split('&').filter((p) => p.length > 0)) {
      const at = pair.indexOf('=');
      const k = formDecode(at < 0 ? pair : pair.slice(0, at));
      const v = formDecode(at < 0 ? '' : pair.slice(at + 1));
      if (k === undefined || v === undefined) throw bad('the query string is malformed');
      // ⚠ Once each: with `query=cheap&query=costly` this guard would read
      // one and a backend might run the other.
      if (URL_PARAMS.has(k)) {
        if (named.has(k)) throw bad('the query string repeats a GraphQL parameter');
        named.add(k);
      }
      if (k === 'query') { req.query = v; seen = true; }
      else if (k === 'operationName') req.operationName = v || undefined;
      else if (k === 'extensions') {
        let ext: unknown;
        try { ext = parseJson(v); } catch { throw bad('extensions is not JSON'); }
        req.hash = persistedHash(ext);
        seen = true;
      }
    }
    return seen ? { requests: [req] } : undefined;
  }
  if (method === 'POST') {
    // ⚠ A POST's request is its body. Some servers also read `query` (and the
    // rest) from the URL — preferring it — so a cheap query in the body and a
    // costly one in the URL would pass here and run there.
    for (const pair of queryString.split('&').filter((p) => p.length > 0)) {
      const at = pair.indexOf('=');
      const k = formDecode(at < 0 ? pair : pair.slice(0, at));
      if (k !== undefined && URL_PARAMS.has(k)) throw bad('a POST carries its GraphQL request in the body, not the URL');
    }
    const media = (contentType ?? '').split(';')[0].trim().toLowerCase();
    if (media === 'application/graphql') {
      let query: string;
      try { query = new TextDecoder('utf-8', { fatal: true }).decode(body); } catch { throw notGraphql(); }
      return { requests: [{ query }] };
    }
    if (media === 'application/json') {
      let value: unknown;
      try { value = parseJson(new TextDecoder('utf-8', { fatal: true }).decode(body)); } catch { throw notGraphql(); }
      let requests: GraphqlRequest[];
      if (Array.isArray(value)) {
        if (value.length === 0) throw bad('an empty batch');
        if (value.length > policy.maxBatch) throw bad(`a batch of ${value.length} operations exceeds the limit of ${policy.maxBatch}`);
        requests = value.map(readObject);
      } else requests = [readObject(value)];
      return { requests, json: value };
    }
    throw new GraphqlRefusal(415, 'GRAPHQL_BAD_REQUEST', 'a GraphQL request is application/json or application/graphql');
  }
  return undefined;
}

/**
 * The query a request runs: its own, or the persisted one its hash names
 * (the second value, when filled in from the list). `undefined`: a hash with
 * no list here, forwarded unchecked — the backend's own cache can only hold
 * queries that passed this guard in full. ⇄ Rust `resolve_query`.
 */
export function resolveQuery(req: GraphqlRequest, policy: GraphqlGuardPolicy): [string, string | undefined] | undefined {
  if (req.query === undefined && req.hash === undefined) throw bad('a GraphQL request needs a query');
  if (req.query === undefined) {
    if (!policy.persisted) return undefined;
    const known = policy.persisted.get(req.hash!);
    if (known === undefined) throw new GraphqlRefusal(200, 'PERSISTED_QUERY_NOT_FOUND', 'PersistedQueryNotFound');
    return [known, known];
  }
  if (req.hash !== undefined || policy.persistedOnly) {
    const digest = sha256Hex(req.query);
    if (req.hash !== undefined && req.hash !== digest) throw bad('the persisted query hash does not match the query');
    if (policy.persistedOnly && !policy.persisted?.has(digest)) {
      throw new GraphqlRefusal(400, 'PERSISTED_QUERY_NOT_ALLOWED', 'the query is not on the persisted-query list');
    }
  }
  return [req.query, undefined];
}

/** Parse `query` and hold it to the policy's limits; `viaGet` refuses a mutation. ⇄ Rust `check`. */
export function checkGraphql(query: string, operationName: string | undefined, viaGet: boolean, policy: GraphqlGuardPolicy):
  { doc: GraphqlDocument; operation: Operation } {
  const bytes = utf8Length(query);
  if (bytes > policy.maxQueryBytes) throw new GraphqlRefusal(400, 'GRAPHQL_TOO_LARGE', `query of ${bytes} bytes exceeds the limit of ${policy.maxQueryBytes}`);
  const doc = parseGraphql(query, policy.maxTokens);
  const { operation, stats } = analyzeGraphql(doc, operationName);
  if (viaGet && operation.kind === 'mutation') throw new GraphqlRefusal(405, 'GRAPHQL_BAD_REQUEST', 'a mutation needs POST');
  if (stats.depth > policy.maxDepth) throw new GraphqlRefusal(400, 'GRAPHQL_TOO_DEEP', `query depth ${stats.depth} exceeds the limit of ${policy.maxDepth}`);
  if (stats.fields > policy.maxFields) throw new GraphqlRefusal(400, 'GRAPHQL_TOO_MANY_FIELDS', `query selects ${stats.fields} fields, more than the limit of ${policy.maxFields}`);
  if (stats.aliases > policy.maxAliases) throw new GraphqlRefusal(400, 'GRAPHQL_TOO_MANY_ALIASES', `query uses ${stats.aliases} aliases, more than the limit of ${policy.maxAliases}`);
  if (stats.introspection && !policy.introspection) throw new GraphqlRefusal(400, 'GRAPHQL_INTROSPECTION_DISABLED', 'introspection is disabled');
  return { doc, operation };
}

/**
 * Decide one HTTP request against `policy`. `undefined`: not a GraphQL
 * request, passed untouched. Throws a `GraphqlRefusal` to refuse.
 */
export function guardGraphql(method: string, contentType: string | undefined, queryString: string, body: Buffer, policy: GraphqlGuardPolicy): GraphqlPassed | undefined {
  if (body.length > policy.maxBodyBytes) throw new GraphqlRefusal(413, 'GRAPHQL_BAD_REQUEST', `the request body exceeds ${policy.maxBodyBytes} bytes`);
  const got = read(method, contentType, queryString, body, policy);
  if (!got) return undefined;
  const passed: GraphqlPassed = { operations: [], unchecked: 0 };
  const filled: (string | undefined)[] = [];
  for (const req of got.requests) {
    const resolved = resolveQuery(req, policy);
    if (!resolved) { filled.push(undefined); passed.unchecked += 1; continue; }
    const [query, fill] = resolved;
    const { operation } = checkGraphql(query, req.operationName, method === 'GET', policy);
    passed.operations.push([operation.kind, operation.name]);
    filled.push(fill);
  }
  if (filled.some((f) => f !== undefined)) {
    if (got.json === undefined) {
      const sep = queryString === '' ? '' : '&';
      passed.rewritten = `${queryString}${sep}query=${encodeURIComponent(filled[0] ?? '')}`;
    } else {
      const objects = Array.isArray(got.json) ? got.json : [got.json];
      objects.forEach((object, i) => {
        if (filled[i] !== undefined) (object as Record<string, unknown>).query = filled[i];
      });
      passed.rewritten = JSON.stringify(got.json);
    }
  }
  return passed;
}
