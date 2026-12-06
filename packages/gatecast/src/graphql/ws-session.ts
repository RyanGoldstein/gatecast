/**
 * GraphQL over gatecast messaging: the `graphql-transport-ws` protocol (the
 * `graphql-ws` library's), as a pure state machine (`docs/GRAPHQL.md`).
 * Frames and events go in; frames to send, a close, topics to subscribe to or
 * leave, and operations to execute come out. The WebSocket handler carries
 * them out — subscribing through gatecast's own topic authorization, and
 * sending a query or mutation to the route's backend as an HTTP request —
 * and reports back.
 *
 * ⚠ The SAME machine as Rust's `gatecast_core::graphql_ws`, held to the shared
 * corpus `test/fixtures/graphql/ws.json`.
 */
import {
  checkGraphql, GraphqlRefusal, resolveQuery,
  type GraphqlGuardPolicy, type GraphqlValue, type Selection,
} from './guard.js';
import { MAX_NESTING } from './guard.js';

/** The subprotocol a client offers. */
export const GRAPHQL_WS_SUBPROTOCOL = 'graphql-transport-ws';

export type GraphqlWsAction =
  | { send: string }
  | { close: [number, string] }
  /** Subscribe this connection to `topic` (authorized as any subscription), then report with `subscribed`. */
  | { subscribe: [string, string] }
  /** Leave `topic`: no subscription on this connection uses it any more. */
  | { unsubscribe: string }
  /**
   * Run a query or mutation (`[id, kind, body]`): POST `body` (a GraphQL
   * request, JSON) to the route's backend, then report with `executed` — or
   * `failed` when it could not be sent or answered.
   */
  | { execute: [string, string, string] };

interface Subscription {
  id: string;
  topic: string;
  /** The response key: the alias, or the field name. */
  key: string;
  selections: Selection[];
  fragments: [string, Selection[]][];
}

const quote = (s: string) => JSON.stringify(s);
const errorFrame = (id: string, message: string, code: string) =>
  `{"type":"error","id":${quote(id)},"payload":[{"message":${quote(message)},"extensions":{"code":"${code}"}}]}`;
const invalidMessage = (): GraphqlWsAction[] => [{ close: [4400, 'Invalid message received'] }];

const LONE_SURROGATE = /[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/;
const isObject = (v: unknown): v is Record<string, unknown> => !!v && typeof v === 'object' && !Array.isArray(v);

/** `JSON.parse`, refusing a lone surrogate as Rust's reader must. */
function parseJson(text: string): unknown {
  let ok = true;
  const value: unknown = JSON.parse(text, (key, v: unknown) => {
    if (LONE_SURROGATE.test(key) || (typeof v === 'string' && LONE_SURROGATE.test(v))) ok = false;
    return v;
  });
  if (!ok) throw new Error('lone surrogate');
  return value;
}

/** A plain topic segment: what a placeholder may become, so an argument never reaches another topic. */
const plainSegment = (s: string) => /^[A-Za-z0-9_-]+$/.test(s);

function argumentText(value: GraphqlValue, variables: Record<string, unknown> | undefined): string | undefined {
  switch (value.kind) {
    case 'string': return value.value;
    case 'int': case 'enum': return value.text;
    case 'boolean': return String(value.value);
    case 'variable': {
      const v = variables?.[value.name];
      if (typeof v === 'string') return v;
      if (typeof v === 'number') return String(v);
      if (typeof v === 'boolean') return String(v);
      return undefined;
    }
    default: return undefined;
  }
}

function rootFields(selections: Selection[], fragments: [string, Selection[]][], depth: number, out: Selection[]): void {
  if (depth > MAX_NESTING) return;
  for (const s of selections) {
    if (s.kind === 'field') out.push(s);
    else if (s.kind === 'inline') rootFields(s.selections, fragments, depth + 1, out);
    else {
      const found = fragments.find(([n]) => n === s.name);
      if (found) rootFields(found[1], fragments, depth + 1, out);
    }
  }
}

/** `data` shaped to `selections` (GraphQL response shape). ⇄ Rust `project`. */
function project(data: unknown, selections: Selection[], fragments: [string, Selection[]][], depth: number): unknown {
  if (selections.length === 0 || depth > MAX_NESTING) return data;
  if (Array.isArray(data)) return data.map((item) => project(item, selections, fragments, depth + 1));
  if (isObject(data)) {
    // No prototype: a field named `__proto__` is a key like any other.
    const out = Object.create(null) as Record<string, unknown>;
    collect(data, selections, fragments, depth, out);
    return out;
  }
  return data;
}

function collect(source: Record<string, unknown>, selections: Selection[], fragments: [string, Selection[]][], depth: number, out: Record<string, unknown>): void {
  if (depth > MAX_NESTING) return;
  for (const s of selections) {
    if (s.kind === 'field') {
      const key = s.alias ?? s.name;
      const value = Object.hasOwn(source, s.name) ? project(source[s.name], s.selections, fragments, depth + 1) : null;
      if (Object.hasOwn(out, key)) {
        const existing = out[key];
        if (isObject(existing) && isObject(value)) {
          for (const [k, v] of Object.entries(value)) if (!Object.hasOwn(existing, k)) existing[k] = v;
        }
      } else out[key] = value;
    } else if (s.kind === 'inline') collect(source, s.selections, fragments, depth + 1, out);
    else {
      const found = fragments.find(([n]) => n === s.name);
      if (found) collect(source, found[1], fragments, depth + 1, out);
    }
  }
}

const refusal = (code: string, message: string) => new GraphqlRefusal(400, code, message);

/** One connection's protocol state. */
export class GraphqlWsSession {
  private init = false;
  private subscriptions: Subscription[] = [];
  /** Queries and mutations sent to the backend and not yet answered or completed. */
  private operations = new Set<string>();

  /** The topics this connection's subscriptions use, for cleanup. */
  topics(): string[] {
    return [...new Set(this.subscriptions.map((s) => s.topic))];
  }

  /** `connection_init` did not arrive in time. */
  timeout(): GraphqlWsAction[] {
    return this.init ? [] : [{ close: [4408, 'Connection initialisation timeout'] }];
  }

  /** A text frame from the client. */
  frame(text: string, policy: GraphqlGuardPolicy): GraphqlWsAction[] {
    let message: unknown;
    try { message = parseJson(text); } catch { return invalidMessage(); }
    if (!isObject(message) || typeof message.type !== 'string') return invalidMessage();
    switch (message.type) {
      case 'connection_init':
        if (this.init) return [{ close: [4429, 'Too many initialisation requests'] }];
        this.init = true;
        return [{ send: '{"type":"connection_ack"}' }];
      case 'ping':
        if (message.payload === undefined || message.payload === null) return [{ send: '{"type":"pong"}' }];
        if (isObject(message.payload)) return [{ send: `{"type":"pong","payload":${JSON.stringify(message.payload)}}` }];
        return invalidMessage();
      case 'pong':
        return [];
      case 'subscribe': {
        if (!this.init) return [{ close: [4401, 'Unauthorized'] }];
        const { id, payload } = message;
        if (typeof id !== 'string' || !isObject(payload) || id === '') return invalidMessage();
        if (this.subscriptions.some((s) => s.id === id) || this.operations.has(id)) return [{ close: [4409, `Subscriber for ${id} already exists`] }];
        try {
          const started = this.subscribe(id, payload, policy);
          if ('execute' in started) {
            this.operations.add(id);
            return [started];
          }
          this.subscriptions.push(started);
          return [{ subscribe: [id, started.topic] }];
        } catch (err) {
          if (!(err instanceof GraphqlRefusal)) throw err;
          return [{ send: errorFrame(id, err.message, err.code) }];
        }
      }
      case 'complete':
        if (typeof message.id !== 'string') return invalidMessage();
        return this.end(message.id);
      default:
        return invalidMessage();
    }
  }

  private subscribe(id: string, payload: Record<string, unknown>, policy: GraphqlGuardPolicy): Subscription | { execute: [string, string, string] } {
    const notARequest = () => refusal('GRAPHQL_BAD_REQUEST', 'the subscribe payload is not a GraphQL request');
    const text = (key: string): string | undefined => {
      const v = payload[key];
      if (v === undefined || v === null) return undefined;
      if (typeof v !== 'string') throw notARequest();
      return v;
    };
    let hash: string | undefined;
    const ext = payload.extensions;
    if (ext !== undefined && ext !== null) {
      if (!isObject(ext)) throw notARequest();
      const pq = ext.persistedQuery;
      if (pq !== undefined && pq !== null) {
        if (!isObject(pq) || typeof pq.sha256Hash !== 'string') throw notARequest();
        hash = pq.sha256Hash.toLowerCase();
      }
    }
    const vars = payload.variables;
    if (vars !== undefined && vars !== null && !isObject(vars)) throw notARequest();
    const variables = isObject(vars) ? vars : undefined;
    const req = { query: text('query'), operationName: text('operationName') || undefined, hash };
    // A hash with no list here cannot be checked, and over a socket there is
    // no backend to forward it to: refused.
    const resolved = resolveQuery(req, policy);
    if (!resolved) throw new GraphqlRefusal(200, 'PERSISTED_QUERY_NOT_FOUND', 'PersistedQueryNotFound');
    const { doc, operation } = checkGraphql(resolved[0], req.operationName, false, policy);
    if (operation.kind !== 'subscription') {
      // A query or mutation: the backend runs it, as over HTTP. The query is
      // sent in full (a persisted one filled in), with the client's variables.
      const body: Record<string, unknown> = { query: resolved[0] };
      if (req.operationName !== undefined) body.operationName = req.operationName;
      if (variables !== undefined) body.variables = variables;
      return { execute: [id, operation.kind, JSON.stringify(body)] };
    }
    const roots: Selection[] = [];
    rootFields(operation.selections, doc.fragments, 0, roots);
    const field = roots.length === 1 && roots[0].kind === 'field' ? roots[0] : undefined;
    if (!field) throw refusal('GRAPHQL_INVALID', 'a subscription selects exactly one field');
    const template = policy.subscriptions.find(([name]) => name === field.name)?.[1];
    if (template === undefined) throw refusal('GRAPHQL_INVALID', 'the subscription field is not served here');
    const topic = template.replace(/\{([^}]*)\}/g, (_m, arg: string) => {
      const found = field.arguments.find(([n]) => n === arg);
      const value = found ? argumentText(found[1], variables) : undefined;
      if (value === undefined) throw refusal('GRAPHQL_BAD_REQUEST', `the subscription needs the argument ${arg}`);
      if (!plainSegment(value)) throw refusal('GRAPHQL_BAD_REQUEST', `the argument ${arg} is not a plain topic segment`);
      return value;
    });
    return { id, topic, key: field.alias ?? field.name, selections: field.selections, fragments: doc.fragments };
  }

  /** The handler's answer to a `subscribe` action. */
  subscribed(id: string, allowed: boolean): GraphqlWsAction[] {
    if (allowed) return [];
    const at = this.subscriptions.findIndex((s) => s.id === id);
    if (at < 0) return [];
    const [gone] = this.subscriptions.splice(at, 1);
    const out: GraphqlWsAction[] = [{ send: errorFrame(id, 'Forbidden', 'FORBIDDEN') }];
    if (!this.subscriptions.some((s) => s.topic === gone.topic)) out.push({ unsubscribe: gone.topic });
    return out;
  }

  /**
   * The backend's answer to an `execute` action: its status and body (JSON
   * text, or null when it was not JSON). A GraphQL response (an object with
   * `data` or `errors`) is the operation's one result, then it completes;
   * anything else is an error. Ignored once the client completed it.
   */
  executed(id: string, status: number, body: string | null): GraphqlWsAction[] {
    if (!this.operations.delete(id)) return [];
    let value: unknown;
    try { value = body === null ? undefined : parseJson(body); } catch { value = undefined; }
    if (isObject(value) && ('data' in value || 'errors' in value)) {
      return [
        { send: `{"type":"next","id":${quote(id)},"payload":${JSON.stringify(value)}}` },
        { send: `{"type":"complete","id":${quote(id)}}` },
      ];
    }
    return [{ send: errorFrame(id, `the backend answered ${status} without a GraphQL response`, 'BACKEND_ERROR') }];
  }

  /** An `execute` action that could not be carried out (refused, unreachable, timed out). */
  failed(id: string, message: string, code: string): GraphqlWsAction[] {
    if (!this.operations.delete(id)) return [];
    return [{ send: errorFrame(id, message, code) }];
  }

  /** A message published on `topic` (its `data`, JSON). */
  publish(topic: string, data: string): GraphqlWsAction[] {
    let value: unknown;
    try { value = parseJson(data); } catch { return []; }
    return this.subscriptions
      .filter((s) => s.topic === topic)
      .map((s) => {
        const root = Object.create(null) as Record<string, unknown>;
        root[s.key] = project(value, s.selections, s.fragments, 0);
        return { send: `{"type":"next","id":${quote(s.id)},"payload":${JSON.stringify({ data: root })}}` };
      });
  }

  /** gatecast dropped `topic` from this connection: each subscription on it ends with an error. */
  revoked(topic: string): GraphqlWsAction[] {
    const out: GraphqlWsAction[] = [];
    this.subscriptions = this.subscriptions.filter((s) => {
      if (s.topic !== topic) return true;
      out.push({ send: errorFrame(s.id, 'Forbidden', 'FORBIDDEN') });
      return false;
    });
    return out;
  }

  private end(id: string): GraphqlWsAction[] {
    // A query or mutation in flight: its answer is dropped when it arrives.
    if (this.operations.delete(id)) return [];
    const at = this.subscriptions.findIndex((s) => s.id === id);
    if (at < 0) return [];
    const [gone] = this.subscriptions.splice(at, 1);
    return this.subscriptions.some((s) => s.topic === gone.topic) ? [] : [{ unsubscribe: gone.topic }];
  }
}
