# GraphQL

gatecast understands GraphQL in three ways. Each one works the same in both runtimes, and a shared corpus holds both to it (`packages/gatecast/test/fixtures/graphql/`).

1. **The guard** (this document, shipped first): in front of an existing GraphQL backend, gatecast parses each request and refuses the ones that are too expensive, introspective or not on an allowlist, before the backend sees them.
2. **Subscriptions over gatecast messaging** (below): the `graphql-transport-ws` protocol on a messaging route, with subscriptions served from gatecast topics.
3. **GraphQL from OpenAPI** (in progress, below): `transcode: { expose: 'graphql' }`, a GraphQL API generated from a REST backend's OpenAPI spec.

gatecast has its own parser for executable documents (operations and fragments, not schema definitions), the same algorithm in TypeScript (`src/graphql/`) and Rust (`gatecast_core::graphql`). Using one implementation in two languages, rather than two libraries, is what lets both runtimes refuse exactly the same requests with exactly the same messages.

## The guard

```ts
// a route
{ name: 'api', shouldHandle: '/graphql', backend: 'api',
  graphql: { maxDepth: 10, introspection: false, persisted: { queries: { '<sha256>': 'query { me { id } }' }, only: true } } }
```

`gatecast-server`: the same object as a route's `"graphql"` in the config file. A Rust `RouteHandler` returns it, as JSON in the same shape, from `graphql()`. Under the native listener the guard runs in Rust (`gatecast_proxy::graphql::GraphqlModule`), so a guarded route is still served there. The guard runs after authentication and before hooks: an unauthenticated caller costs no parse, and a hook that rewrites the query is the application's own decision.

| Option | Default | |
|---|---|---|
| `path` | every request on the route | Guard only this path (exact). |
| `maxDepth` | 15 | Nesting of fields in the operation run, fragments expanded. A top-level field is depth 1. |
| `maxFields` | 500 | Field selections in the operation run, counted every time a fragment is used. |
| `maxAliases` | 30 | Aliased fields, counted the same way. |
| `maxQueryBytes` | 100000 | Length of the query text. |
| `maxTokens` | 10000 | Lexical tokens; parsing stops here. |
| `maxBatch` | 10 | Operations in one batched (array) request. |
| `maxBodyBytes` | 1048576 | Request body. |
| `introspection` | `true` | `false` refuses `__schema` and `__type` (not `__typename`). |
| `persisted` | none | `{ queries: { <sha256 hex>: <query> }, only?: boolean }`. |
| `requireAuth` | none | Operation types (`'query'`, `'mutation'`, `'subscription'`) that need a signed-in caller. See below. |

### Access by operation type

On a route whose auth is optional (`auth: { methods: ['oidc'], required: false }`), `requireAuth: ['mutation']` keeps queries open to everyone and refuses a mutation from a caller without a principal: 401, code `UNAUTHENTICATED`, before the backend sees it. A batch needs a caller if any of its operations does. A persisted-query hash forwarded unchecked (no `persisted` list here) counts as needing one, since its type is unknown. Over the socket, a subscription from an anonymous connection is told `Forbidden`. By type, not by operation name: the client chooses the name. On a route whose auth is required, every caller already has a principal and the option changes nothing.

### Telemetry

A request carrying one operation sets `graphql.operation.type` and `graphql.operation.name` on its `proxy.http.request` span (OpenTelemetry's GraphQL attributes). A batch sets neither.

### What counts as a GraphQL request

- `POST` with `application/json`: `{ query?, operationName?, variables?, extensions? }`, or an array of them (a batch).
- `POST` with `application/graphql`: the body is the query.
- `GET` with a `query` parameter, or an `extensions` parameter carrying a persisted query. ⚠ A `GET` that would run a mutation is refused (405): `GET` must stay safe to repeat and to prefetch.
- ⚠ A GraphQL parameter (`query`, `operationName`, `variables`, `extensions`) may appear once in a `GET` URL, and not at all in a `POST` URL. Some servers read the URL's `query` even on a `POST` and prefer it to the body, so a cheap query in the body and a costly one in the URL would pass the guard and run on the backend. With a parameter repeated, the guard would read one copy and the backend might run the other.
- An empty `operationName` means none, as a `GET` form sends it.
- A `GET` with neither parameter is not GraphQL (a GraphiQL page, say) and passes untouched. So does any method other than `GET` and `POST`. A `POST` with another content type is refused (415).

The operation run is the one `operationName` names. Without a name, it is the document's only operation.

### Persisted queries

A request may carry `extensions.persistedQuery.sha256Hash`, the Apollo protocol:

- A hash with no query: if `persisted.queries` holds it, that query is checked and forwarded, filled into the request, so the backend need not support persisted queries. If it does not, the answer is `PERSISTED_QUERY_NOT_FOUND` at status 200, which tells Apollo-style clients to resend with the query. With no `persisted` option, the request is forwarded as it is: the backend's own cache can only hold queries that passed the guard when they were sent.
- With `only: true`, every query must be on the list, whether named by hash or sent in full (matched by its SHA-256), so only queries the application ships can run.

### Refusals

Status 400 (405 for a mutation over `GET`, 413 for a body over the limit, 415 for a content type that is not GraphQL), `content-type: application/json`, and the GraphQL error form. The message never repeats the query.

```json
{"errors":[{"message":"query depth 16 exceeds the limit of 15","extensions":{"code":"GRAPHQL_TOO_DEEP"}}]}
```

| Code | When |
|---|---|
| `GRAPHQL_BAD_REQUEST` | The request is not a GraphQL request: no query, a malformed body, a batch over `maxBatch`, a mutation over `GET`, another content type, a body over the limit. |
| `GRAPHQL_PARSE_FAILED` | `Syntax error at line L, column C`. |
| `GRAPHQL_TOO_LARGE` | Over `maxQueryBytes` or `maxTokens`. |
| `GRAPHQL_INVALID` | An unknown, repeated or cyclic fragment; no operation to run, or one `operationName` does not name; a schema definition in the document. |
| `GRAPHQL_TOO_DEEP`, `GRAPHQL_TOO_MANY_FIELDS`, `GRAPHQL_TOO_MANY_ALIASES` | Over the limit. |
| `GRAPHQL_INTROSPECTION_DISABLED` | `__schema` or `__type` with `introspection: false`. |
| `PERSISTED_QUERY_NOT_FOUND` | A hash not on the list (status 200; see above). |
| `PERSISTED_QUERY_NOT_ALLOWED` | `only: true` and a query not on the list. |

A batch is refused whole if any of its operations is refused. A repeated JSON key takes its last value, as `JSON.parse` and most servers read it.

## Subscriptions

```ts
{ name: 'live', shouldHandle: '/graphql', messaging: true, auth: 'oidc',
  graphql: { subscriptions: { messages: { topic: 'room.{room}' } } },
  onTopicAuth: ({ principal, topic }) => mayRead(principal, topic) }
```

A client that offers the `graphql-transport-ws` subprotocol (the `graphql-ws` library's: Apollo, urql, Relay) on a route with a `graphql` option speaks GraphQL. A client that does not gets gatecast messaging, as before. The route needs `messaging: true`, because only a messaging route accepts a WebSocket, and its `auth` decides who may connect. A credential can travel as a `bearer.` subprotocol beside `graphql-transport-ws`.

- **Topics.** A subscription selects exactly one root field, which `subscriptions` maps to a topic template. Each `{placeholder}` is filled from the field's argument of that name, written in the query or passed as a variable: a string, an integer, an enum or a boolean. ⚠ The value must be a plain topic segment (letters, digits, `_`, `-`), so an argument cannot reach another topic (`a.b`, `*`, `>`). `messages(room: $r)` with `r: "lobby"` subscribes to `room.lobby`.
- **Authorization** is the route's own topic authorization (`onTopicAuth`, or Rust's `RouteHandler::on_topic_auth`), applied as to any gatecast subscribe. A refusal ends that subscription with the error `Forbidden` (`FORBIDDEN`). So does a later revocation.
- **Data.** Each message published on the topic is sent as `next`, with its `data` shaped to the selection, as a GraphQL server would shape a result: fields in selection order, keyed by alias, `null` where missing, lists element by element, fragments merged. gatecast has no schema; the published message is the value.
- **The guard's limits** apply to every `subscribe`, as do persisted queries (a hash must be on the list).
- **Protocol.** `connection_init` within 3 s (else close 4408); one only (4429); nothing before it (4401); a subscription id used twice (4409); anything malformed (4400); `ping` answered with `pong`.
- **Queries and mutations over the socket** (a client that sends everything over one WebSocket, as `graphql-ws` can) run on the route's backend: each is guarded like an HTTP request, then POSTed as JSON (`{ query, operationName?, variables? }`, a persisted query sent in full) to the guard's `path`, or the socket's own path, on the route's backend. It goes the way a client's `request` does, so the caller's verified identity is forwarded, and the connection's in-flight cap and timeout apply (`rpc` limits). A GraphQL response (an object with `data` or `errors`, as `application/json` or `application/graphql-response+json`) is sent as `next`, then `complete`. Anything else is an error, `BACKEND_ERROR`, as are a backend that cannot be reached or does not answer in time; over the cap, `TOO_MANY_REQUESTS`. `requireAuth` applies: an anonymous caller's operation of a listed type is told `UNAUTHENTICATED`. A `complete` while one is in flight drops its answer.

Both runtimes run one state machine (TypeScript `graphql/ws-session.ts`, Rust `gatecast_core::graphql_ws`), held to the shared session corpus `test/fixtures/graphql/ws.json`. `test/cross-runtime/graphql-ws.parity.test.ts` runs a real session against a TypeScript server and `gatecast-server`.

## GraphQL from OpenAPI (in progress)

```ts
{ name: 'api', shouldHandle: '/graphql', backend: 'rest', transcode: { spec: './openapi.json', expose: 'graphql' } }
```

gatecast serves a GraphQL API whose every field is a call to the REST backend the spec describes. The schema comes from the same compile step the gRPC transcoder uses (`compileOpenApi`, the same in both runtimes), so the REST mapping (path templates, query parameters, the request body) is one code path for gRPC and GraphQL alike.

- **The schema.** Each operation is a root field named by its `operationId` (camelCase): `GET` operations are `Query` fields, and every other method is a `Mutation` field. Path and query parameters become arguments, and a request body becomes one `input` argument of an input type. The 2xx JSON response's schema becomes the field's type: objects become object types, arrays become lists, and `integer`, `number`, `string` and `boolean` become `Int`, `Float`, `String` and `Boolean` (`int64` stays `String`, as protobuf JSON writes it). Required fields and parameters are non-null.
- **Validation and introspection.** A query is checked against the schema (unknown fields, missing or wrongly typed arguments), with GraphQL's error shape. Introspection is answered, so GraphiQL and code generators work, unless the guard turns it off. `GET <path>/schema.graphql` serves the SDL.
- **Execution.** Each root field is one REST call through the route's backend, with the caller's verified identity forwarded as on any proxied request. Nested fields come from that response; v1 makes no further calls. `Query` fields run concurrently and `Mutation` fields in order, as GraphQL requires. A failed call is a `null` field with an error naming its path; the backend's status is in `extensions.status`.
- **The guard** applies first, as on any GraphQL route.

