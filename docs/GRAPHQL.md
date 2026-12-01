# GraphQL

gatecast understands GraphQL in three ways. Each one works the same in both runtimes, and a shared corpus holds both to it (`packages/gatecast/test/fixtures/graphql/`).

1. **The guard** (this document, shipped first): in front of an existing GraphQL backend, gatecast parses each request and refuses the ones that are too expensive, introspective or not on an allowlist, before the backend sees them.
2. **Subscriptions over gatecast messaging** (planned): the `graphql-ws` protocol on a route, with subscriptions served from gatecast topics. Queries and mutations are forwarded.
3. **GraphQL from OpenAPI** (planned): `transcode: { expose: 'graphql' }`, a GraphQL API generated from a REST backend's OpenAPI spec.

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

### Not yet

- Auth by operation type (say, mutations need a signed-in caller while queries are open). Not by operation name: the client chooses the name.
