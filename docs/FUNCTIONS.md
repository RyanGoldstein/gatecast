# Function backends

**Status:** built in both runtimes for 0.2.0 (Ryan, 2026-12-06).

A backend can be a function in the gateway's own process. A socket RPC, a bare client message, an SSE client's message or a GraphQL operation over the socket that names one (`request.backend`, or the route's `backend`) calls the function directly. There is no HTTP request and no port, and the answer goes back on the same socket like any backend's answer, through the route's `onResponse`. This is how an app that embeds gatecast (`createServer`, `attachGateway`) answers its clients' socket messages without a loopback hop.

```ts
import { appBackend, createServer, grpcBackend, GrpcError, GrpcStatus } from 'gatecast';

const server = await createServer({
  functions: {
    // The Nest/Express app itself, for REST calls over the socket.
    api: appBackend(expressInstance),
    // rpcs of an OpenAPI-described service, bound to functions.
    pets: grpcBackend({
      spec: './openapi.json', packageName: 'petstore', serviceName: 'PetStore',
      methods: {
        ShowPetById: async ({ petId }, call) => {
          const pet = await pets.find(String(petId), call.principal);
          if (!pet) throw new GrpcError(GrpcStatus.NOT_FOUND, 'no such pet');
          return pet;
        },
      },
    }),
  },
  hooks: { name: 'messages', shouldHandle: '/', messaging: true, protocols: ['json', 'binary'], backend: 'api' },
}, expressInstance);
```

The browser side is unchanged: `client.request({ backend: 'pets', method: 'GET', path: '/pets/7' })`, or, on a binary socket, `client.request({ backend: 'pets', method: 'POST', path: '/petstore.PetStore/ShowPetById', headers: { 'content-type': 'application/x-protobuf' }, body: bytes })`.

## The option

`functions: Record<string, BackendFunction>` on `ServerOptions` (Rust: `ProxyConfig.functions`).

- A name is a function or a URL backend, never both. A name in both `functions` and `backends` refuses to start.
- **What a function gets:** `{ method, path, headers, body, principal?, connectionId }`. This is the request an HTTP backend would get:
  - the headers are lower-case;
  - the principal header is the gateway's, never the client's;
  - `principal` is the caller the connection was authorized as, on an RPC (none on a bare message, as an HTTP backend gets no principal header for one).
- **What it returns:** `{ status?, headers?, body? }`.
  - The body can be bytes (`application/octet-stream`), a string (`text/plain; charset=utf-8`), nothing, or any other value (JSON).
  - Rust uses the constructors `FunctionResponse::{bytes, text, json, empty}` for the same three body kinds.
- **The RPC timeout bounds the call:** past it, the RPC answers 504. A bare message has no timeout, as for an HTTP backend.
- **A function that throws** (Rust: returns `Err` or panics) answers 500. The error text goes to the log, never to the client.
- **Function backends serve messages, not proxied HTTP.** A route that proxies HTTP to a function name finds no backend.

## `appBackend(listener)` (TypeScript)

This turns a Node request listener (an Express app, or Nest's `app.getHttpAdapter().getInstance()`) into a function backend.

- Each call is one HTTP/1.1 request over a private in-memory connection into a server that never listens. The app handles it as it handles any request, with its own routing, middleware, guards and validation pipes, and no socket or port is involved.
- The request comes from `127.0.0.1` with `Host: localhost`, and carries the principal header as an HTTP backend gets it.

Rust has no counterpart: a Rust host calls its own service from a function.

## `grpcBackend({ spec, methods })` (both runtimes)

This binds functions to the rpcs of the service an OpenAPI spec compiles to. It is the same compile `transcode` uses (`docs/TRANSCODING.md`): one operation is one rpc, named by its `operationId`.

**Reaching an rpc:**
- **By its gRPC path** (`/<package>.<Service>/<Method>`):
  - with `application/x-protobuf` (or `application/protobuf`), the request is protobuf bytes and so is the answer;
  - with anything else, the request is the message as JSON and so is the answer.
- **By its REST method and path:** path parameters, query and body are merged into the message, as `transcode` merges them, and the answer is JSON.

**The function:**
- It gets the request message as JSON, in the REST spelling, validated against the schema, and a `call` with `{ rpc, principal, headers, connectionId }`.
- It returns the operation's answer. gatecast does the `<Rpc>Response { result }` wrapping.
- It throws `GrpcError(code, message)` (Rust: `GrpcError::new`) for a status. Anything else thrown (Rust: `GrpcError::failed`) answers 500 `internal error`.

**Answers:**

| Case | Answer |
|---|---|
| Success | 200 with the answer |
| A `GrpcError` | its HTTP status, with `{ error, code }` |
| No rpc at the path | 404 |
| A body that is not JSON, or a message the schema refuses | 400 |
| A body over `maxBodyBytes` (4 MiB) | 413 |
| An rpc without a function, or a streaming rpc | 501, `code` 12 |
| The function returned something its response type does not describe | 500 (logged) |

**At start:** a name in `methods` that is not an rpc of the spec fails, naming the rpcs there are.

Both runtimes are held to the shared corpus `test/fixtures/function-backends.json`, byte for byte for protobuf answers. The corpus is run by `test/function-backends.test.ts` and `crates/gatecast-proxy/tests/function_backends.rs`.

## gRPC to the app's own endpoints: `grpcBackend({ rest })`

With `rest`, an rpc with no function becomes the REST call its OpenAPI operation describes, sent to that backend. Usually that's `appBackend(app)`, so a gRPC client reaches the app's existing endpoints with no code per rpc. The OpenAPI document becomes the one declaration:
- REST over HTTP and over the socket;
- gRPC over the socket;
- the `.proto` source (`descriptorSetToProto`, `docs/TRANSCODING.md`).

```ts
const spec = buildOpenApi();   // fd-web-api: from its @openapi comments
createServer({
  functions: { api: grpcBackend({ spec, packageName: 'fdweb.v1', serviceName: 'Api', rest: appBackend(instance) }) },
  hooks: { name: 'messages', shouldHandle: '/', messaging: true, protocols: ['json', 'binary'], backend: 'api' },
}, instance);
```

**A gRPC-path message** (`/<package>.<Service>/<Method>`, protobuf with `application/x-protobuf`, or JSON) is transcoded:
- its message becomes the operation's method and path, with path parameters filled in, query fields in the query and the rest as a JSON body; the caller's headers and principal go with it;
- a 2xx JSON answer becomes the rpc's response, as protobuf or JSON to match the request;
- a status of 300 or more becomes that status with `{ error, code, details }`. The text is the answer's `message` (a list of strings joined with `; `, as Nest's validation answers), else its `error`, else `HTTP <status>`; the code is the HTTP status's gRPC code; `details` is the whole JSON answer (left out when the answer had no body), so field errors such as `{ errors: { … } }` reach the caller;
- an answer that isn't JSON, or that doesn't fit the response type, is 502;
- streaming rpcs are 501.

**Everything else passes to `rest` unchanged:** REST paths, inside the spec or not. Nest's own validation answers for them, as over HTTP.

**Precedence:** a function in `methods` still wins for its rpc, by gRPC path or REST path. `@GrpcService({ spec, rest })` takes `rest` as well.

Both runtimes are held to the corpus's `restCases`, including the exact REST call each rpc makes.

## The caller's connection inside a function: `caller()` (both runtimes)

Inside any function backend, `caller()` returns the gatecast connection the call came from: `{ connectionId, principal?, push(message) }`. It is `undefined` (Rust: `None`) outside a function call. `push` sends a message (JSON, or a string as it is) to that connection — a progress update, a second answer, a topic message for that one client — and returns false once the connection has closed.

```ts
import { caller } from 'gatecast';
const functions = { notify: async (req) => { caller()?.push({ topic: 'job.started' }); return { body: { ok: true } }; } };
```

```rust
use gatecast_proxy::functions::{backend_function, caller, FunctionResponse};
let notify = backend_function(|_req| async {
    if let Some(from) = caller() { from.push(&serde_json::json!({ "topic": "job.started" })); }
    Ok(FunctionResponse::json(&serde_json::json!({ "ok": true })))
});
```

TypeScript keeps it in an `AsyncLocalStorage`, Rust in a task-local. A task the Rust function spawns does not inherit it: clone the `Caller` into the task.

## The caller's connection inside the app: `gatecastContext(req)` (TypeScript)

A request that `appBackend` hands the app carries its gatecast connection. `gatecastContext(req)` returns `{ connectionId, principal?, push(message) }`, or `undefined` for a request that came over HTTP. `push` sends a message (JSON, or a string as it is) to the caller's connection: a progress update, a second answer, a topic message for that one client. On a binary socket the message arrives framed as usual. The context lives on the request object, never in a header, so HTTP traffic can't claim one.

Under Nest:

```ts
export const Gatecast = createParamDecorator((_: unknown, ctx: ExecutionContext) => gatecastContext(ctx.switchToHttp().getRequest()));

@Post('documents/:id/export')
export(@Param('id') id: string, @Gatecast() socket?: GatecastRequestContext) {
  socket?.push({ topic: 'export.progress', data: { id, percent: 0 } });
  …
}
```

## Annotations (TypeScript)

Function backends can also be classes whose methods are annotated. `functionBackend(instance)` reads the annotations and returns the `BackendFunction`:

```ts
import { functionBackend, GrpcService, HttpError, MessageController, MessageGet, MessagePost, MessageRpc, reply } from 'gatecast';

@MessageController('/v1/notes')
class Notes {
  @MessageGet('/{id}')
  show({ params }: RestRequest) {
    return notes.get(params.id) ?? (() => { throw new HttpError(404, 'no such note'); })();
  }
  @MessagePost()
  create({ body, principal }: RestRequest) {
    return reply(201, notes.add(body, principal), { location: '…' });
  }
}

@GrpcService({ spec: './openapi.json', packageName: 'petstore', serviceName: 'PetStore' })
class PetStore {
  @MessageRpc() ShowPetById(message, call) { … }      // the rpc named like the method
  @MessageRpc('CreatePet') create(message, call) { … }
}

createServer({ functions: { notes: functionBackend(new Notes()), pets: functionBackend(new PetStore()) }, … });
```

**REST routes**
- **Decorators:** `@MessageGet`, `@MessagePost`, `@MessagePut`, `@MessagePatch`, `@MessageDelete` and `@MessageAll` (any method) take a path under the class's `@MessageController(prefix)`.
- **Matching:**
  - `{name}` matches one path segment and is percent-decoded into `params.name`;
  - slashes collapse, and a trailing slash doesn't count;
  - the first route in declaration order wins (declare `/pets/watch` before `/pets/{id}`);
  - a method can carry several marks.
- **The `RestRequest`** gives `params`, `query` (a repeated key is a list), `body` (JSON for a JSON content type, text for `text/…`, bytes otherwise, `undefined` when empty), `rawBody`, `headers`, `principal` and `connectionId`.
- **The return value is the body:**
  - an object is JSON, a string is text, bytes are bytes;
  - nothing at all is 204;
  - `reply(status, body, headers)` sets the status and headers.
- **Errors:**
  - `HttpError(status, message)` answers `{ error }`;
  - `GrpcError(code, message)` answers with its HTTP status and `{ error, code }`;
  - anything else thrown is 500 `internal error`;
  - a body that isn't JSON under a JSON content type is 400;
  - no route at the path is 404, and a path served only for other methods is 405 with `allow`.

**gRPC**
- `@GrpcService({ spec, packageName, serviceName })` takes `grpcBackend`'s options without `methods`; each `@MessageRpc(name?)` method becomes one of them. Everything else behaves as `grpcBackend` does.
- A class can have both REST routes and rpcs. Its REST routes are tried first, and anything they don't answer goes to its gRPC service.

**Wiring**
- Methods are called on the instance (`this` works).
- `functionBackend` fails at start when there is:
  - no annotated method;
  - a `@MessageRpc` without `@GrpcService`;
  - an rpc bound twice;
  - an rpc name the spec doesn't have.
- **Both decorator kinds work.** These are standard (TC39) decorators, and also TypeScript's `experimentalDecorators` as Nest projects compile them. The names start with `Message…` so they can sit beside Nest's `@Get` and `@Controller` in one file.
- **Without decorators:** `restBackend(routes)` takes the routes as data (`{ method, path, handler }`).

**Rust** has the same routing as a builder, without annotations:

```rust
rest_backend(vec![RestRoute::get("/v1/notes/{id}", |req| async move { … })], None)
```

The handler returns `FunctionResponse`, or `RestError::{Http, Grpc, Failed}` for a failure. Both runtimes are held to the shared corpus `test/fixtures/rest-routes.json`. A Rust attribute macro could come later.

## Not yet

- **Streaming rpcs:** they need `gatecast.grpc.v1` (`docs/TYPED-STREAMS.md`).
- **gRPC metadata:** request headers reach the function as `call.headers`, but there is no trailer equivalent.
