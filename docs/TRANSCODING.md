# Route transcoding

A route with a `transcode` option translates between REST and gRPC by one OpenAPI spec, either way: `expose: 'grpc'` serves a REST backend to gRPC clients too (REST clients and gRPC clients share the route and the backend; each gRPC call becomes the REST call the spec describes), and `expose: 'rest'` serves a gRPC backend to REST clients (see below).

| | TypeScript | Rust |
|---|---|---|
| gRPC-Web (binary and text) | yes | yes |
| Native gRPC (HTTP/2, status in trailers) | yes | yes |
| Streaming rpcs | UNIMPLEMENTED | UNIMPLEMENTED |

## Configure

TypeScript handler:

```js
export default {
  shouldHandle: '/', backend: 'pets',
  transcode: { spec: './petstore.json', expose: 'grpc', packageName: 'petstore', serviceName: 'PetStore' },
};
```

Rust: implement `RouteHandler::transcode()` and return a `TranscodeOption` (the spec as a JSON string), or set it in a gatecast-server route:

```json
{ "name": "petstore", "path": "/", "backend": "pets",
  "transcode": { "spec": "/etc/gatecast/petstore.json", "expose": "grpc", "packageName": "petstore", "serviceName": "PetStore" } }
```

| Field | Default | |
|---|---|---|
| `spec` | — | OpenAPI 3 document: a path to a JSON file (or an object, TypeScript) |
| `expose` | — | `grpc` (gRPC clients, a REST backend) or `rest` (REST clients, a gRPC backend) |
| `packageName` | `openapi` | proto package |
| `serviceName` | `Api` | service name |
| `maxBodyBytes` | 4 MiB | largest request body transcoded (gRPC's own default) |

The spec compiles once at start-up. A spec that does not compile fails the start with `route <name>: transcode spec does not compile: …`.

**In TypeScript, the codec in either engine.** `engine: { codec: 'native' }` on the route (or server-wide) runs the transcoding itself in Rust — `gatecast_codec`, through the native addon — with the rest of the route unchanged. Both engines are held to `test/fixtures/transcode-golden` byte for byte, and `test/codec-engine.test.ts` serves the same calls through each: same answers, same requests to the backend. One difference: a request that does not decode is refused with the same status (`INVALID_ARGUMENT`), but the `grpc-message` text is each decoder's own. An unset stage inherits the engine before it, so a route with `codec: 'native'` and no `forwarder` setting forwards natively too; set `forwarder: 'js'` to keep only the codec in Rust. The startup summary's "pipeline per route" line shows what each route runs.

## What clients see

- Methods are `/<package>.<Service>/<OperationId>`, operationIds in PascalCase (`showPetById` → `ShowPetById`). Generate client stubs from the same compile (`compileOpenApi` / `gatecast_codec::openapi::compile_openapi`).
- A response with a schema arrives as `<Rpc>Response { result }`.
- A backend 2xx is `OK`; any other status maps to its gRPC code (404 → `NOT_FOUND`, 401 → `UNAUTHENTICATED`, …). gRPC-Web answers stay HTTP 200, as the protocol requires.
- Unknown methods, streaming rpcs and compressed messages answer `UNIMPLEMENTED` without reaching the backend; a body over `maxBodyBytes` answers `RESOURCE_EXHAUSTED`.

## A gRPC backend for REST clients: `expose: 'rest'`

The backend implements the service the spec compiles to (generate its stubs from the same compile). A REST request matching an operation becomes that rpc's message — path parameters, query parameters and the body merged into one, as gRPC-Gateway does — and goes to the backend as native gRPC over HTTP/2 (plaintext with prior knowledge for an `http` backend, TLS offering `h2` for `https`, with the route's upstream TLS settings), with the caller's verified identity, within the backend timeout. The answer is the operation's JSON, unwrapped from `<Rpc>Response { result }`. A non-OK `grpc-status` becomes its HTTP status (`NOT_FOUND` → 404, `UNAUTHENTICATED` → 401, …) with `{ "error": <grpc-message or the code's name>, "code": <n> }`. A path matching no operation is 404 (a gRPC backend has no REST paths), a body that is not JSON 400, a streaming rpc 501, an answer that is not gRPC 502. In TypeScript the codec is the JavaScript one whatever the route's `codec` engine.

Operations match in the spec's order: a literal path listed after a template that also matches it (`/pets/{petId}` before `/pets/watch`) is reached through the template.

## Gotchas

- **int64 travels as a JSON string.** proto3's JSON mapping writes 64-bit integers as strings (JSON numbers cannot hold them safely), so the backend receives `{"id": "12"}` for an `integer`/`int64` field — the same as Envoy's transcoder. Backends must accept both.
- **`serviceName` must not equal a schema name** in the spec (`Pets` with a `Pets` schema): the compile refuses it.
- Mark streaming operations with `x-grpc-streaming: server|client|bidi`; they are listed in the service but answer `UNIMPLEMENTED` for now.
