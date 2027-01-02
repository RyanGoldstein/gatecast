# Plugins: the plugins folder

A **plugin** is a module you add to routes without rebuilding gatecast. It
comes from a folder both runtimes read (`pluginsDir`):

- **WebAssembly components** (`.wasm`) run in both runtimes, sandboxed:
  `gatecast-server` runs them with wasmtime, and the TypeScript gateway
  (`startServer`) runs them through jco. One file gives the same results in
  both (`packages/gatecast/test/cross-runtime/plugins.parity.test.ts`).
- **JavaScript plugins** (`.js`, `.mjs`, `.cjs`) run only under Node,
  in-process and without a sandbox. `gatecast-server` refuses them and names
  the command that compiles one.

Native dynamic libraries are not plugins and will not be. Rust has no stable
ABI, and a library that links its own async runtime cannot share the host's
(`docs/dynamic-plugins.md`).

A plugin is one or two modules of the route's compiled array
(`docs/MODULES.md`):

```text
respond · cors · authorize · auth:<name>… · rateLimit · graphql · plugin:<name>… · hooks · transcode · forward
```

| phase | module | runs | answers |
|---|---|---|---|
| `authenticate` | `auth:<name>` | after the route's own authentication | `pass`; `allow(principal)` (the caller, `via` the plugin); `unauthenticated` (401); `deny(status, reason)` |
| `on-request` | `plugin:<name>` | on the way in, before the route's hooks | `continue` (with the context as the phase left it); `reply(status, headers, body)`; `deny(status, reason)` |
| `on-response` | `plugin:<name>` | on the way out, only over the backend's response (`respondedBy` is `forward`) | the same |

A route runs the plugins it names, in the order given:

```jsonc
// gatecast-server config (and ROUTES)
{ "pluginsDir": "/etc/gatecast/plugins",
  "routes": [{ "name": "api", "path": "/api/**", "backend": "api", "plugins": ["tenant", "audit"] }] }
```

```ts
// TypeScript: startServer({ pluginsDir }) and a route handler
export default { name: 'api', shouldHandle: '/api/**', backend: 'api', plugins: ['tenant', 'audit'] };
```

If a route names a plugin the folder does not have, gatecast refuses to start
and names it. A route that names plugins when no folder is configured is also
refused.

## Writing one

In TypeScript, use `gatecast/plugin`, which uses no Node APIs:

```ts
import { definePlugin, next, reject, respond } from 'gatecast/plugin';

export default definePlugin({
  name: 'tenant',
  host: 'portable',                       // for a .js plugin: it uses no Node APIs
  authenticate(ctx) {                     // a principal, null (401), reject(…), or undefined (no opinion)
    return ctx.headers['x-api-key'] === 'k1' ? { id: 'svc-1', claims: { scope: 'read' } } : undefined;
  },
  onRequest(ctx, request) {
    if (!ctx.headers['x-tenant']) return reject(400, 'no tenant');
    if (ctx.path === '/health') return respond(200, 'ok', { 'content-type': 'text/plain' });
    ctx.headers['x-tenant-checked'] = '1';
    ctx.local = ctx.headers['x-tenant'] as string;   // kept for onResponse
    return next;
  },
  onResponse(ctx, request) {
    ctx.response!.headers['x-tenant'] = ctx.local ?? '';
    return next;
  },
});
```

- Phases are synchronous. A component cannot wait on the host. Instead its
  host calls block the plugin, and the gateway keeps serving other requests.
- `request.body()` reads the request body on first call. A plugin that never
  calls it leaves the request streaming to the backend. `request.setBody(…)`
  replaces the body. `request.responseBody()` and
  `request.setResponseBody(…)` do the same for the response in `onResponse`.
- `request.url()` is the request's path as routing left it, without the
  query. `request.clientAddress()` is the client's address; behind trusted
  proxies it is the forwarded one.
- A phase that answers (`respond`, `reject`) changes nothing else: its
  changes to `ctx` are dropped.
- `reject(status, reason)` sends the client `status` and
  `{"error":"Forbidden"}`. The reason goes to the log only.

### Compiling it to a component

```bash
gatecast compile tenant.ts -o tenant.wasm
```

The command bundles the plugin with esbuild and builds the component with
ComponentizeJS (`@bytecodealliance/componentize-js`). Both are optional peer
dependencies, loaded only by this command. If either is missing, the command
names it and says how to install it.

⚠ ComponentizeJS 0.25 depends on `@bytecodealliance/jco`, which depends on
TypeScript 6 under the alias `typescript-compiler-api`. npm hoists that alias
to the top of `node_modules`, and its `tsc` command can replace your own
project's `tsc` in `node_modules/.bin`. After installing ComponentizeJS, run
`npx tsc -v` and check the version. If it is wrong, nest the alias under jco
in your lockfile, as this repository's `package-lock.json` does.

The component targets the world
`gatecast:module/module@0.6.0`, and `fetch` works through
`wasi:http` (see the sandbox below).

**Node APIs are caught at compile time.** The bundle is checked for imports of
Node builtins (`node:fs`, `fs`, `path`, …) and for free uses of Node globals
(`process`, `Buffer`, `require`, `module`, `exports`, `__dirname`,
`__filename`, `global`, `setImmediate`, `clearImmediate`). A local variable
with the same name is not flagged. If the bundle has any, it is not compiled
and the command prints the same wording as a route's node module:

```text
warning: tenant.ts uses Node APIs (imports node:fs, process); it runs only when gatecast runs under Node — gatecast-server (Rust) will refuse it
```

The command then exits 0, because the file still runs as a JavaScript plugin
under Node. With `--strict` it exits 1.

### In any other language

A component is any `.wasm` built against `wit/module.wit`, which ships in the
npm package (`gatecast/wit/module.wit`) and in the crate
(`crates/gatecast-components/wit/module.wit`). The Rust fixture
(`crates/gatecast-components/tests/guest`) is a complete example: it uses
`wit-bindgen` and targets `wasm32-wasip2`. `node scripts/build-plugin-fixtures.mjs`
rebuilds it.

## The contract (WIT)

`package gatecast:module@0.6.0`, world `module`, exports `plugin` (`describe`
returns the name and phases) and `http` (the three phases). The context is a
record: method, path, headers (name/value pairs, lower-case, one pair per
value), backend, principal (`claims` as JSON object text), response head,
`responded-by`, and `local`, the plugin's own per-request value. The request
handle is a `resource` owned by the host. It is never marshalled.

When a component loads, it is checked against the world. Each of these is
refused, naming the file:

- a file that is not a component: `plugin X is not a WebAssembly component: …`;
- a component that does not export the world: `plugin X does not implement the world gatecast:module/module@0.6.0`;
- a component built against another version, or importing something the host
  does not provide: `plugin X imports what gatecast does not provide (gatecast:module/module@0.6.0): …`;
- an empty name, or two files with the same name.

Later releases add the messaging phases as another exported interface and
more `phase` cases. The HTTP phases keep this shape.

## What the host checks

Whatever a plugin hands back is checked before it is used, the same way in
both runtimes (`plugins/values.ts` ⇄ `gatecast_core::plugin_values`, pinned
by `test/fixtures/plugin-values.json`):

- a status in 100–599;
- header names that are tokens, and header values that are visible ASCII,
  space or tab;
- a method that is a token, and a non-empty path with no spaces;
- claims that are a JSON object;
- a principal with an id.

A plugin that traps, runs past its time limit or hands back something
invalid fails the request with **500 `{"error":"plugin failed"}`**. The
reason goes to the log only.

If a principal comes back unchanged (same id, claims and `internal`), the
host keeps the one it had, with its token (and, in TypeScript, its `via`). A
changed or new principal carries no token, and in TypeScript its `via` is
the plugin's name.

## The sandbox (components)

A component gets nothing it is not granted:

| | granted |
|---|---|
| files | none (no preopened directory) |
| environment variables, arguments | none |
| sockets (TCP, UDP, name lookup) | none |
| outgoing HTTP (`wasi:http/outgoing-handler`, `fetch`) | only to `pluginLimits.allowHttp` |
| clocks, random | yes |
| stdout, stderr | discarded |

The limits apply to every component, with the same names in both runtimes:

| TypeScript `pluginLimits` / gatecast-server `pluginLimits` | gatecast-server env | default | meaning |
|---|---|---|---|
| `memoryBytes` | `PLUGIN_MEMORY_BYTES` | 128 MiB | the largest linear memory an instance may grow to |
| `timeoutMs` | `PLUGIN_TIMEOUT_MS` | 100 | wall time for one phase call. A component that runs past it is stopped and its instance discarded |
| `instances` | `PLUGIN_INSTANCES` | 16 | instances of one plugin running at once. Further callers wait |
| `allowHttp` | `PLUGIN_ALLOW_HTTP` (comma-separated) | none | authorities outgoing HTTP may reach: `host:port` exactly, or `host` on any port. Case-insensitive; IPv6 in brackets; no wildcards (`test/fixtures/plugin-http-allow.json`) |

The folder itself is `pluginsDir` (gatecast-server config and `startServer`),
or the env variable `PLUGINS_DIR` for gatecast-server.

How each host enforces them:

- **Rust (wasmtime, crate `gatecast-components`).** Components are compiled
  once at load and pre-linked (`InstancePre`). Instances come from the
  pooling allocator, whose memory ceiling is `memoryBytes`, and are reused
  across requests. Calls are async, so a blocked host call yields the thread.
  The time limit is enforced by epoch interruption (a 2 ms tick) plus a wall
  timeout around the call. An instance that traps or times out is dropped.
- **Node (jco).** A component is transpiled by `@bytecodealliance/jco-transpile`
  in memory at load, so the folder holds only `.wasm` with no build step for
  Node. Before compiling, each core module's memory declaration is capped at
  `memoryBytes`. Each instance runs in its own worker thread, pooled up to
  `instances`. A host call that needs the event loop (reading a body) blocks
  the worker, never the event loop: the two threads talk over a
  `SharedArrayBuffer` with `Atomics.wait`. At `timeoutMs` the worker is
  terminated, which stops a runaway loop, and a new instance replaces it on
  demand. Needs `@bytecodealliance/jco-transpile` and
  `@bytecodealliance/preview2-shim`, both optional peer dependencies. If they
  are missing, the start fails with the install command.

JavaScript plugins have no sandbox and no time limit. They are trusted
application code, like a route's hooks.

## Under Node: JavaScript plugins

A `.js` file in the folder is imported directly and classified by the engine
rule (`docs/MODULES.md`): `node` unless it declares `host: 'portable'`. A
node one gets the node-module warning under its module names
(`auth:<name>`, `plugin:<name>`). It runs through the same conversions as a
compiled component (`toComponentExports`), so it sees the same context.

Because it runs in-process, the host cannot block for a body that has not
arrived. When a phase asks for one, the host reads the body and runs the
phase again from the start on a fresh copy of the context. So a phase must
not have side effects before it reads the body. A phase written to be
compiled must not have them anyway.

A `.ts` file is refused: build it to `.js`, or compile it. Other files (a
README) are ignored.

## Loading and reconfiguring

- **At startup** both runtimes read the folder, load every plugin, check
  every route's `plugins` against it and then compile the pipelines. Any
  failure refuses the start.
- **On a reconfigure** (`POST <control>/config`):
  - The TypeScript gateway reads the folder again if its files changed (name,
    size or modification time) and compiles every route against the new set.
    If the new folder does not load, or no longer has a plugin a route names,
    the set in force is kept and the reason logged. Requests already in
    flight finish on the old instances.
  - `gatecast-server` has no route reconfigure. It reads the folder at
    startup only; restart it to pick up a change.
- The native TCP listener under Node hands a route with plugins to
  JavaScript (reason `plugins`). The napi addon carries no WebAssembly host.

## Metrics

Both runtimes:

- The plugin's modules record `proxy.pipeline.module.duration` with
  `engine="wasm"` (or `js` for a JavaScript plugin).
- The pipeline counts its crossings into and out of them
  (`proxy.pipeline.crossings`).
- Each component call records its `marshal` and `unmarshal` steps as
  `proxy.pipeline.crossing.duration`: js→wasm under Node, native→wasm in Rust.
- The host records:
  - `proxy.plugin.compile.duration` (ms, by `plugin`): transpiling/compiling
    and linking at load;
  - `proxy.plugin.instantiate.duration` (ms, by `plugin`): making one
    instance;
  - `proxy.plugin.instances` (up-down, by `plugin` and `state`: `busy`,
    `idle`).

What a plugin costs is in `docs/PERFORMANCE.md` ("Plugins").
