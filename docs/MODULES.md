# Route pipelines and modules

Every proxied request runs a **pipeline**: the shared prefix (listener, router) chooses a route, and the route's **array of modules** does the rest. Both runtimes build the same array in the same order (`packages/gatecast/src/stages.ts` and `proxy.ts`; `crates/gatecast-proxy/src/stages.rs` and `compiled.rs`):

```text
respond · ipList · cors · authorize · auth:<plugin>… · allow · pathFilter · rateLimit · graphql · plugin:<plugin>… · hooks · transcode · signAws · forward
```

`auth:<plugin>` and `plugin:<plugin>` are the route's plugins, from the plugins folder ([`PLUGINS.md`](PLUGINS.md)): WebAssembly components (`engine: wasm`, portable, in both runtimes) and, under Node, JavaScript plugins.

A module is there only when the route needs it. `respond` is first so that its response phase runs last: the response phase runs in reverse over the modules the request reached, so every exit (a refusal, a hook's own answer, the backend's response) leaves through `respond`. In Rust the IP lists and the path filter run in the shared prefix before the array (`PARITY.md`).

## A route's own inventory: `allow`

`allowPaths` and `allowMethods` on a route list everything the route serves.
Anything else is answered **404** `{"error":"Not found"}` and never
forwarded.

```ts
export default { name: 'intake', shouldHandle: { host: 'apm.example.com' }, backend: 'apm', auth: 'signed',
  allowPaths: ['=/intake/v2/events', '/config/v1'], allowMethods: ['POST'] };
```

- **Paths:** the server-wide `allowPaths` rule language, matched against the
  path the route sees (after its `stripPrefix`, without the query):
  - a boundary-aware prefix (`/config/v1` also matches `/config/v1/x`, not
    `/config/v1x`);
  - a `*`/`**` glob;
  - new: `=/path`, for exactly that path.

  A rule scoped to a route (`apm:/x`) is refused here.
- **Methods:** a list of methods, case-insensitive.
- **Empty lists:** an empty list allows nothing.
- **Both:** a request must pass both lists.
- **Position:** the module runs after `authorize`. An unauthenticated caller
  still gets 401 and learns nothing about the inventory. It runs after `cors`,
  so an allowed origin's preflight is answered (`docs/CORS.md`).
- **Refusals:** each one is counted as a path refusal
  (`proxy.refusals{reason="path_filtered"}`). It is logged as a rejection
  with reason `path_denied` or `method_denied` (`docs/REJECTIONS.md`).

TypeScript `routeAllow` / `routeAllowRefusal`; Rust
`gatecast_core::paths::RouteAllow` and `gatecast_proxy::stages::AllowModule`.
`gatecast-server` reads both lists from a route's JSON.

`signAws` (`docs/AWS.md`) is the last module before `forward`. It signs the
request the backend will receive.

## Compiled once, run per request

A route's array is **compiled once**: when the server starts (the Rust listener when it binds), and again after a reconfigure. It is never built per request.

- **A module holds only what the configuration gave it.** Everything about one request reaches it through the context.
- **A reconfigure compiles a new table and swaps it in one assignment.** A request in flight keeps the table it started with, so nothing changes under it.

The context is plain data plus explicit host calls, with no closures, which is what lets it be described in WIT: `gatecast:module@0.6.0` (`wit/module.wit`, [`PLUGINS.md`](PLUGINS.md)) has the context as a record and the handle as a resource:

| Part | What it holds | Marshalled across an engine boundary? |
|---|---|---|
| Data | `method`, `path`, `headers`, `backend`, `principal`, `response`, `respondedBy` | yes |
| `locals` | Per-request state a module keeps between its two phases, as strings. Each module that keeps state gets a slot when the route compiles. `cors` keeps the origin it allowed; `transcode` keeps the call it is transcoding. | yes |
| `request`, the **request handle** | The host calls for this request. TypeScript `RequestHandle`: `url`, `header(name)` as the client sent it, `clientAddress()`, `readBody`, `bodyWasRead`, `setBody`, `deliver`, and, under Node only, `incoming`. Rust `stages::RequestHandle`: the body stream, the reply slot, the client path, the auth selector the router chose, the backend, the HTTP client. | no: it is engine-local |

`ctx.body()`, `ctx.bodyWasRead()`, `ctx.setBody()` and `ctx.deliver()` still work. In TypeScript they are methods on the context's class, and each delegates to the handle.

## Which host a module needs

Every module is **portable** or **node**. The classification describes the module as configured, not the language it is written in.

- **Portable:** the module reads the context and calls the host through the handle, so either runtime can run it.
- **Node:** the module uses Node APIs (an `IncomingMessage`, a JavaScript plugin), so it runs only when gatecast runs under Node.

| Module | Node when |
|---|---|
| router | `shouldHandle` is a function (it is handed the `IncomingMessage`), or `matchPrincipal` is not declared portable |
| cors | `origins` is a function |
| authorize | `onAuthorize` is set, or an auth method is a JavaScript plugin not declared portable |
| hooks | `onRequest` or `onResponse` is set and not declared portable |
| messaging | `onMessage`, `onConnected`, `onDisconnected` or `onTopicAuth` is set and not declared portable |
| pubsub | the transport has no native implementation (`NATIVE_PUBSUB_TRANSPORTS`) |
| `auth:<plugin>`, `plugin:<plugin>` | a JavaScript plugin from the plugins folder not declared `host: 'portable'` (a WebAssembly component is always portable) |
| every other module (`respond`, `ipList`, `pathFilter`, `rateLimit`, `graphql`, `transcode`, `forward`) | never: configuration data only |

A hook whose arguments are data only (`onRequest`, `onResponse`, the messaging hooks, `matchPrincipal`) can declare itself portable with `portable(fn)`. A plugin declares itself portable with `host: 'portable'`. The declaration is not honoured for a hook that is handed Node objects.

**Under Node**, a node module is allowed. When the route compiles, the server prints one warning per module per route through its logger, once for the life of the process:

```text
warning: hooks on route "api" uses Node APIs (onRequest); it runs only when gatecast runs under Node — gatecast-server (Rust) will refuse this route
```

The native listener hands such a route to the JavaScript pipeline (`jsOnly`). It reads which modules need Node from the route's `modules` field, which the TypeScript side writes.

**`gatecast-server`** (standalone Rust) refuses to start with such a configuration. It exits with status 2 and prints one line per module:

```text
gatecast-server: invalid configuration — hooks on route "api" uses Node APIs (onRequest); it runs only when gatecast runs under Node, so gatecast-server (Rust) refuses this route
```

It refuses a route marked `jsOnly` that names no module in the same way, reporting the module as `jsOnly`. Classification and text are pinned for both runtimes by `packages/gatecast/test/fixtures/module-hosts.json` (`test/module-hosts.test.ts`, `crates/gatecast-core/tests/module_hosts.rs`). TypeScript exports `nodeModulesOf`, `nodeModuleWarning`, `nodeModuleRefusal`, `portable` and `declaredHost`; Rust has `gatecast_core::module_host`.

## Every module in JavaScript: `engine: { modules: 'js' }`

Under Node, `startServer({ engine: { modules: 'js' } })` runs **every module in JavaScript** while the native addon stays loaded for the **listeners** only. Listening is not a module, so it stays independently switchable:

- `listener: { engine: 'native' }` keeps the native TCP listener (TLS, HTTP/1.1, HTTP/2), which hands **every** route to JavaScript, as if each were `jsOnly`. It still applies the server-wide path filter (`allowPaths`/`denyPaths`) before the hand-over, as it does for any handed-over route.
- `listener: { http3: true }` keeps the native QUIC listener; HTTP/3 requests are served by the JavaScript pipeline.
- The router, topic matching, the codec, the pub-sub transport and the forwarder all run in JavaScript, whatever the addon offers.

A setting that contradicts it is refused at startup (`EngineConfigError`), not silently overridden:

```text
forwarder: "native" contradicts engine.modules: "js", which runs every module in JavaScript — only the listener stays independently switchable. Remove one of the two.
```

That covers a server-wide stage, a route's `engine`, and `listener.router`. `http3Upstream` is refused too, because its QUIC client is native and the forwarder is a module. The only value is `'js'`; unset means each stage as configured.

The startup plan prints `engine.modules: js — every module runs in JavaScript; the listener stays as configured`, with each stage's reason `(modules)`, and the native listener's line reads `every request handed to JavaScript: engine.modules is "js": every module runs in JavaScript`. In the metrics, no `proxy.pipeline.module.duration` point has `engine="native"` and no crossing has `boundary="module"`; the listener's hand-overs appear as `boundary="listener"`.

It is a TypeScript (Node host) setting only: `gatecast-server` has no JavaScript to run modules in. The library reads no environment variable for it; a host maps its own (fd-proxy's `start:node`, for example).

## Messaging modules

A route's realtime features are modules too, in a second array per messaging route: the **messaging array**. Both runtimes build the same array in the same order (`packages/gatecast/src/messaging-pipeline.ts` and `messaging-modules.ts`; `crates/gatecast-proxy/src/control/messaging.rs`):

```text
frames · mesh · leadership · state · presence · byReference
```

The order is a contract, pinned for both runtimes by `packages/gatecast/test/fixtures/messaging-modules.json` (generated by `scripts/gen-messaging-modules-fixture.mjs`; `test/messaging-pipeline.test.ts`, `crates/gatecast-proxy/tests/messaging_modules.rs`). A module is there only when the route uses its feature:

| Module | On a messaging route when | What it does |
|---|---|---|
| `frames` | always | The gateway's own actions and frames. On a gateway without the peer mesh it answers a `signal` with `Unsupported`, so a signal is never published (its SDP carries addresses). |
| `mesh` | the peer mesh is on (`peerMesh`, docs/PEER-MESH.md) | Answers `signal`: join, leave, relay. |
| `leadership` | a route configures `leadership` (docs/LEADERSHIP.md) | A joiner of a led topic becomes a candidate, and its reply says who leads. A subscriber that leaves gives up its place. |
| `state` | a leadership rule keeps a `state` | Answers `action: "state"` on a topic with state. A joiner is sent the state and the replay after its `covers`, or `state: null`. A joiner whose state is incomplete waits for the next one. |
| `presence` | a route configures `presence` (docs/PRESENCE.md) | Answers `action: "presence"` on a topic with presence. A joiner becomes a member and is sent the list. A subscriber that leaves is no longer a member. |
| `byReference` | the route sets `messaging.byReference` (docs/BY-REFERENCE.md) | Keeps a frame larger than `minBytes` and sends a `byRef` frame in its place. |

Leadership, presence and the peer mesh are each one policy for the gateway: a rule applies to a topic whichever route declared it. So their modules are on every messaging route once the gateway has them. `byReference` is the route's own.

**What stays in the core, on every route:** authorization, limits, the subscription, the resume, holding live messages during a join, the publish (with its `sender` and `mid` stamping and the replay id), and removing `$gatecast` from everything anyone else sends (`contentMessage`, `contentPush`). These rules must hold whatever modules a route has. A frame gatecast makes is marked with the `gatecastFrame` host call, whichever module makes it. The peer mesh's unsubscribe bookkeeping (leaving the meshes of a topic no longer read) stays in the core too, because Rust does it in the registry for every removal.

### Phases

Each phase runs over the modules that have it, in the array's order.

| Phase | When | Modules |
|---|---|---|
| `action` | a client frame whose `action` a module **claims**. The claims are compiled into a table, so a frame reaches only the modules that claim its action. The first answer wins. A frame that every claimant passes on (a `state` on a topic without state, say) is an ordinary publish, as before. | `frames` (`signal`, without the mesh), `mesh` (`signal`), `state` (`state`), `presence` (`presence`) |
| `subscribe` | a join, after the subscription and the resume, before anything is sent to the joiner | `leadership`, `state` |
| `subscribed` | after the joiner was sent its frames and the held live messages, before the reply | `state`, `presence` |
| `unsubscribe` | after the subscription is removed | `leadership`, `presence` |
| `connect` | once, as a connection opens | `byReference` |

A join therefore runs in this order:

1. Hold live messages, when there is a resume or a module holds the topic (`state`).
2. Subscribe.
3. Resume.
4. `subscribe` phase.
5. Send the frames, then the held messages.
6. `subscribed` phase.
7. Reply, with `leader` when `leadership` set one.

### Compiled, and the context

The array is compiled with the HTTP arrays: at startup (Rust: when the listener binds) and after a reconfigure. A route that was not compiled then (a handler used on its own), or whose gateway features changed since, is compiled on first use. A Rust connection keeps the array of the route it opened on.

The context is plain data, and the host is reached through a handle, as for the HTTP array:

| Part | TypeScript | Rust |
|---|---|---|
| Data | `MessagingContext`: `topic`, `connectionId`, `action`, `ref`, `frame`; `MessagingJoin` (`resumeGiven`, `resumed`, `frames`, `covered`, `leader`, `stateSent`); `ConnectContext` (`messageUrl`, `push`) | `MessagingContext`: `topic`, `connection_id`, `reference`, `frame`, `join: MessagingJoin`; `ConnectContext` (`by_reference`, the rule the connection's egress keeps frames by) |
| Handle (engine-local, never marshalled) | `MessagingHandle`: `entry`, `route`, `decidePublish(message?)` | `MessagingContext::handle()`: the `ControlPlane` |
| Module | `MessagingModule`: `name`, `engine`, `host`, `claims`, `holds?`, `action?`, `subscribe?`, `subscribed?`, `unsubscribe?`, `connect?` | trait `MessagingModule`: `name`, `engine`, `claims`, `phases`, `holds`, `action`, `subscribe`, `subscribed`, `unsubscribe`, `connect` |

Exports: TypeScript `MESSAGING_MODULE_ORDER`, `MESSAGING_PHASES`, `messagingModulePlan`, `compileMessagingPipeline`, `MessagingPipeline` (`names`, `describe`, `claimed`, `holds`, and one method per phase), `MessagingPipelineTable`, `messagingPipelines`, the module factories in `messaging-modules.ts`. Rust `gatecast_proxy::control::messaging` (`MESSAGING_MODULE_ORDER`, `MessagingPhase`, `messaging_module_plan`, `compile_messaging`, `MessagingPipeline`, `MessagingModule`) and `ControlPlane::{compile_messaging, messaging_pipeline, messaging_of, messaging_action, messaging_features}`.

Every built-in messaging module is `portable`. The route hooks that messaging calls (`onTopicAuth`, `onConnected`, …) keep their own classification (the `messaging` row above).

### The WIT interface, later

The WIT messaging interface is future work. The types above are shaped so that a later interface maps onto them one for one:

- the data parts become records, and the claims a module exports become a list of strings;
- each phase becomes an exported function taking the context record. `action` returns `option<string>`, the reply frame; the other phases return the changed join record;
- the handle becomes a resource with `decide-publish`, the leadership, presence and replay calls, and `push`.

A component would then sit in the array like a built-in module, with `engine: wasm`. Today a messaging array records no `proxy.pipeline.crossings`: every messaging module is built in and runs in the engine serving the connection. Recording crossings for a messaging array comes with the first module of another engine.

## Metrics

Both runtimes record these, with the same names, units and attributes. The native listener records through its bridge to the host's meter (`docs/NATIVE-LISTENER.md`).

| Name | Type | Unit | Attributes | What |
|---|---|---|---|---|
| `proxy.pipeline.module.duration` | histogram | ms | `route`, `module`, `phase` (`request`, `response`; for a messaging module `action`, `subscribe`, `subscribed`, `unsubscribe`, `connect`), `engine` (`js`, `native`, `wasm`) | Wall time inside one module, awaits included. One point per module and phase the request reached; a response phase only for a module that has one. A messaging module records a point per phase it ran: `action` only for a frame whose action it claims, `connect` once per connection. A plain messaging route (only `frames`) records nothing for subscribes and publishes. |
| `proxy.pipeline.crossings` | counter | — | `route`, `from_engine`, `to_engine`, `direction` (`request`, `response`), `boundary` (`module`, `listener`) | Engine boundaries a request crossed: `boundary="module"` between adjacent modules of different engines (only those the request reached, each way); `boundary="listener"` for a native-listener hand-over. |
| `proxy.pipeline.crossing.duration` | histogram | ms | `route`, `from_engine`, `to_engine`, `direction`, `boundary`, `step` (`marshal`, `unmarshal`) | Time spent marshalling across a boundary. The native forwarder under TypeScript records `marshal` (JavaScript → Rust, up to the forward starting) and `unmarshal` (building the response head). A WebAssembly plugin's module records both for each call, in the phase's direction: `js`→`wasm` under Node, `native`→`wasm` in Rust. A native-listener hand-over records `marshal` (the delegate's synchronous hand-off) and `unmarshal` (turning the answer back into a response); the hand-over's `route` is the matched route, or `(unrouted)`. |
| `proxy.pipeline.compile.duration` | histogram | ms | `reason` (`startup`, `reconfigure`) | Time to compile every route's array. |
| `proxy.plugin.compile.duration` | histogram | ms | `plugin` | Compiling and linking one WebAssembly component at load (Node: transpiling with jco and compiling its core modules). |
| `proxy.plugin.instantiate.duration` | histogram | ms | `plugin` | Making one instance of a component. |
| `proxy.plugin.instances` | up-down counter | — | `plugin`, `state` (`busy`, `idle`) | Instances of each component, by state. |
| `proxy.pipeline.modules` | up-down counter | — | `host` (`portable`, `node`), `engine` (`js`, `native`: whose controller compiled them) | Modules in the compiled HTTP arrays that can run (messaging modules are not counted, and their compile is part of `proxy.pipeline.compile.duration`'s). Under the native listener, each side counts the arrays it compiled; Rust does not count a route it hands over (`jsOnly`) or its unmatched-request array, since those never run in Rust. |

The cardinality is fixed by the configuration (routes × modules × phases; routes × boundaries) and never by anything a request carries.

Recording is cheap on our side. Every attribute set is built when the route compiles and shared by every request, and nothing of ours allocates per record. The OpenTelemetry SDK's own cost per record is not ours to remove: about 460 ns in the JavaScript SDK 1.30 on an M4 Pro. Timing is decided when a route compiles:

- **TypeScript** times modules when a MeterProvider is registered. With none, it runs the untimed loop and costs nothing.
- **Rust** cannot ask whether the global provider is the no-op one. It times modules unless `telemetry::set_pipeline_metrics(false)` says otherwise, and always with the native listener's bridge. `gatecast-server` times modules only when it exports metrics (an `OTEL_EXPORTER_OTLP_*ENDPOINT` is set); with no exporter it takes the untimed loop.
- **Either runtime** can turn module timing off while keeping every other instrument: `setPipelineMetrics(false)` in TypeScript, `set_pipeline_metrics(false)` in Rust.

`proxy.pipeline.stage.duration` is **kept for the shared prefix** (`router`, and the stages outside the array). Its `stage="hooks"` series is **superseded** by `proxy.pipeline.module.duration{module="hooks"}`, and neither runtime records it any more.

Overhead, measured: [`PERFORMANCE.md`](PERFORMANCE.md#the-module-pipeline--2026-12-31).
