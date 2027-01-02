# The `gatecast` command

**Status:** built for the release after 0.2.0 (Ryan, 2026-12-07). It's installed with the npm package (`npx gatecast …`, or `gatecast` once the package is installed globally or in a project's `node_modules/.bin`). It's TypeScript tooling around the library; the Rust runtime's own binary is `gatecast-server`.

```
gatecast proto <openapi.json> [--package <name>] [--service <name>] [--out <dir>] [--descriptor <file.binpb>] [--strict]
gatecast connect <url> [--protocol json|binary] [--token-env <VAR>] [--cookie-env <VAR>]
                 [--subscribe <topic>]... [--publish <topic> <json>]...
                 [--request <METHOD> <path> [--body <json>] [--backend <name>]] [--stdin] [--wait <ms>] [--timeout <ms>]
gatecast diagnose <url> [--prefix /_] [--token-env <VAR>] [--cookie-env <VAR>] [--timeout <ms>]
gatecast compile <plugin.ts|plugin.js> -o|--out <plugin.wasm> [--strict]
gatecast version
gatecast help [<command>]
```

Exit status:
- 0: done;
- 1: the command ran and something failed (a check, a refusal, a gateway error frame, a spec that doesn't compile);
- 2: the command was called wrongly (a missing argument, an unknown option, an unset credential variable).

## `proto`: an OpenAPI document's gRPC service

Compiles the document the way `transcode`, `grpcBackend` and `grpc_backend` compile it (`docs/TRANSCODING.md`):
- **The `.proto` source** (`descriptorSetToProto`) goes to stdout, or with `--out <dir>` into one file per proto file.
- **The binary descriptor set**, with the `google.api.http` rules in it, goes to `--descriptor <file.binpb>`. buf and protoc generate code from it.

Diagnostics go to stderr (✖ errors, ▲ warnings, and `--strict` makes warnings errors), followed by the list of rpcs.

```
gatecast proto openapi.json --package fdweb.v1 --service Api --out proto/ --descriptor proto/api.binpb
```

## `connect`: a connection from the terminal

Opens a socket offering `gatecast.json.v1` (or `gatecast.binary.v1` with `--protocol binary`). After the greeting it:
1. subscribes to each `--subscribe` topic;
2. publishes each `--publish <topic> <json>`;
3. sends the `--request`, as an RPC to the route's backend, or to `--backend <name>`.

Every frame received is printed as one JSON line on stdout, starting with the greeting. A binary frame is printed as its JSON-socket twin: a JSON or text payload as `response.body` (an answer) or `data` (a message), and anything else as `bodyBase64` / `dataBase64`. Progress goes to stderr.

**When it exits:**
- once every reply has arrived, unless it holds a subscription, reads `--stdin` (one JSON message per line, sent as is), or has `--wait <ms>`, in which case it exits after that long;
- with status 1 if a reply is a gateway error frame (429 too many in flight, 502, 504);
- with status 1 if nothing answers within `--timeout`, default 30 s.

A backend's own error status (404 and so on) is an answer, so it doesn't change the exit status.

```
gatecast connect https://messages.dev.cloud.finaldraft.com/ --token-env FD_TOKEN --request GET /v1/documents/42
gatecast connect http://localhost:3000/ --subscribe 'doc.*' --wait 60000
echo '{"topic":"room","data":{"hi":1}}' | gatecast connect http://localhost:3000/ --stdin
```

## `diagnose`: what works between here and a gateway

Prints a table of checks, ✓ passed, ✖ failed, ○ information. The exit status is 1 if any check failed. This is the terminal's counterpart of the browser's `gatecast.diagnose()`.

| Check | |
|---|---|
| reach | Any HTTP answer from the URL. |
| HTTP/3 | Whether the answer advertises `Alt-Svc: h3` (information only). |
| ready | `<prefix>/ready` answers 200 (information when not served). |
| client script | `<prefix>/client.js` redirects to its versioned URL, which answers and is immutable. |
| socket (gatecast.json.v1) | The handshake succeeds and the greeting arrives. A refusal shows the gateway's reason: the protocols the route serves, or that the credential was refused. |
| socket (gatecast.binary.v1) | The same on the binary protocol. A route that serves only JSON is information, not a failure. |

## `compile`: a plugin as a WebAssembly component

Turns a plugin written with `gatecast/plugin` into a component of the world `gatecast:module/module@0.6.0`. Both runtimes load it from their plugins folder ([`PLUGINS.md`](PLUGINS.md)). The command bundles with esbuild and componentizes with ComponentizeJS (`@bytecodealliance/componentize-js`). Both are optional peer dependencies; if either is missing, the command names it and exits 1.

```bash
gatecast compile tenant.ts -o tenant.wasm
```

If the bundle imports a Node builtin or uses a Node global (`process`, `Buffer`, `require`, `__dirname`, …), the plugin is not compiled. The command prints `warning: tenant.ts uses Node APIs (<why>); it runs only when gatecast runs under Node — gatecast-server (Rust) will refuse it` and exits 0, since the file still runs as a JavaScript plugin under Node. With `--strict` it exits 1.

## `version`

Prints:
- the package version, Node's, and the platform;
- whether the native addon loaded (with its version and ABI), and if not, why;
- whether HTTP/3 is available;
- each pub-sub transport, native or JavaScript, with its addon package version.

## Credentials

`connect` and `diagnose` take a credential only from an environment variable: `--token-env <VAR>` (a bearer token, offered as the `bearer.<token>` subprotocol) or `--cookie-env <VAR>` (a `Cookie` header). A credential on the command line would show in `ps` and in the shell's history, so there is no `--token`.

## Later

- `gatecast env`: every variable the library reads, set or not, never values, as aigile's `plugins env` does. It needs one registry of the variables first, since they're read in many places today.
- `gatecast serve --config`: the TypeScript server from a JSON config, as `gatecast-server` runs the Rust one.
- Shell completion.
