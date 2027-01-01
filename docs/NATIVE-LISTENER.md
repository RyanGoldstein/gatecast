# The native listener

`listener: { engine: 'native' }` puts the TCP socket — and TLS, when `tls` is set — in Rust, inside the Node process. A route Rust can serve exactly as the TypeScript pipeline would is served there and never enters the JavaScript event loop; everything else is handed to the TypeScript pipeline as data and served exactly as before.

```js
await startServer({ port: 8080, handlersDir: './routes', listener: { engine: 'native' } /* , tls: { … } */ });
```

Needs `@gatecast/native`; without it the gateway serves from JavaScript, as before.

## What Rust serves, and what it hands over

Rust serves a route only when it can do so **exactly**:

- no hooks (`onAuthorize` included), no messaging, no transcoding, no `matchPrincipal` or per-route `authConfig` (a `graphql` guard is fine: it runs in Rust too);
- no auth, or auth by built-in methods only (below);
- a backend that is a plain `scheme://host[:port]` (no base path, not inline);
- matched by a path string (prefix or glob) or a `host` pattern.

Routes keep the TypeScript router's precedence. Rust stops at the first route it cannot even match (a function or RegExp `shouldHandle`, a header other than `host`): it cannot know whether that route would have claimed a request, so every later route is handed over too.

Everything else is handed over: a route that is not served natively, a path no route matches, every control endpoint (`/_/…`), every WebSocket and SSE connection. The kill switch (`denyPaths`) is applied in Rust first; a refused path is never handed over.

More than one control prefix on the port turns native serving off for every route: still correct, everything handed over, the reason logged at startup.

`stripPrefix` and `upstreamTls` are applied in Rust exactly as in JavaScript. That covers the stripped path that hooks and backends see, the proxy's client certificate and the CAs it trusts for backends, and the `forward` headers. Those carry the caller's verified certificate in Node's `getPeerCertificate()` form, are stripped from every request, and are set only from a certificate the TLS layer verified. `test/cross-runtime/upstream-tls.parity.test.ts` compares what a backend receives from each listener and from `gatecast-server`.

### Authenticated routes

Rust authenticates a route itself when every method the route may be asked for is one Rust performs exactly as the JavaScript plugin would. "Every method" means the route's own, the server default (`auth`) when it names none, and the default again when `authPaths` has rules, since a rule can require it on any route.

- **Built-in methods only:** `oidc`, `internal`, `signed` and `mtls`, as the package ships them. A plugin of the same name from `authPluginsDir` or `authPlugins` is a different plugin, and its routes are handed over. So are routes using any custom method.
- **Settings Rust reads exactly:** each method's `authConfig` section is given to Rust, and Rust says which methods it can perform with them (`nativeAuthMethods`). An unknown field, a value JSON does not carry unchanged, an `http://` JWKS that is not loopback, an unknown token source, an empty issuer or audience, `oidc` without `jwksUri`, or `signed` without keys and an audience: that method is not performed natively, and every route needing it is handed over. ⚠ A setting Rust cannot read always means handing over, never serving with less checking.
- `oidc` allows no clock skew, as the JavaScript verifier does. `gatecast-server` allows 60 s.
- `principalHeader` names (and `claimsName`) are passed through, so the same headers are stripped from every request and set from the verified principal.

`test/native-auth.parity.test.ts` sends the same requests to a server on each listener and compares the replies and the headers the backend receives. It covers missing, expired, not-yet-valid, wrong-audience, wrong-issuer, forged, unsigned and misplaced tokens, `signed` tokens refused for each reason, `mtls` with no certificate and with one not allowed, `internal` from a source not allowed, `authPaths`/`publicPaths` boundaries, and 401 against 503.

The startup log says which routes Rust serves.

## What crosses with a handed-over request

The request is the client's, not one from the listener. It crosses as data (`src/exchange.ts` ⇄ `gatecast-napi/src/exchange.rs`) — never re-serialised as HTTP — with every connection fact:

| On `req.socket` | From |
|---|---|
| `remoteAddress`, `remotePort`, `localAddress`, `localPort` | the TCP connection |
| `encrypted`, `getProtocol()`, `getCipher()`, `alpnProtocol`, `servername` | the TLS handshake |
| `authorized`, `getPeerCertificate([detailed])` | the client certificate chain and its verification |

So `internal` auth sees the real client address, `mtls` the real certificate, and the forwarding headers carry one hop. `req.httpVersion` is what the client spoke (`1.1` or `2.0`). The body streams both ways with backpressure; trailers come back; a WebSocket upgrade is served by the server's own `upgrade` listener over a byte pipe.

## HTTP/3

With `listener: { engine: 'native', http3: true }`, the native listener serves QUIC as well (on `http3BindPort`, else `http3Port`, else the TCP port, over UDP; docs/HTTP3.md), using the same TLS material and the same pipeline as its TCP. A route Rust serves over TCP is served in Rust over HTTP/3, and everything else is handed over as data, as over TCP. Handed-over requests report HTTP version `3` and TLS 1.3 with ALPN `h3` to JavaScript; QUIC carries no client certificate. Without the native listener, HTTP/3 still reaches the JavaScript pipeline as HTTP/1.1 over an in-memory pipe (`h3-socket.ts`).

On `stop()` both protocols drain on one schedule. Each QUIC connection is sent GOAWAY (RFC 9114 §5.2): requests already accepted finish, and the connection is then closed, so an idle connection no longer holds the drain for its whole timeout. `test/native-h3.test.ts` compares the two listeners over real HTTP/3 and pins the drain.

## Telemetry

Each request is recorded once, by the side that served it, with the host's OpenTelemetry SDK. A request served in Rust gets everything the JavaScript pipeline records: the same instruments with the same attributes (`proxy.http.*`, `proxy.http.in_flight`, `proxy.backend.*`, `proxy.bytes`, …) and the same spans (`proxy.http.request`, with `proxy.forwardRequest` under it). Rust queues them, and they are applied in batches (`native-telemetry.ts`, `telemetry_bridge.rs`). A handed-over request leaves the in-flight count the moment it is handed over, and its Rust span is dropped, so the JavaScript pipeline records it exactly once.

The backend's `traceparent` names Rust's client span, so the host's span must carry Rust's id. At start, the listener checks whether the host's SDK allows that; the startup line says which mode applies (`spans: …`):

- `exact`: the OpenTelemetry JS SDK (1.x, 2.x). Spans take Rust's ids, and traces link exactly.
- `flattened`: any other SDK, with a warning at start. The backend receives the caller's `traceparent` unchanged, so its spans hang off the caller's span. The proxy's spans keep their own nesting.
- `off`: the host records no spans.

The pipeline metrics (`docs/MODULES.md`) reach the host's meter the same way: each route's module durations, the compile, the module count, and every hand-over as an engine crossing (`proxy.pipeline.crossings`, `proxy.pipeline.crossing.duration`).

`test/native-telemetry.test.ts` compares a native-listener server with a JavaScript one against a real SDK.

## Cost

Measured in `docs/PERFORMANCE.md`: a route Rust serves costs what the Rust standalone costs; a handed-over request pays about 0.2–0.4 ms more than all-JavaScript at the median. Turn it on when much of the traffic is plain proxying; leave it off when most is hooked or messaging.

## Not covered yet

- Routes using custom auth plugins, `onAuthorize`, `matchPrincipal` or per-route `authConfig` are handed over.
- Surfaces on dedicated ports keep JavaScript listeners.
