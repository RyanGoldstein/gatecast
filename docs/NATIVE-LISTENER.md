# The native listener

`listener: { engine: 'native' }` puts the TCP socket — and TLS, when `tls` is set — in Rust, inside the Node process. A route Rust can serve exactly as the TypeScript pipeline would is served there and never enters the JavaScript event loop; everything else is handed to the TypeScript pipeline as data and served exactly as before.

```js
await startServer({ port: 8080, handlersDir: './routes', listener: { engine: 'native' } /* , tls: { … } */ });
```

Needs `@gatecast/native`; without it the gateway serves from JavaScript, as before.

## What Rust serves, and what it hands over

Rust serves a route only when it can do so **exactly**:

- no hooks, no messaging, no transcoding, no `matchPrincipal` or per-route `authConfig`;
- `auth: false`;
- a backend that is a plain `scheme://host[:port]` (no base path, not inline);
- matched by a path string (prefix or glob) or a `host` pattern.

Routes keep the TypeScript router's precedence. Rust stops at the first route it cannot even match (a function or RegExp `shouldHandle`, a header other than `host`): it cannot know whether that route would have claimed a request, so every later route is handed over too.

Everything else is handed over: a route that is not served natively, a path no route matches, every control endpoint (`/_proxy/…`), every WebSocket and SSE connection. The kill switch (`denyPaths`) is applied in Rust first; a refused path is never handed over.

These server-wide settings turn native serving off for every route — still correct, everything handed over, the reason logged at startup: `stripPrefix`, `upstreamTls`, a default `auth`, `authPaths`, or more than one control prefix on the port.

The startup log says which routes Rust serves.

## What crosses with a handed-over request

The request is the client's, not one from the listener. It crosses as data (`src/exchange.ts` ⇄ `gatecast-napi/src/exchange.rs`) — never re-serialised as HTTP — with every connection fact:

| On `req.socket` | From |
|---|---|
| `remoteAddress`, `remotePort`, `localAddress`, `localPort` | the TCP connection |
| `encrypted`, `getProtocol()`, `getCipher()`, `alpnProtocol`, `servername` | the TLS handshake |
| `authorized`, `getPeerCertificate([detailed])` | the client certificate chain and its verification |

So `internal` auth sees the real client address, `mtls` the real certificate, and the forwarding headers carry one hop. `req.httpVersion` is what the client spoke (`1.1` or `2.0`). The body streams both ways with backpressure; trailers come back; a WebSocket upgrade is served by the server's own `upgrade` listener over a byte pipe.

## Telemetry

Each request is counted once, by the side that served it. Requests served in Rust are recorded with the host's OpenTelemetry SDK (`proxy.http.requests`, `proxy.http.request.duration`, `proxy.bytes`), reported from Rust as each finishes. Not yet bridged: their spans, and the `proxy.http.in_flight` gauge.

## Cost

Measured in `docs/PERFORMANCE.md`: a route Rust serves costs what the Rust standalone costs; a handed-over request pays about 0.2–0.4 ms more than all-JavaScript at the median. Turn it on when much of the traffic is plain proxying; leave it off when most is hooked or messaging.

## Not covered yet

- Authenticated routes are handed over (OIDC, `internal`, `signed`, `mtls` settings are not yet passed to Rust).
- `stripPrefix` and `upstreamTls` are not applied by Rust.
- Spans and the in-flight gauge for natively served requests.
- HTTP/3 keeps its own bridge (`listener.http3`), and surfaces on dedicated ports keep JavaScript listeners.
