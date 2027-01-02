# HTTP/3

How a gateway serves HTTP/3 is in the package README ("HTTP/3") and `docs/NATIVE-LISTENER.md`. This page covers running behind a load balancer that passes QUIC through.

## The bound port and the advertised port

Two numbers, which may differ when a load balancer maps ports:

| | TypeScript `listener` | Rust `ServerOptions.http3` (`Http3Settings`) | `gatecast-server` config / env | Default |
|---|---|---|---|---|
| Advertised in `Alt-Svc` (`h3=":<port>"`) | `http3Port` | `port` | `tls.http3Port` / `H3_PORT` | 443 (a warning when the TCP port isn't 443) |
| Bound for UDP | `http3BindPort` | `bind_port` | `tls.http3BindPort` / `H3_BIND_PORT` | the advertised port when it is set, else the TCP port |
| `Alt-Svc` `ma=` | `altSvcMaxAge` | `alt_svc_max_age` | `tls.altSvcMaxAge` / `ALT_SVC_MAX_AGE` | 86400 |

So `http3Port` alone is bound **and** advertised: the port clients are told is the one served. Set `http3BindPort` only when the load balancer listens on one port (the advertised one) and forwards to another. The startup line names both: `HTTP/3 listening on udp/<bound>, advertised in Alt-Svc as :<advertised>`.

⚠ Before this release, TypeScript bound `http3BindPort`, else the TCP port, ignoring `http3Port`: a gateway given only `http3Port` advertised a port it did not listen on, and browsers' HTTP/3 attempts failed back to TCP. `gatecast-server` already bound `H3_PORT`.

**Rust, embedded.** `gatecast_proxy::handler::start_server` serves HTTP/3 when `ServerOptions.http3` is set (the `http3` feature; TLS material is required, else it refuses to start). `Http3Settings { port, bind_port, alt_svc_max_age, quic_server_id, quic_config_rotation }` take the TypeScript meanings above and below; the QUIC listener follows certificate renewals as TCP does and drains with the rest of the server. Pinned by `crates/gatecast-proxy/tests/start_server_listeners.rs`, `crates/gatecast-server/tests/config_tls.rs` and `packages/gatecast/test/alt-svc.test.ts` ("the bound port").

## Which responses carry `Alt-Svc`

With HTTP/3 on, both runtimes add `Alt-Svc: h3=":<advertised>"; ma=<altSvcMaxAge>` to **every answer of a route's module array**, whoever produced it:

- a forwarded response;
- a module's own answer: a hook's `respond(…)`, a plugin's reply, a CORS preflight (so a `/_/health` a hook answers carries it);
- a module's refusal: authentication (401/403), the route's IP lists and allow lists, a route-scoped path rule, rate limits (429), GraphQL;
- the forwarder's classified failure (502, 503, 504);
- the router's no-route 404.

A response that already names `alt-svc` keeps its own, once: a backend's own `Alt-Svc`, or one a hook sets. (TypeScript sets the header in `createProxyHandler` before any module runs, and Node's `writeHead` gives the response's own headers precedence; Rust adds it where the array delivers, `with_alt_svc`, only when the response has none.)

What is answered **before** any route carries none: the control endpoints (`/_/ready`, `/_/publish`, …), the session endpoint, webhooks, a realtime connection's admission (SSE, WebSocket) and the server-wide path filter and IP lists. `createServer({ ports })` is the exception: its TLS ports add it to every response they carry, gatecast's own included.

⚠ Until this release Rust added it to forwarded responses only (overwriting a backend's own), so a hook's answer, a refusal or a 502/503 carried none. Pinned by `test/cross-runtime/alt-svc.parity.test.ts`, `test/alt-svc.test.ts` and `crates/gatecast-proxy/tests/forwarding.rs`.

## Behind an AWS NLB

An AWS Network Load Balancer's `QUIC` or `TCP_QUIC` listener passes QUIC through to its targets without decrypting it. `TCP_QUIC` carries HTTPS on TCP 443 and QUIC on UDP 443 with one listener. So the gateway terminates TLS itself for both, on one port (`tls`, plus `listener.http3`, with UDP on the TCP port's number). It routes each QUIC packet by the **server ID** inside its destination connection ID. With `listener.quicServerId`, every connection ID the gateway issues carries that ID in the layout the NLB reads:

```
byte 0       the config rotation (top 3 bits, default 0) and 16, the length of the rest (low 5 bits)
bytes 1–8    the server ID
bytes 9–16   8 random bytes
```

**Configuration.** A gateway without `quicServerId` issues the QUIC library's own connection IDs, which the NLB can't route.

```ts
startServer({
  tls: { cert: '/tls/tls.crt', key: '/tls/tls.key' },
  listener: { http3: true, quicServerId: process.env.AWS_LBC_QUIC_SERVER_ID },
  …
});
```

- **`quicServerId`:** the target's 8-byte server ID, in either of AWS's two spellings:
  - base64, as the AWS Load Balancer Controller injects it into the pod (`AWS_LBC_QUIC_SERVER_ID`, e.g. `MS59owmI8pk=`);
  - `0x` and 16 lowercase hex digits, as the target registration API writes it.
  A value that is neither, or isn't 8 bytes, refuses to start, naming it.
- **`quicConfigRotation`:** 0–6 (7 means "unroutable" in QUIC-LB). Default 0.
- **`gatecast-server`:**
  - env mode: `QUIC_SERVER_ID`, or `AWS_LBC_QUIC_SERVER_ID` when it's unset, plus `QUIC_CONFIG_ROTATION`;
  - config mode: `tls.quicServerId` and `tls.quicConfigRotation`.
- **Both TypeScript listeners:** the option works on the JavaScript listener and on the native one (`listener.engine: 'native'`).
- **Old addons are refused:** an addon from an earlier release would ignore the option, so starting refuses.

**Pinned** by `crates/gatecast-http3/tests/quic_lb.rs`, which checks the connection IDs on the wire. A relay between a real HTTP/3 client and the server reads the destination connection ID of every packet the client sends (handshake and short-header packets alike), and each is 17 bytes carrying the server ID.

### What the NLB requires, and what it costs

- **17 bytes exactly.** The NLB drops a non-Initial long-header packet (Handshake, 0-RTT) whose destination connection ID is any other length, so a handshake stalls silently. It can look fine with small certificates, because the client's Handshake packets then ride inside the Initial-led datagram, which is exempt.
- **One server ID per target, unchanged while registered.** With IP targets, the AWS Load Balancer Controller assigns and registers them. Its webhook needs the namespace label `elbv2.k8s.aws/quic-server-id-inject: enabled` and the pod annotation `service.beta.kubernetes.io/aws-load-balancer-quic-enabled-containers: <container>`.
- **No QUIC draining.** Once a target deregisters, packets carrying its server ID are dropped, so every pod replacement (rollout, node drain, spot reclaim) ends its QUIC connections and clients reconnect. The gateway's own drain still sends HTTP/3 GOAWAY and closes connections with CONNECTION_CLOSE, so clients learn of it at once rather than timing out.
- **QUIC v1 only, IPv4 target groups only, no security groups on the NLB.** TCP health checks reach the TCP listener on the same port.
- **Watch** the CloudWatch metric `QUIC_Unknown_Server_ID_Packet_Drop_Count`: it rises when packets carry server IDs the NLB doesn't know (stale or wrong ones).
- **⚠ Byte 0.** AWS documents it as "the config rotation ID". The low five bits here follow the QUIC-LB draft's length self-description. Confirm against a real NLB before production: a handshake with a large certificate chain succeeds, and the drop metric stays at zero.

## Certificate renewals

The QUIC listener reads its certificate when it starts, and (from the release after 0.2.0) also follows renewals: when the certificate files change, new QUIC handshakes get the new certificate, as new TCP connections do, and connections already open keep theirs.
- **TypeScript:** `watchTlsFiles`.
- **Rust:** `ReloadingTls::follow`, `CertificateHandle`.
- **The native addon:** `Http3Listener.setCertificate`.

A pair that fails to load, most likely half-written, keeps the previous certificate and is retried on the next check. Inline PEM can't change, so there's nothing to watch.
