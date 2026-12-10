# Logging a backend's answers: `logUpstream`

Some backends refuse requests without logging why. `logUpstream` on a route
writes one line for each backend answer with a chosen status, carrying what the
backend sent back. The response still streams to the client unchanged; the
first bytes of its body are copied as they pass.

```ts
{ name: 'apm', shouldHandle: '/v1/', backend: 'apm', logUpstream: { statuses: [500], bodyBytes: 1024 } }
```

- **`statuses`:** exact statuses (`500`) or classes (`'5xx'`). Default `['5xx']`.
- **`bodyBytes`:** how much of the response body a line carries, 0–65536. Default 1024.
- **`true`:** the defaults.

A wrong option refuses the start, naming the route. The Rust server reads the
same option from a route's JSON (`"logUpstream"`), and the native listener
serves a route that has it.

## The line

One warning per answer, written when the body has passed (or the client went
away first):

```
fd-proxy: upstream answered 500 at=2026-12-09T21:30:00.123Z route=apm POST /v1/metrics upstream=apm-server-svc:8200 (10.0.4.17:8200) request={"content-type":"application/x-protobuf","content-encoding":"gzip","content-length":"4211"} response={"content-length":"41","content-type":"application/json"} bodyLength=41 body="{\"error\":\"…\"}"
```

- **`at`:** when the answer's head arrived, ISO 8601 in UTC.
- **`upstream`:** the backend's host, then the address of the connection that
  answered when it differs. Behind a Kubernetes Service, that is the pod.
- **`request`:** only `content-type`, `content-encoding` and `content-length`.
- **`response`:** every header except `set-cookie`, names lower-cased and sorted.
- **`bodyLength`:** the whole body's length; **`body`:** its first `bodyBytes`,
  decoded as UTF-8 (a compressed body shows as replacement characters, and
  `content-encoding` in `response` says so).

Never in the line: the query string, the request body, any other request
header (cookies, `Authorization`), the response's `set-cookie`.

TypeScript `upstream-log.ts` and Rust `gatecast_core::upstream_log` are held to
`packages/gatecast/test/fixtures/upstream-log.json`, byte for byte.
