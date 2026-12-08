# gatecast in a web app

Real-time messaging for a web app — subscribe, publish, request/response, across tabs — with the gateway either beside the app or inside it.

## Pick where the gateway runs

| | Separate service | Inside the app (`createServer` / `attachGateway`) |
|---|---|---|
| Fits | any host, serverless included (Vercel) | a long-running Node server you own (a Next.js or Express custom server) |
| Start | `startServer({ … })` on its own port | `createServer({ … }, app)` in place of `http.createServer`, or `attachGateway(server, { … })` on a server you already have |
| Browser connects to | the gateway's URL (`baseUrl`) | the app's own origin, `/_` |
| Scale out | a pub-sub transport (Redis, NATS, Kafka …) between gateway instances | the same, between app instances |

`attachGateway` hands the gateway the requests and upgrades under its paths — its control prefix (`/_`) and connection path (`/_`), or exactly `paths` — and leaves everything else to the app, including upgrade listeners the app adds later (Next.js's hot-reload socket). TLS and HTTP/2 stay the app server's. `startServer` is unchanged.

### `createServer`: a drop-in Node server

```ts
import { createServer } from 'gatecast';

const server = await createServer({ hooks: { messaging: true, auth: 'app', onTopicAuth, replay: true }, authPlugins }, app);
server.gatecast.on('connect', (info) => …);              // also: disconnect, subscribe, unsubscribe, publish
server.gatecast.on('topic', 'chat.*', (topic, message) => …);   // every message on matching topics
await server.gatecast.publish('chat.1', { text: 'hi' });
server.listen(3000);
```

It is a Node `http.Server` (an `https.Server` with `https: { key, cert }`): requests and upgrades gatecast does not own reach the app through Node's own `request` and `upgrade` events, so Express (`createServer(options, app)`), Next.js (`(req, res) => handle(req, res)`) or a plain handler run unchanged. gatecast's events and methods are on `server.gatecast` — `on`, `publish`, `revoke`, `gateway`, `stop` — not on the server's own events, which Node already uses. A listener that throws is logged and never reaches a connection. The option callbacks (`onClientConnect`, `onClientSubscribe`, …) keep working beside the events.

#### HTTP/2 and HTTP/3, on several ports: `ports`

```ts
const server = await createServer({
  https: { key, cert },
  ports: { 443: ['1.1', '2', '3'], 8080: ['1.1'] },
}, app);
server.listen(() => console.log(server.gatecast.addresses()));
```

WebSockets ride HTTP/2 too (RFC 8441, extended CONNECT), so a browser on an HTTP/2 connection opens the gateway's socket on a stream of it instead of a separate HTTP/1.1 connection; the same upgrade handling serves it, refusals included. Both runtimes, on every listener that speaks HTTP/2.

`ports` says which HTTP versions each port serves. `1.1` and `2` share a TCP listener: over TLS, ALPN picks; without TLS, HTTP/2 is told apart by its preface (prior knowledge, what gRPC clients send; browsers never use HTTP/2 without TLS). Naming `2` on a plaintext port is that choice made explicitly; `startServer`'s single listener makes it with `h2c: true` (off by default since 0.4.0). `3` is a UDP (QUIC) listener, on the same number or another. The long form takes more per port: `[{ port: 80, versions: ['1.1'], tls: false }, { port: 443, versions: ['1.1', '2', '3'], host?, advertise? }]` — `tls` defaults to whether `https` is given; `host` binds TCP only (an HTTP/3 entry may not have one); `advertise` is the port `Alt-Svc` names for HTTP/3, when a load balancer publishes another.

- Every version reaches the app and gatecast the same way: one `http.Server` serves them all, and never listens itself. An HTTP/3 request arrives as an in-memory HTTP/1.1 connection carrying the QUIC client's address, so `req.httpVersion` is `1.1`; `protocolVersion(req)` says `3`. WebSockets use HTTP/1.1 over TCP, and RFC 9220 over HTTP/3.
- Browsers find HTTP/3 through `Alt-Svc`: every response on a TLS port carries `h3=":<port>"; ma=86400` when an HTTP/3 listener runs — the one on the same number, else the first.
- `listen()` (no port) binds every listener and calls back when all are bound; `listen(3000)` throws. `close()` closes them all: HTTP/2 sessions get GOAWAY, the QUIC listener drains. `server.address()` is the first TCP listener; `server.gatecast.addresses()` lists each, TCP and UDP.
- Refused at `createServer`, not at `listen`: an unknown version, a port without versions or listed twice, `tls` without `https`, HTTP/3 without `https` (or with `tls: false`, a `host`, or a key or cert that is not one inline PEM), and HTTP/3 where gatecast's native addon is not available for the platform.

Without `ports`, `createServer` is Node's own server as before: HTTP/1.1, on whatever `listen` is given.

## The browser

```ts
import { MessageClient } from 'gatecast/client';
```

The client as a module: typed, bundled with the app, no side effects on import (safe in a server render). It connects over WebSocket (or SSE), shares one connection across the tabs of a browser through a SharedWorker, reconnects with backoff, and resubscribes. A gateway still serves the same code at `/_/client.js` for a page that loads it with a `<script>` tag.

Options that matter here: `baseUrl` (the gateway; the app's own origin when attached), `path` (`/_` when attached), `controlPrefix` (when the gateway's is not `_`), `token` (a function, read at every connect).

A page that loads the served script gets everything under one name, `window.gatecast`:

| | |
|---|---|
| `gatecast.MessageClient` | the client above (`window.MessageClient` is an alias); also `Message`, `Channel`, `SharedConnection` |
| `gatecast.session(options)` | the page's session token: minted on the site, handed to each host, kept fresh, cleared by `signOut()` (`docs/SESSION.md`, "In the browser") |
| `gatecast.createSession(options)` | a session of its own, not the page's |
| `gatecast.diagnose()` | a table of what works between the page and its gateways: reach, mint, hand-over, connection |
| `gatecast.served` | the gateway that served the script: `{ baseUrl, prefix, path }` |

`<prefix>/client.d.ts` types all of it. A bundled app imports the same from `gatecast/client`: `MessageClient`, `createSession`, `diagnose`.

**Caching.** Each served file has a versioned URL, `<prefix>/client.<hash>.js` (and `worker.<hash>.js`, `client.<hash>.d.ts`), where the hash is the first 16 hex digits of the SHA-256 of the bytes. A versioned URL is cached for a year (`public, max-age=31536000, immutable`). `<prefix>/client.js` answers 302 to the current versioned URL, cached five minutes, so a page keeps one fixed script URL and picks up a new build within five minutes. The client loads its worker by the worker's versioned URL. A hash the serving process does not have (a page from another build, mid-rollout) gets that process's current bytes with `no-cache`, so nothing wrong is cached. `worker.js` and `client.d.ts` answer directly, cached five minutes, and every bundle carries its hash as its `ETag`.

## Fetch over the socket

The page's existing HTTP calls can travel over its gatecast WebSocket with one line. Code that calls `fetch`, axios with its fetch adapter, and the clients Orval generates all keep working unchanged:

```js
gatecast.interceptFetch({ match: '/api/', stripPrefix: '/api' });
```

`gatecast/client` exports the same `interceptFetch`.

**What happens to a call:**
- **A matching call:** it becomes an RPC on the page's connection (the `MessageClient` singleton, or `client`). The response comes back as an ordinary `Response`, with the backend's status, headers and body: JSON, text or bytes.
- **Request bodies:** strings, JSON, forms, `Blob`, `ArrayBuffer` and typed arrays are all carried. Text travels as text and anything else as bytes. On a binary socket the bytes travel without base64.
- **Anything else:** a call that doesn't match goes over the network untouched, and gatecast never reads its body.
- **No open WebSocket:** a matching call made while the WebSocket isn't open (connecting, reconnecting, or an SSE connection) also goes over the network, unless `whenDisconnected: 'error'` is set.

**Options:**

| Option | |
|---|---|
| `match` | Which calls go over the socket: `/path` prefix (on the page's origin), URL prefix, RegExp on the URL, a function of the URL and method, or a list. |
| `stripPrefix` / `path` | The path the backend is given. Default: the URL's path and query. |
| `backend` | The gateway backend (a function backend such as `appBackend`, or a URL backend). Default: the route's. |
| `client` | The connection. Default: the `MessageClient` singleton, looked up on each call. |
| `timeoutMs` | Default 30 000. |
| `whenDisconnected` | `network` (default) or `error`. |

**Failures:**
- A refusal by the gateway (429 too many in flight, 502, 504 timeout) is a `Response` with that status, a JSON `{ error }` body and `x-gatecast-error: 1`.
- No answer at all (the socket closed, `timeoutMs`) rejects with a `TypeError`, as a network failure does, so existing retry logic treats it the same way.
- An `AbortSignal` is honoured.

**One axios instance, or Orval with axios:** axios uses `XMLHttpRequest` unless told otherwise, so give it the fetch adapter. Either of these works:

```ts
export const axios = Axios.create({ baseURL, timeout, adapter: 'fetch' });
// with interceptFetch, or without patching window.fetch at all:
export const axios = Axios.create({ baseURL, timeout, adapter: 'fetch', env: { fetch: createFetch({ match: '/api/', stripPrefix: '/api' }) } });
```

axios's own `timeout` aborts through the signal. Orval's fetch client calls `fetch`, so `interceptFetch` covers it with no change.

**On the server:** the call is a socket RPC, so it reaches the route's backend with the connection's verified principal (`docs/FUNCTIONS.md`), plus the headers the page sent (an `Authorization` header included). With `appBackend(app)` it never leaves the process.

## React

```tsx
import { MessageClient } from 'gatecast/client';
import { MessageClientProvider, useTopic, usePublish, useRequest } from 'gatecast/react';

<MessageClientProvider baseUrl="" client={MessageClient} path="/_">…</MessageClientProvider>

const { isSubscribed } = useTopic('room', (message) => append(message.data));
const publish = usePublish();          // publish('room', data)
const request = useRequest();          // request({ method, path, body }) — answered by a backend
```

`useTopic` subscribes while mounted; components on the same topic share one subscription. Pass `null` as the topic to wait. Without `client`, the provider loads the gateway's script as before.

Session tokens: `session` on the provider — options with `scriptUrl` (the served script's `gatecast.session(options)`), or an instance from `createSession` with a bundled `client` — and `useSession()` for its state, `signOut` and `fetch`:

```tsx
<MessageClientProvider scriptUrl={messagesScriptUrl} session={{ hosts: [apmUrl, metricsUrl] }}>…</MessageClientProvider>

const { state, signOut, fetch } = useSession();   // state.status: 'active', 'signed-out', …
```

The prop is followed: pass it once the user has signed in (and drop it on sign-out) and the provider makes the connection again with the new session — no reload. Options are compared by value, so an inline object is fine; an instance by identity, so keep one per sign-in (`useMemo`).

The provider is a client component (`'use client'`); render it from a server component as any other.

## Publishing from the server

- **Attached:** `import { attachedGateway } from 'gatecast/attached'` — `attachedGateway()?.publish(topic, data)` reaches this process's subscribers and, through the pub-sub transport, every other instance's. `gatecast/attached` imports nothing of the gateway, so a framework bundling server code (Next.js server actions) does not bundle the gateway. The gateway is found through a process-wide global, so every bundle's copy of the module reaches the one the server attached.
- **Separate service:** `import { messaging } from 'gatecast/server'` publishes over HTTP to the gateway's `publish` endpoint (which needs a pub-sub transport and an authenticated surface).

## Webhooks

```ts
await createServer({
  hooks: { messaging: true, replay: { maxAgeMs: 24 * 3_600_000 } },
  webhooks: { path: '/hooks', topic: 'hooks.{1}', maxBodyBytes: 1_048_576, allowCidrs: [] },
}, app);
server.gatecast.on('webhook', (hook) => verifyAndHandle(hook.headers, hook.body));   // body: the exact bytes
```

A `POST /hooks/<channel>/<anything>` is answered `202` at once. The app receives it (`onWebhook`, or the `webhook` event): the path after `/hooks`, the kept headers (`headers`, lowercased; default: the common GitHub, Bitbucket, GitLab and Atlassian signature and event headers plus `content-type` and `user-agent`), the body byte for byte, and when it arrived. With `topic`, it is also published — `data: { method, path, headers, body (base64), receivedAt }` — with an `id` when the topic is recorded, so an installation that cannot be reached (behind NAT) subscribes to it, resuming after a restart. `{1}`, `{2}` … are path segments; a segment that is not a plain name (letters, digits, `_`, `-`) is `404`, so no request reaches another topic. Refused: `405` not POST, `403` outside `allowCidrs`, `413` over `maxBodyBytes` (1 MiB by default). The gateway verifies no signature — the app does, from the exact bytes. ⚠ Kept headers are published: a provider's shared-token header (`x-gitlab-token`) reaches every subscriber of the topic.

`gatecast-server` takes the same `webhooks` block (or `WEBHOOKS` as JSON); it needs a `topic` and control endpoints. Rust's `start_server` takes `ServerOptions.webhooks`.

## A subscriber on a server (Node)

`gatecast/client` runs in Node 22+ on the runtime's own WebSocket: pass `baseUrl` (there is no page origin) and, if the route authenticates, `token`. A subscriber that must survive restarts stores the `id` of each message it handles and, in its next process, resumes from it:

```ts
const client = new MessageClient({ baseUrl, path: '/_', token: () => serviceToken() });
client.on('topic', 'hooks.ryan', (m) => { handle(m.data); store(m.id); });
client.on('gap', (topic) => fullSync(topic));             // missed more than the gateway kept
client.on('connect', () => client.subscribe('hooks.ryan', { since: stored() }));
client.connect();
```

The client does not resubscribe by itself after a reconnect; subscribing in `on('connect')` does, and resumes from the last id it received.

## What a subscriber receives, and when

Every gatecast socket offers the protocol it speaks — `gatecast.json.v1` (JSON envelopes in text frames), which the served client and `gatecast/client` offer for you — and a socket offering none the route serves is refused at the handshake (400, naming what it serves; `docs/TYPED-STREAMS.md`). A hand-written client: `new WebSocket(url, 'gatecast.json.v1')`.

Bytes: `publish(topic, bytes, { contentType, filename, correlationId, meta })` and `request({ body: bytes })` take a `Uint8Array` (or `ArrayBuffer`); a received message with a payload has `bytes` beside its metadata. On the default JSON socket they travel as `dataBase64`; `new MessageClient({ protocol: 'binary' })` speaks `gatecast.binary.v1` and carries them as raw bytes, on a route with `protocols: ['json', 'binary']`. `correlationId` ties a payload to another message — publish the JSON message and its attachments with the same one (`docs/TYPED-STREAMS.md`).

Live delivery: a message reaches the subscribers connected when it is published. History is off unless the route turns it on — for an embedded gateway, `hooks: { …, replay: true }` (or limits and topic patterns, docs/REPLAY.md); then messages carry an `id`, including those the server publishes. A publisher never receives its own message — tabs sharing one connection are the exception handled for you (the shared connection asks the gateway to echo, so sibling tabs receive it, and drops its own copy). A client that was disconnected misses what was published meanwhile — unless the route turns on replay (`replay: true`): then, subscribing again, it receives what it missed, or a `gap` event (`useTopic`'s `onGap`) when it missed too much. See `docs/REPLAY.md`.

## Before exposing it

Every example here is anonymous and open. Before real use:

- `auth` on the route (`oidc`, `signed` for anonymous pages, `internal`, `mtls`) — or the app's own check, as an `authPlugins` entry (below);
- `onTopicAuth` to decide who may subscribe and publish to which topic;
- `allowedOrigins` for the browser origins that may connect.

An app that already knows its users checks them itself — its session cookie (a same-origin WebSocket or EventSource carries it), or an API token sent as the `bearer.` subprotocol (`tokenTransport: 'subprotocol'` on the client):

```ts
await attachGateway(server, {
  authPlugins: [{
    name: 'app',
    authenticate: async (req) => userFromSession(req.headers.cookie)
      ?? userFromToken(bearerSubprotocol(req.headers['sec-websocket-protocol'])),  // { id, claims } or null
  }],
  hooks: {
    messaging: true,
    auth: 'app',
    onTopicAuth: ({ principal, topic }) => topic.startsWith(`app.user.${principal?.id}.`),
  },
});
```

A `null` refuses the connection (403) before it opens; `onTopicAuth` receives the principal the plugin returned.

`examples/nextjs` is the whole thing in one small app; `npm run check` there starts it in development and in production and checks pages, `/_` and Next's hot-reload socket on the one port.
