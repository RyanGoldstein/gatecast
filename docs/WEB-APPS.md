# gatecast in a web app

Real-time messaging for a web app — subscribe, publish, request/response, across tabs — with the gateway either beside the app or inside it.

## Pick where the gateway runs

| | Separate service | Inside the app (`attachGateway`) |
|---|---|---|
| Fits | any host, serverless included (Vercel) | a long-running Node server you own (a Next.js or Express custom server) |
| Start | `startServer({ … })` on its own port | `attachGateway(server, { … })` on the app's server |
| Browser connects to | the gateway's URL (`baseUrl`) | the app's own origin, `/_gatecast` |
| Scale out | a pub-sub transport (Redis, NATS, Kafka …) between gateway instances | the same, between app instances |

`attachGateway` hands the gateway the requests and upgrades under its paths — its control prefix (`/_proxy`) and connection path (`/_gatecast`), or exactly `paths` — and leaves everything else to the app, including upgrade listeners the app adds later (Next.js's hot-reload socket). TLS and HTTP/2 stay the app server's. `startServer` is unchanged.

## The browser

```ts
import { MessageClient } from 'gatecast/client';
```

The client as a module: typed, bundled with the app, no side effects on import (safe in a server render). It connects over WebSocket (or SSE), shares one connection across the tabs of a browser through a SharedWorker, reconnects with backoff, and resubscribes. A gateway still serves the same code at `/_proxy/client.js` for a page that loads it with a `<script>` tag.

Options that matter here: `baseUrl` (the gateway; the app's own origin when attached), `path` (`/_gatecast` when attached), `controlPrefix` (when the gateway's is not `_proxy`), `token` (a function, read at every connect).

## React

```tsx
import { MessageClient } from 'gatecast/client';
import { MessageClientProvider, useTopic, usePublish, useRequest } from 'gatecast/react';

<MessageClientProvider baseUrl="" client={MessageClient} path="/_gatecast">…</MessageClientProvider>

const { isSubscribed } = useTopic('room', (message) => append(message.data));
const publish = usePublish();          // publish('room', data)
const request = useRequest();          // request({ method, path, body }) — answered by a backend
```

`useTopic` subscribes while mounted; components on the same topic share one subscription. Pass `null` as the topic to wait. Without `client`, the provider loads the gateway's script as before.

The provider is a client component (`'use client'`); render it from a server component as any other.

## Publishing from the server

- **Attached:** `import { attachedGateway } from 'gatecast/attached'` — `attachedGateway()?.publish(topic, data)` reaches this process's subscribers and, through the pub-sub transport, every other instance's. `gatecast/attached` imports nothing of the gateway, so a framework bundling server code (Next.js server actions) does not bundle the gateway.
- **Separate service:** `import { messaging } from 'gatecast/server'` publishes over HTTP to the gateway's `publish` endpoint (which needs a pub-sub transport and an authenticated surface).

## What a subscriber receives, and when

Live delivery: a message reaches the subscribers connected when it is published. A publisher never receives its own message — tabs sharing one connection are the exception handled for you (the shared connection asks the gateway to echo, so sibling tabs receive it, and drops its own copy). A client that was disconnected misses what was published meanwhile — unless the route turns on replay (`replay: true`): then, subscribing again, it receives what it missed, or a `gap` event (`useTopic`'s `onGap`) when it missed too much. See `docs/REPLAY.md`.

## Before exposing it

Every example here is anonymous and open. Before real use:

- `auth` on the route (`oidc`, `signed` for anonymous pages, `internal`, `mtls`);
- `onTopicAuth` to decide who may subscribe and publish to which topic;
- `allowedOrigins` for the browser origins that may connect.

`examples/nextjs` is the whole thing in one small app.
