# Peer mesh: a practical guide

Browsers subscribed to the same topic can send each other messages **directly** over WebRTC data channels. The gateway does the signalling and relays for any pair that cannot connect directly. The reference — every rule about who may join and send — is the *Peer Mesh* section of `packages/gatecast/README.md`; this guide is how to get it running and deployed.

Use it for ephemeral, latency-sensitive traffic: cursors, selections, presence. Durable changes still go through `publish` — mesh messages have no history, no ordering across members, and never reach backends or server-side topic handlers.

## Run the example

```bash
npm run build -w gatecast
node examples/peer-mesh/server.mjs
```

Open `http://localhost:8080` in **two tabs** and move the mouse: each tab draws the other's cursor, and the log shows `joined`, then `direct` once the data channel is open. Checked on 2026-11-24 in Chromium: two tabs connected directly with no ICE servers (`candidates: 'lan'`), and every message arrived once, marked `via: 'direct'`.

The example is three files:

| File | What it shows |
|---|---|
| `server.mjs` | a gateway with `peerMesh: { candidates: 'lan', iceServers: [] }`, and a tiny backend serving the page |
| `handlers/app.js` | one route on `/`: page loads go to the backend; a WebSocket on the same path becomes a messaging connection (`messaging: true`) |
| `index.html` | connect, subscribe, `mesh.join()`, send on mouse move, draw what arrives |

## Wiring it into an application

1. **A route that allows messaging**, authenticated in anything real:

   ```js
   export default { shouldHandle: '/', backend: 'app', auth: 'oidc', messaging: true,
     onTopicAuth: (ctx) => canRead(ctx.principal, ctx.topic) };
   ```

   Joining needs a live subscription, so `onTopicAuth` decides who may *read* a topic; the same hook's **publish** decision makes a member a writer or read-only. Make it fail closed — with no hook every action is allowed.

2. **The mesh option** on the server (see [Choosing candidates](#choosing-candidates)):

   ```js
   startServer({ peerMesh: { candidates: 'lan' } });
   ```

3. **In the browser**, after subscribing:

   ```js
   const client = MessageClient.init({ baseUrl: 'https://messages.example.com', transport: 'websocket' });
   client.onConnect(async () => {
     await client.subscribe('document.42');
     const mesh = client.mesh('document.42');
     await mesh.join();
     mesh.on('message', ({ data, from, sender, via }) => { /* via: 'direct' | 'relay' */ });
     mesh.on('peer', ({ connectionId, state }) => { /* joined | direct | relayed | left */ });
     if (mesh.writer) mesh.send({ cursor: 120 });
   });
   client.connect();
   ```

   - **`baseUrl` is required.** `connect()` without one only logs a warning and does nothing.
   - **`from`** is the sending connection; **`sender`** is its *verified* principal — empty when the route is unauthenticated. Key per-peer state on `from`, show `sender` to users.
   - **One browser, one member.** `MessageClient.init()` shares a single connection across all of a browser's tabs (a SharedWorker), so the tabs are one mesh member and never see each other. That is usually what an application wants. To make each tab its own member — as the example does — construct `new MessageClient({ … })` instead.

## Read-only members

A member whose publish `onTopicAuth` denies joins **read-only**: it receives everything, `mesh.writer` is `false`, and `mesh.send` throws. Check `mesh.writer` before sending (or catch), and say so in the UI — a viewer moving the mouse should not produce errors. Readers cannot relay through the gateway, and writers' clients drop anything a reader sends on a data channel, so a modified client gains nothing by ignoring the flag.

## Choosing candidates

| `candidates` | Direct connections | What peers learn |
|---|---|---|
| `lan` | members on the same network (host candidates); everyone else goes through the relay | nothing beyond the local network |
| `all` (library default) | most pairs across the internet, using STUN | **each other's public IP address** |

This is a privacy decision about your users, not a performance setting. With `all`, every member of a topic — every collaborator on a document — can see every other member's public address. Choose `lan` unless direct connections across the internet are worth that, and if you choose `all`, say so in your privacy notice. The setting is enforced on both ends: in `lan` mode the gateway hands out no ICE servers and clients filter candidates themselves.

## Deploying STUN

`all` needs a STUN server. The gateway can be its own: `stun: { port: 3478 }` answers RFC 5389 Binding requests on UDP (no TURN, no authentication — a Binding response only tells callers their own address). Point members at it with `peerMesh.iceServers: [{ urls: 'stun:stun.example.com:3478' }]`. Any public STUN server works too.

What the deployment has to get right:

- **UDP must reach the gateway.** A layer-7 HTTP load balancer will not carry it; use a network load balancer with a UDP listener, or a host port.
- **The client's source address must survive.** STUN reports the address the datagram arrived from. Anything that source-NATs UDP on the way in (a proxy, a load balancer without source preservation, Kubernetes `externalTrafficPolicy: Cluster`) makes every client learn the *same* wrong address, and direct connections quietly fail while the relay hides it. On Kubernetes use `externalTrafficPolicy: Local`, or a load balancer that targets pod IPs directly.
- **Health checks** for a UDP target need a TCP or HTTP port of their own.

## Troubleshooting

- **Peers show `relayed`, never `direct`.** Expected across NATs with `lan`. With `all`: check that STUN is reachable over UDP and that the source address is preserved (above). Symmetric NATs and strict firewalls always fall back to the relay.
- **No `peer` events at all.** Both members must subscribe to the topic before `mesh.join()`, and both must be separate connections (see *One browser, one member*).
- **`mesh.send` throws.** The member is read-only — `onTopicAuth` denied its publish.
- **A revoked user still receives.** It should not: revocation sends `bye` and members close their channels. If it does, the revocation did not reach the gateway that holds the connection — check the pub-sub transport between instances.
