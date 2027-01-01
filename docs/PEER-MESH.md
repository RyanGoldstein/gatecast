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
   startServer({ peerMesh: { candidates: 'lan' } });   // 'none' | 'lan' | 'private' | 'all'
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
   - **One browser, one member.** `MessageClient.init()` shares a single connection across all of a browser's tabs (a SharedWorker, a frame or a leader tab), so the browser is ONE mesh member and its tabs never see each other as members. `client.mesh(topic)` has the same API there: the first tab that joins runs the member (WebRTC needs a page), every tab sees its state, `peers` and messages, any tab may `send`, direct copies reach every tab subscribed, and when that tab closes the next one takes the member over (docs/SHARED-CONNECTION.md, "The peer mesh"). That is usually what an application wants. To make each tab its own member — as the example does — construct `new MessageClient({ … })` instead.

## Read-only members

A member whose publish `onTopicAuth` denies joins **read-only**: it receives everything, `mesh.writer` is `false`, and `mesh.send` throws. Check `mesh.writer` before sending (or catch), and say so in the UI — a viewer moving the mouse should not produce errors. Readers cannot relay through the gateway, and writers' clients drop anything a reader sends on a data channel, so a modified client gains nothing by ignoring the flag.

## Direct publishes

`client.publish(topic, data, { direct: true })` sends a publish by the fastest route. It is a normal publish — `onTopicAuth` decides it, replay records it, the gateway delivers it to every subscriber, mesh member or not — and the same message also goes straight to every member of the topic's joined mesh that has an open data channel:

```js
await client.subscribe('doc.42');
await client.mesh('doc.42').join();
client.publish('doc.42', { cursor: 120 }, { direct: true, ephemeral: true });
client.on('topic', 'doc.42', (msg) => draw(msg.data, msg.via));   // via: 'direct' first, else 'server'
```

- **Once, whichever comes first.** Every client publish carries a message id, `mid` (`<connectionId>.<seq>`), and both copies carry the same one. A client delivers topic messages through a filter that remembers, per sender, its highest sequence and a window of 1024 behind it (`createDeduper()`), so the first copy is delivered (`msg.via`: `'direct'` or `'server'`) and the second goes to `on('duplicate')`. A copy older than the window is delivered again rather than lost.
- **The gateway vouches for the id.** It keeps a client's `mid` only when its prefix is the publishing connection's id (by the socket or the message POST), and drops it otherwise — the publish still goes. So a member cannot make its message look like another's and get that one dropped. The backend paths (the publish endpoint, a callback, a transport) are trusted and keep theirs. Both runtimes, one fixture (`frames.json`, `mids` and `stamped`).
- **The receiver checks the copy.** A direct copy is taken only from a **writer** (a reader's channel is for receiving), only on the mesh's topic, and only with a `mid` of the sending member's own connection; its `sender` is the one the gateway stamped on that member's signals, and it carries no replay `id` and no `$gatecast` frame mark. The gateway's copy, dropped as a duplicate, still brings its replay id and sender to `on('duplicate')`.
- **Ephemeral too.** `{ direct: true, ephemeral: true }` is the direct copies plus the normal ephemeral publish (live only, never recorded). It is not the mesh's `send()`: a publish reaches subscribers that never joined the mesh, and the gateway authorizes and rate-limits it as any publish.
- **What it costs.** The gateway still sends its copy to every subscriber, so a direct publish saves latency, not gateway bandwidth: members reached directly drop the second copy themselves.
- **Collaborative editing uses it.** `client.collab(topic)` joins the topic's mesh where the gateway offers one and publishes its updates with `direct: true` (docs/LEADERSHIP.md, "Collaborative editing").
- **Routes and round trips.** `mesh.peers` lists each member with its `route` — `'direct'` (an open channel) or `'relayed'` (through the gateway) — and `rttMs`, the round trip last measured over its channel: a ping when the channel opens, and `await mesh.measure(timeoutMs)` pings every member now. `mesh.on('peers', fn)` is called with the list whenever it changes (a member came, went or changed route, or a round trip was measured).
- **On the shared connection** the browser's one member sends and receives direct copies for every tab: a tab's `publish(…, { direct: true })` goes out over the member's channels, whichever tab runs it, and a direct copy the member receives reaches every tab subscribed to the topic, once (docs/SHARED-CONNECTION.md, "The peer mesh").
- **The channel frames.** Besides `{ data }` (`mesh.send`), a member sends `{ pub: message }` (a direct copy), `{ ping: n }` and `{ pong: n }`. A member says it takes them with `pub: 1` in its `hello`, `offer` and `answer`; a member that does not say so (an older client) gets no direct copies, only the gateway's.
- **Joining at once.** A member's `hello` can arrive before the gateway's answer to this member's own; it is kept and handled once joined, so two members joining at the same moment still meet.

## Choosing candidates

| `candidates` | Direct connections | What peers learn |
|---|---|---|
| `none` | none: every message goes through the gateway, as it does for a member that cannot connect directly | nothing (no candidate, offer or answer is exchanged) |
| `lan` | members on the same network segment (host candidates); everyone else goes through the relay | nothing beyond the local network |
| `private` | members within one private network, routed segments included (host candidates, and server-reflexive ones whose address is private: `10/8`, `172.16/12`, `192.168/16`, `100.64/10`, `fc00::/7`) | addresses inside the private network |
| `all` (library default) | most pairs across the internet, using STUN | **each other's public IP address** |

This is a privacy decision about your users, not a performance setting. With `all`, every member of a topic — every collaborator on a document — can see every other member's public address. Choose `lan` (or `private` inside a corporate network, below) unless direct connections across the internet are worth that, and if you choose `all`, say so in your privacy notice.

The setting is enforced in three places: the gateway hands out no ICE servers for `lan` and `none`; it refuses (`Forbidden`) a signal carrying a candidate, or SDP with a candidate line, that the policy does not allow, and under `none` any offer, answer or candidate; and each client drops such candidates itself, sending and receiving, and removes them from SDP. An unknown value refuses to start (`gatecast-server`: the same check on its config).

**One member, relay only.** `client.mesh(topic, { direct: false })` never opens a data channel, whatever the server allows: every message from and to this member goes through the gateway, and no address leaves this browser. Use it for a user who opts out, or a page that must not use WebRTC. The member still sees every message, once, and the others reach it through the relay.

**The mesh is the topic's.** Joining needs a live subscription to the topic (the gateway authorized the read there, through `onTopicAuth`), and every signal is decided as a publish to the topic: a writer may relay and send, a reader only receives. The signals cross pods on the same transport as the topic's messages (a directed transport delivers them to each member's callback URL). ⚠ Each signal a member receives is gatecast's own frame, ending with `"$gatecast": true`, and the browser client reads a signal only with it when the greeting says `frames: 1`, so nobody can feed a mesh a signal by publishing one to the topic; a signal at the publish endpoint or a member's callback URL is another instance's, trusted as the deployment is (docs/LEADERSHIP.md, "Only the gateway's frames"). Turning the mesh off for a deployment is `candidates: 'none'` (the relay stays) or no `peerMesh` at all.

## Corporate networks

Who meets whom in a mesh is decided by the **topic**, not by the network: every member subscribed to the topic (and allowed by `onTopicAuth`) is introduced to every other, wherever it connects from. Addresses only decide whether a pair can talk directly or goes through the relay. So to have the people of one organization meet, put them on a topic of their own — `onTopicAuth` scoping a topic to a tenant, for example (`ctx.topic.startsWith('tenant.' + tenantOf(ctx.principal) + '.')`) — and they find each other on every segment, every site, and from home; nobody from another tenant ever joins.

Whether they then connect **directly** depends on what their browsers offer:

- **`lan` works within one network segment only.** Chrome, Edge and Safari hide a page's local address behind an mDNS name (`<uuid>.local`) unless the page has camera or microphone permission. mDNS resolves by multicast, which routers do not forward, so two members on different subnets (two floors, two VLANs, a VPN pool) cannot resolve each other's host candidates and fall back to the relay. Within one segment they connect.
- **Across routed segments: `private`, with STUN inside the network.** A STUN server on the internal network (the gateway's own `stun`, reachable on a private address) gives each browser a server-reflexive candidate with its real private address, which routes between segments. `candidates: 'private'` allows exactly those (and host candidates), so members on different subnets connect directly while no public address is exchanged. Point members at it with `peerMesh.iceServers: [{ urls: 'stun:stun.internal.example.com:3478' }]`. A public STUN server sees the NAT's public address instead, and `private` drops that.
- **Managed browsers can show the real local address.** The Chrome and Edge policy `WebRtcLocalIpsAllowedUrls` (a list of origins) makes the browser offer its real local addresses, instead of mDNS names, to those origins. With it, host candidates route across segments with no STUN, under `lan` or `private`.
- **Members outside the network** (at home, on a guest network) reach the others through the relay under `lan` and `private`; nothing about the internal network leaves it.

## Deploying STUN

`all` needs a STUN server, and `private` across routed segments needs one inside the network. The gateway can be its own: `stun: { port: 3478 }` answers RFC 5389 Binding requests on UDP (no TURN, no authentication — a Binding response only tells callers their own address). Point members at it with `peerMesh.iceServers: [{ urls: 'stun:stun.example.com:3478' }]`. Any public STUN server works too. The same listener in Rust: `gatecast-server` `stun: { port, host }` / `STUN_PORT`, and embedded, `ServerOptions.stun` (`gatecast_proxy::stun`).

What the deployment has to get right:

- **UDP must reach the gateway.** A layer-7 HTTP load balancer will not carry it; use a network load balancer with a UDP listener, or a host port.
- **The client's source address must survive.** STUN reports the address the datagram arrived from. Anything that source-NATs UDP on the way in (a proxy, a load balancer without source preservation, Kubernetes `externalTrafficPolicy: Cluster`) makes every client learn the *same* wrong address, and direct connections quietly fail while the relay hides it. On Kubernetes use `externalTrafficPolicy: Local`, or a load balancer that targets pod IPs directly.
- **Health checks** for a UDP target need a TCP or HTTP port of their own.

## Troubleshooting

- **Peers show `relayed`, never `direct`.** Expected with `none` or `direct: false`, and across NATs or routed segments with `lan` (see *Corporate networks*). With `all`: check that STUN is reachable over UDP and that the source address is preserved (above). Symmetric NATs and strict firewalls always fall back to the relay.
- **No `peer` events at all.** Both members must subscribe to the topic before `mesh.join()`, and both must be separate connections: two tabs of one browser on the shared connection are one member (see *One browser, one member*).
- **`mesh.send` throws.** The member is read-only — `onTopicAuth` denied its publish.
- **A revoked user still receives.** It should not: revocation sends `bye` and members close their channels. If it does, the revocation did not reach the gateway that holds the connection — check the pub-sub transport between instances.
