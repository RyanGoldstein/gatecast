# One connection per browser (design, for approval)

**Status:** approved by Ryan 2026-12-07; built (all four cases), not yet released. Target: gatecast 0.4.0.

**Goal:** a browser holds one gateway connection, however many tabs of the
site are open. The served `client.js` chooses how, and the app does not
change: `MessageClient.init({ session })` and `useMessageClient()` return a
client with today's API, backed by a shared connection.

## Why today's code gives one socket per tab

`SharedConnection.create` (`src/browser/client.ts`) falls back to a per-tab
`MessageClient` in either of these cases:
- **a `session` is given.** A session's functions cannot be passed to a worker;
- **the gateway is on another origin.** A SharedWorker script must be
  same-origin with the page.

fd-web has both: it passes a session, and the gateway is
`messages.<env>.cloud.finaldraft.com` while the page is
`<env>.cloud.finaldraft.com`. Each tab therefore counts against the
per-user connection limit.

## The choice `client.js` makes

The first of these that works:

1. **SharedWorker, same origin.** The gateway is the page's origin. The
   worker loads from `<prefix>/worker.js`, as it does today.
2. **SharedWorker, through a frame.** The gateway is on another origin. A
   hidden 1×1 iframe loads `<gateway><prefix>/frame.html?origin=<page origin>`,
   a small page served by the gateway. The frame starts the SharedWorker,
   which is same-origin with it, and hands the worker's port to the tab; the
   tab then talks to the worker directly.
3. **Leader tab.** No SharedWorker is available (Chrome for Android before
   148, some other mobile browsers), or the worker or the frame did not
   answer within 5 s (the same client object falls back).
   The tabs elect one leader with Web Locks. The leader holds the socket, and
   the other tabs talk to it over a BroadcastChannel on the page's origin. No
   frame is needed.
4. **One socket per tab:** today's behaviour, kept as the last resort.

### Choosing a mode from JavaScript (tests)

- **The option:** `shared: 'auto' | 'worker' | 'frame' | 'leader' | false`,
  default `'auto'`.
  - A named mode forces that path. If the browser can't run it, the client
    connects one socket per tab and says so in `diagnose()`.
  - `false` is one socket per tab.
- **A page-wide override that beats the app's option:**
  `localStorage['gatecast.shared']`, or `window.gatecastShared` set before
  `client.js` loads. The Verifier sets it in a Playwright `addInitScript` and
  runs each mode against the unchanged fd-web build.
- **Reading which mode is active:** `client.sharedMode` (`'worker'`,
  `'frame'`, `'leader'` or `'tab'`), `client.isLeader` in leader mode, and the
  same in `gatecast.diagnose()`.

### Why the frame works

- **Storage partitioning doesn't split the tabs.** Browsers key a frame's
  SharedWorker, locks and BroadcastChannel by (frame origin, top-level site).
  The top-level site is the same for every tab of the app, so every tab's
  frame reaches the same worker.
- **The handshake carries the cookie.** The frame and the page are the same
  site. The worker's handshake to the gateway is same-origin and carries the
  gateway's host-only session cookie, which `session` already hands over with
  its `PUT`.
- **The worker's own connection is same-origin.** The SharedWorker runs on the
  gateway's origin, so its WebSocket's `Origin` is the gateway's own host,
  which an allowlist of app pages never lists. The gateway admits a request
  whose `Origin` is its own (the host it reached, over the scheme it arrived
  on) whatever the allowlist says (0.4.2).
- **Only allowed origins get the port.** The gateway serves the frame only
  when it has an origin allowlist (`allowedOrigins`; fd-proxy's
  `WEB_ORIGINS`) that does not admit `*`, and only to a page naming an
  allowed origin; `frame-ancestors` lists exactly the allowlist, so no other
  site can embed it. The frame posts the port only to the origin named, and
  the tab accepts it only from the gateway's origin and its own iframe.

## The hub

One module, the hub, holds the socket. It runs in the SharedWorker (cases 1
and 2) or in the leader tab (case 3). Tabs reach it over a port: a
MessagePort for the worker, or the BroadcastChannel with tab ids for the
leader.

Today's worker relays raw frames to every port. The hub has to do more,
because tabs now share one connection's state:
- **Subscriptions are counted.** The hub subscribes a topic when its first
  tab asks and unsubscribes when its last tab leaves or closes, so one tab
  cannot drop another tab's subscription. Topic messages go only to the tabs
  subscribed to that topic.
- **Replies go to the tab that asked.** `_ref` values (pub-sub acks,
  `request()`) carry a per-tab prefix, and the hub routes each reply to its
  tab. The browser client's refs are 128 random bits (RPC refs
  `r<seq>-<random>`), and a topic message carries its publisher's `_ref` only
  in an `echo: true` publisher's own copy.
- **One `connectionId` per browser.** A directed message reaches every tab,
  and each tab passes it to its own handlers. Presence counts one browser,
  not one tab per user.
- **Reconnect is the hub's job.** It resubscribes the counted topics itself,
  and tabs see `disconnect` / `connect` as they do now. Between the two a
  tab has no `connectionId` (`null`, as `MessageClient`). That includes a
  leader handover, even when the leader tab was killed without a word: a
  tab that moves to a new hub is disconnected until that hub connects it.
- **Closed tabs are noticed.** A tab that closes without saying so (crash,
  discard) is found by a port that throws, or by the leader's heartbeat for
  the BroadcastChannel. Its subscriptions are released.
- **Topic leadership is the browser's** (docs/LEADERSHIP.md, "In the
  browser"). It is per connection, and the hub holds the one connection: a
  tab's `leadership(topic)` opens the hub's (calls `leadership`,
  `leadershipClose`, `setState`), and the hub's `leadership` event passes
  `change`, `state` and `stateWanted` to every tab that opened it, so
  `stateWanted` may fire in several tabs. A tab opening it later is given the
  leader and the last state the connection was told (forgotten when the
  hub's connection unsubscribes the topic or joins it afresh). Each
  `leadership()` call in a tab is a handle of its own; the tab gives the
  hub's leadership back when its last handle closes.
- **`whileLeader` work runs in one tab.** The leadership is the browser's,
  but work an app runs while leading (`lead.whileLeader(start)`) runs in one
  tab only: the hub keeps, per topic, the tabs that asked, in order (calls
  `answer`, `answerClose`; one ask per `whileLeader` handle); the first runs
  it, and when it stops asking or its tab goes, the next is told (event
  `collab`, `kind: 'answerer'`, `work: 'lead'`). Kept apart from collab's
  answering tab.
- **Presence is the browser's** (docs/PRESENCE.md). Membership is per
  connection, so the browser is one member of a topic however many tabs
  subscribe. A tab's `presence(topic)` opens the hub's (calls `presence`,
  `presenceClose`); the hub's `presence` event passes the whole member list
  (or `null` when cleared) to every tab that opened it, and each tab works out
  its own `join`, `leave`, `update` and `change` from it; `you` marks the
  browser's member in every tab. `set(data)` from any tab (call
  `presenceSet`) sets the browser's data: the last one set wins. Each
  `presence()` call in a tab is a handle of its own; the tab gives the hub's
  back when its last handle closes. An app wanting one member per tab uses
  `shared: false`.
- **A tab's publish reaches the other tabs.** The gateway never sends a
  connection its own publishes, so the hub hands a tab's publish to the other
  tabs subscribed to the topic (`via: 'tab'`). On a topic where the
  connection's publishes were already accepted, it does so at once, as the
  publish goes, and again with the replay id from the ack, which the tabs drop
  as a copy (same `mid`) but hand to `on('duplicate')`, so collab still counts
  it for `covers`. On any other topic only after the ack, so no tab is shown a
  publish the gateway refuses. A refusal (`forbidden`) and a reconnect forget
  what was accepted.
- **Frames by reference are fetched in the hub** (docs/BY-REFERENCE.md, "The
  client"): the hub's client resolves them in order before passing anything
  on; a failed fetch's `error` (with `byRef`, `topic` and `status`) goes to
  every tab, and the hub's client joins that topic again.
- **Collaborative editing** (docs/LEADERSHIP.md, "Collaborative editing").
  Each tab's `collab(topic)` keeps its own document; the tabs share the
  connection, its subscription and its leadership. The hub keeps, per topic,
  the tabs that opened collab, in order (calls `collab`, `collabClose`):
  - **The first tab answers** for the browser's leadership: it sets the state
    (on `stateWanted`, on takeover, on its timer, on close). The others
    ignore those. When it closes or its port goes, the next tab is told it
    answers (event `collab`, `kind: 'answerer'`).
  - **A tab opened later asks its siblings** for their document (call
    `collabSync`): the connection is already subscribed, so the gateway sends
    it no state. The hub asks the other tabs (`snapshotWanted`); each sends its
    document once it is synced (`collabSnapshot`, passed on as `snapshot`),
    and the new tab applies each as a state (applying one twice changes
    nothing) and is synced with the first. With no sibling, it judges its join as a client
    of its own would.
  - A tab's updates reach the other tabs by the hub's local delivery, above;
    `subscribe(topic, { since })` and `{ fresh: true }` from a tab re-subscribe
    the hub's connection (once at a time, however many tabs ask).
- **The peer mesh is the browser's** (below, "The peer mesh"): one member
  per topic, run in one tab, shared by every tab.

## The peer mesh

`client.mesh(topic)` works on the shared connection with the API it has on a
connection of its own (docs/PEER-MESH.md): `join`, `leave`, `send`, `state`,
`writer`, `members()`, `peers` (each member's `route` and `rttMs`),
`measure`, and `on('message' | 'peer' | 'peers')`. `collab(topic)` joins it
by itself, and `publish(topic, data, { direct: true })` from any tab uses it.

- **One member per browser.** Mesh membership is per connection, and the hub
  holds the one connection, so the browser is one member of a topic's mesh
  however many tabs join. A SharedWorker has no WebRTC, so the member runs in
  a page: the hub keeps, per topic, the tabs that joined, in order (calls
  `meshJoin`, `meshLeave`), and the first runs a real `PeerMesh`
  (`mesh.runsMesh`). Its signals cross the hub's socket (call `meshSignal`),
  and the signals the gateway sends go to it (event `mesh`,
  `kind: 'signal'`): in the worker and frame modes the hub relays them
  between the gateway and that tab; in the leader mode it need not be the
  leader. ⚠ Only that tab may signal or deliver: another tab's call is
  refused (`not_host`), so the browser never has two members.
- **The other tabs share it.** The hub passes them its state, writer flag
  and peers (call `meshView`, event `kind: 'view'`) and its messages and peer
  events (`meshEvent`); what they send goes through it (`meshSend`,
  `meshMeasure`). A tab's `join()` resolves once the member has joined. A
  `measure()` from such a tab resolves with the next view (or at its
  timeout).
- **Handover.** When that tab leaves or closes (or its port goes), the hub
  says `bye` for it, so the gateway takes the connection out of the mesh and
  the peers close its channels, and the next tab is told to run one
  (`kind: 'host'`): it joins with a new peer id, and the peers negotiate new
  channels with it. When the leader tab closes, the connection itself
  changes: each tab's mesh joins again on the new hub once its connection is
  up and has the topic again. Signals that arrive during a handover are
  dropped; the peers meet the new member by its `hello`.
- **Direct copies reach every tab.** A direct copy the member receives,
  checked by its `PeerMesh` (a writer's own `mid`, this topic, the sender the
  gateway stamped), goes to the hub (`meshDeliver`), which checks the topic
  and `mid` again, strips `id`, `_ref`, `action`, `$gatecast` and `via`, and
  delivers it to every tab subscribed to the topic, the one that runs the
  member included, `via: 'direct'`. Each tab delivers it once by its `mid`;
  the gateway's copy goes to `on('duplicate')`.
- **Direct sends from any tab.** `publish(topic, data, { direct: true })`
  from any tab goes to the gateway by the hub's client, which hands the same
  message (same `mid`) to the member (`kind: 'publish'`) to send over its
  open channels.
- **The rules are unchanged.** The gateway decides the member's `hello` as a
  publish (writer or reader) and checks every signal as it does for any
  member; the member's `PeerMesh` takes nothing a reader writes to its
  channels. A read-only browser sends nothing directly, from any tab:
  `mesh.send` throws in every tab, the hub refuses a `meshSend` (`forbidden`)
  and hands a direct publish to the member only when it joined as a writer.
  Signals are read only with the gateway's frame mark, as on any connection.
- **Options.** The member's `MeshOptions` (`direct`, `iceServers`,
  `RTCPeerConnection`) are those of the tab that runs it.
- **Not on a binary socket.** As on a connection of its own, `collab` joins
  no mesh over `gatecast.binary.v1`, which carries no signal.

## Tabs without a shared connection

Tabs that each have a connection of their own (`shared: false`, the
`tab` fallback, or a browser with the shared connection unavailable) still
deliver each other's publishes at once: each `MessageClient` in a page opens
a BroadcastChannel named for its gateway connection
(`tabChannelName(<origin, prefix and path>)`, so only clients of the same
gateway meet), posts its publishes there with their `mid`, and a sibling
subscribed to the topic delivers the copy at once (`via: 'tab'`) and drops
the gateway's by its `mid` (to `on('duplicate')`, with the replay id and the
sender the gateway vouches for). Ephemeral publishes too.

- **⚠ Trust.** A BroadcastChannel reaches only pages of the same origin (and
  storage partition). All tabs of one origin are one trust domain: they share
  its cookies and storage, so any of them could open a connection and
  publish as the user. The client still never lets a tab show its siblings
  what the gateway would refuse it:
  - **The writer rule.** A tab posts copies on a topic only once the gateway
    accepted a publish of its own connection on it (the first publish on a
    topic goes by the gateway only); a refusal (`forbidden`, `unauthorized`)
    or a reconnect forgets that.
  - A sibling delivers a copy only on a topic it is subscribed to.
  - A copy carries no `sender` and no replay `id`, and `id`, `sender`,
    `_ref`, `action` and `$gatecast` are stripped from what arrives: those
    are the gateway's to say.
  - Not covered: an `onTopicAuth` that decides by the content of each
    publish. A tab whose earlier publish was accepted shows its siblings the
    next at once; if the gateway then refuses it, the siblings have seen it.
    Such a deployment sets `tabChannel: false`.
- **Off:** `new MessageClient({ tabChannel: false })`. It is on by default in
  a page (where `document` exists), off elsewhere (Node, a worker); the
  shared connection's hub does the same for its tabs itself.
- **The building block:** `createTabChannel(name)` — `post(topic, message)`,
  `on(handler)`, `close()` — and `createDeduper()` for an app's own.

## As an SDK

Every piece is exported from `gatecast/client`, and `MessageClient.init`
puts them together with defaults. An app can use the defaults, replace one
piece, or assemble its own:

| Piece | Default | What it is |
|---|---|---|
| `createHub(options)` | — | The connection owner: one `MessageClient` plus the tab registry. Runs anywhere: a worker, a leader tab, a test. |
| `HubLink` | — | How a tab and the hub exchange messages: `{ post, onMessage, close }`. Built in: `messagePortLink(port)` and `broadcastLink(channel, tabId)`. |
| `SharedClient` | — | A tab's client over a link, with `MessageClient`'s API. |
| `SharedStrategy` | `worker`, `frame`, `leader`, `tab` | `{ name, available(options), open(options) }`, where `open` answers a client. `shared` takes a name, `false`, or a strategy object. |
| `chooseStrategy(options)` | the order above | Picks the first available strategy; an app can supply its own list. |
| `SessionLike` | the tab's `session`, or a no-op | `{ ready(), refresh() }`. In the hub it is a stand-in that asks a tab. fd-web passes its own cookie refresh here. |
| `LockProvider` | `navigator.locks` | Leader election. Replaceable, so the election can be tested without a browser. |

## The session, without crossing into the worker

The hub never holds the session. Before it connects, and after a handshake
refused before opening, it asks any one tab to make the session ready:
- the tab runs `session.ready()`, or `refresh()` after a refusal, and
  answers;
- the hub then connects, and the cookie does the rest;
- with a `token` instead of a session, the tab resolves the token and sends
  it along, as `connect` does today.

A tab's own session work (renewal, the other-tab broadcasts) is unchanged.

## The leader tab in detail

- **Election.** `navigator.locks.request('gatecast-hub:<gateway>', ...)`: the
  holder is the leader. When it closes or crashes the browser frees the
  lock, the next waiting tab becomes leader, connects and resubscribes, and
  every follower announces its subscriptions again.
- **Frozen or background leaders.**
  - A leader in a hidden tab gives up the lock on the Page Lifecycle
    `freeze` event, and rejoins as a follower on `resume`.
  - A leader that stops sending its beacon (every 5 s) for three intervals is
    replaced: a follower takes the lock with `steal: true`.
  - Still to check in Chrome on Android: whether a frozen tab keeps its lock.
  - A browser's own WebSocket ping/pong does not depend on page timers, so
    timer throttling in background tabs does not drop the socket.
- **Handover gap.** Requests sent during a handover are held and replayed
  for up to 10 s, then rejected `Unavailable`. Callers already retry
  `Unavailable` (`unavailableRetries`).

## What the gateway serves (TS and Rust)

- **`<prefix>/frame.html`.** Hosted with the worker endpoint, so wherever the
  worker is.
  - `Content-Security-Policy: default-src 'none'; script-src 'unsafe-inline';
    worker-src 'self'; frame-ancestors <allowlist>`; no `X-Frame-Options`.
  - `frameHtml` / `frameCsp` (TS) and `frame_html` / `frame_csp` (Rust) are
    held to one fixture, `test/fixtures/frame.json`, generated by the TS.
- **`worker.js`** gains the hub. Because the gateway never sends a publish
  back to the connection it came from, the hub delivers a tab's publish to
  the other tabs subscribed itself.
- **`client.js`** gains the choice and the follower side.

## What an app does

Nothing, unless it sets `frame-src` in its own Content-Security-Policy. In
that case it adds the gateway's origin there. If the frame is blocked,
`client.js` falls back to the leader tab, and `diagnose()` says why.

## For fd-web

- **Routing: `/_/*` from both domains.** The main site's CloudFront behaviour
  and the fd-proxy Ingress widen from `/_/session` to `/_/*`.
  - That's fd-infra work for the DevOps Engineer.
  - fd-web serves nothing under `/_/`, so nothing in it is shadowed.
  - Then `client.js`, `worker.js` and the socket are all same-origin, and fd-web
    gets case 1. The frame (case 2) stays in gatecast for other apps, and
    can be built after cases 1, 3 and 4.
- **Authentication on the main site uses fd-web's own cookie.** fd-web-lambda
  sets `access_token` as `HttpOnly; Secure; SameSite=Strict; Path=/`, so the
  browser sends it with a same-origin handshake from the worker or the
  leader.
  - fd-proxy verifies it as fd-web-lambda's authorizer does: Okta JWKS plus
    the Redis jti revocation list.
  - No token passes through script, and no mint is needed for the socket.
  - The cookie lasts 30 minutes. When a reconnect is refused, the hub asks a
    tab to renew it through fd-web's own refresh, which the app supplies as a
    callback, then reconnects.
  - The mint stays for the hosts on other domains (APM, metrics).
- **fd-proxy:** it serves gatecast 0.1.1's `client.js`. This needs fd-proxy
  on gatecast 0.4.x, which belongs to fd-proxy 3.3.x, not to the 1.4.x
  releases.
- **fd-web:** no code change for the connection. The Verifier's
  `__fdMessaging.connectionId` becomes per browser, and each test user
  already has its own browser context.

## Tests

- **Unit tests** for the hub, with fake ports and channels: counted
  subscriptions, reply routing, closed tabs, resubscribing after a reconnect.
- **Browser tests** with several tabs:
  - one socket per browser in each of cases 1–3, each forced through
    `shared`;
  - a leader closing and a new one taking over;
  - the frame blocked by CSP falling back to the leader tab;
  - a session-backed connection refused once, then renewed and connected.
- **A parity test** for `<prefix>/frame` between the TS and Rust servers.

## Not in scope

- Sign-out closing the connection.
- Sharing across browser profiles or across sites.
