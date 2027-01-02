# Session handoff

A signed-in browser on one host gets a credential for another host, without
the credential ever being readable by page script there. The main site mints a
short-lived token for a caller it has authenticated; the target host verifies
it once and keeps it as a host-only cookie, which the `signed` auth method then
reads on every request. Built for telemetry hosts (APM, metrics) that must know
who is sending, but general: any hosts, any auth, any signer.

## The endpoint

`<control prefix>/session` (`/_/session` by default), one path, and the method
decides:

| Host | Method | Does |
|---|---|---|
| a `mint.hosts` host | `POST` | Authenticates the caller (`mint.auth`); answers `{ token, expiresAt }` (`expiresAt` in epoch milliseconds), `Cache-Control: no-store`. |
| an `accept.hosts` host | `PUT` | Body `{ "token": "…" }` (never the URL). Verifies it; sets the cookie. 204. |
| an `accept.hosts` host | `DELETE` | Clears the cookie (sign-out). 204. |
| an `accept.hosts` host | `OPTIONS` | The CORS preflight for `PUT`/`DELETE`. |

Anything else on a session host is 405 with `Allow`; on any other host the path
is not served (404). Refusals: 401 (no caller to mint for; a token that is
malformed, forged or expired), 403 (a token for another audience; an `Origin`
not on `accept.origins`), 413 (a body over 4 KiB), 415 (not `application/json`).

⚠ Never on a `trusted` surface: a trusted surface takes provenance as identity,
and a session endpoint there would mint for whoever reached it. Startup refuses
the configuration.

## Anonymous tokens

`mint.auth` decides who may mint, and must be stated:
- a required selector (`'oidc'`): only a caller it verifies; anyone else 401;
- an optional one (`{ methods: ['oidc'], required: false }`): a caller it
  verifies gets a token naming them, anyone else an anonymous one;
- `false`: every token is anonymous.

An anonymous token's `uid` is `anonymous:<uuid>`, new at each mint. It proves
the browser went through the minting site (same origin) recently, and gives
limits a per-browser key; it names nobody. ⚠ A non-browser client can mint one
too: rate-limit the mint route (`limits` on it).

## The token

An EdDSA (Ed25519) JWT: header `{"alg":"EdDSA","typ":"JWT","kid":…}`, payload
`{"aud":…,"uid":…,"iat":…,"exp":…}` in that order, so both runtimes produce the
same bytes for the same inputs (Ed25519 signatures are deterministic). `uid` is
the minting caller's principal id. The signer is a callback (TypeScript
`sign(signingInput) → Promise<Buffer>`, Rust `SessionSigner`), so a KMS or HSM
key never enters the process; a local Ed25519 private key is built in for
everything else.

**Copied claims** (`mint.claims`, both runtimes): the caller's
verified claims can ride along, so the hosts that accept the token decide on
them as the minting site could — `'all'` copies every claim except the source
token's own identity and expiry (`iss`, `aud`, `exp`, `nbf`, `iat`, `jti`), a
list copies those names. They come first in the payload and the session's own
`aud`, `uid`, `iat` and `exp` always follow, so none can be overridden. On an
accepting host, `signed` puts every claim but the audience and times on
`principal.claims`. ⚠ The token becomes a cookie: one longer than
`MAX_SESSION_TOKEN_BYTES` (3800) is refused at mint with 500 — a browser drops a
cookie over 4 KB without a word. Copying everything also copies what the source
token says about the user (email, groups, entitlements) into a cookie on every
accepting host, for the token's lifetime.

## The cookie

`<accept.cookieName>=<token>; Path=/; HttpOnly; Secure; SameSite=Strict;
Max-Age=<seconds left>`: host-only (no `Domain`), so it is sent to the host that
set it and nowhere else. Default name `__Host-gatecast-session` (the `__Host-`
prefix makes the browser enforce host-only, `Secure` and `Path=/`). gatecast
removes it from the `Cookie` header of every request it forwards: the backend
never sees the credential.

## Reading it: `signed`

The `signed` auth method gains `cookieName` (read the token from that cookie as
well as `Authorization: Signed …`) and `userClaim` (the principal is that
claim's value, e.g. `uid`, instead of `anonymous:<audience>`).
A missing `userClaim` claim refuses the token; it never becomes anonymous.
Several keys (rotation): each one that could apply is tried, a key without a
`kid` included, and the signature always decides.

## On a route

A route may carry the session instead of host lists: `session: { mint?, accept? }`
with no `hosts`. A `<prefix>/session` request is routed like any other, so the
route's own matching (by host, typically) decides where it applies; the method
then decides: POST mints, PUT/DELETE/OPTIONS accept, anything else is 405 with
what the route serves. A route without `session` does not serve the endpoint.
The route's IP lists cover it. The server-wide `session` (by host) still
answers where no route's does. Every accepting session uses one cookie name
(start-up refuses two). Rust: `RouteHandler::session()` returns a
`SessionConfig` (a mint signs with any `SessionSigner`, a KMS call say);
`gatecast-server` reads a route's `session` JSON (`mint.privateKeyFile`).

## Configuring it

TypeScript, `startServer({ session })`:

```ts
session: {
  mint: { hosts: ['www.example.com'], auth: 'oidc', audience: ['apm', 'metrics'],
          keyId: 'k1', sign: localEd25519Signer(pem) /* or a KMS call */ },
  accept: { hosts: ['apm.example.com'], audience: 'apm',
            keys: [spkiBase64OrJwk], origins: ['https://www.example.com'] },
}
```

`gatecast-server`, the config file's `session` block: the same fields, with
`mint.privateKeyFile` (a PKCS#8 PEM) or `mint.kms: { keyId, region?, endpoint? }`
(an AWS KMS Ed25519 key, `docs/AWS.md`) in place of `sign`. TypeScript's KMS
signer is `kmsEd25519Signer` from `gatecast/aws`. A signer that fails answers
the mint 503, never a token. Rust library callers set
`ProxyConfig.session` (`gatecast_proxy::session::SessionConfig`) and
`ProxyConfig.session_cookie`.

The native listener serves `signed` routes, the cookie and its stripping in
Rust, and hands the session path itself to JavaScript, whose signer it is.

## One session for the whole site: `site` and the route presets

Most deployments have the same shape. Browsers load pages from a few origins
(the **site**). One route mints sessions there. Other hosts and mounted paths
accept them, with CORS for the site's origins. The presets below configure
that shape with a few words per route. Each preset expands into the plain
options above when the server starts, and a route can still set everything
by hand.

```ts
startServer({
  site: { origins: ['https://app.example.com'] },
  session: {
    mint: { auth: 'oidc', audience: 'apm', keyId: 'k1', sign: localEd25519Signer(pem) },
    accept: { audience: 'apm', keys: [spki] },                  // no hosts: shared, named by routes
  },
});
// routes/apm.js
export default { name: 'apm', shouldHandle: { host: 'apm.example.com' }, backend: 'apm', browser: true, mount: '/_/apm' };
// routes/z-mint.js — last: it claims every other path on the site's hosts
export default { name: 'mint', sessionMint: true };
```

```json
{
  "site": { "origins": ["https://app.example.com"] },
  "session": { "mint": { "auth": "oidc", "audience": "apm", "keyId": "k1", "kms": { "keyId": "alias/session" } },
               "accept": { "audience": "apm", "keys": ["<spki base64>"] } },
  "routes": [
    { "name": "apm", "host": "apm.example.com", "backend": "apm", "browser": true, "mount": "/_/apm" },
    { "name": "mint", "sessionMint": true }
  ]
}
```

**`site: { origins }`.** The `https://` origins the deployment's pages load
from, exactly as a browser sends `Origin`: a lowercase DNS name or IPv4
address, and a port only when it is not 443. There may be no path, no
trailing `/` and no user. Anything else refuses start-up. It is the default of
`session.accept.origins`. TypeScript exports `siteOrigins(origins)` (the check
and the hostnames) and `hostPattern(hostnames)` (an anchored, case-insensitive
RegExp for exactly those hosts, a port allowed) for hand-written routes.

**The shared session.**
- **Sides without `hosts`:** a `session.mint` or `session.accept` without
  `hosts` serves no host by itself. Routes name it instead.
- **`session` as a word:** on a route, `session: 'accept' | 'mint' | 'both'`
  is the shared side or sides. Naming a side that is not configured refuses
  start-up.
- **`signed` derived from `session.accept`:** when `authConfig.signed` is not
  given, it is built from `session.accept`. It takes the accept side's keys,
  audience, cookie name and lifetime, with `userClaim: 'uid'`. One session is
  then minted once and accepted everywhere it is named.

**`browser: true | { origins?, fallbackAuth? }`** is for a route that browsers
on the site call with the session. It sets:
- **`auth`:** `{ methods, required: true }` over the methods configured,
  `signed` and/or `oidc`. With neither, `fallbackAuth` is used, and without
  that start-up is refused.
- **`cors`:** the site's hostnames plus `origins`, with `credentials: true`
  and `maxAge: 600`.
- **`session`:** the shared `accept`, when there is one.

Setting `auth`, `cors` or `session` beside it is refused.

**`sessionMint: true | { rate?, burst? }`** is the route that mints sessions
on the site's own hosts. It sets:
- **`host`:** the site's hostnames, unless the route matches on something
  else.
- **`auth: false`, `messaging: false`, `session`:** the shared `mint`. The
  mint authenticates with its own `auth`.
- **`allowPaths: []`:** every path but `<prefix>/session` is 404 and never
  forwarded.
- **A per-IP rate limit** named `mint`: `30/min`, burst 10.

Setting `auth`, `session`, `allowPaths` or `backend` beside it is refused.
Because it claims all of the site's paths and routes match in order, it must
come after any route mounted on the site's hosts: last in the JSON `routes`,
or a handler file whose name sorts last (or with a `priority` after theirs).

**`mount: '/_/name'`.** The route is also reachable on the site's hosts under
that path, with the path stripped. A page can then call it on its own origin
and needs no CORS. The route's own matching still applies. The path needs one
or more segments, no trailing `/` and no glob. In JSON, the route gains a
`match` list: `[{ host, path, stripPrefix }, …]`, one entry per alternative.
That form can also be written by hand, in place of `host`/`path`.

The expansion is one function in each runtime, held to
`packages/gatecast/test/fixtures/site.json`: TypeScript `expandRoutePresets`
and Rust `gatecast_core::site::expand_route_presets`. The building blocks are
`browserAuth`, `browserCorsOrigins`, `checkMount`, `MINT_RATE` and
`MINT_BURST`. `test/cross-runtime/site.parity.test.ts` runs the example above
on both runtimes. Presets apply to routes from handler files and JSON, not to
the programmatic `hooks` option.

## In the browser

The served script does the browser's half (`window.gatecast.session`; the
same as `createSession` from `gatecast/client`):

```html
<script src="https://messages.example.com/_/client.js"></script>
<script>
  const session = gatecast.session({ hosts: ['https://apm.example.com', 'https://metrics.example.com'] });
  const client = gatecast.MessageClient.init({ session });   // the serving gateway is a host already
  // on sign-out:
  session.signOut();
</script>
```

- **Mint:** `POST` to the page's own origin + `<prefix>/session` (`mintUrl` to
  change it), with the site's cookies; `getAccessToken` adds a bearer token
  for an app that keeps it in script.
- **Hand over:** `PUT` to each host with credentials. The page never holds the
  cookie, only the token for the moment between the two.
- **Refresh:** a minute before `expiresAt` (or a quarter of the lifetime), and
  when a tab comes back into view or online after it lapsed. One tab mints at
  a time (Web Locks); the others adopt its expiry (BroadcastChannel), since the
  cookies are the browser's, not the tab's. A sign-out reaches every tab.
- **Failures:** a 401 from the mint means nobody is signed in: the state is
  `signed-out` and nothing retries on a timer (the next `ready()` tries). Any
  other failure is `error`, retried from 5 s doubling to 5 min, or after its
  `Retry-After`. `state.hosts` says how each host answered; status 0 is "no
  answer", which is how a browser reports a CORS refusal.
- **`session.fetch`:** credentials included, after `ready()`; one retry on a
  401 (with a fresh token) or on a `Retry-After` up to 10 s.
- **`MessageClient` with `session`:** each connect waits for `ready()`. A
  WebSocket or EventSource refused before it opened says nothing about why,
  so the client asks for one fresh token per run of refusals. It uses the
  cookie (`cookie` transport, `withCredentials`) unless a `token` is given,
  and does not use a SharedWorker (a session cannot cross into one).

`gatecast.diagnose()` runs the whole chain once and prints a table: each host
reached, the mint, the hand-over to each host (naming one that refuses the
page's origin), and the connection.
