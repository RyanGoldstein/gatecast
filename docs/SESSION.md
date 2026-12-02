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
`mint.privateKeyFile` (a PKCS#8 PEM) in place of `sign`; a KMS signer is a
library caller's `SessionSigner`. Rust library callers set
`ProxyConfig.session` (`gatecast_proxy::session::SessionConfig`) and
`ProxyConfig.session_cookie`.

The native listener serves `signed` routes, the cookie and its stripping in
Rust, and hands the session path itself to JavaScript, whose signer it is.
