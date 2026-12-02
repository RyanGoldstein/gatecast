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
