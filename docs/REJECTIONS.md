# Why a request was refused: the rejection line

When gatecast refuses a request itself — a credential that did not verify, an
origin, path or address that is not allowed, a limit — it logs one line naming
why. Nothing to configure: the line is a warning (`console.warn`, or the
`logger`'s `warn` when one is set; `dp_warn!` in Rust), so it is on wherever
gatecast's own warnings are, and an accepted request logs nothing.

The response does not change. A caller gets the same body for every refusal,
so the reason cannot be used to tune a forged token one field at a time; it is
for the operator, in the log.

## The line

```
gatecast: rejected 401 reason=token_expired kind=http method=POST path=/v1/traces route=telemetry expiredSecondsAgo=1800
```

- **prefix:** the log prefix (`logPrefix`, default `gatecast`; `gatecast-proxy`
  in Rust), then `rejected` and the status the caller was answered.
- **`reason`:** one of the codes below.
- **`kind`:** `http` (a request through the pipeline), `sse` (an SSE
  connection), `ws` (a WebSocket upgrade), `message` (an SSE client's
  `POST <prefix>/message/<id>`).
- **`method`, `path`:** the request's, without the query. A value with a space
  or a quote, or an empty one, is written as a JSON string.
- **`route`:** the route's name, when one was resolved before the refusal.
- **`expiredSecondsAgo`:** for `token_expired`, how long ago the token's `exp`
  passed (the wall clock, not counting the clock-skew allowance).

Never in the line: the credential (token, cookie, `Authorization`), the query
string, any claim value (`sub`, `email`, user ids), the client's address.

## Reason codes

Authentication (`oidc`, `signed`, `mtls`, `internal`): **401** on a request
through the pipeline, **403** on a connection or an SSE client's message.

| Code | Why |
|---|---|
| `token_missing` | No credential where the method looks for one (its token sources). |
| `token_expired` | The token verified, but its `exp` has passed. |
| `token_not_yet_valid` | Its `nbf` (or a `signed` token's `iat`) is in the future. |
| `token_malformed` | Not a JWT: wrong number of segments, not base64url JSON. |
| `bad_signature` | The signature did not verify against the selected key. |
| `unknown_key` | No key in the key set matches the token's `kid`, or several do. |
| `algorithm_not_allowed` | The header's algorithm is not one the key or the method allows (`none`, HMAC against a key set, RS256 for `signed`). |
| `issuer_mismatch` | `iss` absent or not the configured issuer. |
| `audience_mismatch` | `aud` absent or not naming the configured audience. |
| `claim_missing` | Verified, but the claim naming the principal is absent or empty; a `signed` token without numeric `exp` and `iat`. |
| `claim_invalid` | A registered claim is present but unusable (a non-numeric `exp`, say). TypeScript only: the Rust verifier ignores what it cannot read. |
| `lifetime_too_long` | A `signed` token's declared lifetime (`exp − iat`) exceeds the policy. |
| `certificate_missing` | `mtls`: no verified client certificate, on the socket or forwarded. |
| `certificate_untrusted` | `mtls`: a forwarded-certificate header on a surface not declared trusted. |
| `certificate_denied` | `mtls`: the certificate's subject or issuer is not allowed. |
| `not_internal` | `internal`: the caller has no internal provenance. |
| `credential_rejected` | A method refused without saying why (a custom TypeScript auth plugin that did not call `ctx.noteRefusal`). |
| `auth_unavailable` | The credential could not be checked (the key set could not be fetched): **503** on a request, 403 on a connection. |
| `authorize_denied` | Authenticated, but the route's own `onAuthorize` said no: **403**. TypeScript only. |

When a route accepts several methods and all refuse, the line names the last
method's reason, unless that method found nothing to check
(`token_missing`, `certificate_missing`, `not_internal`) while an earlier one
was handed a credential and refused it: "expired" says more than "no
certificate".

Policy and limits:

| Code | Status | Why |
|---|---|---|
| `origin_denied` | 403 | The `Origin` is not on `allowedOrigins` (connections and SSE client messages). |
| `path_denied` | the configured status (404 by default) | `ALLOW_PATHS` / `DENY_PATHS`, server-wide or scoped to a route, or a route's own `allowPaths`. |
| `method_denied` | the configured status (404 by default) | A route's own `allowMethods` does not list the method. |
| `ip_denied` | 403 | A server or route IP list refused the client's address. |
| `rate_limited` | 429 | A request or connection rate limit (`docs/LIMITS.md`). |
| `connection_cap` | 429, or 503 for the server's total | A cap on open connections. |

## A custom auth plugin

A TypeScript auth plugin says why it refuses by calling
`ctx.noteRefusal(reason, { expiredSecondsAgo })` before returning `null`; one
that does not is logged as `credential_rejected`. Pass a code, never the
credential or a claim.

## Exports

TypeScript: `REJECTION_REASONS`, `rejectionLine`, types `RejectionReason`,
`RejectionKind`, `Rejection`, `Refusal`. Rust: `gatecast_core::rejection_log`
(`Reason`, `Refusal`, `Kind`, `Rejection`, `line`, `prefer`, `emit`),
`gatecast_core::oidc::Rejection::reason`, `gatecast_core::oidc::seconds_since_exp`,
`gatecast_proxy::auth::Refused`, `Outcome::refusal`,
`gatecast_proxy::log::rejected`.

Both are held to `packages/gatecast/test/fixtures/rejection-log.json`: the
codes in order, the line byte for byte, which refusal several methods report,
and the reason each verifier gives for every jose-minted fixture token.
