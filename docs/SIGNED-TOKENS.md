# Signed tokens: provenance without a user

The `signed` auth method lets a page with no signed-in user — a public page sending telemetry, an embedded widget — prove it came from your application. The application mints a short-lived token; the gateway verifies it. It identifies **the page, not a person**: the principal is `anonymous:<audience>` with claims `{ via: 'signed', sub? }`.

## Tokens

A compact JWT, **EdDSA (Ed25519)** only, sent as `Authorization: Signed <token>`:

| Claim | Rule |
|---|---|
| `aud` | must name the gateway's configured `audience` (string or array) |
| `iat`, `exp` | both required; the token's own lifetime `exp − iat` at most `maxLifetimeSec` (default 300); not expired, not issued in the future (with `leewaySec`, default 60) |
| `nbf` | honoured when present |
| `sub` | optional — e.g. the page — carried into the principal's claims |

Any JWT library can mint one. With `jose`:

```js
import { SignJWT, importPKCS8 } from 'jose';
const key = await importPKCS8(process.env.SIGNED_PRIVATE_KEY, 'EdDSA');
const token = await new SignJWT({ sub: 'page:/pricing' })
  .setProtectedHeader({ alg: 'EdDSA', kid: 'web-2026-11' })
  .setAudience('gateway').setIssuedAt().setExpirationTime('5m')
  .sign(key);
```

The page refreshes it before it expires (every few minutes) and sends it with each request.

## Gateway

The gateway holds **public keys only**, so it can verify tokens but never mint them — a leaked gateway configuration cannot forge provenance.

```js
startServer({ authConfig: { signed: { keys: [publicJwk], audience: 'gateway' } } });
// a route:  auth: 'signed'
// or, a user if signed in, otherwise the page:  auth: { methods: ['oidc', 'signed'], required: false }
```

`gatecast-server`: a `signed` block in the config file — `{ "keys": [ …JWKs… ], "audience": "gateway", "maxLifetimeSec": 300, "leewaySec": 60 }`. Missing keys or audience refuses to start.

## What it does and does not prove

- **Does:** the request carries a token your application issued in the last few minutes, for this gateway.
- **Does not:** who sent it, or that it was sent once — a token can be replayed until it expires (stopping that would need state shared across every gateway instance). Keep lifetimes short.
- Rotate keys by adding the new public key (new `kid`), switching the minter, then removing the old key.
