# The connection registry

A backend that wants to push to one person must find their live connections.
They may have several tabs and devices, served by any instance. With
`connectionRegistry` on a messaging route, gatecast keeps, per principal, a
Redis set of the callback URLs of their live connections on that route. A
backend looks the set up and `POST`s to each URL (`docs/CLUSTER.md` on
callbacks). No topic is needed.

```ts
export default {
  name: 'app', shouldHandle: { host: /^app\./ }, messaging: true, auth: 'signed',
  connectionRegistry: true,                           // or { keyPrefix, ttlSeconds, url }
};
```

```json
{ "name": "app", "host": "app.example.com", "messaging": true, "auth": "signed",
  "connectionRegistry": { "keyPrefix": "myapp:connections", "ttlSeconds": 86400 } }
```

| Field | Meaning | Default |
|---|---|---|
| `keyPrefix` | the keys' base; a trailing `:` is dropped, as for the pub-sub keys | the pub-sub Redis's `keyPrefix`, else `proxy:connections` |
| `ttlSeconds` | the set's lifetime, renewed on every connect | 86400 (a day) |
| `url` | the Redis | the pub-sub Redis's `url`; with neither, start-up is refused |

## What it does in Redis

```text
connect     SADD <base>:<principal id> <callbackUrl>;  EXPIRE <key> <ttlSeconds>
disconnect  SREM <key> <callbackUrl>;  SCARD <key>;  DEL <key> when it is 0
lookup      SMEMBERS <key>
```

- **Connect:** the URL is added before the route's `onConnected` runs.
- **Disconnect:** it is removed after the route's `onDisconnected` runs,
  which is after the route's disconnect delay.
- **No principal:** a connection without a principal (anonymous, where the
  route allows that) is not registered, because nothing could find it.
- **Best effort:** a Redis failure is logged, and the connection is served
  anyway.
- **Staleness:** a set outlives an instance that died without cleaning up
  only until its TTL. A callback URL whose connection has gone answers 404,
  so a backend can drop it.

The commands, their order and the key are the same in both runtimes.
`crates/gatecast-proxy/tests/aws_registry.rs` and
`packages/gatecast/test/registry.test.ts` check them against a fake Redis.

## Looking it up

- **From a backend:** `SMEMBERS <base>:<principal id>` on the same Redis.
- **TypeScript, in the gateway:** `server.connectionsOf(principalId, route?)`.
- **Rust:** `ControlPlane::connections_of(principal_id, route)`.

With no route named, both use the route whose name sorts first. Naming a route
that keeps no registry is an error.

**Building blocks:**
- TypeScript: `ConnectionRegistry` (`connected`, `disconnected`, `lookup`,
  `key`), `withRegistry(route, registry, name)`, which wraps a route's
  lifecycle hooks, and the pure `registryRule` and `registryKey`.
- Rust: `gatecast_core::registry::{RegistryRule, registry_key}` and
  `gatecast_proxy::registry::ConnectionRegistry`.
