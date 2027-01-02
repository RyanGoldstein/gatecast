# CORS on a route

A route's `cors` option says which origins may call it from a browser.
gatecast then handles CORS for that route itself.

```ts
export default {
  name: 'apm', shouldHandle: { host: /^apm\./ }, backend: 'apm', auth: 'signed',
  cors: {
    origins: ['cloud.finaldraft.com', '*.cloud.finaldraft.com'],   // or RegExps, or (origin, req) => boolean
    credentials: true,
    methods: ['POST', 'OPTIONS'],      // default GET, HEAD, POST, PUT, PATCH, DELETE
    headers: ['content-type'],         // default: whatever the preflight asks for
    exposeHeaders: ['retry-after'],
    maxAge: 600,
  },
};
```

- **Origins:** a string is a hostname, or `*.suffix`, that an `https://`
  origin must have. A RegExp is tested against the whole origin. A function
  decides for itself. `*` is refused, because it would allow every site.
- **Preflights** (`OPTIONS` with `Origin` and `Access-Control-Request-Method`)
  are answered by gatecast with 204, before authentication, because a
  preflight never carries credentials. They are never forwarded. An allowed
  origin gets the `Access-Control-Allow-*` headers; any other origin gets
  none, so the browser blocks the real request.
- **Responses** to an allowed origin carry `Access-Control-Allow-Origin` (the
  origin itself, never `*`), `Vary: Origin`,
  `Access-Control-Allow-Credentials` when set, and
  `Access-Control-Expose-Headers`. Refusals carry them too, so a page can read
  a 401. So does an SSE stream on a messaging route.
- **Without `cors`:** requests, preflights included, are handled like any
  other. On an open route a preflight reaches the backend. On a route that
  requires authentication it is refused, because it carries no credentials.

The route's IP lists are checked first.

**For the site's own pages:** `browser: true` on a route (`docs/SESSION.md`,
"One session for the whole site") sets `cors` to the `site`'s hostnames, with
`credentials: true` and `maxAge: 600`. `browser: { origins: [...] }` adds more
hostnames. A route `mount`ed on the site's hosts is same-origin and needs
none.

**A preflight on a route with `allowMethods`:** `cors` runs before the allow
lists, so a preflight from an allowed origin is answered 204 even when
`OPTIONS` is not listed. Without `cors`, an `OPTIONS` that is not listed is
404 like any other method.

**Runtimes:**
- Hostname lists run natively in both runtimes:
  - Rust `RouteHandler::cors()` returns a `gatecast_core::cors::CorsPolicy`;
  - `RouteHandler::cors_allows(origin)` is the custom check;
  - `gatecast-server` reads a route's `cors` JSON.
- RegExp and function origins are TypeScript's. On the native listener such a
  route is handed to JavaScript.
