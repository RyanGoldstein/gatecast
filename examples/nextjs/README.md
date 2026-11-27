# gatecast + Next.js

One process: Next.js and the gatecast gateway on one port (`attachGateway`). A client component subscribes with `useTopic` and publishes with `usePublish`; a server action publishes through `gatecast/attached`.

```bash
npm install
npm run build
npm start          # http://localhost:3000 — open it in two tabs
```

`npm run dev` runs the same server in development mode. `npm run check` starts it in both modes and checks a page, the gateway at `/_gatecast` and, in development, Next's hot-reload socket.

What to look at:

- `server.mjs` — the custom server: `createServer({ hooks: { messaging: true } }, nextHandler)`, a Node `http.Server` with gatecast inside. The gateway owns `/_proxy` and `/_gatecast`; everything else is Next's, its hot-reload socket included. `server.gatecast.on('subscribe', …)` shows gatecast's events.
- `app/Room.tsx` — `MessageClientProvider` with the bundled client (`client={MessageClient}` from `gatecast/client`, `path="/_gatecast"`), `useTopic`, `usePublish`.
- `app/actions.ts` — a server action publishing with `attachedGateway()` from `gatecast/attached`, which imports nothing of the gateway, so nothing of it is bundled into the app.

⚠ A demo: every connection is anonymous and may publish to any topic. Before exposing it, add `auth` (or the app's own check, `authPlugins`) and `onTopicAuth` — see "Before exposing it" in `docs/WEB-APPS.md`.

A host that cannot hold long-lived connections (Vercel, other serverless platforms) runs the gateway as its own service instead; the client side is the same, with `baseUrl` pointing at it.
