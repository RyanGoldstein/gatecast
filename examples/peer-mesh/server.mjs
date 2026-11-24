#!/usr/bin/env node
// Peer mesh example: a gateway plus a page where every open tab shares its
// cursor with the others, directly over WebRTC when it can and through the
// gateway when it cannot.
//
//   npm run build -w gatecast      (once, from the repository root)
//   node examples/peer-mesh/server.mjs
//   open http://localhost:8080 in two tabs and move the mouse
import { createServer } from 'node:http';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { startServer } from 'gatecast';

const here = (file) => fileURLToPath(new URL(file, import.meta.url));
const PAGE_PORT = Number(process.env.PAGE_PORT ?? 4180);
const PORT = Number(process.env.PORT ?? 8080);

const page = readFileSync(here('index.html'));
createServer((req, res) => {
  res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' }).end(page);
}).listen(PAGE_PORT, '127.0.0.1');

await startServer({
  port: PORT,
  logPrefix: 'peer-mesh-example',
  handlersDir: here('handlers'),
  backends: { page: `http://127.0.0.1:${PAGE_PORT}` },
  // `lan`: host candidates only, no ICE servers — tabs on one machine or one
  // network connect directly, and no public IP address leaves a browser.
  peerMesh: { candidates: 'lan', iceServers: [] },
});
console.log(`open http://localhost:${PORT} in two tabs`);
