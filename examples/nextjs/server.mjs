// One process: Next.js and the gatecast gateway on the same port.
// The gateway owns /_proxy (its control endpoints) and /_gatecast (where the
// browser connects); every other request — pages, assets, Next's own
// hot-reload socket — is Next's.
import { createServer } from 'node:http';
import next from 'next';
import { attachGateway } from 'gatecast';

const port = Number(process.env.PORT ?? 3000);
const app = next({ dev: process.env.NODE_ENV !== 'production' });
await app.prepare();
const handle = app.getRequestHandler();

const server = createServer((req, res) => handle(req, res));
const gateway = await attachGateway(server, {
  logPrefix: 'gateway',
  handlersDir: false,
  builtinPlugins: false,
  // Realtime is opt-in: every path the gateway owns may hold a connection.
  // Add `auth` and `onTopicAuth` before exposing this beyond a demo.
  hooks: { messaging: true },
});

server.listen(port, () => console.log(`http://localhost:${port}`));
process.once('SIGTERM', () => gateway.stop().then(() => process.exit(0)));
