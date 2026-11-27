// One process: Next.js and the gatecast gateway on the same port.
// `createServer` is a Node http.Server with gatecast inside: the gateway owns
// /_proxy (its control endpoints) and /_gatecast (where the browser connects);
// every other request — pages, assets, Next's own hot-reload socket — is Next's.
import next from 'next';
import { createServer } from 'gatecast';

const port = Number(process.env.PORT ?? 3000);
const app = next({ dev: process.env.NODE_ENV !== 'production' });
await app.prepare();
const handle = app.getRequestHandler();

const server = await createServer(
  {
    logPrefix: 'gateway',
    handlersDir: false,
    builtinPlugins: false,
    // Realtime is opt-in: every path the gateway owns may hold a connection.
    // Add `auth` and `onTopicAuth` before exposing this beyond a demo.
    hooks: { messaging: true },
  },
  (req, res) => handle(req, res),
);
server.gatecast.on('subscribe', (topic) => console.log(`gateway: a client subscribed to ${topic}`));

server.listen(port, () => console.log(`http://localhost:${port}`));
process.once('SIGTERM', () => server.gatecast.stop().then(() => process.exit(0)));
