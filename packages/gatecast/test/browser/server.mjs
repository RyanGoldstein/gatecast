/**
 * The gateway the browser specs run against: gatecast built from `dist`, with
 * a messaging route, forwarding everything else to a tiny page server, so the
 * test page, `/_/client.js` and `/_/worker.js` share one origin.
 *
 * The same page is served on a second origin, http://127.0.0.1:4792/page,
 * directly: a page whose gateway is on another origin (the frame strategy).
 *
 * The page (`/page`) takes `?shared=<mode>` (set as `window.gatecastShared`,
 * the page-wide override) and `?brokenWorker=1` (a SharedWorker that never
 * starts), and exposes `window.demo = { client, got }`.
 */
import { createServer } from 'node:http';
import { startServer } from '../../dist/index.js';

const PAGE = `<!doctype html><meta charset="utf-8"><title>gatecast browser test</title>
<script>
  const params = new URLSearchParams(location.search);
  if (params.has('shared')) window.gatecastShared = params.get('shared');
  if (params.has('brokenWorker')) {
    window.SharedWorker = class {
      constructor() { this.port = new MessageChannel().port1; this.handlers = []; setTimeout(() => this.handlers.forEach((h) => h()), 10); }
      addEventListener(type, handler) { if (type === 'error') this.handlers.push(handler); }
    };
  }
</script>
<script src="http://127.0.0.1:4791/_/client.js"></script>
<script>
  const client = MessageClient.init();
  window.demo = { client, got: [] };
  client.on('topic', (m) => window.demo.got.push(m.topic + ':' + JSON.stringify(m.data)));
  client.connect();
</script>`;

const pages = createServer((req, res) => {
  res.writeHead(200, { 'content-type': 'text/html', 'cache-control': 'no-store' });
  res.end(PAGE);
});
await new Promise((resolve) => pages.listen(4792, '127.0.0.1', resolve));

await startServer({
  port: 4791,
  logPrefix: 'browser-test',
  handlersDir: false,
  auth: false,
  backends: { default: 'http://127.0.0.1:4792' },
  // Both origins may connect; the second may embed the frame.
  allowedOrigins: ['http://127.0.0.1:4791', 'http://127.0.0.1:4792'],
  hooks: { name: 'rooms', shouldHandle: '/', auth: false, messaging: true, onTopicAuth: () => true },
});
