/**
 * The gateway the browser specs run against: gatecast built from `dist`, with
 * a messaging route, forwarding everything else to a tiny page server, so the
 * test page, `/_/client.js` and `/_/worker.js` share one origin.
 *
 * The same page is served on a second origin, http://127.0.0.1:4792/page,
 * directly: a page whose gateway is on another origin (the frame strategy).
 *
 * The page (`/page`) takes `?shared=<mode>` (set as `window.gatecastShared`,
 * the page-wide override), `?brokenWorker=1` (a SharedWorker that never
 * starts) and `?failRefs=1` (its client sends `x-fail-byref`, so the gateway
 * refuses its byRef GETs), and exposes `window.demo = { client, got, errors }`.
 * `?yjs=1` loads Yjs (`window.Y`, from `/__yjs.js`: the test's own bundle of
 * the yjs devDependency, never part of gatecast) and `window.edit(topic)`,
 * which opens `client.collab(topic, gatecast.yjsAdapter(Y, doc))` and
 * exposes `window.editor = { doc, collab, synced, text(), insert(i, s) }`.
 * `window.embed(topic)` opens `client.collab(topic)` with no adapter (the
 * embedded Yjs the gateway serves, `/_/yjs.js`) and exposes the same
 * `window.editor`, with `loaded`. `window.demo.via` and `.duplicates` list
 * each delivery as `topic:data:via`.
 *
 * Topics `doc.*` have a leader-held state, kept 60 s after the last member
 * leaves (docs/LEADERSHIP.md); topics `co.*` have a state and replay, for
 * collab (README, "Collaborative Editing"); frames over
 * 4 KiB go by reference (docs/BY-REFERENCE.md). `GET /__uploads` lists the
 * topics of the state uploads (the binary POSTs) received so far.
 *
 * The peer mesh is on (docs/PEER-MESH.md), host candidates only.
 * `GET /__reader/<connectionId>` makes that connection read-only: its
 * publishes are refused, so it joins a mesh as a reader.
 */
import { createServer } from 'node:http';
import { createRequire } from 'node:module';
import { buildSync } from 'esbuild';
import { next, reject, respond, startServer } from '../../dist/index.js';

const uploads = [];
/** Connections whose publishes are refused (`/__reader/<connectionId>`). */
const readers = new Set();
/** Yjs as a browser global, for the collab specs: built here, from node_modules. */
const yjs = buildSync({
  entryPoints: [createRequire(import.meta.url).resolve('yjs')],
  bundle: true, format: 'iife', globalName: 'Y', platform: 'browser', write: false, minify: true,
}).outputFiles[0].contents;

const PAGE = `<!doctype html><meta charset="utf-8"><title>gatecast browser test</title>
<script>
  const params = new URLSearchParams(location.search);
  if (params.has('shared')) window.gatecastShared = params.get('shared');
  if (params.has('yjs')) document.write('<script src="/__yjs.js"></' + 'script>');
  const options = params.has('failRefs') ? { headers: { 'x-fail-byref': '1' } } : {};
  if (params.has('brokenWorker')) {
    window.SharedWorker = class {
      constructor() { this.port = new MessageChannel().port1; this.handlers = []; setTimeout(() => this.handlers.forEach((h) => h()), 10); }
      addEventListener(type, handler) { if (type === 'error') this.handlers.push(handler); }
    };
  }
</script>
<script src="http://127.0.0.1:4791/_/client.js"></script>
<script>
  const client = MessageClient.init(options);
  window.demo = { client, got: [], errors: [], via: [], duplicates: [] };
  client.on('topic', (m) => window.demo.got.push(m.topic + ':' + JSON.stringify(m.data)));
  client.on('topic', (m) => window.demo.via.push(m.topic + ':' + JSON.stringify(m.data) + ':' + m.via));
  client.on('duplicate', (m) => window.demo.duplicates.push(m.topic + ':' + JSON.stringify(m.data) + ':' + m.via));
  client.on('error', (e) => { if (e && e.byRef) window.demo.errors.push({ message: e.message, status: e.status, bytes: e.byRef.bytes, topic: e.topic }); });
  client.connect();
  window.edit = (topic, options) => {
    const doc = new Y.Doc();
    const collab = client.collab(topic, gatecast.yjsAdapter(Y, doc), options);
    const editor = { doc, collab, synced: [], text: () => doc.getText('t').toString(), insert: (i, s) => doc.getText('t').insert(i, s) };
    collab.on('synced', (s) => editor.synced.push(s));
    window.editor = editor;
  };
  window.embed = (topic, options) => {
    const collab = client.collab(topic, options);
    const editor = { collab, synced: [], loaded: false, text: () => collab.doc ? collab.doc.getText('t').toString() : null, insert: (i, s) => collab.doc.getText('t').insert(i, s) };
    collab.on('synced', (s) => editor.synced.push(s));
    collab.ready.then(() => { editor.loaded = collab.doc instanceof collab.Y.Doc; });
    window.editor = editor;
  };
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
  peerMesh: { iceServers: [], candidates: 'lan' },
  hooks: {
    name: 'rooms', shouldHandle: '/', auth: false,
    onTopicAuth: (ctx) => !(ctx.action === 'publish' && readers.has(ctx.connection.connectionId)),
    messaging: { byReference: { minBytes: 4096 } },
    // keepMs: a state outlives its last member, as when the tab holding the socket closes.
    leadership: { topics: { 'doc.*': { state: { maxBytes: 4 * 1024 * 1024, keepMs: 60_000 } }, 'co.*': { state: { maxBytes: 4 * 1024 * 1024 } } } },
    replay: { topics: { 'co.*': true } },
    onRequest: (ctx) => {
      if (ctx.path === '/__yjs.js') return respond(200, Buffer.from(yjs), { 'content-type': 'text/javascript' });
      if (ctx.path.startsWith('/__reader/')) {
        readers.add(decodeURIComponent(ctx.path.slice('/__reader/'.length)));
        return respond(204, Buffer.alloc(0), {});
      }
      if (ctx.path === '/__uploads') return respond(200, Buffer.from(JSON.stringify(uploads)), { 'content-type': 'application/json' });
      if (typeof ctx.headers['gatecast-topic'] === 'string') uploads.push(ctx.headers['gatecast-topic']);
      if (ctx.method === 'GET' && ctx.headers['x-fail-byref'] !== undefined) return reject(403, 'refused by the test');
      return next;
    },
  },
});
