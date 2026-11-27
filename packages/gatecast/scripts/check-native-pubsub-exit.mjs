#!/usr/bin/env node
// After `npm run build`, with REDIS_TEST_URL set (skipped otherwise): a server
// whose pub-sub transport runs in Rust (`engine: { pubsub: 'native' }`) stops,
// and the PROCESS then exits by itself. The native transport delivers through a
// ThreadsafeFunction; a referenced one would hold the event loop open forever —
// no graceful drain, a deploy hanging until something killed it.
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const url = process.env.REDIS_TEST_URL;
if (!url) {
  console.log('native pubsub exit: skipped (no REDIS_TEST_URL)');
  process.exit(0);
}
const dist = new URL('../dist/index.js', import.meta.url).href;
const child = spawn(process.execPath, ['--input-type=module', '-e', `
  const { startServer } = await import(${JSON.stringify(dist)});
  const s = await startServer({ port: 0, logPrefix: 'exit-check', handlersDir: false, logPolicySummary: false,
    hooks: { messaging: true }, backends: { default: 'http://127.0.0.1:9' },
    engine: { pubsub: 'native' }, pubsubConfig: { redis: { url: ${JSON.stringify(url)}, keyPrefix: 'gc-exit-check:' } } });
  if (!s.pubsub.active.some((t) => (t.plugin.description ?? '').includes('(native)'))) { console.error('NOT NATIVE'); process.exit(3); }
  await new Promise((r) => setTimeout(r, 300));
  await s.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  // And a transport still REFERENCED after stopping — so garbage collection
  // cannot release its callback for us; only the unref lets the process go.
  const { nativeBindings } = await import(${JSON.stringify(new URL('../dist/native.js', import.meta.url).href)});
  const Native = nativeBindings().NativePubSub;
  globalThis.kept = new Native('redis', JSON.stringify({ redis: { url: ${JSON.stringify(url)}, keyPrefix: 'gc-exit-check:' } }), 'exit-check', '/_/publish', () => {});
  await globalThis.kept.start();
  await globalThis.kept.stop();
  console.log('STOPPED');
`], { stdio: ['ignore', 'pipe', 'inherit'], cwd: fileURLToPath(new URL('..', import.meta.url)) });
let out = '';
child.stdout.on('data', (c) => { out += c; });
const timer = setTimeout(() => {
  console.error('native pubsub exit: FAILED — the process did not exit within 10s after stop()');
  child.kill('SIGKILL');
  process.exit(1);
}, 10_000);
child.on('exit', (code) => {
  clearTimeout(timer);
  if (code !== 0 || !out.includes('STOPPED')) {
    console.error(`native pubsub exit: FAILED (exit ${code})`);
    process.exit(1);
  }
  console.log('native pubsub exit: ok (stopped, and the process exited by itself)');
});
