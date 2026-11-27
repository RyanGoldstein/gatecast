// Checks the example as it runs: Next.js pages, the gateway at /_gatecast and,
// in dev, Next's own hot-reload socket — all on one port.
//
//   node check.mjs dev
//   next build && node check.mjs production
//
// Exits non-zero, naming what failed.
import { spawn } from 'node:child_process';
import { createServer } from 'node:net';

const mode = process.argv[2] === 'production' ? 'production' : 'development';
const port = await new Promise((resolve) => {
  const s = createServer().listen(0, '127.0.0.1', () => { const { port } = s.address(); s.close(() => resolve(port)); });
});
const base = `http://127.0.0.1:${port}`;
const server = spawn(process.execPath, ['server.mjs'], {
  env: { ...process.env, PORT: String(port), NODE_ENV: mode },
  stdio: ['ignore', 'pipe', 'inherit'],
});

/** Open a WebSocket; resolves with the first frame, or `true` once open when none is awaited. */
function socket(path, { firstFrame }) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(`${base.replace('http', 'ws')}${path}`);
    const timer = setTimeout(() => { ws.close(); reject(new Error(`${path}: nothing within 20s`)); }, 20_000);
    const done = (value) => { clearTimeout(timer); ws.close(); resolve(value); };
    ws.onopen = () => { if (!firstFrame) done(true); };
    ws.onmessage = (e) => { if (firstFrame) done(JSON.parse(String(e.data))); };
    ws.onerror = () => { clearTimeout(timer); reject(new Error(`${path}: the WebSocket failed`)); };
  });
}

const failures = [];
async function check(label, run) {
  try {
    await run();
    console.log(`ok   ${label}`);
  } catch (err) {
    failures.push(label);
    console.log(`FAIL ${label}: ${err instanceof Error ? err.message : err}`);
  }
}

try {
  await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('the server did not start within 60s')), 60_000);
    server.stdout.on('data', (chunk) => {
      process.stdout.write(chunk);
      if (String(chunk).includes(`localhost:${port}`)) { clearTimeout(timer); resolve(); }
    });
    server.on('exit', (code) => reject(new Error(`the server exited (${code})`)));
  });

  await check(`${mode}: a page`, async () => {
    const res = await fetch(`${base}/`);
    if (res.status !== 200) throw new Error(`GET / answered ${res.status}`);
  });
  await check(`${mode}: the gateway at /_gatecast`, async () => {
    const hello = await socket('/_gatecast', { firstFrame: true });
    if (typeof hello.connectionId !== 'string') throw new Error(`no connection details: ${JSON.stringify(hello)}`);
  });
  if (mode === 'development') {
    await check(`${mode}: Next's hot-reload socket beside it`, () => socket('/_next/webpack-hmr', { firstFrame: false }));
  }
} catch (err) {
  failures.push(String(err));
  console.log(`FAIL ${err instanceof Error ? err.message : err}`);
} finally {
  server.kill('SIGTERM');
}
process.exitCode = failures.length > 0 ? 1 : 0;
