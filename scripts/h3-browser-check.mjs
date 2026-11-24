#!/usr/bin/env node
// Does a real browser reach the gateway over HTTP/3? Answers with the protocol
// Chromium reports for the page (`nextHopProtocol`), twice:
//   forced     Chromium told to use QUIC for the origin — proves HTTP/3 works
//   discovered Chromium left to find HTTP/3 through Alt-Svc, as a user's would
//
// Nothing on the machine is changed: a throwaway certificate is made with
// openssl, and Chromium trusts exactly that key, for this run only
// (--ignore-certificate-errors-spki-list), instead of a system trust store.
//
// Needs: openssl, Playwright with a Chromium (`npm install --no-save playwright`),
// and the gateway built — `npm run build -w gatecast` and
// `npm run build -w @gatecast/native` for ts; `cargo build -p gatecast-server` for rust.
//
// Usage: node scripts/h3-browser-check.mjs --runtime ts|rust
import { spawn, execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createConnection } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { chromium } from 'playwright';

const root = new URL('..', import.meta.url).pathname;
const runtime = process.argv[process.argv.indexOf('--runtime') + 1] ?? 'ts';
const PORT = 4433;
const BACKEND_PORT = 4410;
// 127.0.0.1, not localhost: the QUIC listeners bind IPv4 only, and Chromium tries
// QUIC to ::1 first for `localhost` (see ROADMAP: dual-stack QUIC listener).
const origin = `https://127.0.0.1:${PORT}`;

const dir = mkdtempSync(join(tmpdir(), 'gatecast-h3-'));
// H3_CERT / H3_KEY: use a certificate you have trusted (H3_TRUSTED=1), so the
// browser treats it as genuinely valid — Chromium ignores Alt-Svc on a
// connection whose certificate error was merely waived, so discovery can only
// be shown with a trusted certificate.
const cert = process.env.H3_CERT ?? join(dir, 'cert.pem');
const key = process.env.H3_KEY ?? join(dir, 'key.pem');
const trusted = process.env.H3_TRUSTED === '1';
if (!process.env.H3_CERT) execFileSync('openssl', ['req', '-x509', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:prime256v1', '-nodes',
  '-keyout', key, '-out', cert, '-days', '1', '-subj', '/CN=localhost',
  '-addext', 'subjectAltName=DNS:localhost,IP:127.0.0.1'], { stdio: 'ignore' });
const der = execFileSync('sh', ['-c', `openssl x509 -in "${cert}" -pubkey -noout | openssl pkey -pubin -outform der`]);
const spki = execFileSync('openssl', ['dgst', '-sha256', '-binary'], { input: der }).toString('base64');

const children = [];
const start = (cmd, args, env = {}) => {
  const child = spawn(cmd, args, { cwd: root, env: { ...process.env, ...env }, stdio: ['ignore', 'ignore', 'pipe'] });
  let err = '';
  child.stderr.on('data', (d) => { err += d; });
  child.on('exit', (code) => { if (code) console.error(`${cmd} exited ${code}: ${err.slice(-800)}`); });
  children.push(child);
  return child;
};
const cleanup = () => { for (const c of children) c.kill('SIGTERM'); rmSync(dir, { recursive: true, force: true }); };
process.on('exit', cleanup);

async function waitForPort(port) {
  for (let i = 0; i < 100; i++) {
    const ok = await new Promise((r) => {
      const s = createConnection({ port, host: '127.0.0.1' }, () => { s.end(); r(true); });
      s.on('error', () => r(false));
    });
    if (ok) return;
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error(`nothing listening on ${port}`);
}

start(process.execPath, ['--experimental-strip-types', 'packages/gatecast/load/echo-backend.ts', '--port', String(BACKEND_PORT)]);
await waitForPort(BACKEND_PORT);

if (runtime === 'rust') {
  // A config file, not environment: only the file's `tls` block terminates TLS
  // on TCP as well — environment TLS_CERT/TLS_KEY secure QUIC only.
  const config = join(dir, 'gateway.json');
  writeFileSync(config, JSON.stringify({
    port: PORT,
    backend: `127.0.0.1:${BACKEND_PORT}`,
    tls: { cert: readFileSync(cert, 'utf8'), key: readFileSync(key, 'utf8'), http3Port: PORT },
  }));
  start(`${root}target/debug/gatecast-server`, ['--config', config]);
} else {
  start(process.execPath, ['--input-type=module', '-e', `
    const { startServer } = await import(${JSON.stringify(root + 'packages/gatecast/dist/index.js')});
    await startServer({ port: ${PORT}, handlersDir: false, fallback: false, logPrefix: 'h3-check',
      backends: { default: 'http://127.0.0.1:${BACKEND_PORT}' },
      tls: { cert: ${JSON.stringify(cert)}, key: ${JSON.stringify(key)} },
      listener: { http3: true, http3Port: ${PORT} } });`]);
}
await waitForPort(PORT);

async function protocols(force) {
  const args = trusted ? [] : [`--ignore-certificate-errors-spki-list=${spki}`];
  if (force) args.push(`--origin-to-force-quic-on=127.0.0.1:${PORT}`);
  if (process.env.CHROMIUM_EXTRA_ARGS) args.push(...process.env.CHROMIUM_EXTRA_ARGS.split(' '));
  const browser = await chromium.launch({ args });
  const page = await (await browser.newContext()).newPage();
  const seen = [];
  // Discovery needs a response carrying Alt-Svc first; a few loads let it switch.
  for (let i = 0; i < (force ? 1 : 4); i++) {
    try {
      await page.goto(`${origin}/check?${i}`);
      seen.push(await page.evaluate(() => performance.getEntriesByType('navigation')[0]?.nextHopProtocol));
    } catch (err) {
      seen.push(`error: ${String(err.message).split('\n')[0]}`);
      continue;
    }
    await new Promise((r) => setTimeout(r, 300));
  }
  let fetched;
  try {
    fetched = await page.evaluate(async () => {
    if (!performance.getEntriesByType('navigation').length) return 'no page';
    try { await (await fetch('/fetch-check')).text(); } catch { return 'fetch failed'; }
    await new Promise((r) => setTimeout(r, 200));
    return performance.getEntriesByType('resource').find((e) => e.name.includes('fetch-check'))?.nextHopProtocol;
  });
  } catch (err) { fetched = `error: ${String(err.message).split('\n')[0]}`; }
  await browser.close();
  return { navigations: seen, fetch: fetched };
}

const forced = await protocols(true);
// Discovery as a returning user sees it: the first visit learns Alt-Svc (and
// keeps its HTTP/2 connection — Chromium reuses a live connection rather than
// switch mid-session); a relaunch with the SAME profile opens a new connection
// and takes HTTP/3 from the remembered Alt-Svc.
async function discovery() {
  const profile = mkdtempSync(join(tmpdir(), 'gatecast-h3-profile-'));
  const args = trusted ? [] : [`--ignore-certificate-errors-spki-list=${spki}`];
  if (process.env.CHROMIUM_EXTRA_ARGS) args.push(...process.env.CHROMIUM_EXTRA_ARGS.split(' '));
  const visit = async () => {
    const context = await chromium.launchPersistentContext(profile, { args });
    const page = context.pages()[0] ?? await context.newPage();
    let protocol;
    try {
      await page.goto(`${origin}/check`);
      protocol = await page.evaluate(() => performance.getEntriesByType('navigation')[0]?.nextHopProtocol);
    } catch (err) { protocol = `error: ${String(err.message).split('\n')[0]}`; }
    await context.close();
    return protocol;
  };
  const first = await visit();
  const second = await visit();
  rmSync(profile, { recursive: true, force: true });
  return { firstVisit: first, returningVisit: second };
}
const discovered = await discovery();
const result = { runtime, forced, discovered, http3: forced.navigations[0] === 'h3' };
console.log(JSON.stringify(result, null, 2));
cleanup();
process.exit(result.http3 ? 0 : 1);
