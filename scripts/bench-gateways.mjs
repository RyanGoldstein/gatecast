#!/usr/bin/env node
// Gateway overhead, measured: the same open-loop load through each engine
// setup, against a zero-delay echo backend on loopback, compared with the
// backend reached directly. Overhead = setup minus direct, per percentile.
//
// Setups:
//   direct   driver → echo backend (the baseline)
//   ts-js    TypeScript gateway, every stage in JavaScript (fallback: false —
//            a plain forwarder, as gatecast-server is with no ROUTES)
//   ts-rust  TypeScript gateway, forwarder in the native addon
//   ts-native           TypeScript gateway, native listener (listener: { engine:
//                       'native' }) with one plain route — served in Rust
//   ts-native-handover  the same listener with no route Rust may serve — every
//                       request handed to JavaScript as data (the exchange cost)
//   rust     gatecast-server, the Rust standalone (hook-free routes only)
//
// Prerequisites (release builds, so the numbers are what ships):
//   npm run build -w gatecast
//   npm run build -w @gatecast/native
//   cargo build --release -p gatecast-server
//
// Usage: node scripts/bench-gateways.mjs [--rates 500,2000] [--duration 20] [--json out.json]
// Local processes on loopback only; nothing leaves the machine.
import { spawn } from 'node:child_process';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { createConnection } from 'node:net';
import { cpus, totalmem, release, platform, arch, tmpdir } from 'node:os';

const root = new URL('..', import.meta.url).pathname;
const arg = (name, fallback) => {
  const i = process.argv.indexOf(`--${name}`);
  return i >= 0 ? process.argv[i + 1] : fallback;
};
const rates = arg('rates', '500,2000').split(',').map(Number);
const duration = Number(arg('duration', '20'));
const jsonOut = arg('json');
const BACKEND_PORT = 4010;
const GATEWAY_PORT = 4020;

const children = new Set();
function start(cmd, args, env = {}) {
  const child = spawn(cmd, args, { cwd: root, env: { ...process.env, ...env }, stdio: ['ignore', 'ignore', 'pipe'] });
  let err = '';
  child.stderr.on('data', (d) => { err += d; });
  child.on('exit', (code) => { if (code && children.has(child)) console.error(`${cmd} exited ${code}: ${err.slice(-500)}`); });
  children.add(child);
  return child;
}
async function stop(child) {
  children.delete(child);
  child.kill('SIGTERM');
  await new Promise((r) => { child.once('exit', r); setTimeout(r, 3000); });
}
process.on('exit', () => { for (const c of children) c.kill('SIGKILL'); });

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

function drive(port, rate) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [
      '--experimental-strip-types', 'packages/gatecast/load/driver.ts',
      '--target', `http://127.0.0.1:${port}`, '--rate', String(rate), '--duration', String(duration),
      '--scenario', 'http', '--path', '/bench', '--json',
    ], { cwd: root, stdio: ['ignore', 'pipe', 'pipe'] });
    let out = '';
    child.stdout.on('data', (d) => { out += d; });
    child.on('exit', (code) => {
      try {
        const http = JSON.parse(out.slice(out.indexOf('{'))).stats.find((s) => s.kind === 'http');
        resolve(http);
      } catch (e) { reject(new Error(`driver exit ${code}: ${e}`)); }
    });
  });
}

const gatewayScript = (engine) => `
  const { startServer } = await import(${JSON.stringify(root + 'packages/gatecast/dist/index.js')});
  await startServer({ port: ${GATEWAY_PORT}, backends: { default: 'http://127.0.0.1:${BACKEND_PORT}' },
    handlersDir: false, fallback: false, logPrefix: 'bench', engine: ${JSON.stringify(engine)} });`;

// One plain route the native listener serves itself.
const routesDir = mkdtempSync(join(tmpdir(), 'gatecast-bench-routes-'));
writeFileSync(join(routesDir, 'all.js'), "export default { name: 'all', shouldHandle: '/', backend: 'default', auth: false };");
const nativeScript = (handlersDir) => `
  const { startServer } = await import(${JSON.stringify(root + 'packages/gatecast/dist/index.js')});
  await startServer({ port: ${GATEWAY_PORT}, backends: { default: 'http://127.0.0.1:${BACKEND_PORT}' },
    handlersDir: ${JSON.stringify(handlersDir)}, fallback: false, logPrefix: 'bench', listener: { engine: 'native' } });`;

const SETUPS = {
  direct: null,
  'ts-js': () => start(process.execPath, ['--input-type=module', '-e', gatewayScript({})]),
  'ts-rust': () => start(process.execPath, ['--input-type=module', '-e', gatewayScript({ forwarder: 'native' })]),
  'ts-native': () => start(process.execPath, ['--input-type=module', '-e', nativeScript(routesDir)]),
  'ts-native-handover': () => start(process.execPath, ['--input-type=module', '-e', nativeScript(false)]),
  rust: () => start(`${root}target/release/gatecast-server`, [], { BACKEND: `127.0.0.1:${BACKEND_PORT}`, PORT: String(GATEWAY_PORT) }),
};

// Zero delay, no jitter, no slow tail: the backend contributes as little as it can.
const backend = start(process.execPath, ['--experimental-strip-types', 'packages/gatecast/load/echo-backend.ts', '--port', String(BACKEND_PORT)],
  { ECHO_DELAY_MS: '0', ECHO_JITTER_MS: '0', ECHO_TAIL_RATE: '0' });
await waitForPort(BACKEND_PORT);

const results = [];
for (const [name, launch] of Object.entries(SETUPS)) {
  const gateway = launch ? launch() : null;
  const port = gateway ? GATEWAY_PORT : BACKEND_PORT;
  await waitForPort(port);
  for (const rate of rates) {
    const s = await drive(port, rate);
    const row = {
      setup: name, rate, count: s.count, errors: s.errors, late: s.late, maxLatenessMs: s.maxLatenessMs,
      statuses: s.statuses,
      // inFlight (sent → complete) is the comparison: the driver's own scheduling
      // lateness is in `service` (due → complete) and is the same size as the overhead.
      p50: s.inFlight.p50, p90: s.inFlight.p90, p99: s.inFlight.p99, max: s.inFlight.max,
      serviceP50: s.service.p50, serviceP99: s.service.p99, throughput: s.throughputPerSec,
    };
    results.push(row);
    console.error(`${name.padEnd(19)} ${String(rate).padStart(5)}/s  p50=${row.p50.toFixed(2)}ms p99=${row.p99.toFixed(2)}ms errors=${row.errors} late=${row.late} maxLate=${row.maxLatenessMs.toFixed(1)}ms ${JSON.stringify(row.statuses)}`);
  }
  if (gateway) await stop(gateway);
}
await stop(backend);
rmSync(routesDir, { recursive: true, force: true });

const machine = {
  cpu: cpus()[0]?.model, cores: cpus().length, memoryGiB: Math.round(totalmem() / 2 ** 30),
  os: `${platform()} ${release()} ${arch()}`, node: process.version, date: new Date().toISOString(),
  rates, durationSec: duration,
};
const report = { machine, results };
if (jsonOut) writeFileSync(jsonOut, JSON.stringify(report, null, 2) + '\n');
console.log(JSON.stringify(report, null, 2));
