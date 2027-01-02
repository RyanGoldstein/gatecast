/**
 * Gossip across runtimes (docs/GOSSIP.md): TypeScript gateways
 * (test/peer-fleet/instance.ts, each its own process) and Rust ones
 * (`gatecast-server`) in ONE fleet on the peer transport, every one given the
 * same single seed and no peer `urls`. Each learns every other by gossip and
 * the peer transport dials what gossip learned, so messages cross both ways;
 * a Rust instance killed is found dead by the rest, whatever their runtime,
 * and one of each stopped in order is heard as leaving.
 *
 * Needs the Rust binary (`cargo build -p gatecast-server`); skipped without it.
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, describe, it } from 'vitest';

import { SECRET, cleanup, client, freePort, instance, until, type Client } from '../peer-fleet/harness.js';

const RUST_BIN = new URL('../../../../target/debug/gatecast-server', import.meta.url).pathname;
const rustBuilt = existsSync(RUST_BIN);
const url = (p: number): string => `http://127.0.0.1:${p}`;

const rusts: ChildProcess[] = [];

afterEach(async () => {
  for (const r of rusts.splice(0)) r.kill('SIGKILL');
  await cleanup();
});

interface Rust {
  base: string;
  child: ChildProcess;
  log: () => string;
  stop(): Promise<void>;
  kill(): Promise<void>;
}

/** A Rust gateway on the peer transport, finding the others by gossip only. */
async function rust(port: number, gossip: { port: number; seeds: string }): Promise<Rust> {
  const dir = mkdtempSync(join(tmpdir(), 'gc-gossip-'));
  const config = join(dir, 'proxy.json');
  writeFileSync(config, JSON.stringify({
    port,
    backend: '127.0.0.1:9',
    routes: [{ name: 'all', path: '/', messaging: true }],
    control: { prefix: '/_', endpoints: ['callback', 'publish', 'message'] },
    provenance: { internalCidrs: ['127.0.0.0/8', '::1'] },
    pubsub: { plugin: 'peer', peer: { secret: SECRET } },
    callbackBaseUrl: url(port),
    clusterTiming: { intervalMs: 100, leaseMs: 1000 },
    gossip: { ...gossip, intervalMs: 100 },
    drain: { preStopMs: 0, timeoutMs: 100 },
  }));
  const child = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
  rusts.push(child);
  let log = '';
  child.stderr!.on('data', (c: Buffer) => { log += c.toString(); });
  child.stdout!.on('data', (c: Buffer) => { log += c.toString(); });
  const exited = new Promise<void>((r) => child.once('exit', () => r()));
  await new Promise<void>((resolve, reject) => {
    const t = setTimeout(() => reject(new Error(`gatecast-server did not start: ${log}`)), 15_000);
    child.stdout!.on('data', () => { if (log.includes('listening on tcp')) { clearTimeout(t); resolve(); } });
    child.once('exit', (code) => { clearTimeout(t); reject(new Error(`gatecast-server exited ${code}: ${log}`)); });
  });
  return {
    base: url(port),
    child,
    log: () => log,
    stop: async () => { if (child.exitCode === null) child.kill('SIGTERM'); await exited; },
    kill: async () => { if (child.exitCode === null) child.kill('SIGKILL'); await exited; },
  };
}

/** The tag an instance's log says joined from `base`. */
function joined(log: string, base: string): string | undefined {
  return new RegExp(`gossip: ([0-9a-z]+) joined \\(${base.replace(/[.:/]/g, '\\$&')}\\)`).exec(log)?.[1];
}

/** Publish until `sub` has it: gossip, then the peer connections, then interest cross asynchronously. */
async function deliverUntil(pub: Client, sub: Client, topic: string, n: number): Promise<void> {
  await until(() => {
    if (sub.frames.some((f) => f.topic === topic && (f.data as Record<string, unknown> | undefined)?.n === n)) return true;
    pub.send({ action: 'publish', topic, data: { n } });
    return false;
  }, `${topic} #${n} delivered`, 30_000);
}

describe.runIf(rustBuilt)('gossip across runtimes', () => {
  it('⚠ one seed: TypeScript and Rust learn each other, messages cross, a crash is found dead and a stop heard as leaving', async () => {
    const [t1p, t1g, t2p, t2g, r1p, r1g, r2p, r2g] = await Promise.all(Array.from({ length: 8 }, () => freePort()));
    const seeds = `127.0.0.1:${t1g}`;
    // The seed is itself too (a DNS name names every instance, this one included).
    const t1 = await instance({ name: 'gossip-t1', port: t1p, urls: [], gossip: { port: t1g, seeds } });
    const r1 = await rust(r1p, { port: r1g, seeds });
    const t2 = await instance({ name: 'gossip-t2', port: t2p, urls: [], gossip: { port: t2g, seeds } });
    const r2 = await rust(r2p, { port: r2g, seeds });
    const logs = [t1.log, t2.log, r1.log, r2.log];
    const bases = [t1.base, t2.base, r1.base, r2.base];

    // Everyone hears of everyone else, from the one seed.
    await until(() => logs.every((log, i) => bases.every((b, j) => i === j || joined(log(), b) !== undefined)), 'every instance learned every other', 30_000);

    // The peer transport dialed what gossip found: messages cross both ways.
    const onT1 = await client(t1.base);
    const onT2 = await client(t2.base);
    const onR1 = await client(r1.base);
    const onR2 = await client(r2.base);
    for (const c of [onT1, onT2, onR1, onR2]) await c.ask({ action: 'subscribe', topic: 'room.*' });
    await deliverUntil(onR1, onT2, 'room.a', 1); // Rust → TypeScript
    await deliverUntil(onT1, onR2, 'room.b', 2); // TypeScript → Rust
    await deliverUntil(onR2, onR1, 'room.c', 3); // Rust → Rust

    // A Rust crash: dead, on both runtimes.
    const r2tag = joined(t1.log(), r2.base)!;
    await r2.kill();
    await until(() => [t1.log, t2.log, r1.log].every((log) => log().includes(`gossip: ${r2tag} is dead`)), 'the killed Rust instance found dead by all', 30_000);

    // A TypeScript stop in order: heard as leaving, on both runtimes.
    const t2tag = joined(r1.log(), t2.base)!;
    await t2.stop();
    await until(() => [t1.log, r1.log].every((log) => log().includes(`gossip: ${t2tag} left`)), 'the stopped TypeScript instance heard as leaving', 15_000);

    // A Rust stop in order: heard as leaving too.
    const r1tag = joined(t1.log(), r1.base)!;
    await r1.stop();
    await until(() => t1.log().includes(`gossip: ${r1tag} left`), 'the stopped Rust instance heard as leaving', 15_000);
  }, 120_000);
});
