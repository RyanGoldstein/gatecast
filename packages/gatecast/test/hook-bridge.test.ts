import { describe, it, expect } from 'vitest';
import { createRequire } from 'node:module';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { nativeAvailable } from '../src/native.js';

/**
 * `HookBridge` — the instrument, and the two ways it used to be a foot-gun.
 *
 * Measured 2026-09-23: one crossing costs 11.5–26 µs, against ~0.9 µs for the
 * ENTIRE JavaScript per-request pipeline. That rules it out as a request-path
 * mechanism, which is why `Decision::Delegate` stays whole-request delegation
 * rather than a hook-by-hook bounce across the boundary.
 *
 * ⚠ Both defects below were found by the first real use of the type, and both
 * killed or hung the PROCESS rather than the call. They are tested here because
 * a measurement instrument still gets picked up and pointed at things, and
 * `HookBridge` is part of the addon's public surface.
 */

interface Bridge {
  invoke(payload: string): Promise<string>;
  release(): void;
}
interface Native {
  HookBridge: new (callback: (payload: string) => string | Promise<string>) => Bridge;
}

const loadNative = (): Native =>
  createRequire(import.meta.url)('@gatecast/native') as Native;

const available = nativeAvailable();

/**
 * Run a snippet in a child process with the addon loaded as `native`.
 *
 * Rejects if the child aborts, hangs or exits non-zero — which is the whole
 * point: both defects this file covers destroy the process rather than the
 * call, and are invisible to an assertion running inside it.
 */
async function runInChild(body: string): Promise<{ stdout: string }> {
  const script = `
    const { createRequire } = require('node:module');
    const native = createRequire(${JSON.stringify(import.meta.url)})('@gatecast/native');
    ${body}
  `;
  return promisify(execFile)(process.execPath, ['-e', script], { timeout: 10_000 });
}

describe('HookBridge', () => {
  it.skipIf(!available)('calls an ASYNC hook without aborting the process', async () => {
    // ⚠ This exact call used to abort:
    //   FATAL ERROR: Failed to convert return value in ThreadsafeFunction
    //   callback into Rust value: StringExpected, `Object {}` into `String`
    // Every hook in this proxy is declared `void | Promise<void>`, so an async
    // hook is the NORMAL case — the bridge failed on the first one it ever saw.
    //
    // ⚠⚠ Runs in a CHILD PROCESS, and that is not incidental. In-process, the
    // abort kills the vitest WORKER: the run does fail (exit 1), but it fails as
    // an unhandled `Channel closed` rejection that names no test, and it takes
    // every other test in this file down with it. A test for a process-killing
    // defect belongs in a process that is expendable.
    const { stdout } = await runInChild(`
      const bridge = new native.HookBridge(async (p) => '{"len":' + p.length + '}');
      bridge.invoke('hello').then((out) => { process.stdout.write(out); bridge.release(); });
    `);
    expect(stdout).toBe('{"len":5}');
  }, 15_000);

  it.skipIf(!available)('still calls a SYNCHRONOUS hook', async () => {
    const bridge = new (loadNative().HookBridge)((payload) => `{"len":${payload.length}}`);
    await expect(bridge.invoke('hello')).resolves.toBe('{"len":5}');
    bridge.release();
  });

  it.skipIf(!available)('surfaces a rejected hook as an error, not an abort', async () => {
    const { stdout } = await runInChild(`
      const bridge = new native.HookBridge(async () => { throw new Error('hook blew up'); });
      bridge.invoke('x').then(
        () => process.stdout.write('RESOLVED — the rejection was swallowed'),
        (err) => process.stdout.write(err.message),
      ).then(() => bridge.release());
    `);
    expect(stdout).toBe('hook blew up');
  }, 15_000);

  it.skipIf(!available)('AWAITS the promise rather than returning when it is created', async () => {
    // Not pedantry about correctness alone: a bridge that returned as soon as
    // the promise existed would time how long it takes to START the hook, and
    // report a crossing cost several times too good.
    const { stdout } = await runInChild(`
      const bridge = new native.HookBridge(
        () => new Promise((resolve) => setTimeout(() => resolve('{"slow":true}'), 50)),
      );
      const started = Date.now();
      bridge.invoke('x').then((out) => {
        process.stdout.write(out + ':' + (Date.now() - started >= 45));
        bridge.release();
      });
    `);
    expect(stdout).toBe('{"slow":true}:true');
  }, 15_000);

  it.skipIf(!available)('does not keep the process alive once RELEASED', async () => {
    // ⚠ A ThreadsafeFunction is a libuv handle, and a referenced handle keeps
    // the loop alive: before `release`, a process that built a bridge never
    // exited, however finished it was. In a request path that is no graceful
    // drain and a SIGTERM deploy hanging until something kills it.
    //
    // Runs in a child process because the assertion IS "the process exits".
    const { stdout } = await runInChild(`
      const bridge = new native.HookBridge((p) => p);
      bridge.invoke('x').then(() => { bridge.release(); });
    `);
    expect(stdout).toBe('');
  }, 15_000);
});
