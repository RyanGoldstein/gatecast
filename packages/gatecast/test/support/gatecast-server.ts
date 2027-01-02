/**
 * Start `gatecast-server` (the Rust runtime) for a test, without the race of a
 * port picked and then bound: a free port is only free until someone else
 * binds it, and on a busy machine another test file sometimes does, between
 * `freePort()` and the server's bind (`cannot bind tcp/<port>`, exit 2). So
 * the config is built FOR a port, and written again and the server started
 * again on a new port when it could not bind, up to `attempts` times.
 *
 * A caller whose other instances already name the port (a fleet's seeds, a
 * cluster's peers) passes `port`: that is started once, with no retry.
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { writeFileSync } from 'node:fs';
import { createServer } from 'node:net';

/** The debug build `cargo build -p gatecast-server` makes. */
export const GATECAST_SERVER_BIN = new URL('../../../../target/debug/gatecast-server', import.meta.url).pathname;

/** What `gatecast-server` says when its TCP port was taken (config and environment paths). */
const BIND_REFUSED = /(cannot|could not) bind tcp\//;

export interface GatecastServer {
  port: number;
  /** `http://127.0.0.1:<port>` */
  base: string;
  child: ChildProcess;
  /** Everything it wrote, stdout and stderr, so far. */
  output(): string;
  /** SIGTERM, and wait for it to exit (⚠ after its pre-stop delay, `drain.preStopMs`: seconds by default). */
  stop(): Promise<void>;
  /** SIGKILL (a crash), and wait for it to exit. */
  kill(): Promise<void>;
}

export interface GatecastServerOptions {
  /** The config for a port; written to `configPath` before each start. */
  config: (port: number) => object;
  configPath: string;
  /** A port the caller chose (others name it): started once, no retry. */
  port?: number;
  env?: NodeJS.ProcessEnv;
  /** Waiting for `listening on tcp`, per attempt. Default 10 s. */
  timeoutMs?: number;
  /** Starts on a new port after a refused bind. Default 3. */
  attempts?: number;
}

/** A port nothing is listening on right now (it may be taken before it is used). */
export async function freePort(): Promise<number> {
  const s = createServer();
  await new Promise<void>((r) => s.listen(0, '127.0.0.1', () => r()));
  const port = (s.address() as { port: number }).port;
  await new Promise((r) => s.close(r));
  return port;
}

export async function startGatecastServer(options: GatecastServerOptions): Promise<GatecastServer> {
  const attempts = options.port === undefined ? (options.attempts ?? 3) : 1;
  let last = '';
  for (let attempt = 1; attempt <= attempts; attempt++) {
    const port = options.port ?? await freePort();
    writeFileSync(options.configPath, JSON.stringify(options.config(port)));
    const started = await startOnce(port, options);
    if ('server' in started) return started.server;
    last = started.error;
    if (!started.bindRefused) break;
  }
  throw new Error(last);
}

async function startOnce(port: number, options: GatecastServerOptions): Promise<{ server: GatecastServer } | { error: string; bindRefused: boolean }> {
  const child = spawn(GATECAST_SERVER_BIN, ['--config', options.configPath], {
    stdio: ['ignore', 'pipe', 'pipe'],
    ...(options.env ? { env: options.env } : {}),
  });
  let log = '';
  child.stdout!.on('data', (c: Buffer) => { log += c.toString(); });
  child.stderr!.on('data', (c: Buffer) => { log += c.toString(); });
  const exited = new Promise<void>((r) => child.once('exit', () => r()));
  const outcome = await new Promise<'listening' | 'timeout' | number | null>((resolve) => {
    const t = setTimeout(() => resolve('timeout'), options.timeoutMs ?? 10_000);
    child.stdout!.on('data', () => { if (log.includes('listening on tcp')) { clearTimeout(t); resolve('listening'); } });
    child.once('exit', (code) => { clearTimeout(t); resolve(code); });
  });
  if (outcome === 'listening') {
    return {
      server: {
        port,
        base: `http://127.0.0.1:${port}`,
        child,
        output: () => log,
        stop: async () => { if (child.exitCode === null && child.signalCode === null) child.kill('SIGTERM'); await exited; },
        kill: async () => { if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL'); await exited; },
      },
    };
  }
  if (outcome === 'timeout') {
    child.kill('SIGKILL');
    await exited;
    return { error: `gatecast-server did not start on tcp/${port}:\n${log}`, bindRefused: false };
  }
  return { error: `gatecast-server exited ${outcome} on tcp/${port}:\n${log}`, bindRefused: BIND_REFUSED.test(log) };
}
