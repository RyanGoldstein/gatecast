/**
 * Gateways in their own processes, and WebSocket clients on them: the
 * harness of peer-fleet.test.ts and cross-runtime/peer.parity.test.ts.
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { createServer as createNetServer } from 'node:net';

export const SECRET = 'fleet-secret-0123456789';
const VITE_NODE = new URL('../../../../node_modules/.bin/vite-node', import.meta.url).pathname;
const INSTANCE = new URL('./instance.ts', import.meta.url).pathname;
const CWD = new URL('../..', import.meta.url).pathname;

export type Frame = Record<string, unknown>;

export async function until(check: () => boolean, what: string, ms = 15_000): Promise<void> {
  const end = Date.now() + ms;
  while (!check()) {
    if (Date.now() > end) throw new Error(`timed out: ${what}`);
    await new Promise((r) => setTimeout(r, 20));
  }
}

export const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

/** {@link until}, for a check that has to ask over the network. */
export async function untilAsync(check: () => Promise<boolean>, what: string, ms = 15_000): Promise<void> {
  const end = Date.now() + ms;
  while (!(await check().catch(() => false))) {
    if (Date.now() > end) throw new Error(`timed out: ${what}`);
    await new Promise((r) => setTimeout(r, 50));
  }
}

/**
 * A gateway's cluster tag (docs/CLUSTER.md), read from a greeting's
 * pod-addressed `messageUrl` (`{base}/_/i/{tag}/message/{id}`).
 */
export async function tagOf(base: string): Promise<string> {
  const ws = new WebSocket(base.replace(/^http/, 'ws') + '/', 'gatecast.json.v1');
  try {
    const greeting = await new Promise<Frame>((resolve, reject) => {
      const t = setTimeout(() => reject(new Error(`no greeting from ${base}`)), 15_000);
      ws.onmessage = (e) => { clearTimeout(t); resolve(JSON.parse(String(e.data)) as Frame); };
      ws.onerror = () => { clearTimeout(t); reject(new Error(`ws ${base}`)); };
    });
    const tag = /\/i\/([^/]+)\/message\//.exec(String(greeting.messageUrl))?.[1];
    if (tag === undefined) throw new Error(`no pod-addressed messageUrl from ${base}: ${JSON.stringify(greeting)}`);
    return tag;
  } finally {
    ws.close();
  }
}

/**
 * Whether the gateway at `base` knows the instance tagged `tag`: its cluster
 * registry has that instance's address (its `hello` arrived over a peer
 * connection), which is what a `replay.request` or `state.request` answer
 * is checked against. Observed through the pod-addressed route: a known tag
 * is forwarded, an unknown one is 404 `Unknown instance`.
 */
export async function knows(base: string, tag: string): Promise<boolean> {
  const res = await fetch(`${base}/_/i/${tag}/message/probe`, { signal: AbortSignal.timeout(5_000) });
  const body = await res.text();
  return !(res.status === 404 && body.includes('Unknown instance'));
}

/** Until every gateway in `bases` knows every other (see {@link knows}). */
export async function acquainted(bases: string[], ms = 30_000): Promise<void> {
  const tags = await Promise.all(bases.map(tagOf));
  await untilAsync(async () => {
    for (const [i, base] of bases.entries()) {
      for (const [j, tag] of tags.entries()) if (i !== j && !(await knows(base, tag))) return false;
    }
    return true;
  }, `${bases.join(', ')} know each other`, ms);
}

export async function freePort(): Promise<number> {
  const s = createNetServer();
  await new Promise<void>((r) => s.listen(0, '127.0.0.1', () => r()));
  const port = (s.address() as { port: number }).port;
  await new Promise((r) => s.close(r));
  return port;
}

export interface Instance {
  port: number;
  base: string;
  child: ChildProcess;
  log: () => string;
  stop(): Promise<void>;
  kill(): Promise<void>;
}

const running: Instance[] = [];
const clients: Client[] = [];

/** Close every client and kill every instance (afterEach). */
export async function cleanup(): Promise<void> {
  for (const c of clients.splice(0)) c.close();
  await Promise.all(running.splice(0).map((i) => i.kill()));
}

/** A TypeScript gateway in its own process. */
export async function instance(settings: { name: string; port: number; urls: string[]; secret?: string; replay?: object; leadership?: object; redis?: string; gossip?: object }): Promise<Instance> {
  const child = spawn(VITE_NODE, [INSTANCE, JSON.stringify({ secret: SECRET, ...settings })], { cwd: CWD, stdio: ['ignore', 'pipe', 'pipe'] });
  let log = '';
  child.stderr!.on('data', (c: Buffer) => { log += c.toString(); });
  child.stdout!.on('data', (c: Buffer) => { log += c.toString(); });
  const exited = new Promise<void>((r) => child.once('exit', () => r()));
  await new Promise<void>((resolve, reject) => {
    const t = setTimeout(() => reject(new Error(`${settings.name} did not start: ${log}`)), 30_000);
    child.stdout!.on('data', () => { if (log.includes('listening\n')) { clearTimeout(t); resolve(); } });
    child.once('exit', (code) => { clearTimeout(t); reject(new Error(`${settings.name} exited ${code}: ${log}`)); });
  });
  const it: Instance = {
    port: settings.port,
    base: `http://127.0.0.1:${settings.port}`,
    child,
    log: () => log,
    stop: async () => { if (child.exitCode === null) child.kill('SIGTERM'); await exited; },
    kill: async () => { if (child.exitCode === null) child.kill('SIGKILL'); await exited; },
  };
  running.push(it);
  return it;
}

export interface Client {
  id: string;
  frames: Frame[];
  send(frame: Frame): void;
  /** Send with a `_ref` and wait for the answer carrying it. */
  ask(frame: Frame): Promise<Frame>;
  /** The newest frame for which `pick` holds. */
  last(pick: (f: Frame) => boolean): Frame | undefined;
  close(): void;
}

export async function client(base: string): Promise<Client> {
  const ws = new WebSocket(base.replace(/^http/, 'ws') + '/', 'gatecast.json.v1');
  const frames: Frame[] = [];
  ws.onmessage = (e) => frames.push(JSON.parse(String(e.data)) as Frame);
  await new Promise<void>((resolve, reject) => { ws.onopen = () => resolve(); ws.onerror = () => reject(new Error(`ws ${base}`)); });
  await until(() => frames.length > 0, 'greeting');
  const hello = frames.shift()!;
  let ref = 0;
  const c: Client = {
    id: hello.connectionId as string,
    frames,
    send: (f) => ws.send(JSON.stringify(f)),
    ask: async (f) => {
      const _ref = `r${++ref}`;
      ws.send(JSON.stringify({ ...f, _ref }));
      await until(() => frames.some((x) => x._ref === _ref), `an answer to ${JSON.stringify(f)}`);
      return frames.find((x) => x._ref === _ref)!;
    },
    last: (pick) => [...frames].reverse().find(pick),
    close: () => ws.close(),
  };
  clients.push(c);
  return c;
}

