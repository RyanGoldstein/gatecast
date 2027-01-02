/**
 * One instance of a WebAssembly component plugin, in a worker thread
 * (`wasm-host.ts` starts and feeds it).
 *
 * ⚠ Self-contained on purpose: no relative imports, and only type syntax
 * Node can strip — under the test runner this file runs as `.ts`, straight
 * from `src/`.
 *
 * Why a thread: a WebAssembly call cannot be interrupted on the thread that
 * makes it, and a plugin's time limit has to stop a runaway loop. Here the
 * main thread can terminate the worker. It also lets the guest's host calls
 * BLOCK (a component calls the host synchronously) while the gateway keeps
 * serving: `request-handle.body()` asks the main thread for the body and
 * waits on a shared flag (`Atomics.wait`) until it arrives.
 *
 * The sandbox, as the Rust host's (`gatecast-components`): no preopened
 * directory, no environment, no arguments, no sockets, stdio discarded (the
 * worker's stdout and stderr are never read), and outgoing HTTP only to the
 * allowed authorities — anything else is `HTTP-request-denied`.
 */
import { parentPort, receiveMessageOnPort, workerData, type MessagePort } from 'node:worker_threads';

interface Init {
  source: string;
  modules: Record<string, WebAssembly.Module>;
  allowHttp: string[];
  rpc: MessagePort;
  signal: SharedArrayBuffer;
}

interface CallMessage {
  phase: 'describe' | 'authenticate' | 'onRequest' | 'onResponse';
  ctx?: unknown;
  io?: { url: string; clientAddress?: string; body?: Uint8Array; responseBody?: Uint8Array };
}

type Shim = Record<string, Record<string, Record<string, unknown>>>;

const init = workerData as Init;
const signal = new Int32Array(init.signal);

/** Ask the main thread for something, and wait for it. */
function rpc(op: 'body' | 'responseBody'): Uint8Array {
  Atomics.store(signal, 0, 0);
  init.rpc.postMessage({ op });
  Atomics.wait(signal, 0, 0);
  const got = receiveMessageOnPort(init.rpc);
  const answer = got?.message as { ok: boolean; value?: Uint8Array; error?: string } | undefined;
  if (answer === undefined) throw 'the host did not answer';
  if (!answer.ok) throw answer.error ?? 'read failed';
  return answer.value ?? new Uint8Array(0);
}

/** `pluginHttpAllowed` in `values.ts` — repeated here, this file imports nothing of ours. */
function httpAllowed(allow: readonly string[], authority: string): boolean {
  const hasPort = (a: string) => {
    const end = a.lastIndexOf(']');
    return end >= 0 ? a.slice(end).includes(':') : a.includes(':');
  };
  const wanted = authority.trim().toLowerCase();
  if (wanted === '') return false;
  const host = hasPort(wanted) ? wanted.slice(0, wanted.lastIndexOf(':')) : wanted;
  return allow.some((raw) => {
    const entry = raw.trim().toLowerCase();
    if (entry === '') return false;
    return hasPort(entry) ? entry === wanted : entry === host;
  });
}

interface CallState {
  url: string;
  clientAddress?: string;
  body?: Uint8Array;
  bodyRead: boolean;
  setBody?: Uint8Array;
  responseBody?: Uint8Array;
  setResponseBody?: Uint8Array;
}

/** The host's `request-handle` resource, for one call. */
class RequestHandle {
  state: CallState;
  constructor(state: CallState) {
    this.state = state;
  }
  url(): string {
    return this.state.url;
  }
  clientAddress(): string | undefined {
    return this.state.clientAddress;
  }
  body(): Uint8Array {
    if (this.state.body === undefined) this.state.body = rpc('body');
    this.state.bodyRead = true;
    return this.state.body;
  }
  bodyWasRead(): boolean {
    return this.state.bodyRead;
  }
  setBody(body: Uint8Array): void {
    this.state.body = body;
    this.state.setBody = body;
    this.state.bodyRead = true;
  }
  responseBody(): Uint8Array {
    if (this.state.responseBody === undefined) this.state.responseBody = rpc('responseBody');
    return this.state.responseBody;
  }
  setResponseBody(body: Uint8Array): void {
    this.state.responseBody = body;
    this.state.setResponseBody = body;
  }
}

const denied = (code: string) => () => {
  throw code;
};

function imports(shim: Shim): Record<string, unknown> {
  const { cli, clocks, filesystem, http, io, random, sockets } = shim;
  const outgoing = http.outgoingHandler as { handle: (request: { authority(): string | undefined }, options: unknown) => unknown };
  return {
    'gatecast:module/types': { RequestHandle },
    'wasi:cli/environment': { getEnvironment: () => [], getArguments: () => [], initialCwd: () => undefined },
    'wasi:cli/exit': cli.exit,
    'wasi:cli/stderr': cli.stderr,
    'wasi:cli/stdin': cli.stdin,
    'wasi:cli/stdout': cli.stdout,
    'wasi:cli/terminal-input': cli.terminalInput,
    'wasi:cli/terminal-output': cli.terminalOutput,
    'wasi:cli/terminal-stderr': cli.terminalStderr,
    'wasi:cli/terminal-stdin': cli.terminalStdin,
    'wasi:cli/terminal-stdout': cli.terminalStdout,
    'wasi:clocks/monotonic-clock': clocks.monotonicClock,
    'wasi:clocks/wall-clock': clocks.wallClock,
    // No directory is preopened, so no file is reachable.
    'wasi:filesystem/preopens': { getDirectories: () => [] },
    'wasi:filesystem/types': filesystem.types,
    'wasi:http/outgoing-handler': {
      handle(request: { authority(): string | undefined }, options: unknown) {
        if (!httpAllowed(init.allowHttp, request.authority() ?? '')) throw { tag: 'HTTP-request-denied' };
        return outgoing.handle(request, options);
      },
    },
    'wasi:http/types': http.types,
    'wasi:io/error': io.error,
    'wasi:io/poll': io.poll,
    'wasi:io/streams': io.streams,
    'wasi:random/random': random.random,
    'wasi:random/insecure': random.insecure,
    'wasi:random/insecure-seed': random.insecureSeed,
    // No sockets: every way to make one is refused.
    'wasi:sockets/instance-network': sockets.instanceNetwork,
    'wasi:sockets/network': sockets.network,
    'wasi:sockets/tcp': sockets.tcp,
    'wasi:sockets/udp': sockets.udp,
    'wasi:sockets/tcp-create-socket': { createTcpSocket: denied('access-denied') },
    'wasi:sockets/udp-create-socket': { createUdpSocket: denied('access-denied') },
    'wasi:sockets/ip-name-lookup': { ...sockets.ipNameLookup, resolveAddresses: denied('permanent-resolver-failure') },
  };
}

interface Exports {
  plugin: { describe(): unknown };
  http: Record<'authenticate' | 'onRequest' | 'onResponse', (ctx: unknown, handle: RequestHandle) => unknown>;
}

async function start(): Promise<Exports> {
  const shim = (await import('@bytecodealliance/preview2-shim')) as unknown as Shim;
  const url = `data:text/javascript;base64,${Buffer.from(init.source).toString('base64')}`;
  const generated = (await import(url)) as { instantiate: (core: (name: string) => WebAssembly.Module, imports: Record<string, unknown>) => Promise<Exports> };
  return generated.instantiate((name) => {
    const module = init.modules[name];
    if (module === undefined) throw new Error(`no core module ${name}`);
    return module;
  }, imports(shim));
}

const ready = start();

parentPort!.on('message', (message: CallMessage) => {
  void ready.then((exports) => {
    try {
      if (message.phase === 'describe') {
        parentPort!.postMessage({ ok: true, result: exports.plugin.describe() });
        return;
      }
      const io = message.io!;
      const state: CallState = { url: io.url, clientAddress: io.clientAddress, body: io.body, bodyRead: io.body !== undefined, responseBody: io.responseBody };
      const handle = new RequestHandle(state);
      const result = exports.http[message.phase](message.ctx, handle);
      parentPort!.postMessage({ ok: true, result, setBody: state.setBody, setResponseBody: state.setResponseBody });
    } catch (err) {
      parentPort!.postMessage({ ok: false, error: err instanceof Error ? err.message : typeof err === 'string' ? err : JSON.stringify(err) });
    }
  }, (err: unknown) => {
    parentPort!.postMessage({ ok: false, error: `did not instantiate: ${err instanceof Error ? err.message : String(err)}` });
  });
});
