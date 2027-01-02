/**
 * WebAssembly component plugins under Node — the same `.wasm` gatecast-server
 * runs with wasmtime, run here through jco. ⇄ Rust `gatecast-components`.
 *
 * ## Load (once, when the pipeline is compiled)
 *
 * 1. **Transpile** the component with jco (`@bytecodealliance/jco-transpile`),
 *    in memory, at load time: the plugins folder holds only `.wasm`, whoever
 *    built it (ComponentizeJS, Rust, any language), so Node must accept what
 *    wasmtime accepts without a build step of its own. A file that is not a
 *    component, or was built against another version of the world, is
 *    refused here, naming it.
 * 2. **Cap memory**: each core module's memories get a maximum of
 *    `pluginLimits.memoryBytes` written into their declaration
 *    ({@link capMemory}) before compiling, so a `memory.grow` past it fails
 *    inside the guest, as under wasmtime.
 * 3. **Compile** the core modules once (`WebAssembly.compile`); every
 *    instance shares them.
 * 4. **Instantiate** one instance in a worker and read its manifest.
 *
 * ## Call
 *
 * Instances live in worker threads, one each, pooled per plugin (up to
 * `pluginLimits.instances` at once; more callers wait). A call posts the
 * context to an idle instance; the guest's host calls that need the main
 * thread (reading the body) block the worker, never the event loop. After
 * `pluginLimits.timeoutMs` the worker is terminated, which stops a runaway
 * loop, and the instance is replaced on demand.
 */
import { existsSync } from 'node:fs';
import { Worker, MessageChannel, type MessagePort } from 'node:worker_threads';
import type { WitContext, WitPhase } from '../plugin.js';

/** The sandbox's limits — `pluginLimits`, the same names as gatecast-server's. */
export interface PluginLimits {
  /** Largest linear memory, in bytes. Default 128 MiB. */
  memoryBytes?: number;
  /** Wall time for one phase call, in milliseconds. Default 100. */
  timeoutMs?: number;
  /** Instances per plugin that may run at once. Default 16. */
  instances?: number;
  /** Authorities (`host` or `host:port`) outgoing HTTP may reach. Default none. */
  allowHttp?: readonly string[];
}

export const PLUGIN_LIMIT_DEFAULTS: Readonly<Required<PluginLimits>> = Object.freeze({
  memoryBytes: 128 * 1024 * 1024,
  timeoutMs: 100,
  instances: 16,
  allowHttp: Object.freeze([]) as readonly string[],
});

/** The WIT package and world a plugin must be built against. */
export const WORLD = 'gatecast:module/module@0.6.0';
const VERSION = '0.6.0';

/** Where a plugin's measurements go — recorded as `proxy.plugin.*`. */
export interface PluginObserver {
  compiled?(plugin: string, ms: number): void;
  instantiated?(plugin: string, ms: number): void;
  instances?(plugin: string, state: 'busy' | 'idle', delta: number): void;
}

/** Why a plugin did not load. Names the file. */
export class PluginLoadError extends Error {}

/** Why a call failed: the caller answers 500 and logs it. */
export class PluginCallError extends Error {
  constructor(readonly kind: 'timeout' | 'trap', message: string) {
    super(message);
  }
}

/** What a call needs from the request, and how to read its bodies. */
export interface CallIo {
  url: string;
  clientAddress?: string;
  /** The body, when it is already in hand. */
  body?: Uint8Array;
  readBody(): Promise<Uint8Array>;
  responseBody?: Uint8Array;
  readResponseBody(): Promise<Uint8Array>;
}

/** A call's answer, and what the guest replaced. */
export interface CallOutcome {
  result: unknown;
  setBody?: Uint8Array;
  setResponseBody?: Uint8Array;
}

export type PhaseName = 'authenticate' | 'onRequest' | 'onResponse';

/** A loaded plugin, whichever host runs it. */
export interface HostedPlugin {
  readonly name: string;
  readonly phases: readonly WitPhase[];
  /** `wasm` for a component; `js` for a JavaScript plugin under Node. */
  readonly engine: 'wasm' | 'js';
  /** `portable` for a component; a JavaScript plugin's declared host. */
  readonly host: 'portable' | 'node';
  readonly file: string;
  /** The component's size in bytes (0 for JavaScript). */
  readonly size: number;
  /** Transpiling and compiling, in ms (0 for JavaScript). */
  readonly compileMs: number;
  call(phase: PhaseName, ctx: WitContext, io: CallIo): Promise<CallOutcome>;
  close(): Promise<void>;
}

async function optional<T>(specifier: string, file: string): Promise<T> {
  try {
    return (await import(specifier)) as T;
  } catch (err) {
    if ((err as { code?: string }).code === 'ERR_MODULE_NOT_FOUND') {
      throw new PluginLoadError(
        `plugin ${file}: WebAssembly plugins under Node need @bytecodealliance/jco-transpile and @bytecodealliance/preview2-shim — ` +
        'npm install @bytecodealliance/jco-transpile @bytecodealliance/preview2-shim',
      );
    }
    throw err;
  }
}

// ── The memory cap ──────────────────────────────────────────────────────────

function readLeb(bytes: Uint8Array, at: number): { value: bigint; next: number } {
  let value = 0n;
  let shift = 0n;
  let i = at;
  for (;;) {
    const byte = bytes[i++];
    if (byte === undefined) throw new Error('truncated LEB128');
    value |= BigInt(byte & 0x7f) << shift;
    shift += 7n;
    if ((byte & 0x80) === 0) return { value, next: i };
  }
}

function writeLeb(value: bigint): number[] {
  const out: number[] = [];
  let rest = value;
  do {
    let byte = Number(rest & 0x7fn);
    rest >>= 7n;
    if (rest !== 0n) byte |= 0x80;
    out.push(byte);
  } while (rest !== 0n);
  return out;
}

/**
 * Give every memory a core module DEFINES a maximum of `bytes` (in 64 KiB
 * pages), keeping a smaller maximum it already has. A memory whose minimum
 * is above the cap cannot be instantiated — as under wasmtime. Other
 * sections are copied unchanged.
 */
export function capMemory(module: Uint8Array, bytes: number): Uint8Array {
  const pages = BigInt(Math.max(0, Math.floor(bytes / 65536)));
  if (module.length < 8 || module[0] !== 0 || module[1] !== 0x61 || module[2] !== 0x73 || module[3] !== 0x6d) return module;
  const out: number[] = Array.from(module.subarray(0, 8));
  let at = 8;
  while (at < module.length) {
    const id = module[at];
    const size = readLeb(module, at + 1);
    const start = size.next;
    const end = start + Number(size.value);
    if (id !== 5) {
      for (let i = at; i < end; i += 1) out.push(module[i]);
      at = end;
      continue;
    }
    const body: number[] = [];
    const count = readLeb(module, start);
    body.push(...writeLeb(count.value));
    let p = count.next;
    for (let m = 0n; m < count.value; m += 1n) {
      const flags = module[p++];
      const min = readLeb(module, p);
      p = min.next;
      let max: bigint | undefined;
      if ((flags & 1) !== 0) {
        const read = readLeb(module, p);
        max = read.value;
        p = read.next;
      }
      // Page-size immediate (custom page sizes), when present.
      let pageSize: number[] = [];
      if ((flags & 8) !== 0) {
        const read = readLeb(module, p);
        pageSize = writeLeb(read.value);
        p = read.next;
      }
      const capped = max === undefined || max > pages ? pages : max;
      body.push(flags | 1, ...writeLeb(min.value), ...writeLeb(capped < min.value ? min.value : capped), ...pageSize);
      if (min.value > pages) throw new PluginLoadError(`a memory's initial size (${min.value} pages) is above pluginLimits.memoryBytes`);
    }
    out.push(5, ...writeLeb(BigInt(body.length)), ...body);
    at = end;
  }
  return Uint8Array.from(out);
}

// ── Instances ───────────────────────────────────────────────────────────────

function workerFile(): URL {
  const built = new URL('./worker.js', import.meta.url);
  return existsSync(built) ? built : new URL('./worker.ts', import.meta.url);
}

interface Pending {
  resolve(value: CallOutcome & { ok: boolean; error?: string }): void;
  reject(err: Error): void;
  io?: CallIo;
}

/** One worker, one instance. */
class Instance {
  readonly worker: Worker;
  private readonly rpc: MessagePort;
  private readonly signal: Int32Array;
  private pending?: Pending;
  dead = false;

  constructor(source: string, modules: Record<string, WebAssembly.Module>, allowHttp: readonly string[]) {
    const channel = new MessageChannel();
    const shared = new SharedArrayBuffer(4);
    this.signal = new Int32Array(shared);
    this.rpc = channel.port1;
    this.worker = new Worker(workerFile(), {
      workerData: { source, modules, allowHttp: [...allowHttp], rpc: channel.port2, signal: shared },
      transferList: [channel.port2],
      // The guest's stdout and stderr go nowhere (never read, never printed).
      stdout: true,
      stderr: true,
    });
    this.worker.stdout.resume();
    this.worker.stderr.resume();
    this.worker.unref();
    this.rpc.unref();
    this.worker.on('message', (message: CallOutcome & { ok: boolean; error?: string }) => {
      const pending = this.pending;
      this.pending = undefined;
      pending?.resolve(message);
    });
    const fail = (why: string) => {
      this.dead = true;
      const pending = this.pending;
      this.pending = undefined;
      pending?.reject(new PluginCallError('trap', why));
    };
    this.worker.on('error', (err) => fail(err.message));
    this.worker.on('exit', (code) => fail(`the instance exited (${code})`));
    // The guest asking for a body: read it here, answer, wake the worker.
    this.rpc.on('message', (request: { op: 'body' | 'responseBody' }) => {
      const io = this.pending?.io;
      const read = io === undefined ? Promise.reject(new Error('no call in progress'))
        : request.op === 'body' ? io.readBody() : io.readResponseBody();
      void read.then(
        (value) => this.rpc.postMessage({ ok: true, value }),
        (err: unknown) => this.rpc.postMessage({ ok: false, error: err instanceof Error ? err.message : String(err) }),
      ).finally(() => {
        Atomics.store(this.signal, 0, 1);
        Atomics.notify(this.signal, 0);
      });
    });
  }

  /** Post a call and wait for it, up to `timeoutMs`. */
  run(message: unknown, timeoutMs: number, io?: CallIo): Promise<CallOutcome & { ok: boolean; error?: string }> {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.dead = true;
        this.pending = undefined;
        void this.worker.terminate();
        reject(new PluginCallError('timeout', 'ran past its time limit'));
      }, timeoutMs);
      this.pending = {
        io,
        resolve: (value) => { clearTimeout(timer); resolve(value); },
        reject: (err) => { clearTimeout(timer); reject(err); },
      };
      this.worker.postMessage(message);
    });
  }

  terminate(): Promise<number> {
    this.dead = true;
    return this.worker.terminate();
  }
}

/** A component plugin and its pool of instances. */
class WasmPlugin implements HostedPlugin {
  readonly engine = 'wasm' as const;
  readonly host = 'portable' as const;
  name = '';
  phases: readonly WitPhase[] = [];
  private readonly idle: Instance[] = [];
  private running = 0;
  private readonly waiting: (() => void)[] = [];
  private closed = false;

  constructor(
    readonly file: string,
    readonly size: number,
    readonly compileMs: number,
    private readonly source: string,
    private readonly modules: Record<string, WebAssembly.Module>,
    private readonly limits: Readonly<Required<PluginLimits>>,
    private readonly observer: PluginObserver,
  ) {}

  /** Time to start an instance and describe it: the phase limit, but at least a second. */
  private get setupMs(): number {
    return Math.max(this.limits.timeoutMs, 1000);
  }

  async describe(): Promise<{ name: string; phases: WitPhase[] }> {
    const started = performance.now();
    const instance = new Instance(this.source, this.modules, this.limits.allowHttp);
    let answer;
    try {
      answer = await instance.run({ phase: 'describe' }, this.setupMs);
    } catch (err) {
      await instance.terminate();
      throw err;
    }
    if (!answer.ok) {
      await instance.terminate();
      throw new PluginCallError('trap', answer.error ?? 'describe failed');
    }
    const manifest = answer.result as { name: string; phases: WitPhase[] };
    this.observer.instantiated?.(manifest.name, performance.now() - started);
    this.idle.push(instance);
    return manifest;
  }

  private async take(): Promise<Instance> {
    while (this.running >= this.limits.instances) {
      await new Promise<void>((resolve) => this.waiting.push(resolve));
    }
    this.running += 1;
    const ready = this.idle.pop();
    if (ready !== undefined) {
      this.observer.instances?.(this.name, 'idle', -1);
      return ready;
    }
    const started = performance.now();
    const instance = new Instance(this.source, this.modules, this.limits.allowHttp);
    // Made lazily: the first call on it waits for it to instantiate, and
    // that wait is the instance's start-up, not the call's.
    const warm = await instance.run({ phase: 'describe' }, this.setupMs).catch((err: unknown) => {
      this.running -= 1;
      this.waiting.shift()?.();
      throw err;
    });
    if (!warm.ok) {
      this.running -= 1;
      this.waiting.shift()?.();
      await instance.terminate();
      throw new PluginCallError('trap', warm.error ?? 'did not instantiate');
    }
    this.observer.instantiated?.(this.name, performance.now() - started);
    return instance;
  }

  private give(instance: Instance): void {
    this.running -= 1;
    if (!instance.dead && !this.closed) {
      this.idle.push(instance);
      this.observer.instances?.(this.name, 'idle', 1);
    } else if (!instance.dead) {
      void instance.terminate();
    }
    this.waiting.shift()?.();
  }

  async call(phase: PhaseName, ctx: WitContext, io: CallIo): Promise<CallOutcome> {
    // After close (a reconfigure replaced the folder) a request already in
    // flight still runs; its instance is stopped when it is given back.
    const instance = await this.take();
    this.observer.instances?.(this.name, 'busy', 1);
    try {
      const answer = await instance.run({
        phase,
        ctx,
        io: { url: io.url, clientAddress: io.clientAddress, body: io.body, responseBody: io.responseBody },
      }, this.limits.timeoutMs, io);
      if (!answer.ok) {
        // A trap leaves the instance in an unknown state: discard it.
        void instance.terminate();
        throw new PluginCallError('trap', answer.error ?? 'trapped');
      }
      return { result: answer.result, setBody: answer.setBody, setResponseBody: answer.setResponseBody };
    } finally {
      this.observer.instances?.(this.name, 'busy', -1);
      this.give(instance);
    }
  }

  async close(): Promise<void> {
    this.closed = true;
    const idle = this.idle.splice(0);
    if (idle.length > 0) this.observer.instances?.(this.name, 'idle', -idle.length);
    await Promise.all(idle.map((instance) => instance.terminate()));
  }
}

interface JcoOutput {
  files: Record<string, Uint8Array | string> | [string, Uint8Array][];
  imports: string[];
  exports: [string, string][];
}

/** Load one component: transpile, cap memory, compile, describe. */
export async function loadWasmPlugin(
  file: string,
  bytes: Uint8Array,
  limits: Readonly<Required<PluginLimits>>,
  observer: PluginObserver = {},
): Promise<HostedPlugin> {
  const jco = await optional<{ transpileBytes(bytes: Uint8Array, options: Record<string, unknown>): Promise<JcoOutput> }>('@bytecodealliance/jco-transpile', file);
  await optional<unknown>('@bytecodealliance/preview2-shim', file);
  const started = performance.now();
  let out: JcoOutput;
  try {
    out = await jco.transpileBytes(bytes, { name: 'plugin', instantiation: { tag: 'async' }, noTypescript: true, wasiShim: false });
  } catch (err) {
    const why = (err instanceof Error ? err.message : String(err)).split('\n')[0];
    throw new PluginLoadError(`plugin ${file} is not a WebAssembly component: ${why}`);
  }
  const exported = new Set(out.exports.map(([name]) => name));
  if (!exported.has(`gatecast:module/plugin@${VERSION}`) || !exported.has(`gatecast:module/http@${VERSION}`)) {
    throw new PluginLoadError(`plugin ${file} does not implement the world ${WORLD}`);
  }
  const files = new Map(Array.isArray(out.files) ? out.files : Object.entries(out.files));
  const source = files.get('plugin.js');
  if (source === undefined) throw new PluginLoadError(`plugin ${file}: jco produced no JavaScript`);
  const text = typeof source === 'string' ? source : new TextDecoder().decode(source);
  // jco names imports without their version; the trampolines keep it.
  const otherVersion = /gatecast:module\/types@(\d+\.\d+\.\d+)/.exec(text);
  if (otherVersion !== null && otherVersion[1] !== VERSION) {
    throw new PluginLoadError(`plugin ${file} imports what gatecast does not provide (${WORLD}): gatecast:module/types@${otherVersion[1]}`);
  }
  const modules: Record<string, WebAssembly.Module> = {};
  for (const [name, content] of files) {
    if (!name.endsWith('.wasm')) continue;
    const core = typeof content === 'string' ? new TextEncoder().encode(content) : content;
    let capped: Uint8Array;
    try {
      capped = capMemory(core, limits.memoryBytes);
    } catch (err) {
      throw new PluginLoadError(`plugin ${file} did not instantiate: ${err instanceof Error ? err.message : String(err)}`);
    }
    modules[name] = await WebAssembly.compile(capped as Uint8Array<ArrayBuffer>);
  }
  const compileMs = performance.now() - started;
  const plugin = new WasmPlugin(file, bytes.length, compileMs, text, modules, limits, observer);
  let manifest;
  try {
    manifest = await plugin.describe();
  } catch (err) {
    throw new PluginLoadError(`plugin ${file}: describe failed: ${err instanceof Error ? err.message : String(err)}`);
  }
  if (typeof manifest.name !== 'string' || manifest.name.trim() === '') {
    await plugin.close();
    throw new PluginLoadError(`plugin ${file} has an empty name`);
  }
  plugin.name = manifest.name;
  plugin.phases = manifest.phases;
  observer.compiled?.(manifest.name, compileMs);
  observer.instances?.(manifest.name, 'idle', 1);
  return plugin;
}
