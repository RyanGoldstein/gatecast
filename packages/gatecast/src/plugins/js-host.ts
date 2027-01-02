/**
 * JavaScript plugins under Node — a `.js` file in the plugins folder, loaded
 * directly (`import()`), no compilation. It exports (default) a plugin made
 * with `definePlugin` (`gatecast/plugin`), the same source `gatecast compile`
 * turns into a component.
 *
 * It runs IN-PROCESS, through the same conversions a component's exports
 * make (`toComponentExports`), so a context crosses the same way and a flow
 * means the same thing. It is trusted application code, like a route's hooks:
 * no sandbox and no time limit. Its host is `node` unless it declares
 * `host: 'portable'` (module-host.ts) — and gatecast-server refuses it either
 * way (`jsPluginRefusal`): compile it to run there.
 *
 * ⚠ A phase is synchronous, and in-process the host cannot block for a body
 * that has not arrived. So when a phase asks for a body that is not in hand,
 * the host reads it and RUNS THE PHASE AGAIN from the start, on a fresh copy
 * of the context, with the body now in hand. A phase therefore must not have
 * effects outside its return value before it reads a body — which a phase
 * meant to be compiled to a component must not have anyway.
 */
import { stat } from 'node:fs/promises';
import { pathToFileURL } from 'node:url';
import { toComponentExports, type PluginDefinition, type WitContext, type WitExports, type WitPhase, type WitRequestHandle } from '../plugin.js';
import { PluginCallError, PluginLoadError, type CallIo, type CallOutcome, type HostedPlugin, type PhaseName } from './wasm-host.js';

/** Thrown inside a phase that asked for a body not yet read. */
class NeedBody {
  constructor(readonly which: 'body' | 'responseBody') {}
}

class JsPlugin implements HostedPlugin {
  readonly engine = 'js' as const;
  readonly size = 0;
  readonly compileMs = 0;
  readonly phases: readonly WitPhase[];

  constructor(
    readonly name: string,
    readonly host: 'portable' | 'node',
    readonly file: string,
    private readonly exports: WitExports,
  ) {
    this.phases = exports.plugin.describe().phases;
  }

  async call(phase: PhaseName, ctx: WitContext, io: CallIo): Promise<CallOutcome> {
    let body = io.body;
    let responseBody = io.responseBody;
    for (;;) {
      let setBody: Uint8Array | undefined;
      let setResponseBody: Uint8Array | undefined;
      let bodyRead = body !== undefined;
      const handle: WitRequestHandle = {
        url: () => io.url,
        clientAddress: () => io.clientAddress,
        body: () => {
          if (body === undefined) throw new NeedBody('body');
          bodyRead = true;
          return body;
        },
        bodyWasRead: () => bodyRead,
        setBody: (bytes) => { body = bytes; setBody = bytes; bodyRead = true; },
        responseBody: () => {
          if (responseBody === undefined) throw new NeedBody('responseBody');
          return responseBody;
        },
        setResponseBody: (bytes) => { responseBody = bytes; setResponseBody = bytes; },
      };
      try {
        // A fresh copy each run: a phase that ran partway must not leave its
        // changes for the rerun.
        const copy = structuredClone(ctx);
        const result = this.exports.http[phase](copy, handle);
        return { result, setBody, setResponseBody };
      } catch (err) {
        if (err instanceof NeedBody) {
          if (err.which === 'body') body = await io.readBody();
          else responseBody = await io.readResponseBody();
          continue;
        }
        throw new PluginCallError('trap', err instanceof Error ? err.message : String(err));
      }
    }
  }

  async close(): Promise<void> {}
}

/** Load a JavaScript plugin. */
export async function loadJsPlugin(file: string): Promise<HostedPlugin> {
  let namespace: { default?: unknown } & Record<string, unknown>;
  try {
    // The file's time in the URL: a reconfigure that reloads a changed file
    // gets the new module, not the one Node cached.
    const url = `${pathToFileURL(file).href}?mtime=${(await stat(file)).mtimeMs}`;
    namespace = (await import(url)) as typeof namespace;
  } catch (err) {
    throw new PluginLoadError(`plugin ${file} did not load: ${err instanceof Error ? err.message : String(err)}`);
  }
  const definition = (namespace.default ?? namespace) as Partial<PluginDefinition>;
  if (definition === null || typeof definition !== 'object' || typeof definition.name !== 'string' || definition.name.trim() === '') {
    throw new PluginLoadError(`plugin ${file} exports no plugin: export default definePlugin({ name, … }) from 'gatecast/plugin'`);
  }
  const host = definition.host === 'portable' ? 'portable' : 'node';
  return new JsPlugin(definition.name, host, file, toComponentExports(definition as PluginDefinition));
}
