/**
 * What the served script tells a page given only its URL (`MessageClient.served`),
 * and `<prefix>/client.d.ts`, its types: served beside it, named by
 * `X-TypeScript-Types`, and a declaration file that compiles.
 *
 * ⚠ The script is built for the prefix of the surface serving it: it was
 * always built for `/_`, so a gateway on another prefix served a client that
 * looked for its worker and its message endpoint under `/_`.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import vm from 'node:vm';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import ts from 'typescript';
import { servedBase } from '../src/browser/served.js';
import { buildBrowserBundles, getClientTypes, wrapServed } from '../src/browser-bundle.js';
import { controlEndpointAt, resolveSurfaces } from '../src/surfaces.js';
import { startServer, type StartServerResult } from '../src/server.js';

describe('servedBase: the gateway, from the script URL', () => {
  const cases: [string | undefined, string | undefined, string, string | undefined][] = [
    ['https://messages.example.com/_/client.js', 'https://www.example.com/app', '/_', 'https://messages.example.com'],
    ['https://example.com/messages/_/client.js', 'https://example.com/', '/_', 'https://example.com/messages'],
    ['https://example.com/messages/_gc/client.min.js?v=3', undefined, '/_gc', 'https://example.com/messages'],
    ['/_/client', 'https://www.example.com/page', '/_', 'https://www.example.com'],
    // Served under some other path: the origin alone.
    ['https://cdn.example.com/gatecast.js', 'https://www.example.com/', '/_', 'https://cdn.example.com'],
    // No script URL: the page's own origin, an http(s) page only.
    [undefined, 'https://www.example.com/a/b', '/_', 'https://www.example.com'],
    [undefined, 'file:///tmp/x.html', '/_', undefined],
    [undefined, undefined, '/_', undefined],
  ];
  it.each(cases)('%s on %s (%s) → %s', (src, page, prefix, expected) => {
    expect(servedBase(src, page, prefix)).toBe(expected);
  });
});

describe('MessageClient.served, in the real bundle', () => {
  function served(src: string | undefined, controlPrefix: string): unknown {
    const js = buildBrowserBundles({ controlPrefix, connectionPath: '/events' }).clientJs.toString();
    const context: Record<string, unknown> = {
      document: { currentScript: src === undefined ? null : { src } },
      location: { origin: 'https://www.example.com', href: 'https://www.example.com/app', protocol: 'https:', host: 'www.example.com' },
      console, setTimeout, clearTimeout, queueMicrotask, crypto: globalThis.crypto, URL,
    };
    vm.createContext(context);
    vm.runInContext(js, context);
    return JSON.parse(JSON.stringify((context.MessageClient as { served?: unknown }).served ?? null));
  }

  it('the base URL with any path in front of the prefix, the prefix and the connection path', () => {
    expect(served('https://example.com/messages/_gc/client.js', '_gc')).toEqual({ baseUrl: 'https://example.com/messages', prefix: '/_gc', path: '/events' });
    expect(served('https://messages.example.com/_/client.js', '_')).toEqual({ baseUrl: 'https://messages.example.com', prefix: '/_', path: '/events' });
  });

  it('without a script URL, the page origin', () => {
    expect(served(undefined, '_')).toEqual({ baseUrl: 'https://www.example.com', prefix: '/_', path: '/events' });
  });
});

describe('window.gatecast, in the real bundle', () => {
  function load(src: string) {
    const js = buildBrowserBundles({ controlPrefix: '_gc', connectionPath: '/events' }).clientJs.toString();
    const context: Record<string, unknown> = {
      document: { currentScript: { src } },
      location: { origin: 'https://www.example.com', href: 'https://www.example.com/app', protocol: 'https:', host: 'www.example.com' },
      console, setTimeout, clearTimeout, queueMicrotask, crypto: globalThis.crypto, URL,
    };
    vm.createContext(context);
    vm.runInContext(js, context);
    return context as { gatecast: Record<string, any>; MessageClient: unknown };
  }

  it('⚠ one namespace: MessageClient (window.MessageClient its alias), session, createSession, diagnose, served', () => {
    const { gatecast, MessageClient } = load('https://messages.example.com/_gc/client.js');
    expect(gatecast.MessageClient).toBe(MessageClient);
    for (const name of ['session', 'createSession', 'diagnose']) expect(typeof gatecast[name]).toBe('function');
    for (const name of ['Message', 'Channel', 'SharedConnection']) expect(typeof gatecast[name]).toBe('function');
    expect(JSON.parse(JSON.stringify(gatecast.served))).toEqual({ baseUrl: 'https://messages.example.com', prefix: '/_gc', path: '/events' });
  });

  it('gatecast.session(): the serving gateway always a host, the prefix its own; the same options, the same session', () => {
    const { gatecast } = load('https://messages.example.com/_gc/client.js');
    const a = gatecast.session({ hosts: ['https://apm.example.com/'], autoStart: false });
    expect(Object.keys(a.state.hosts)).toEqual(['https://messages.example.com', 'https://apm.example.com']);
    expect(gatecast.session({ hosts: ['https://apm.example.com'], autoStart: false })).toBe(a);
    expect(gatecast.session()).toBe(a);
    const b = gatecast.session({ hosts: ['https://metrics.example.com'], autoStart: false });
    expect(b).not.toBe(a);
    b.close();
  });
});

describe('client.d.ts and the wrapper', () => {
  it('⚠ wrapServed: the same literal pins Rust\'s `wrap_served`', () => {
    expect(wrapServed('X', '/_gc', '/_')).toBe('(function (__gatecastServed) {\nX\n})({"controlPrefix":"/_gc","connectionPath":"/_"});\n');
    expect(wrapServed('X', '/_gc', '/_', '0123456789abcdef')).toBe('(function (__gatecastServed) {\nX\n})({"controlPrefix":"/_gc","connectionPath":"/_","workerHash":"0123456789abcdef"});\n');
  });

  it('is the client endpoint', () => {
    const [main] = resolveSurfaces({ proxyPort: 3000 });
    expect(controlEndpointAt('/_/client.d.ts', main)).toBe(main.endpoints.has('client') ? 'client' : undefined);
    expect(main.endpoints.has('client')).toBe(true);
  });

  it('compiles, and types the global and `served`', () => {
    const dir = mkdtempSync(join(tmpdir(), 'gatecast-dts-'));
    try {
      writeFileSync(join(dir, 'client.d.ts'), getClientTypes());
      writeFileSync(join(dir, 'use.ts'), [
        `import type { IMessage } from './client';`,
        `const base: string | undefined = window.MessageClient.served?.baseUrl;`,
        `const prefix: string | undefined = MessageClient.served?.prefix;`,
        `const client = MessageClient.init();`,
        `client.on('topic', (m: IMessage) => console.log(m.topic, base, prefix));`,
        `// @ts-expect-error not a member`,
        `MessageClient.nope();`,
        `const session = window.gatecast.session({ hosts: ['https://apm.example.com'] });`,
        `session.on('change', (state) => console.log(state.status, state.expiresAt));`,
        `void gatecast.diagnose({ log: false }).then((r) => r.checks.map((c) => c.ok));`,
        `const same: typeof MessageClient = gatecast.MessageClient;`,
        `new gatecast.MessageClient({ session }).connect();`,
        `console.log(same, gatecast.served?.prefix);`,
      ].join('\n'));
      const program = ts.createProgram([join(dir, 'use.ts')], {
        strict: true, noEmit: true, target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.ESNext,
        moduleResolution: ts.ModuleResolutionKind.Bundler, lib: ['lib.es2022.d.ts', 'lib.dom.d.ts'], types: [],
      });
      const diagnostics = ts.getPreEmitDiagnostics(program).map((d) => ts.flattenDiagnosticMessageText(d.messageText, '\n'));
      expect(diagnostics).toEqual([]);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe('served by startServer', () => {
  let server: StartServerResult;
  let base: string;

  beforeAll(async () => {
    server = await startServer({
      port: 0, logPrefix: 'client-served', handlersDir: false, hooks: { name: 'x', auth: false },
      backends: { default: 'http://127.0.0.1:9' },
      surfaces: { main: { proxy: true, prefix: '/_gc', endpoints: ['client', 'worker'] } },
    });
    base = `http://127.0.0.1:${(server.server.address() as AddressInfo).port}`;
  });

  afterAll(async () => {
    await server?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  });

  it('client.js names its types; client.d.ts is them', async () => {
    const js = await fetch(`${base}/_gc/client.js`);
    expect(js.status).toBe(200);
    expect(js.headers.get('x-typescript-types')).toMatch(/^\.\/client\.[0-9a-f]{16}\.d\.ts$/);
    const types = await fetch(`${base}/_gc/client.d.ts`);
    expect(types.status).toBe(200);
    expect(types.headers.get('content-type')).toBe('application/typescript; charset=utf-8');
    expect(await types.text()).toBe(getClientTypes().toString());
  });

  it('⚠ the script is built for this surface\'s prefix', async () => {
    const js = await (await fetch(`${base}/_gc/client.js`)).text();
    expect(js).toContain('{"controlPrefix":"/_gc"');
    expect((await fetch(`${base}/_gc/worker.js`)).status).toBe(200);
  });
});
