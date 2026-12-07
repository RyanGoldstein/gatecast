/**
 * The `gatecast` command (docs/CLI.md): `proto`, `connect`, `diagnose`,
 * `version` and usage errors — against a real gateway with a function
 * backend, so a request, a publish and a subscription go over a real socket.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { PassThrough } from 'node:stream';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { startServer, type StartServerResult } from '../src/server.js';
import { compileOpenApi } from '../src/schema/openapi.js';
import { descriptorSetToProto } from '../src/schema/proto-print.js';
import { main } from '../src/cli/index.js';
import { connect } from '../src/cli/connect.js';
import { diagnose } from '../src/cli/diagnose.js';
import { proto } from '../src/cli/proto.js';
import { version } from '../src/cli/version.js';

const SPEC = new URL('./fixtures/openapi/petstore.json', import.meta.url).pathname;

/** A stream that remembers what was written. */
function sink() {
  const stream = new PassThrough();
  let text = '';
  stream.on('data', (c: Buffer) => { text += c.toString('utf8'); });
  return { stream: stream as unknown as NodeJS.WriteStream, text: () => text, lines: () => text.split('\n').filter(Boolean).map((l) => JSON.parse(l) as Record<string, unknown>) };
}

let server: StartServerResult;
let base: string;
beforeAll(async () => {
  server = await startServer({
    port: 0, logPrefix: 'cli', handlersDir: false,
    backends: { default: 'http://127.0.0.1:9' },
    functions: { echo: (req) => ({ body: { method: req.method, path: req.path, body: req.body.toString('utf8') } }) },
    hooks: { name: 'messages', shouldHandle: '/', auth: false, backend: 'echo', messaging: true, protocols: ['json', 'binary'] },
  });
  base = `http://127.0.0.1:${(server.server.address() as AddressInfo).port}`;
});
afterAll(async () => { await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }); });

describe('gatecast proto', () => {
  it('writes the .proto and the descriptor set; they are compileOpenApi\'s', () => {
    const dir = mkdtempSync(join(tmpdir(), 'gc-cli-proto-'));
    try {
      const err = sink();
      expect(proto([SPEC, '--package', 'petstore', '--service', 'PetStore', '--out', dir, '--descriptor', join(dir, 'api.binpb')], sink().stream, err.stream)).toBe(0);
      const compiled = compileOpenApi(JSON.parse(readFileSync(SPEC, 'utf8')) as Record<string, unknown>, { packageName: 'petstore', serviceName: 'PetStore' });
      expect(readFileSync(join(dir, 'petstore.proto'), 'utf8')).toBe(descriptorSetToProto(compiled.descriptorSet)['petstore.proto']);
      expect(Buffer.compare(readFileSync(join(dir, 'api.binpb')), Buffer.from(compiled.descriptorSet))).toBe(0);
      expect(err.text()).toMatch(/4 rpcs: ListPets, CreatePet, ShowPetById, WatchPets/);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('a spec that does not compile is exit 1, its errors on stderr', () => {
    const dir = mkdtempSync(join(tmpdir(), 'gc-cli-bad-'));
    try {
      const file = join(dir, 'bad.json');
      writeFileSync(file, JSON.stringify({ openapi: '3.0.0', info: { title: 't', version: '1' }, paths: { '/a': { get: { operationId: 'A', responses: { 200: { description: 'ok', content: { 'application/json': { schema: { $ref: '#/components/schemas/Missing' } } } } } } } } }));
      const err = sink();
      expect(proto([file, '--strict'], sink().stream, err.stream)).toBe(1);
      expect(err.text()).toMatch(/does not compile/);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe('gatecast connect', () => {
  it('a request on each protocol: the greeting, then the correlated answer; exit 0', async () => {
    for (const protocol of ['json', 'binary']) {
      const out = sink();
      const err = sink();
      expect(await connect([base, '--protocol', protocol, '--request', 'put', '/things/1', '--body', '{"a":1}'], out.stream, err.stream)).toBe(0);
      const [hello, answer] = out.lines();
      expect(hello).toHaveProperty('connectionId');
      expect(answer).toMatchObject({ _ref: 'r', response: { status: 200, body: { method: 'PUT', path: '/things/1', body: '{"a":1}' } } });
      expect(err.text()).toMatch(new RegExp(`connected: ws://127.0.0.1:\\d+/ \\(gatecast\\.${protocol}\\.v1\\)`));
    }
  });

  it('a subscriber sees what another connection publishes', async () => {
    const sub = sink();
    const subscribed = connect([base, '--subscribe', 'room', '--wait', '1500'], sub.stream, sink().stream);
    for (let i = 0; i < 100 && !sub.text().includes('"subscribed"'); i++) await new Promise((r) => setTimeout(r, 10));
    expect(await connect([base, '--publish', 'room', '{"hi":1}'], sink().stream, sink().stream)).toBe(0);
    expect(await subscribed).toBe(0);
    expect(sub.lines()).toContainEqual(expect.objectContaining({ topic: 'room', data: { hi: 1 } }));
  });

  it('with nothing to do it prints the greeting and exits 0; nothing listening is exit 1', async () => {
    const out = sink();
    expect(await connect([`${base}/`], out.stream, sink().stream)).toBe(0);
    expect(out.lines()[0]).toHaveProperty('connectionId');
    const closed = sink();
    expect(await connect(['http://127.0.0.1:9/'], sink().stream, closed.stream)).toBe(1);
    expect(closed.text()).toMatch(/✖/);
  });

  it('a credential comes from an environment variable only; an unset one is a usage error (exit 2)', async () => {
    expect(await main(['connect', base, '--token-env', 'GATECAST_TEST_UNSET_VARIABLE'])).toBe(2);
    expect(await main(['connect', base, '--token', 'abc'])).toBe(2);
  });
});

describe('gatecast diagnose', () => {
  it('a working gateway: every check passes (HTTP/3 not advertised is information)', async () => {
    const out = sink();
    expect(await diagnose([base], out.stream)).toBe(0);
    const text = out.text();
    expect(text).toMatch(/✓ reach/);
    expect(text).toMatch(/○ HTTP\/3 +not advertised/);
    expect(text).toMatch(/✓ ready/);
    expect(text).toMatch(/✓ client script +\/_\/client\.js → \/_\/client\.[0-9a-f]{16}\.js \(immutable\)/);
    expect(text).toMatch(/✓ socket \(gatecast\.json\.v1\) +open/);
    expect(text).toMatch(/✓ socket \(gatecast\.binary\.v1\) +open/);
  });

  it('nothing listening: reach fails, exit 1', async () => {
    const out = sink();
    expect(await diagnose(['http://127.0.0.1:9', '--timeout', '1000'], out.stream)).toBe(1);
    expect(out.text()).toMatch(/✖ reach/);
  });
});

describe('gatecast version and usage', () => {
  it('names the package version and every transport', () => {
    const out = sink();
    expect(version(out.stream)).toBe(0);
    expect(out.text()).toMatch(/^gatecast \d+\.\d+\.\d+ \(Node /);
    for (const t of ['redis', 'kafka', 'sns', 'multicast']) expect(out.text()).toContain(`  ${t}`);
  });

  it('an unknown command or option is exit 2', async () => {
    expect(await main(['nonsense'])).toBe(2);
    expect(await main(['proto', SPEC, '--nope'])).toBe(2);
  });
});
