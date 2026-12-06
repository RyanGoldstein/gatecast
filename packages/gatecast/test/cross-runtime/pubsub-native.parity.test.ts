/**
 * The `pubsub` stage in either engine, on a live broker: a TypeScript server
 * whose transport runs in Rust (`engine: { pubsub: 'native' }`), one whose
 * transport is JavaScript, and the Rust server — one fleet. A publish on any
 * reaches subscribers on all the others, with the same message.
 *
 * Per transport, each when its broker is given:
 * - redis — `REDIS_TEST_URL`; native from the main addon (`@gatecast/native`);
 * - kafka — `KAFKA_TEST_BROKERS`; native from its own package
 *   (`@gatecast/native-kafka`), JavaScript from `kafkajs` (`npm install
 *   --no-save kafkajs`), Rust from `cargo build -p gatecast-server --features
 *   transports-all`.
 * Needs the Rust binary; skipped otherwise.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { startServer, type StartServerResult } from '../../src/server.js';
import { createRequire } from 'node:module';
import { nativeBindings } from '../../src/native.js';

const RUST_BIN = new URL('../../../../target/debug/gatecast-server', import.meta.url).pathname;
const run = Date.now().toString(36);
const requireHere = createRequire(import.meta.url);
const optional = (id: string): { NativePubSub?: { prototype: unknown } } | undefined => {
  try { return requireHere(id) as { NativePubSub?: { prototype: unknown } }; } catch { return undefined; }
};

/**
 * ⚠ Kinesis runs ONLY against an emulator on loopback (LocalStack), never AWS:
 * this Mac's default AWS credential chain can write to a real account. So the
 * case needs `KINESIS_TEST_ENDPOINT` on 127.0.0.1/localhost, and before any SDK
 * is touched this process — and the Rust server it spawns — gets dummy
 * credentials, a fixed region, the endpoint, no profile and no shared config
 * files. Were the endpoint ever ignored, AWS would refuse the dummy keys.
 */
const loopback = (url: string | undefined) => (/^http:\/\/(127\.0\.0\.1|localhost):\d+$/.test(url ?? '') ? url : undefined);
const KINESIS = loopback(process.env.KINESIS_TEST_ENDPOINT);
if (KINESIS) {
  Object.assign(process.env, {
    AWS_ACCESS_KEY_ID: 'test', AWS_SECRET_ACCESS_KEY: 'test', AWS_REGION: 'us-east-1', AWS_DEFAULT_REGION: 'us-east-1',
    AWS_ENDPOINT_URL: KINESIS, AWS_CONFIG_FILE: '/dev/null', AWS_SHARED_CREDENTIALS_FILE: '/dev/null', AWS_EC2_METADATA_DISABLED: 'true',
  });
  delete process.env.AWS_PROFILE;
  delete process.env.AWS_SESSION_TOKEN;
}
const kinesisStream = `gc-pubsub-native-${run}`;

/**
 * ⚠ GCP Pub/Sub likewise: the emulator on loopback only (`GCP_TEST_EMULATOR`,
 * host:port), with no real credentials — the JavaScript client follows
 * `PUBSUB_EMULATOR_HOST`, the Rust transport its `emulatorHost` (plaintext, no
 * auth). `GOOGLE_APPLICATION_CREDENTIALS` is removed for the run.
 */
const GCP = /^(127\.0\.0\.1|localhost):\d+$/.test(process.env.GCP_TEST_EMULATOR ?? '') ? process.env.GCP_TEST_EMULATOR : undefined;
if (GCP) {
  process.env.PUBSUB_EMULATOR_HOST = GCP;
  delete process.env.GOOGLE_APPLICATION_CREDENTIALS;
}
const gcpProject = 'gatecast-test';
const gcpTopic = `gc-pubsub-native-${run}`;

/** Each transport: its broker, its config (TypeScript and Rust read the same shape), and the addon class carrying it. */
const TRANSPORTS = [
  {
    name: 'redis',
    broker: process.env.REDIS_TEST_URL,
    config: (broker: string) => ({ redis: { url: broker, keyPrefix: `gc-pubsub-native-${run}:` } }),
    native: () => nativeBindings()?.NativePubSub as { prototype: unknown } | undefined,
  },
  {
    name: 'kafka',
    broker: process.env.KAFKA_TEST_BROKERS,
    jsClient: 'kafkajs',
    config: (broker: string) => ({ kafka: { brokers: broker, topic: `gc-pubsub-native-${run}`, groupPrefix: `gc-${run}` } }),
    native: () => optional('@gatecast/native-kafka')?.NativePubSub,
  },
  {
    name: 'amqp',
    broker: process.env.AMQP_TEST_URL,
    jsClient: 'amqplib',
    config: (broker: string) => ({ amqp: { url: broker, exchange: `gc-pubsub-native-${run}` } }),
    native: () => optional('@gatecast/native-amqp')?.NativePubSub,
  },
  {
    name: 'postgres',
    broker: process.env.POSTGRES_TEST_URL,
    jsClient: 'pg',
    config: (broker: string) => ({ postgres: { url: broker, channel: `gc_pubsub_native_${run}` } }),
    native: () => optional('@gatecast/native-postgres')?.NativePubSub,
  },
  {
    name: 'nats',
    broker: process.env.NATS_TEST_URL,
    jsClient: 'nats',
    config: (broker: string) => ({ nats: { servers: broker } }),
    native: () => optional('@gatecast/native-nats')?.NativePubSub,
  },
  {
    name: 'mqtt',
    broker: process.env.MQTT_TEST_URL,
    jsClient: 'mqtt',
    config: (broker: string) => ({ mqtt: { url: broker } }),
    native: () => optional('@gatecast/native-mqtt')?.NativePubSub,
  },
  {
    name: 'kinesis',
    broker: KINESIS,
    jsClient: '@aws-sdk/client-kinesis',
    config: (endpoint: string) => ({ kinesis: { streamName: kinesisStream, region: 'us-east-1', awsEndpoint: endpoint, pollIntervalMs: 200 } }),
    native: () => optional('@gatecast/native-kinesis')?.NativePubSub,
    /** The stream, created on the emulator first (neither runtime creates one). */
    async prepare(endpoint: string) {
      const sdk = requireHere('@aws-sdk/client-kinesis') as {
        KinesisClient: new (o: Record<string, unknown>) => { send(c: unknown): Promise<{ StreamDescription?: { StreamStatus?: string } }> };
        CreateStreamCommand: new (i: Record<string, unknown>) => unknown;
        DescribeStreamCommand: new (i: Record<string, unknown>) => unknown;
      };
      const client = new sdk.KinesisClient({ endpoint, region: 'us-east-1', credentials: { accessKeyId: 'test', secretAccessKey: 'test' } });
      await client.send(new sdk.CreateStreamCommand({ StreamName: kinesisStream, ShardCount: 1 }));
      for (let i = 0; i < 50; i++) {
        const d = await client.send(new sdk.DescribeStreamCommand({ StreamName: kinesisStream }));
        if (d.StreamDescription?.StreamStatus === 'ACTIVE') return;
        await new Promise((r) => setTimeout(r, 100));
      }
      throw new Error('kinesis stream did not become ACTIVE');
    },
  },
  // SNS is not run here: both runtimes subscribe with protocol `https` and
  // confirm only an `https` SubscribeURL — deliberately — while an emulator
  // (LocalStack) hands out `http` ones. Proving it locally would take TLS on the
  // gateways trusted by the emulator; it is not worth weakening either check.
  {
    name: 'gcp-pubsub',
    broker: GCP,
    jsClient: '@google-cloud/pubsub',
    config: (host: string) => ({ 'gcp-pubsub': { projectId: gcpProject, topic: gcpTopic, emulatorHost: host } }),
    native: () => optional('@gatecast/native-gcp-pubsub')?.NativePubSub,
    /** The topic, created on the emulator first (each instance makes its own subscription). */
    async prepare(host: string) {
      const res = await fetch(`http://${host}/v1/projects/${gcpProject}/topics/${gcpTopic}`, { method: 'PUT' });
      if (!res.ok) throw new Error(`gcp emulator: creating the topic answered ${res.status}`);
    },
  },
  {
    // No broker: the hosts' own UDP multicast, on loopback. Opt in with MULTICAST_TEST=1.
    name: 'multicast',
    broker: process.env.MULTICAST_TEST === '1' ? '239.255.71.' + (1 + (Date.now() % 200)) : undefined,
    config: (group: string) => ({ multicast: { enabled: true, address: group, port: 30_000 + (Date.now() % 20_000), loopback: true, secret: `gc-${run}` } }),
    native: () => optional('@gatecast/native-multicast')?.NativePubSub,
  },
].filter((t) => t.broker && existsSync(RUST_BIN) && t.native());

/** The JavaScript transport needs its client library; without it, the fleet is the native and Rust gateways. */
const hasJsClient = (t: { jsClient?: string }): boolean => !t.jsClient || Boolean(optional(t.jsClient));

type Frame = Record<string, unknown>;

function freePort(): Promise<number> {
  return new Promise((resolve) => {
    const s = createServer();
    s.listen(0, '127.0.0.1', () => { const { port } = s.address() as { port: number }; s.close(() => resolve(port)); });
  });
}

async function socket(url: string): Promise<{ send(f: Frame): void; next(): Promise<Frame>; close(): void }> {
  const ws = new WebSocket(url, 'gatecast.json.v1');
  const queue: Frame[] = [];
  const waiters: ((f: Frame) => void)[] = [];
  ws.onmessage = (e) => {
    const frame = JSON.parse(String(e.data)) as Frame;
    const w = waiters.shift();
    if (w) w(frame); else queue.push(frame);
  };
  await new Promise<void>((resolve, reject) => { ws.onopen = () => resolve(); ws.onerror = () => reject(new Error(`ws ${url}`)); });
  return {
    send: (f) => ws.send(JSON.stringify(f)),
    next: () => {
      const f = queue.shift();
      if (f) return Promise.resolve(f);
      return new Promise((resolve, reject) => {
        const t = setTimeout(() => reject(new Error('no frame within 3s')), 3000);
        waiters.push((frame) => { clearTimeout(t); resolve(frame); });
      });
    },
    close: () => ws.close(),
  };
}

// With no broker given there is nothing to run — said as a skipped suite, since
// an empty `describe.each` registers none and vitest fails the file for it.
if (TRANSPORTS.length === 0) {
  describe.skip('pubsub — a native transport in a mixed fleet (no broker given; see CLAUDE.md)', () => {
    it('needs REDIS_TEST_URL, KAFKA_TEST_BROKERS, AMQP_TEST_URL, … and the Rust binary', () => {});
  });
}

describe.each(TRANSPORTS)('pubsub $name — a native transport in a mixed fleet on one broker', (transport) => {
  type Extra = { rustExtra?: Record<string, unknown>; endpoints?: string[] };
  const configFor = (port: number) => (transport.config as (b: string, p?: number) => Record<string, unknown>)(transport.broker!, port);
  let native: StartServerResult;
  let js: StartServerResult;
  let rust: ChildProcess;
  let dir: string;
  const bases: Record<'native' | 'js' | 'rust', string> = { native: '', js: '', rust: '' };
  const members = (['native', ...(hasJsClient(transport) ? ['js'] : []), 'rust'] as const) as readonly ('native' | 'js' | 'rust')[];

  const ts = async (engine: 'js' | 'native') => { const port = await freePort(); return startServer({
    port, logPrefix: `pubsub-${engine}`, handlersDir: false,
    hooks: { messaging: true },
    backends: { default: 'http://127.0.0.1:9' },
    engine: { pubsub: engine },
    pubsubConfig: configFor(port),
  }); };

  beforeAll(async () => {
    await (transport as { prepare?: (b: string) => Promise<void> }).prepare?.(transport.broker!);
    native = await ts('native');
    bases.native = `ws://127.0.0.1:${(native.server.address() as { port: number }).port}`;
    if (members.includes('js')) {
      js = await ts('js');
      bases.js = `ws://127.0.0.1:${(js.server.address() as { port: number }).port}`;
    }
    const port = await freePort();
    dir = mkdtempSync(join(tmpdir(), 'gc-pubsub-native-'));
    const config = join(dir, 'proxy.json');
    writeFileSync(config, JSON.stringify({
      port, backend: '127.0.0.1:9',
      routes: [{ name: 'all', path: '/', messaging: true }],
      control: { endpoints: (transport as Extra).endpoints ?? ['callback', 'message'] },
      pubsub: configFor(port),
      ...(transport as Extra).rustExtra,
    }));
    rust = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
    await new Promise<void>((resolve, reject) => {
      const t = setTimeout(() => reject(new Error('gatecast-server did not start')), 10_000);
      rust.stdout!.on('data', (chunk: Buffer) => { if (chunk.toString().includes('listening on tcp')) { clearTimeout(t); resolve(); } });
      let errors = '';
      rust.stderr!.on('data', (chunk: Buffer) => { errors += chunk.toString(); });
      rust.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}: ${errors.trim().split('\n').slice(-3).join(' | ')}`)));
    });
    bases.rust = `ws://127.0.0.1:${port}`;
    await new Promise((r) => setTimeout(r, 300)); // transports connect after listening
  }, 20_000);

  afterAll(async () => {
    rust?.kill();
    await js?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    if (dir) rmSync(dir, { recursive: true, force: true });
  });

  it('the native server really runs its transport in Rust', () => {
    expect(native.pubsub.active.map((t) => t.plugin.description ?? '')).toEqual([expect.stringContaining('(native)')]);
    if (js) expect(js.pubsub.active.map((t) => t.plugin.description ?? '')).not.toEqual([expect.stringContaining('(native)')]);
  });

  for (const from of ['native', 'js', 'rust'] as const) {
    it.skipIf(!members.includes(from))(`a publish on ${from} reaches subscribers on the others`, async () => {
      const topic = `fleet.${from}`;
      const others = members.filter((n) => n !== from);
      const subscribers = await Promise.all(others.map(async (n) => {
        const s = await socket(`${bases[n]}/`);
        await s.next(); // connection details
        s.send({ topic, action: 'subscribe', _ref: 's' });
        await s.next();
        return s;
      }));
      await new Promise((r) => setTimeout(r, 200)); // the transports' own subscriptions
      const publisher = await socket(`${bases[from]}/`);
      await publisher.next();
      const proto = transport.native()!.prototype as { publish: (...a: unknown[]) => unknown };
      const spy = vi.spyOn(proto, 'publish');
      publisher.send({ topic, data: { from }, _ref: 'p' });
      await publisher.next(); // the ack
      const received = await Promise.all(subscribers.map((s) => s.next()));
      for (const message of received) expect(message).toMatchObject({ topic, data: { from } });
      // Only the native server's publishes go through the Rust transport.
      expect(spy.mock.calls.length > 0).toBe(from === 'native');
      spy.mockRestore();
      for (const s of [...subscribers, publisher]) s.close();
    }, 10_000);
  }

  it('⚠ the native transport stops cleanly — its callback does not hold the process open', async () => {
    const started = Date.now();
    await native.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    expect(Date.now() - started).toBeLessThan(3000);
  });
});
