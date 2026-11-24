import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { createPubSubRuntime } from '../src/pubsub/registry.js';

/** Build runtime options with the fields every test needs. */
function options(overrides: Partial<Parameters<typeof createPubSubRuntime>[0]> = {}) {
  return {
    instanceId: 'instance-1',
    publishPath: '/_proxy/publish',
    config: {},
    ...overrides,
  };
}

describe('createPubSubRuntime — built-in discovery', () => {
  it('discovers the built-in transports', async () => {
    const runtime = await createPubSubRuntime(options({ select: false }));
    const names = runtime.discovered.map((entry) => entry.name);
    // Asserted as a superset, so adding a transport is a new file and not also
    // an edit here. The underscore-prefixed helpers must stay out of it.
    expect(names).toEqual(expect.arrayContaining(
      ['sns', 'redis', 'nats', 'kafka', 'kinesis', 'elasticsearch', 'multicast'],
    ));
    expect(names.some((n) => n.startsWith('_'))).toBe(false);
  });

  it('gives every discovered transport a distinct name', async () => {
    const runtime = await createPubSubRuntime(options({ select: false }));
    const names = runtime.discovered.map((entry) => entry.name);
    expect(new Set(names).size).toBe(names.length);
  });

  it('orders automatic selection by priority, sns first', async () => {
    const runtime = await createPubSubRuntime(options({ select: false }));
    const byName = new Map(runtime.discovered.map((e) => [e.name, e.plugin.priority ?? 100]));
    // Precedence is a real contract: a deployment with several configured must
    // land on the same transport every time.
    expect(byName.get('sns')!).toBeLessThan(byName.get('redis')!);
    expect(byName.get('redis')!).toBeLessThan(byName.get('nats')!);
    // multicast is best-effort, so it must never outrank a real broker.
    expect(byName.get('multicast')!).toBeGreaterThan(byName.get('kinesis')!);
  });

  it('treats an empty select as unset rather than as "none"', async () => {
    // A rendered config value that nobody set arrives as "".
    const runtime = await createPubSubRuntime(
      options({ config: { redis: { url: 'redis://x' } }, select: '' }),
    );
    expect(runtime.active.map((entry) => entry.name)).toEqual(['redis']);
  });

  it('activates nothing when select is false', async () => {
    const runtime = await createPubSubRuntime(options({ select: false }));
    expect(runtime.active).toEqual([]);
    expect(runtime.hasDecoder).toBe(false);
  });

  it('activates a plugin named explicitly', async () => {
    const runtime = await createPubSubRuntime(options({ select: 'redis' }));
    expect(runtime.active.map((entry) => entry.name)).toEqual(['redis']);
  });

  it('throws with the available names when an unknown plugin is named', async () => {
    await expect(createPubSubRuntime(options({ select: 'carrier-pigeon' }))).rejects.toThrow(
      /Unknown pub-sub plugin "carrier-pigeon"\. Available: .*sns/,
    );
  });

  it('activates a named plugin even when its configuration is absent', async () => {
    // Explicit selection must not silently fall back to another transport —
    // a misconfigured deployment should fail loudly at its first publish.
    const runtime = await createPubSubRuntime(options({ select: 'sns' }));
    expect(runtime.active.map((entry) => entry.name)).toEqual(['sns']);
  });
});

describe('createPubSubRuntime — automatic selection', () => {
  it('selects nothing when no transport is configured', async () => {
    const runtime = await createPubSubRuntime(options());
    expect(runtime.active).toEqual([]);
  });

  it('selects redis when only redis is configured', async () => {
    const runtime = await createPubSubRuntime(
      options({ config: { redis: { url: 'redis://localhost:6379' } } }),
    );
    expect(runtime.active.map((entry) => entry.name)).toEqual(['redis']);
  });

  it('prefers sns over redis when both are configured', async () => {
    const runtime = await createPubSubRuntime(options({ config: {
      sns: { topicArn: 'arn:aws:sns:us-east-1:1:t', endpointUrl: 'https://proxy.example.com' },
      redis: { url: 'redis://localhost:6379' },
    } }));
    expect(runtime.active.map((entry) => entry.name)).toEqual(['sns']);
  });

  it('selects only one transport, never several', async () => {
    const runtime = await createPubSubRuntime(options({ config: {
      sns: { topicArn: 'arn:aws:sns:us-east-1:1:t', endpointUrl: 'https://proxy.example.com' },
      redis: { url: 'redis://localhost:6379' },
    } }));
    expect(runtime.active).toHaveLength(1);
  });
});

describe('createPubSubRuntime — custom plugin directories', () => {
  let dir: string;

  beforeEach(async () => {
    dir = await mkdtemp(join(tmpdir(), 'dp-pubsub-'));
  });

  afterEach(async () => {
    if (dir) await rm(dir, { recursive: true, force: true });
  });

  it('loads plugins from an extra directory alongside the built-ins', async () => {
    await writeFile(
      join(dir, 'custom.js'),
      `export default { name: 'custom', publish() {} };`,
    );
    const runtime = await createPubSubRuntime(options({ dirs: dir, select: 'custom' }));
    const names = runtime.discovered.map((entry) => entry.name);
    expect(names).toContain('custom');
    expect(names).toContain('sns');
    expect(runtime.active.map((entry) => entry.name)).toEqual(['custom']);
  });

  it('lets a consumer directory override a built-in of the same name', async () => {
    await writeFile(
      join(dir, 'sns.js'),
      `export default { name: 'sns', priority: 1, canActivate: () => true, publish() {} };`,
    );
    const runtime = await createPubSubRuntime(options({ dirs: dir }));
    expect(runtime.active.map((entry) => entry.name)).toEqual(['sns']);
    // The override activated with no SNS_* configuration, so it is ours, not the built-in.
    expect(runtime.active[0].file).toBe(join(dir, 'sns.js'));
  });

  it('loads only the given directories when builtins are disabled', async () => {
    await writeFile(join(dir, 'nats.js'), `export default { name: 'nats', publish() {} };`);
    const runtime = await createPubSubRuntime(
      options({ dirs: dir, builtins: false, select: false }),
    );
    expect(runtime.discovered.map((entry) => entry.name)).toEqual(['nats']);
  });

  it('skips a module that is not a transport', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    try {
      await writeFile(join(dir, 'notes.js'), `export default { name: 'notes' };`);
      const runtime = await createPubSubRuntime(
        options({ dirs: dir, builtins: false, select: false }),
      );
      expect(runtime.discovered).toEqual([]);
      expect(warn).toHaveBeenCalledWith(
        expect.stringContaining('defines none of publish(), decode(), start() or onSubscribe()'),
      );
    } finally {
      warn.mockRestore();
    }
  });
});

describe('createPubSubRuntime — delegation', () => {
  let dir: string;

  beforeEach(async () => {
    dir = await mkdtemp(join(tmpdir(), 'dp-pubsub-dl-'));
  });

  afterEach(async () => {
    if (dir) await rm(dir, { recursive: true, force: true });
  });

  /** A plugin that records every call into a module-level array it also exports. */
  async function writeRecorder(): Promise<void> {
    await writeFile(
      join(dir, 'recorder.js'),
      `
      export const calls = [];
      export default {
        name: 'recorder',
        canActivate: () => true,
        start(ctx) { calls.push(['start', ctx.publishPath, ctx.instanceId]); },
        stop() { calls.push(['stop']); },
        publish(topic, message) { calls.push(['publish', topic, message]); },
        decode(body, headers, urlTopic) {
          calls.push(['decode', urlTopic]);
          return { topic: 'decoded', message: { from: 'plugin' } };
        },
      };
      `,
    );
  }

  it('passes publishPath and instanceId to the plugin through its context', async () => {
    await writeRecorder();
    const runtime = await createPubSubRuntime(
      options({ dirs: dir, builtins: false, publishPath: '/ctl/publish' }),
    );
    await runtime.start();
    const mod = await import(join(dir, 'recorder.js'));
    expect(mod.calls).toContainEqual(['start', '/ctl/publish', 'instance-1']);
  });

  it('forwards publish to the active transport', async () => {
    await writeRecorder();
    const runtime = await createPubSubRuntime(options({ dirs: dir, builtins: false }));
    await runtime.publish('user.42', { event: 'saved' });
    const mod = await import(join(dir, 'recorder.js'));
    expect(mod.calls).toContainEqual(['publish', 'user.42', { event: 'saved' }]);
  });

  it('reports a decoder and delegates decoding to it', async () => {
    await writeRecorder();
    const runtime = await createPubSubRuntime(options({ dirs: dir, builtins: false }));
    expect(runtime.hasDecoder).toBe(true);
    const decoded = await runtime.decode(Buffer.from('{}'), {}, 'url-topic');
    expect(decoded).toEqual({ topic: 'decoded', message: { from: 'plugin' } });
  });

  it('returns undefined from decode when no active plugin decodes', async () => {
    await writeFile(
      join(dir, 'quiet.js'),
      `export default { name: 'quiet', canActivate: () => true, publish() {} };`,
    );
    const runtime = await createPubSubRuntime(options({ dirs: dir, builtins: false }));
    expect(runtime.hasDecoder).toBe(false);
    expect(await runtime.decode(Buffer.from('{}'), {}, 'topic')).toBeUndefined();
  });

  it('is safe to drive when no transport is active', async () => {
    const runtime = await createPubSubRuntime(options({ select: false }));
    await expect(runtime.start()).resolves.toBeUndefined();
    await expect(runtime.publish('t', {})).resolves.toBeUndefined();
    await expect(runtime.stop()).resolves.toBeUndefined();
    expect(await runtime.decode(Buffer.from('{}'), {}, 't')).toBeUndefined();
  });

  it('logs and continues when a plugin throws on start, publish or stop', async () => {
    const error = vi.spyOn(console, 'error').mockImplementation(() => {});
    try {
      await writeFile(
        join(dir, 'broken.js'),
        `
        export default {
          name: 'broken',
          canActivate: () => true,
          start() { throw new Error('start boom'); },
          stop() { throw new Error('stop boom'); },
          publish() { throw new Error('publish boom'); },
        };
        `,
      );
      const runtime = await createPubSubRuntime(options({ dirs: dir, builtins: false }));
      // A broker that cannot be reached must not take the proxy down: local
      // fan-out still works, the deployment is just single-instance.
      await expect(runtime.start()).resolves.toBeUndefined();
      await expect(runtime.publish('t', {})).resolves.toBeUndefined();
      await expect(runtime.stop()).resolves.toBeUndefined();
      expect(error).toHaveBeenCalledTimes(3);
    } finally {
      error.mockRestore();
    }
  });
});
