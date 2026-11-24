import { describe, it, expect, beforeAll, afterAll, vi } from 'vitest';
import { mkdtemp, rm, writeFile, mkdir } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import {
  loadPluginDir,
  loadPluginDirs,
  resolveBuiltinPluginDir,
} from '../src/plugins/loader.js';

interface Probe {
  name?: string;
  marker?: string;
}

/** Accept anything object-shaped. */
const anyObject = (candidate: unknown): string | null =>
  candidate !== null && typeof candidate === 'object' ? null : 'no default export object';

describe('loadPluginDir', () => {
  let dir: string;

  beforeAll(async () => {
    dir = await mkdtemp(join(tmpdir(), 'dp-plugins-'));
    await writeFile(join(dir, 'alpha.js'), `export default { marker: 'a' };`);
    await writeFile(join(dir, 'beta.js'), `export default { name: 'renamed', marker: 'b' };`);
    // Everything below must be ignored by the loader.
    await writeFile(join(dir, '_helper.js'), `export default { marker: 'helper' };`);
    await writeFile(join(dir, '.hidden.js'), `export default { marker: 'hidden' };`);
    await writeFile(join(dir, 'gamma.d.ts'), `export default {};`);
    await writeFile(join(dir, 'delta.test.js'), `export default { marker: 'test' };`);
    await writeFile(join(dir, 'notes.md'), `not a module`);
    await writeFile(join(dir, 'alpha.js.map'), `{}`);
  });

  afterAll(async () => {
    if (dir) await rm(dir, { recursive: true, force: true });
  });

  it('loads every plugin module in the directory', async () => {
    const loaded = await loadPluginDir<Probe>(dir, { kind: 'test', validate: anyObject });
    expect(loaded.map((entry) => entry.name).sort()).toEqual(['alpha', 'renamed']);
  });

  it('names a plugin by its own `name`, falling back to the filename', async () => {
    const loaded = await loadPluginDir<Probe>(dir, { kind: 'test', validate: anyObject });
    const byMarker = new Map(loaded.map((entry) => [entry.plugin.marker, entry.name]));
    expect(byMarker.get('a')).toBe('alpha');
    expect(byMarker.get('b')).toBe('renamed');
  });

  it('records the absolute file each plugin came from', async () => {
    const loaded = await loadPluginDir<Probe>(dir, { kind: 'test', validate: anyObject });
    const alpha = loaded.find((entry) => entry.name === 'alpha');
    expect(alpha?.file).toBe(join(dir, 'alpha.js'));
  });

  it('skips underscore-prefixed, hidden, declaration, test and non-module files', async () => {
    const loaded = await loadPluginDir<Probe>(dir, { kind: 'test', validate: anyObject });
    const markers = loaded.map((entry) => entry.plugin.marker);
    expect(markers).not.toContain('helper');
    expect(markers).not.toContain('hidden');
    expect(markers).not.toContain('test');
  });

  it('returns an empty collection for a directory that does not exist', async () => {
    const loaded = await loadPluginDir<Probe>(join(dir, 'nope'), {
      kind: 'test',
      validate: anyObject,
    });
    expect(loaded).toEqual([]);
  });

  it('skips a module that fails validation and warns, rather than throwing', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    try {
      const loaded = await loadPluginDir<Probe>(dir, {
        kind: 'test',
        validate: (candidate) =>
          (candidate as Probe)?.marker === 'a' ? 'marker a is rejected' : null,
      });
      expect(loaded.map((entry) => entry.name)).toEqual(['renamed']);
      expect(warn).toHaveBeenCalledWith(
        expect.stringContaining('skipping test plugin alpha.js — marker a is rejected'),
      );
    } finally {
      warn.mockRestore();
    }
  });
});

describe('loadPluginDirs', () => {
  let base: string;
  let overrideDir: string;

  beforeAll(async () => {
    base = await mkdtemp(join(tmpdir(), 'dp-plugindirs-'));
    const builtin = join(base, 'builtin');
    overrideDir = join(base, 'override');
    await mkdir(builtin);
    await mkdir(overrideDir);
    await writeFile(join(builtin, 'sns.js'), `export default { marker: 'builtin-sns' };`);
    await writeFile(join(builtin, 'redis.js'), `export default { marker: 'builtin-redis' };`);
    await writeFile(join(overrideDir, 'sns.js'), `export default { marker: 'custom-sns' };`);
    await writeFile(join(overrideDir, 'nats.js'), `export default { marker: 'custom-nats' };`);
  });

  afterAll(async () => {
    if (base) await rm(base, { recursive: true, force: true });
  });

  it('merges directories, with later ones overriding by name', async () => {
    const loaded = await loadPluginDirs<Probe>([join(base, 'builtin'), overrideDir], {
      kind: 'test',
      validate: anyObject,
    });
    const byName = new Map(loaded.map((entry) => [entry.name, entry.plugin.marker]));
    expect(byName.get('sns')).toBe('custom-sns');
    expect(byName.get('redis')).toBe('builtin-redis');
    expect(byName.get('nats')).toBe('custom-nats');
  });

  it('tolerates directories that do not exist', async () => {
    const loaded = await loadPluginDirs<Probe>([join(base, 'missing'), overrideDir], {
      kind: 'test',
      validate: anyObject,
    });
    expect(loaded.map((entry) => entry.name).sort()).toEqual(['nats', 'sns']);
  });
});

describe('resolveBuiltinPluginDir', () => {
  it('finds the built-in directory for each collection from its own module URL', () => {
    const pubsub = resolveBuiltinPluginDir(
      new URL('../src/pubsub/registry.ts', import.meta.url).href,
      'pubsub',
    );
    const auth = resolveBuiltinPluginDir(
      new URL('../src/auth/registry.ts', import.meta.url).href,
      'auth',
    );
    expect(pubsub).toMatch(/src\/pubsub\/plugins$/);
    expect(auth).toMatch(/src\/auth\/plugins$/);
  });

  it('does not claim a plugins directory that is not part of this package', async () => {
    // Simulates a consumer bundle: a `plugins/` sibling exists, but there is no
    // `log` module one level up, so it is not ours to load from.
    const consumer = await mkdtemp(join(tmpdir(), 'dp-consumer-'));
    try {
      await mkdir(join(consumer, 'bundle'));
      await mkdir(join(consumer, 'bundle', 'plugins'));
      const resolved = resolveBuiltinPluginDir(
        new URL(`file://${join(consumer, 'bundle', 'server.js')}`).href,
        'pubsub',
      );
      expect(resolved).not.toBe(join(consumer, 'bundle', 'plugins'));
    } finally {
      await rm(consumer, { recursive: true, force: true });
    }
  });
});
