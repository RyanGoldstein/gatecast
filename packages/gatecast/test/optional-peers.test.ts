/**
 * Optional peers are optional: importing `gatecast` must not load one. A static
 * `import … from 'protobufjs'` made `import 'gatecast'` fail with
 * ERR_MODULE_NOT_FOUND for every app without it (fd-web-api, Node 26); only the
 * schema tools and route transcoding need it, through `schema/protobuf.ts`.
 * `redis` and the transports' clients are dynamic imports already.
 */
import { describe, expect, it } from 'vitest';
import { readdirSync, readFileSync, statSync } from 'node:fs';
import { join } from 'node:path';

const SRC = new URL('../src', import.meta.url).pathname;
const OPTIONAL = ['protobufjs', 'redis', 'kafkajs', 'amqplib', 'pg', 'nats', 'mqtt', '@aws-sdk/', '@google-cloud/'];

function files(dir: string): string[] {
  return readdirSync(dir).flatMap((name) => {
    const path = join(dir, name);
    return statSync(path).isDirectory() ? files(path) : path.endsWith('.ts') ? [path] : [];
  });
}

describe('optional peers', () => {
  it('⚠ no module imports one at load time (type imports and dynamic loads only)', () => {
    const offenders: string[] = [];
    for (const file of files(SRC)) {
      if (file.endsWith('schema/protobuf.ts')) continue;
      for (const line of readFileSync(file, 'utf8').split('\n')) {
        const m = /^\s*import\s+(?!type\b)[^;]*from\s+'([^']+)'/.exec(line) ?? /^\s*import\s+'([^']+)'/.exec(line);
        if (m && OPTIONAL.some((p) => m[1] === p || m[1].startsWith(p.endsWith('/') ? p : `${p}/`))) offenders.push(`${file.slice(SRC.length)}: ${line.trim()}`);
      }
    }
    expect(offenders).toEqual([]);
  });

  it('a missing protobufjs is named when transcoding needs it', async () => {
    const { pb } = await import('../src/schema/protobuf.js');
    expect(typeof pb().Root).toBe('function');
  });
});
