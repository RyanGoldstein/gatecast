/**
 * `test/support/gatecast-server.ts`: a `gatecast-server` whose port was taken
 * between `freePort()` and its bind starts again on a new port; any other
 * failure to start is reported at once, with what the server said.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { existsSync, mkdtempSync, rmSync } from 'node:fs';
import { createServer, type Server } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { GATECAST_SERVER_BIN, startGatecastServer } from './support/gatecast-server.js';

let dir: string;
let taken: Server;
let takenPort: number;

beforeAll(async () => {
  dir = mkdtempSync(join(tmpdir(), 'gatecast-server-start-'));
  // Held on every address, as a test file that won the race would hold it.
  taken = createServer();
  await new Promise<void>((r) => taken.listen(0, () => r()));
  takenPort = (taken.address() as { port: number }).port;
});
afterAll(async () => {
  await new Promise((r) => taken.close(r));
  rmSync(dir, { recursive: true, force: true });
});

describe.runIf(existsSync(GATECAST_SERVER_BIN))('startGatecastServer', () => {
  it('⚠ a port taken before the bind: started again on another', async () => {
    const asked: number[] = [];
    const server = await startGatecastServer({
      configPath: join(dir, 'retry.json'),
      // The first attempt is given the taken port, as the race would give it.
      config: (port) => { asked.push(port); return { port: asked.length === 1 ? takenPort : port, backend: '127.0.0.1:9' }; },
    });
    try {
      expect(asked).toHaveLength(2);
      expect(server.port).toBe(asked[1]);
      expect(server.output()).toMatch(new RegExp(`listening on tcp/${asked[1]}\\b`));
    } finally {
      await server.kill();
    }
  });

  it('a config it refuses is not tried again: the error carries what it said', async () => {
    let calls = 0;
    await expect(startGatecastServer({
      configPath: join(dir, 'refused.json'),
      config: (port) => { calls++; return { port, backend: '127.0.0.1:9', routes: [{ name: 'x', path: '/', graphql: { maxDepth: 'deep' } }] }; },
    })).rejects.toThrow(/gatecast-server exited \d+ on tcp\/\d+:\n.+/s);
    expect(calls).toBe(1);
  });

  it('a port the caller chose is started once', async () => {
    let calls = 0;
    await expect(startGatecastServer({
      configPath: join(dir, 'fixed.json'),
      port: takenPort,
      config: (port) => { calls++; return { port, backend: '127.0.0.1:9' }; },
    })).rejects.toThrow(/bind tcp\//);
    expect(calls).toBe(1);
  });
});
