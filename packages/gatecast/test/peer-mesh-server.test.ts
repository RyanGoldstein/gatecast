/** `peerMesh` and `stun` through startServer: on when given, gone after stop. */
import { describe, expect, it } from 'vitest';
import { createSocket } from 'node:dgram';

import { startServer } from '../src/server.js';
import { next } from '../src/hooks.js';
import { peerMeshConfig } from '../src/peer-mesh.js';
import { STUN_MAGIC_COOKIE } from '../src/stun.js';

function bindingRequest(): Buffer {
  const b = Buffer.alloc(20);
  b.writeUInt16BE(0x0001, 0);
  b.writeUInt32BE(STUN_MAGIC_COOKIE, 4);
  b.fill(7, 8);
  return b;
}

describe('startServer with peerMesh + stun', () => {
  it('serves STUN on the bound UDP port, enables the mesh, and releases both on stop', async () => {
    const started = await startServer({
      port: 0,
      backends: { default: 'http://127.0.0.1:1' },
      logPrefix: 'mesh-test',
      handlersDir: false,
      hooks: { onRequest: () => next },
      stun: { port: 0, host: '127.0.0.1' },
      peerMesh: { iceServers: [{ urls: 'stun:127.0.0.1:3478' }], candidates: 'lan' },
    });
    try {
      expect(started.stun?.port).toBeGreaterThan(0);
      expect(peerMeshConfig()).toMatchObject({ candidates: 'lan', iceServers: [{ urls: 'stun:127.0.0.1:3478' }] });

      const client = createSocket('udp4');
      const reply = new Promise<Buffer>((resolve) => client.once('message', resolve));
      client.send(bindingRequest(), started.stun!.port, '127.0.0.1');
      expect((await reply).readUInt16BE(0)).toBe(0x0101);
      client.close();
    } finally {
      await started.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    }
    expect(peerMeshConfig()).toBeUndefined();
  });

  it('neither exists unless asked for', async () => {
    const started = await startServer({
      port: 0,
      backends: { default: 'http://127.0.0.1:1' },
      logPrefix: 'mesh-off',
      handlersDir: false,
      hooks: { onRequest: () => next },
    });
    try {
      expect(started.stun).toBeUndefined();
      expect(peerMeshConfig()).toBeUndefined();
    } finally {
      await started.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    }
  });
});
