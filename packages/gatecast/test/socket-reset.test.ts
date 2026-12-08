/**
 * A peer that resets its connection never ends the process. Two windows had
 * no 'error' listener on the socket, and an ECONNRESET there was an unhandled
 * 'error' event — the process died (fd-proxy 3.2.0 in production, 2026-12-08,
 * under an NLB's TCP health checks):
 * - the plaintext HTTP/2 sniff, before a connection's first byte (`http2.ts`);
 * - a WebSocket upgrade, while the gateway awaits before the socket is taken
 *   (Node removes its own handler before emitting 'upgrade').
 * Each test resets a connection in that window, then checks the server still
 * answers — an unhandled error would fail the run.
 */
import { afterEach, describe, expect, it } from 'vitest';
import { connect, type Socket } from 'node:net';
import type { AddressInfo } from 'node:net';
import { startServer, type StartServerResult } from '../src/server.js';

let server: StartServerResult | undefined;
afterEach(async () => { await server?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }); server = undefined; });

const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));

function open(port: number): Promise<Socket> {
  return new Promise((resolve, reject) => {
    const socket = connect(port, '127.0.0.1', () => resolve(socket));
    socket.on('error', reject);
  });
}

async function healthy(port: number): Promise<number> {
  return (await fetch(`http://127.0.0.1:${port}/_/ready`)).status;
}

describe('a connection reset never ends the process', () => {
  it('before its first byte, while plaintext HTTP/2 is being sniffed (h2c)', async () => {
    server = await startServer({ port: 0, logPrefix: 'reset', handlersDir: false, auth: false, h2c: true, backends: { default: 'http://127.0.0.1:9' } });
    const port = (server.server.address() as AddressInfo).port;
    for (let i = 0; i < 20; i++) {
      const socket = await open(port);
      socket.on('error', () => {});
      socket.resetAndDestroy();
    }
    await wait(100);
    expect(await healthy(port)).toBe(200);
  });

  it('during a WebSocket upgrade the gateway is still deciding', async () => {
    server = await startServer({
      port: 0, logPrefix: 'reset', handlersDir: false, auth: false, backends: { default: 'http://127.0.0.1:9' },
      hooks: {
        name: 'slow', shouldHandle: '/', auth: false, messaging: true,
        // Holds the upgrade open long enough for the client to reset it.
        onAuthorize: async () => { await wait(150); return true; },
      },
    });
    const port = (server.server.address() as AddressInfo).port;
    const socket = await open(port);
    socket.on('error', () => {});
    socket.write('GET / HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n'
      + 'Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n');
    await wait(30);
    socket.resetAndDestroy();
    await wait(300);
    expect(await healthy(port)).toBe(200);
  });

  it('plaintext HTTP/2 is off by default: a preface is not answered as HTTP/2', async () => {
    server = await startServer({ port: 0, logPrefix: 'reset', handlersDir: false, auth: false, backends: { default: 'http://127.0.0.1:9' } });
    const port = (server.server.address() as AddressInfo).port;
    const socket = await open(port);
    const reply = await new Promise<string>((resolve) => {
      let text = '';
      socket.on('data', (d) => { text += d.toString('latin1'); });
      socket.on('close', () => resolve(text));
      socket.on('error', () => resolve(text));
      socket.write('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n');
    });
    expect(reply.startsWith('HTTP/1.1 4')).toBe(true);
  });
});
