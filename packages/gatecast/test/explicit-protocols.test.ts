/**
 * Explicit WebSocket protocols (docs/TYPED-STREAMS.md): a socket speaks what
 * it offered and the route serves — `gatecast.json.v1` (messaging) or
 * `graphql-transport-ws` — and nothing is guessed. No offer the route serves:
 * refused at the handshake (400, naming what it serves). `gatecast.json.v1`
 * carries JSON objects in text frames: a binary frame closes 1003, anything
 * else 4400. ⇄ Rust `crates/gatecast-proxy/tests/websocket.rs`.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { WebSocket } from 'ws';
import type { AddressInfo } from 'node:net';
import { startServer, type StartServerResult } from '../src/server.js';
import { agreedProtocol, GATECAST_JSON, offeredProtocols } from '../src/index.js';

let server: StartServerResult;
let url: string;

beforeAll(async () => {
  server = await startServer({
    port: 0, logPrefix: 'protocols', handlersDir: false, backends: { default: 'http://127.0.0.1:9' },
    hooks: { name: 'chat', shouldHandle: '/', auth: false, messaging: true },
  });
  url = `ws://127.0.0.1:${(server.server.address() as AddressInfo).port}/`;
});
afterAll(async () => { await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }); });

/** The handshake's outcome: the agreed protocol, or the refusal's status and body. */
function handshake(protocols?: string[]): Promise<{ protocol?: string; status?: number; body?: unknown; ws?: WebSocket }> {
  return new Promise((resolve) => {
    const ws = protocols ? new WebSocket(url, protocols) : new WebSocket(url);
    ws.once('open', () => resolve({ protocol: ws.protocol, ws }));
    ws.once('unexpected-response', (_req, res) => {
      let body = '';
      res.on('data', (c: Buffer) => { body += c.toString(); });
      res.on('end', () => resolve({ status: res.statusCode, body: JSON.parse(body) as unknown }));
    });
    ws.once('error', () => {});
  });
}

const closeOf = (ws: WebSocket) => new Promise<[number, string]>((resolve) => ws.once('close', (code, reason) => resolve([code, String(reason)])));

describe('explicit WebSocket protocols', () => {
  it('⚠ no protocol offered — or none the route serves — is refused at the handshake, naming what it serves', async () => {
    for (const offered of [undefined, ['other'], ['bearer.x']]) {
      expect(await handshake(offered)).toEqual({ status: 400, body: { error: 'Offer a WebSocket subprotocol this route serves', protocols: [GATECAST_JSON] } });
    }
  });

  it('gatecast.json.v1 offered: agreed, and the socket greets as ever', async () => {
    const { protocol, ws } = await handshake([GATECAST_JSON]);
    expect(protocol).toBe(GATECAST_JSON);
    ws!.close();
  });

  it('⚠ a binary frame closes the socket (1003); a frame that is not a JSON object closes it (4400)', async () => {
    const binary = await handshake([GATECAST_JSON]);
    const closedBinary = closeOf(binary.ws!);
    binary.ws!.send(Buffer.from('{"topic":"room","action":"subscribe"}'), { binary: true });
    expect(await closedBinary).toEqual([1003, 'gatecast.json.v1 carries text frames']);
    for (const frame of ['not json', '[1,2]', '"text"']) {
      const text = await handshake([GATECAST_JSON]);
      const closed = closeOf(text.ws!);
      text.ws!.send(frame);
      expect(await closed).toEqual([4400, 'Invalid message: not a JSON object']);
    }
  });

  it('agreedProtocol and offeredProtocols', () => {
    expect(offeredProtocols('bearer.x, gatecast.json.v1')).toEqual(['bearer.x', 'gatecast.json.v1']);
    expect(offeredProtocols(undefined)).toEqual([]);
    expect(agreedProtocol(['gatecast.json.v1'], {})).toBe('gatecast.json.v1');
    expect(agreedProtocol(['graphql-transport-ws', 'gatecast.json.v1'], { graphqlGuard: {} })).toBe('graphql-transport-ws');
    expect(agreedProtocol(['graphql-transport-ws'], {})).toBeUndefined();
    expect(agreedProtocol([], {})).toBeUndefined();
  });
});
