import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import {
  createServer,
  request as httpReq,
  IncomingMessage,
  Server,
} from 'node:http';
import { getWorkerJS, getClientJS } from '../src/browser-bundle.js';

const WORKER_JS = getWorkerJS().toString();
const CLIENT_JS = getClientJS().toString();

function listenOn(server: Server): Promise<number> {
  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => {
      const addr = server.address();
      if (!addr || typeof addr === 'string') throw new Error('Failed to get server address');
      resolve(addr.port);
    });
  });
}

function getResponse(port: number, path: string): Promise<{ res: IncomingMessage; body: string }> {
  return new Promise((resolve, reject) => {
    httpReq({ hostname: '127.0.0.1', port, path }, (res) => {
      const chunks: Buffer[] = [];
      res.on('data', (chunk: Buffer) => chunks.push(chunk));
      res.on('end', () => resolve({ res, body: Buffer.concat(chunks).toString('utf-8') }));
      res.on('error', reject);
    }).end();
  });
}

describe('/_/worker endpoint', () => {
  let server: Server;
  let port: number;

  const workerBuf = getWorkerJS();

  beforeAll(async () => {
    server = createServer((req, res) => {
      const url = req.url ?? '/';
      if (url === '/_/worker' || url === '/_/worker.js') {
        res.writeHead(200, {
          'Content-Type': 'application/javascript',
          'Cache-Control': 'public, max-age=3600',
        });
        res.end(workerBuf);
        return;
      }
      res.writeHead(404);
      res.end();
    });
    port = await listenOn(server);
  });

  afterAll(() => {
    server.close();
  });

  it('serves JavaScript at /_/worker', async () => {
    const { res, body } = await getResponse(port, '/_/worker');

    expect(res.statusCode).toBe(200);
    expect(res.headers['content-type']).toBe('application/javascript');
    expect(res.headers['cache-control']).toBe('public, max-age=3600');
    expect(body).toContain('onconnect');
  });

  it('serves JavaScript at /_/worker.js', async () => {
    const { res, body } = await getResponse(port, '/_/worker.js');

    expect(res.statusCode).toBe(200);
    expect(res.headers['content-type']).toBe('application/javascript');
    expect(body).toContain('onconnect');
  });
});

describe('WORKER_JS content: the shared connection\'s hub', () => {
  it('is a non-empty script', () => {
    expect(typeof WORKER_JS).toBe('string');
    expect(WORKER_JS.length).toBeGreaterThan(100);
  });

  it('attaches every tab\'s port to one hub', () => {
    expect(WORKER_JS).toContain('onconnect');
    expect(WORKER_JS).toContain('ports[0]');
  });

  it('runs the hub, which finds ended tabs by their Web Lock', () => {
    expect(WORKER_JS).toContain('gatecast-tab:');
  });

  it('holds a real client: both transports and reconnect', () => {
    expect(WORKER_JS).toContain('WebSocket');
    expect(WORKER_JS).toContain('EventSource');
    expect(WORKER_JS).toContain('reconnect');
  });
});

describe('CLIENT_JS references worker', () => {
  it('references CONTROL_PREFIX/worker.js for SharedWorker', () => {
    expect(CLIENT_JS).toContain('CONTROL_PREFIX');
    expect(CLIENT_JS).toContain('/worker.js');
  });
});
