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

describe('/_proxy/worker endpoint', () => {
  let server: Server;
  let port: number;

  const workerBuf = getWorkerJS();

  beforeAll(async () => {
    server = createServer((req, res) => {
      const url = req.url ?? '/';
      if (url === '/_proxy/worker' || url === '/_proxy/worker.js') {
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

  it('serves JavaScript at /_proxy/worker', async () => {
    const { res, body } = await getResponse(port, '/_proxy/worker');

    expect(res.statusCode).toBe(200);
    expect(res.headers['content-type']).toBe('application/javascript');
    expect(res.headers['cache-control']).toBe('public, max-age=3600');
    expect(body).toContain('onconnect');
  });

  it('serves JavaScript at /_proxy/worker.js', async () => {
    const { res, body } = await getResponse(port, '/_proxy/worker.js');

    expect(res.statusCode).toBe(200);
    expect(res.headers['content-type']).toBe('application/javascript');
    expect(body).toContain('onconnect');
  });
});

describe('WORKER_JS content', () => {
  it('exports a non-empty string', () => {
    expect(typeof WORKER_JS).toBe('string');
    expect(WORKER_JS.length).toBeGreaterThan(100);
  });

  it('contains self.onconnect handler', () => {
    expect(WORKER_JS).toContain('self.onconnect');
  });

  it('handles port messages', () => {
    expect(WORKER_JS).toContain('"connect"');
    expect(WORKER_JS).toContain('"disconnect"');
    expect(WORKER_JS).toContain('"send"');
  });

  it('broadcasts connection state to ports', () => {
    expect(WORKER_JS).toContain('"connected"');
    expect(WORKER_JS).toContain('"message"');
    expect(WORKER_JS).toContain('"disconnected"');
    expect(WORKER_JS).toContain('"error"');
  });

  it('supports WebSocket transport', () => {
    expect(WORKER_JS).toContain('WebSocket');
    expect(WORKER_JS).toContain('openWS');
  });

  it('supports SSE transport', () => {
    expect(WORKER_JS).toContain('EventSource');
    expect(WORKER_JS).toContain('openSSE');
  });

  it('includes reconnect logic', () => {
    expect(WORKER_JS).toContain('scheduleReconnect');
    expect(WORKER_JS).toContain('RECONNECT_DELAY');
    expect(WORKER_JS).toContain('RECONNECT_MAX_DELAY');
  });

  it('handles base64-encoded responses', () => {
    expect(WORKER_JS).toContain('atob');
    expect(WORKER_JS).toContain('contentType');
  });

  it('broadcasts to all connected ports', () => {
    expect(WORKER_JS).toContain('broadcastToAllPorts');
  });

  it('cleans up disconnected ports', () => {
    expect(WORKER_JS).toContain('ports.delete');
  });

  it('uses fetch for SSE sendMessage', () => {
    expect(WORKER_JS).toContain('CONTROL_PREFIX');
    expect(WORKER_JS).toContain('/message/');
    expect(WORKER_JS).toContain('fetch');
  });
});

describe('CLIENT_JS references worker', () => {
  it('references CONTROL_PREFIX/worker.js for SharedWorker', () => {
    expect(CLIENT_JS).toContain('CONTROL_PREFIX');
    expect(CLIENT_JS).toContain('/worker.js');
  });
});

describe('WORKER_JS logging', () => {
  it('defines LogLevel constants', () => {
    expect(WORKER_JS).toContain('SILENT');
    expect(WORKER_JS).toContain('ERROR');
    expect(WORKER_JS).toContain('WARN');
    expect(WORKER_JS).toContain('INFO');
    expect(WORKER_JS).toContain('DEBUG');
  });

  it('includes log utility with worker prefix', () => {
    expect(WORKER_JS).toContain('[MessageClient:Worker]');
    expect(WORKER_JS).toContain('console.debug');
    expect(WORKER_JS).toContain('console.warn');
    expect(WORKER_JS).toContain('console.error');
  });

  it('handles logLevel message type from ports', () => {
    expect(WORKER_JS).toContain('"logLevel"');
  });
});
