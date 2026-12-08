import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import {
  createServer,
  request as httpReq,
  IncomingMessage,
  Server,
} from 'node:http';
import { getClientJS } from '../src/browser-bundle.js';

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

describe('/_/client endpoint', () => {
  let server: Server;
  let port: number;

  const clientBuf = getClientJS();

  beforeAll(async () => {
    // Minimal server that only serves the client endpoint
    server = createServer((req, res) => {
      const url = req.url ?? '/';
      if (url === '/_/client' || url === '/_/client.js') {
        res.writeHead(200, {
          'Content-Type': 'application/javascript',
          'Cache-Control': 'public, max-age=3600',
        });
        res.end(clientBuf);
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

  it('serves JavaScript at /_/client', async () => {
    const { res, body } = await getResponse(port, '/_/client');

    expect(res.statusCode).toBe(200);
    expect(res.headers['content-type']).toBe('application/javascript');
    expect(res.headers['cache-control']).toBe('public, max-age=3600');
    expect(body).toContain('MessageClient');
  });

  it('serves JavaScript at /_/client.js', async () => {
    const { res, body } = await getResponse(port, '/_/client.js');

    expect(res.statusCode).toBe(200);
    expect(res.headers['content-type']).toBe('application/javascript');
    expect(body).toContain('MessageClient');
  });
});

describe('CLIENT_JS content', () => {
  it('exports a non-empty string', () => {
    expect(typeof CLIENT_JS).toBe('string');
    expect(CLIENT_JS.length).toBeGreaterThan(100);
  });

  it('defines MessageClient class', () => {
    expect(CLIENT_JS).toContain('var MessageClient = class');
  });

  it('includes connect method', () => {
    expect(CLIENT_JS).toContain('connect()');
  });

  it('includes disconnect method', () => {
    expect(CLIENT_JS).toContain('disconnect()');
  });

  it('includes sendMessage method', () => {
    expect(CLIENT_JS).toContain('sendMessage(');
  });

  it('includes onMessage method', () => {
    expect(CLIENT_JS).toContain('onMessage(');
  });

  it('includes onConnect method', () => {
    expect(CLIENT_JS).toContain('onConnect(');
  });

  it('includes onDisconnect method', () => {
    expect(CLIENT_JS).toContain('onDisconnect(');
  });

  it('includes onError method', () => {
    expect(CLIENT_JS).toContain('onError(');
  });

  it('includes isConnected property', () => {
    expect(CLIENT_JS).toContain('isConnected');
  });

  it('includes connectionId property', () => {
    expect(CLIENT_JS).toContain('connectionId');
  });

  it('includes reconnect logic', () => {
    expect(CLIENT_JS).toContain('_scheduleReconnect');
    expect(CLIENT_JS).toContain('_reconnectDelay');
    expect(CLIENT_JS).toContain('_reconnectMaxDelay');
  });

  it('supports both WebSocket and SSE transports', () => {
    expect(CLIENT_JS).toContain('_connectWS');
    expect(CLIENT_JS).toContain('_connectSSE');
    expect(CLIENT_JS).toContain('EventSource');
    expect(CLIENT_JS).toContain('WebSocket');
  });

  it('handles base64-encoded responses', () => {
    expect(CLIENT_JS).toContain('atob');
    expect(CLIENT_JS).toContain('contentType');
  });

  it('exports as globals only — no CommonJS export in an ESM package (gatecast/client is the module)', () => {
    expect(CLIENT_JS).toContain('globalThis');
    expect(CLIENT_JS).toContain('MessageClient');
    expect(CLIENT_JS).not.toContain('module.exports');
  });
});

describe('CLIENT_JS SharedConnection', () => {
  it('defines SharedConnection class', () => {
    expect(CLIENT_JS).toContain('var SharedConnection = class');
  });

  it('attaches SharedConnection to MessageClient', () => {
    expect(CLIENT_JS).toContain('MessageClient.SharedConnection');
  });

  it('includes connect method', () => {
    expect(CLIENT_JS).toContain('connect()');
  });

  it('includes disconnect method', () => {
    expect(CLIENT_JS).toContain('disconnect()');
  });

  it('includes sendMessage method', () => {
    expect(CLIENT_JS).toContain('sendMessage(');
  });

  it('includes onConnect callback', () => {
    expect(CLIENT_JS).toContain('onConnect(');
  });

  it('includes onMessage callback', () => {
    expect(CLIENT_JS).toContain('onMessage(');
  });

  it('includes onDisconnect callback', () => {
    expect(CLIENT_JS).toContain('onDisconnect(');
  });

  it('includes onError callback', () => {
    expect(CLIENT_JS).toContain('onError(');
  });

  it('includes isConnected property', () => {
    expect(CLIENT_JS).toContain('get isConnected()');
  });

  it('includes connectionId property', () => {
    expect(CLIENT_JS).toContain('get connectionId()');
  });

  it('includes callbackUrl property', () => {
    expect(CLIENT_JS).toContain('get callbackUrl()');
  });

  it('creates SharedWorker pointing to CONTROL_PREFIX/worker.js', () => {
    expect(CLIENT_JS).toContain('CONTROL_PREFIX');
    expect(CLIENT_JS).toContain('/worker.js');
  });

  it('falls back to MessageClient when SharedWorker is unavailable', () => {
    expect(CLIENT_JS).toContain('SharedWorker');
    expect(CLIENT_JS).toContain('new MessageClient(options)');
  });

  it('speaks the hub protocol: hello, connect, call, bye', () => {
    for (const t of ['hello', 'connect', 'call', 'bye']) expect(CLIENT_JS).toContain(`t: "${t}"`);
  });

  it('carries the strategies and the page-wide override', () => {
    expect(CLIENT_JS).toContain('gatecast-hub:');
    expect(CLIENT_JS).toContain('gatecast.shared');
  });
});

describe('CLIENT_JS Channel', () => {
  it('defines Channel class', () => {
    expect(CLIENT_JS).toContain('var Channel = class');
  });

  it('attaches Channel to MessageClient', () => {
    expect(CLIENT_JS).toContain('MessageClient.Channel');
  });

  it('includes broadcast method', () => {
    expect(CLIENT_JS).toContain('broadcast(');
  });

  it('includes onBroadcast callback', () => {
    expect(CLIENT_JS).toContain('onBroadcast(');
  });

  it('includes getTabs method', () => {
    expect(CLIENT_JS).toContain('getTabs()');
  });

  it('includes onTabJoin callback', () => {
    expect(CLIENT_JS).toContain('onTabJoin(');
  });

  it('includes onTabLeave callback', () => {
    expect(CLIENT_JS).toContain('onTabLeave(');
  });

  it('includes close method', () => {
    expect(CLIENT_JS).toContain('close()');
  });

  it('includes tabId property', () => {
    expect(CLIENT_JS).toContain('get tabId()');
  });

  it('includes url property', () => {
    expect(CLIENT_JS).toContain('get url()');
  });

  it('uses BroadcastChannel API', () => {
    expect(CLIENT_JS).toContain('BroadcastChannel');
  });

  it('implements tab discovery with heartbeat', () => {
    expect(CLIENT_JS).toContain('heartbeat');
    expect(CLIENT_JS).toContain('announce');
    expect(CLIENT_JS).toContain('_cleanupStaleTabs');
  });

  it('broadcasts leave on beforeunload', () => {
    expect(CLIENT_JS).toContain('beforeunload');
    expect(CLIENT_JS).toContain('leave');
  });

  it('separates system messages from user broadcasts', () => {
    expect(CLIENT_JS).toContain('_fdp');
  });

  it('generates unique tab IDs', () => {
    expect(CLIENT_JS).toContain('_generateTabId');
  });
});

describe('CLIENT_JS .on()/.off()/addEventListener API', () => {
  it('includes on() method', () => {
    expect(CLIENT_JS).toContain('on(event');
  });

  it('includes off() method', () => {
    expect(CLIENT_JS).toContain('off(event');
  });

  it('includes addEventListener alias', () => {
    expect(CLIENT_JS).toContain('addEventListener');
  });

  it('includes _globToRegex helper', () => {
    expect(CLIENT_JS).toContain('_globToRegex');
  });

  it('includes _createMatcher helper', () => {
    expect(CLIENT_JS).toContain('_createMatcher');
  });

  it('includes _emitTopicMessage helper', () => {
    expect(CLIENT_JS).toContain('_emitTopicMessage');
  });

  it('includes _onDirectMessageCbs for on("message")', () => {
    expect(CLIENT_JS).toContain('_onDirectMessageCbs');
  });

  it('supports topic event type in on()', () => {
    expect(CLIENT_JS).toContain('"topic"');
  });
});

describe('CLIENT_JS static properties', () => {
  it('exposes isSharedWorkerSupported', () => {
    expect(CLIENT_JS).toContain('MessageClient.isSharedWorkerSupported');
  });

  it('exposes isBroadcastChannelSupported', () => {
    expect(CLIENT_JS).toContain('MessageClient.isBroadcastChannelSupported');
  });
});

describe('CLIENT_JS singleton API', () => {
  it('defines _singleton variable', () => {
    expect(CLIENT_JS).toContain('_singleton');
  });

  it('exposes MessageClient.init static method', () => {
    expect(CLIENT_JS).toContain('MessageClient.init');
  });

  it('exposes MessageClient.destroy static method', () => {
    expect(CLIENT_JS).toContain('MessageClient.destroy');
  });

  it('exposes MessageClient.instance getter', () => {
    expect(CLIENT_JS).toContain('"instance"');
  });

  it('exposes static logLevel property', () => {
    expect(CLIENT_JS).toContain('"logLevel"');
  });

  it('exposes static baseUrl property', () => {
    expect(CLIENT_JS).toContain('"baseUrl"');
  });

  it('exposes static send method', () => {
    expect(CLIENT_JS).toContain('MessageClient.send');
  });

  it('exposes static connect method', () => {
    expect(CLIENT_JS).toContain('MessageClient.connect');
  });

  it('exposes static disconnect method', () => {
    expect(CLIENT_JS).toContain('MessageClient.disconnect');
  });

  it('exposes static subscribe method', () => {
    expect(CLIENT_JS).toContain('MessageClient.subscribe');
  });

  it('exposes static unsubscribe method', () => {
    expect(CLIENT_JS).toContain('MessageClient.unsubscribe');
  });

  it('exposes static publish method', () => {
    expect(CLIENT_JS).toContain('MessageClient.publish');
  });

  it('exposes static isConnected getter', () => {
    expect(CLIENT_JS).toContain('"isConnected"');
  });

  it('exposes static connectionId getter', () => {
    expect(CLIENT_JS).toContain('"connectionId"');
  });

  it('init creates singleton via SharedConnection.create', () => {
    expect(CLIENT_JS).toContain('singleton created');
  });

  it('destroy disconnects and nulls singleton', () => {
    expect(CLIENT_JS).toContain('singleton destroyed');
  });
});

describe('CLIENT_JS logging and console helpers', () => {
  it('defines LogLevel constants', () => {
    expect(CLIENT_JS).toContain('SILENT');
    expect(CLIENT_JS).toContain('ERROR');
    expect(CLIENT_JS).toContain('WARN');
    expect(CLIENT_JS).toContain('INFO');
    expect(CLIENT_JS).toContain('DEBUG');
  });

  it('includes log utility with level-gated methods', () => {
    expect(CLIENT_JS).toContain('[MessageClient]');
    expect(CLIENT_JS).toContain('console.debug');
    expect(CLIENT_JS).toContain('console.warn');
    expect(CLIENT_JS).toContain('console.error');
  });

  it('includes logLevel instance method', () => {
    expect(CLIENT_JS).toContain('logLevel(');
  });

  it('includes baseUrl getter/setter on instances', () => {
    expect(CLIENT_JS).toContain('get baseUrl()');
    expect(CLIENT_JS).toContain('set baseUrl(');
  });

  it('includes send instance method as alias for sendMessage', () => {
    expect(CLIENT_JS).toContain('send(');
    expect(CLIENT_JS).toContain('sendMessage');
  });

  it('guards connect() when baseUrl is empty', () => {
    expect(CLIENT_JS).toContain('set .baseUrl first');
  });

  it('forwards logLevel to SharedWorker via port', () => {
    expect(CLIENT_JS).toContain('"logLevel"');
  });
});

describe('browser client — request() correlation', () => {
  // The client bundle is browser code; these assert on the compiled source
  // rather than executing it, which is what the rest of this file does too.

  it('ships request() on both client classes', () => {
    const occurrences = CLIENT_JS.match(/request\(init/g) ?? [];
    expect(occurrences.length).toBeGreaterThanOrEqual(2);
    expect(CLIENT_JS).toContain('_makeRequest');
  });

  it('distinguishes an RPC reply from a pub-sub ack, which also carries _ref', () => {
    // This is the regression that would silently break pub-sub: both frame
    // shapes carry `_ref`, so the RPC branch must ALSO require `response` or
    // `error` before claiming the frame.
    // esbuild normalises string quotes, so match either form.
    expect(CLIENT_JS).toMatch(/["']response["'] in data/);
    expect(CLIENT_JS).toMatch(/["']error["'] in data/);
    expect(CLIENT_JS).toContain('_settleRpc');
  });

  it('resolves rather than rejects on a non-2xx, and rejects only on an error frame', () => {
    // `_settleRpc` rejects on the `error` key, not on a status — a 404 from the
    // backend is an answer.
    const fn = CLIENT_JS.slice(CLIENT_JS.indexOf('function _settleRpc'));
    const body = fn.slice(0, fn.indexOf('\n}'));
    expect(body).toContain('entry.reject');
    expect(body).toContain('entry.resolve');
    expect(body).not.toMatch(/status\s*>=\s*400/);
  });
});
