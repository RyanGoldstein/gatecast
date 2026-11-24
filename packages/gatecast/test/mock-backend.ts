import { createServer, IncomingMessage, ServerResponse } from 'node:http';

/**
 * Simple mock backend server for local testing.
 * Echoes back request details as JSON so you can verify the proxy is forwarding correctly.
 */

function collectBody(req: IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    req.on('data', (chunk: Buffer) => chunks.push(chunk));
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf-8')));
    req.on('error', reject);
  });
}

async function handler(req: IncomingMessage, res: ServerResponse) {
  const body = await collectBody(req);

  const echo = {
    method: req.method,
    url: req.url,
    headers: req.headers,
    body: body || undefined,
  };

  res.writeHead(200, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify(echo, null, 2));
}

const port = parseInt(process.env.MOCK_PORT ?? '4000', 10);

const server = createServer((req, res) => {
  handler(req, res).catch((err) => {
    console.error('Mock backend error:', err);
    res.writeHead(500);
    res.end('Internal server error');
  });
});

server.listen(port, () => {
  console.log(`Mock backend listening on :${port}`);
});

export { server };
