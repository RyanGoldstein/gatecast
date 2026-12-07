/** The fake REST app of `fixtures/function-backends.json`'s `restCases` (its `restAbout`). ⇄ Rust `fake_rest` in `crates/gatecast-proxy/tests/function_backends.rs`. */
import type { FunctionRequest, FunctionResponse } from '../../src/functions.js';

export const restSeen: { method: string; path: string; body: string; type: string | undefined }[] = [];

export function fakeRest(req: FunctionRequest): FunctionResponse {
  restSeen.push({ method: req.method, path: req.path, body: req.body.toString('utf8'), type: req.headers['content-type'] as string | undefined });
  const json = (status: number, body: unknown): FunctionResponse => ({ status, headers: { 'content-type': 'application/json' }, body: Buffer.from(JSON.stringify(body)) });
  const [pathname, query = ''] = req.path.split('?');
  const pet = /^\/pets\/([^/]+)$/.exec(pathname);
  if (req.method === 'GET' && pet) return pet[1] === '8' ? json(404, { message: 'no such pet' }) : json(200, { id: Number(pet[1]), name: `Pet ${pet[1]}` });
  if (req.method === 'GET' && pathname === '/pets') return json(200, { pets: [{ id: 1, name: `limit ${new URLSearchParams(query).get('limit') ?? 'none'}` }] });
  if (req.method === 'POST' && pathname === '/pets') return json(201, JSON.parse(req.body.toString('utf8')));
  if (req.method === 'GET' && pathname === '/health') return json(200, { ok: true });
  return json(404, { error: 'no route' });
}
