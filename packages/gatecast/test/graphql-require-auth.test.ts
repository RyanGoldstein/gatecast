/**
 * `graphql.requireAuth` in the HTTP stage (`docs/GRAPHQL.md`): an operation
 * of a listed type needs a principal — a signed-in caller passes, an
 * anonymous one (a route with optional auth) is refused 401
 * `UNAUTHENTICATED`. The decision is pinned case by case in the shared corpus
 * (`needsAuth`, `graphql-guard.test.ts`); every listener in
 * `cross-runtime/graphql.parity.test.ts` and `graphql-ws.parity.test.ts`.
 */
import { describe, expect, it } from 'vitest';
import type { IncomingMessage } from 'node:http';
import { Readable } from 'node:stream';
import { graphqlStage } from '../src/graphql/stage.js';
import { graphqlGuardPolicy } from '../src/graphql/guard.js';

async function decide(query: string, principal?: { id: string }) {
  const body = Buffer.from(JSON.stringify({ query }));
  const req = Object.assign(Readable.from([body]), { headers: { 'content-length': String(body.length) } }) as unknown as IncomingMessage;
  // The stage is compiled once, with no request; the request reaches it
  // through the context's handle.
  const stage = graphqlStage(graphqlGuardPolicy({ requireAuth: ['mutation'] }));
  const ctx = {
    method: 'POST', path: '/graphql', headers: { 'content-type': 'application/json' }, principal,
    setBody() {},
    request: { incoming: req },
  };
  return stage.onRequest!(ctx as never) as Promise<unknown>;
}

describe('graphql.requireAuth (HTTP)', () => {
  it('⚠ an anonymous mutation is refused 401 UNAUTHENTICATED', async () => {
    const flow = await decide('mutation { rename(name: "x") { id } }') as { status?: number; body?: Buffer };
    expect(flow.status).toBe(401);
    expect(String(flow.body)).toBe('{"errors":[{"message":"this operation needs a signed-in caller","extensions":{"code":"UNAUTHENTICATED"}}]}');
  });

  it('a signed-in mutation passes', async () => {
    const flow = await decide('mutation { rename(name: "x") { id } }', { id: 'alice' }) as { status?: number };
    expect(flow.status).toBeUndefined();
  });

  it('an anonymous query passes', async () => {
    const flow = await decide('{ me { id } }') as { status?: number };
    expect(flow.status).toBeUndefined();
  });
});
