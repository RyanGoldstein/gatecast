/**
 * The GraphQL guard as a pipeline stage (`docs/GRAPHQL.md`): after
 * authentication, before hooks and the backend. ⇄ Rust
 * `gatecast_proxy::graphql::GraphqlModule`.
 */
import type { IncomingMessage } from 'node:http';
import { trace } from '@opentelemetry/api';
import { next, respond, type Module } from '../module.js';
import { readBounded } from '../route-transcode.js';
import { GraphqlRefusal, graphqlGuardPolicy, guardGraphql, needsAuth, type GraphqlGuardOption, type GraphqlGuardPolicy } from './guard.js';
import { recordRefusal } from '../telemetry.js';

const compiled = new WeakMap<object, GraphqlGuardPolicy>();

/** Check a handler's `graphql` option at start-up, naming the route if it is wrong. */
export function compileRouteGraphql(routeName: string, handler: { graphql?: GraphqlGuardOption }): void {
  if (handler.graphql === undefined) return;
  try {
    compiled.set(handler, graphqlGuardPolicy(handler.graphql));
  } catch (err) {
    throw new Error(`route "${routeName}": ${err instanceof Error ? err.message : String(err)}`);
  }
}

export function routeGraphql(handler: object): GraphqlGuardPolicy | undefined {
  return compiled.get(handler);
}

export function graphqlStage(req: IncomingMessage, policy: GraphqlGuardPolicy): Module {
  return {
    name: 'graphql',
    engine: 'js',
    async onRequest(ctx) {
      const at = ctx.path.indexOf('?');
      const path = at < 0 ? ctx.path : ctx.path.slice(0, at);
      const queryString = at < 0 ? '' : ctx.path.slice(at + 1);
      if (policy.path !== undefined && path !== policy.path) return next;
      if (ctx.method !== 'GET' && ctx.method !== 'POST') return next;
      let body: Buffer = Buffer.alloc(0);
      if (ctx.method === 'POST') {
        const raw = await readBounded(req, policy.maxBodyBytes);
        if (raw === 'too-large') return refuse(new GraphqlRefusal(413, 'GRAPHQL_BAD_REQUEST', `the request body exceeds ${policy.maxBodyBytes} bytes`));
        body = raw;
        // Read here, so the backend is sent these bytes (or their rewrite).
        ctx.setBody(raw);
      }
      try {
        const passed = guardGraphql(ctx.method, ctx.headers['content-type'] as string | undefined, queryString, body, policy);
        if (passed && !ctx.principal && needsAuth(passed, policy)) {
          recordRefusal('unauthorized');
          return refuse(new GraphqlRefusal(401, 'UNAUTHENTICATED', 'this operation needs a signed-in caller'));
        }
        // OpenTelemetry's GraphQL attributes, on the request's span — for a
        // request of one operation (a batch has no single answer).
        const [only] = passed?.operations.length === 1 ? passed.operations : [];
        if (only) {
          const span = trace.getActiveSpan();
          span?.setAttribute('graphql.operation.type', only[0]);
          if (only[1] !== undefined) span?.setAttribute('graphql.operation.name', only[1]);
        }
        if (passed?.rewritten !== undefined) {
          if (ctx.method === 'GET') ctx.path = `${path}?${passed.rewritten}`;
          else ctx.setBody(Buffer.from(passed.rewritten, 'utf8'));
        }
      } catch (err) {
        if (err instanceof GraphqlRefusal) return refuse(err);
        throw err;
      }
      return next;
    },
  };
}

function refuse(refusal: GraphqlRefusal) {
  if (refusal.status === 413) recordRefusal('body_too_large');
  return respond(refusal.status, Buffer.from(refusal.body(), 'utf8'), { 'content-type': 'application/json' });
}
