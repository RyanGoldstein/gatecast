/**
 * The GraphQL guard against the shared corpus (`fixtures/graphql/guard.json`),
 * which Rust's `crates/gatecast-core/tests/graphql_guard.rs` runs too: both
 * must produce every `expect` exactly. `GRAPHQL_GOLDEN=write` rewrites the
 * expectations from this implementation — for a reviewed, intended change.
 */
import { describe, expect, it } from 'vitest';
import { readFileSync, writeFileSync } from 'node:fs';
import { GraphqlRefusal, graphqlGuardPolicy, guardGraphql, needsAuth, type GraphqlGuardOption } from '../src/graphql/guard.js';

const FILE = new URL('./fixtures/graphql/guard.json', import.meta.url);
interface Case { name: string; policy: GraphqlGuardOption; method: string; contentType?: string; queryString: string; body: string; expect?: unknown }
const corpus = JSON.parse(readFileSync(FILE, 'utf8')) as { about: string; cases: Case[] };

function run(c: Case): unknown {
  try {
    const policy = graphqlGuardPolicy(c.policy);
    const passed = guardGraphql(c.method, c.contentType, c.queryString, Buffer.from(c.body, 'utf8'), policy);
    if (!passed) return { notGraphql: true };
    return {
      passed: { operations: passed.operations.map(([kind, name]) => [kind, name ?? null]), rewritten: passed.rewritten ?? null },
      needsAuth: needsAuth(passed, policy),
    };
  } catch (err) {
    if (!(err instanceof GraphqlRefusal)) throw err;
    return { refused: { status: err.status, body: err.body() } };
  }
}

if (process.env.GRAPHQL_GOLDEN === 'write') {
  for (const c of corpus.cases) c.expect = run(c);
  writeFileSync(FILE, JSON.stringify(corpus, null, 1) + '\n');
}

describe('GraphQL guard — the shared corpus', () => {
  it.each(corpus.cases.map((c) => [c.name, c] as const))('%s', (_name, c) => {
    expect(c.expect, 'no expectation recorded (GRAPHQL_GOLDEN=write)').toBeDefined();
    expect(run(c)).toEqual(c.expect);
  });

  it('the option is checked: an unknown field, a bad digest, a bad limit', () => {
    expect(() => graphqlGuardPolicy({ maxDepht: 3 } as never)).toThrow(/unknown field/);
    expect(() => graphqlGuardPolicy({ persisted: { queries: { abc: '{ a }' } } })).toThrow(/SHA-256/);
    expect(() => graphqlGuardPolicy({ maxDepth: 0 })).toThrow(/positive integer/);
  });

  it('requireAuth is checked: a list of operation types', () => {
    expect(() => graphqlGuardPolicy({ requireAuth: 'mutation' as never })).toThrow(/must be a list of operation types/);
    expect(() => graphqlGuardPolicy({ requireAuth: ['delete'] as never })).toThrow(/"delete" is not an operation type/);
    expect(graphqlGuardPolicy({ requireAuth: ['mutation', 'mutation', 'subscription'] }).requireAuth).toEqual(['mutation', 'subscription']);
  });
});
