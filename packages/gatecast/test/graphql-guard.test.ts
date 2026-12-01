/**
 * The GraphQL guard against the shared corpus (`fixtures/graphql/guard.json`),
 * which Rust's `crates/gatecast-core/tests/graphql_guard.rs` runs too: both
 * must produce every `expect` exactly. `GRAPHQL_GOLDEN=write` rewrites the
 * expectations from this implementation — for a reviewed, intended change.
 */
import { describe, expect, it } from 'vitest';
import { readFileSync, writeFileSync } from 'node:fs';
import { GraphqlRefusal, graphqlGuardPolicy, guardGraphql, type GraphqlGuardOption } from '../src/graphql/guard.js';

const FILE = new URL('./fixtures/graphql/guard.json', import.meta.url);
interface Case { name: string; policy: GraphqlGuardOption; method: string; contentType?: string; queryString: string; body: string; expect?: unknown }
const corpus = JSON.parse(readFileSync(FILE, 'utf8')) as { about: string; cases: Case[] };

function run(c: Case): unknown {
  try {
    const passed = guardGraphql(c.method, c.contentType, c.queryString, Buffer.from(c.body, 'utf8'), graphqlGuardPolicy(c.policy));
    if (!passed) return { notGraphql: true };
    return { passed: { operations: passed.operations.map(([kind, name]) => [kind, name ?? null]), rewritten: passed.rewritten ?? null } };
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
});
