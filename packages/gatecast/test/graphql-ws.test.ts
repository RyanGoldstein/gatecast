/**
 * The graphql-transport-ws session against the shared corpus
 * (`fixtures/graphql/ws.json`), which Rust's `crates/gatecast-core/tests/graphql_ws.rs`
 * runs too: every step's actions must come out the same. `GRAPHQL_GOLDEN=write`
 * rewrites the expectations from this implementation — for a reviewed change.
 */
import { describe, expect, it } from 'vitest';
import { readFileSync, writeFileSync } from 'node:fs';
import { graphqlGuardPolicy, type GraphqlGuardOption } from '../src/graphql/guard.js';
import { GraphqlWsSession, type GraphqlWsAction } from '../src/graphql/ws-session.js';

const FILE = new URL('./fixtures/graphql/ws.json', import.meta.url);
type Step = { frame: string } | { subscribed: [string, boolean] } | { publish: [string, string] } | { revoked: string } | { timeout: true }
  | { executed: [string, number, string | null] } | { failed: [string, string, string] };
interface Session { name: string; policy: GraphqlGuardOption; steps: Step[]; expect?: GraphqlWsAction[][] }
const corpus = JSON.parse(readFileSync(FILE, 'utf8')) as { about: string; sessions: Session[] };

function run(c: Session): GraphqlWsAction[][] {
  const policy = graphqlGuardPolicy(c.policy);
  const session = new GraphqlWsSession();
  return c.steps.map((step) => {
    if ('frame' in step) return session.frame(step.frame, policy);
    if ('subscribed' in step) return session.subscribed(step.subscribed[0], step.subscribed[1]);
    if ('publish' in step) return session.publish(step.publish[0], step.publish[1]);
    if ('revoked' in step) return session.revoked(step.revoked);
    if ('executed' in step) return session.executed(...step.executed);
    if ('failed' in step) return session.failed(...step.failed);
    return session.timeout();
  });
}

if (process.env.GRAPHQL_GOLDEN === 'write') {
  for (const c of corpus.sessions) c.expect = run(c);
  writeFileSync(FILE, JSON.stringify(corpus, null, 1) + '\n');
}

describe('graphql-transport-ws — the shared corpus', () => {
  it.each(corpus.sessions.map((c) => [c.name, c] as const))('%s', (_name, c) => {
    expect(c.expect, 'no expectation recorded (GRAPHQL_GOLDEN=write)').toBeDefined();
    expect(run(c)).toEqual(c.expect);
  });

  it('the subscriptions option is checked', () => {
    expect(() => graphqlGuardPolicy({ subscriptions: { 'bad name': { topic: 'x' } } })).toThrow(/field name/);
    expect(() => graphqlGuardPolicy({ subscriptions: { m: { topic: 'room.{a.b}' } } })).toThrow(/argument name/);
    expect(() => graphqlGuardPolicy({ subscriptions: { m: { topic: 'room.{a' } } })).toThrow(/unmatched/);
  });
});
