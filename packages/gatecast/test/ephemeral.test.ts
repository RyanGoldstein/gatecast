/**
 * Ephemeral messages (docs/REPLAY.md), held to `fixtures/ephemeral.json` — the
 * Rust twins (`gatecast_core::replay::is_ephemeral`, `Replay::record`) read the
 * same file. Delivered, never recorded, never given an id.
 */
import { afterAll, describe, expect, it } from 'vitest';
import { readFileSync } from 'node:fs';
import { configureReplay, isEphemeral, recordForReplay, replaySince } from '../src/replay.js';

const fixture = JSON.parse(readFileSync(new URL('./fixtures/ephemeral.json', import.meta.url), 'utf8')) as {
  cases: { message: Record<string, unknown>; ephemeral: boolean }[];
};

describe('ephemeral messages (fixtures/ephemeral.json)', () => {
  afterAll(() => configureReplay(undefined));

  it.each(fixture.cases.map((c) => [JSON.stringify(c.message), c] as const))('isEphemeral %s', (_name, c) => {
    expect(isEphemeral(c.message)).toBe(c.ephemeral);
  });

  it('recordForReplay records the others and never an ephemeral one, which leaves without an id', async () => {
    configureReplay({ rules: [{ pattern: '**', limits: { maxMessages: 100, maxAgeMs: 60_000 } }], instanceId: 'test' });
    const first = recordForReplay('chat.1', { topic: 'chat.1', data: 0 });
    expect(typeof first.id).toBe('string');
    const recorded: string[] = [];
    for (const c of fixture.cases) {
      const out = recordForReplay('chat.1', { ...c.message });
      if (c.ephemeral) {
        expect('id' in out).toBe(false);
        expect(out).toEqual(Object.fromEntries(Object.entries(c.message).filter(([k]) => k !== 'id')));
      } else {
        expect(typeof out.id).toBe('string');
        recorded.push(out.id as string);
      }
    }
    const answer = await replaySince('chat.1', first.id as string);
    expect('frames' in answer && answer.frames.map((f) => (JSON.parse(f) as { id: string }).id)).toEqual(recorded);
  });
});
