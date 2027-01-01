/**
 * Presence's pure rules (src/presence-rules.ts), held to `fixtures/presence.json`
 * — the Rust twin (`gatecast_core::presence`) reads the same file.
 */
import { describe, expect, it } from 'vitest';
import { readFileSync } from 'node:fs';
import {
  presenceChangeFrame, presenceChanges, presenceDataError, presenceListFrame, presenceMemberFromWire, presenceRuleFor, presenceRules, routesUsePresence, sortPresence,
  type PresenceMember,
} from '../src/presence-rules.js';
import { clusterNeeded } from '../src/cluster-route.js';

const f = JSON.parse(readFileSync(new URL('./fixtures/presence.json', import.meta.url), 'utf8')) as {
  options: { presence: unknown; rules?: unknown; error?: string }[];
  ruleFor: { topic: string; pattern: string | null }[];
  dataErrors: { data: unknown; maxBytes: number; error: string | null }[];
  changes: { before: PresenceMember[]; after: PresenceMember[]; changes: unknown; frame: string | null }[];
  lists: { topic: string; members: PresenceMember[]; frame: string }[];
  sorted: { members: PresenceMember[]; sorted: string[] };
  fromWire: { value: unknown; member: unknown }[];
};

describe('presence rules (fixtures/presence.json)', () => {
  it('the route option: rules, or the error naming the field', () => {
    for (const o of f.options) {
      if (o.error) expect(() => presenceRules(o.presence), JSON.stringify(o.presence)).toThrow(o.error);
      else expect(presenceRules(o.presence), JSON.stringify(o.presence)).toEqual(o.rules);
    }
  });

  it('the rule for a topic: first match, exact topics only', () => {
    const rules = presenceRules({ topics: { 'doc.*': { maxDataBytes: 16 }, 'chat.**': { data: 'all' } } });
    expect(f.ruleFor.map((c) => ({ topic: c.topic, pattern: presenceRuleFor(rules, c.topic)?.pattern ?? null }))).toEqual(f.ruleFor);
  });

  it('⚠ data: absent is invalid, null clears, more than maxDataBytes of JSON is too_large', () => {
    expect(f.dataErrors.map((c) => ({ ...c, error: presenceDataError(c.data, c.maxBytes) ?? null }))).toEqual(f.dataErrors);
    expect(presenceDataError(undefined, 16)).toBe('invalid');
  });

  it('changes and their frame, members keyed by connection id; data compared as JSON, key order aside', () => {
    for (const c of f.changes) {
      const changes = presenceChanges(c.before, c.after);
      expect(changes).toEqual(c.changes);
      expect(presenceChangeFrame('doc.1', changes) ?? null).toBe(c.frame);
    }
  });

  it('the full list, its order, and members from another instance', () => {
    for (const l of f.lists) expect(presenceListFrame(l.topic, l.members)).toBe(l.frame);
    expect(sortPresence([...f.sorted.members]).map((m) => m.connectionId)).toEqual(f.sorted.sorted);
    for (const w of f.fromWire) expect(presenceMemberFromWire(w.value) ?? null).toEqual(w.member);
  });

  it('presence turns the cluster on (auto)', () => {
    expect(routesUsePresence([{ presence: true }])).toBe(true);
    expect(routesUsePresence([{ presence: false }, { presence: null }, {}])).toBe(false);
    expect(clusterNeeded([{ presence: { topics: { 'doc.*': true } } }])).toBe(true);
    expect(clusterNeeded([{ presence: false }])).toBe(false);
  });
});
