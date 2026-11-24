/**
 * The messaging rules, TypeScript (`src/messaging-rules.ts`) against Rust
 * (`gatecast_core::messaging_rules`): the rules BOTH pipelines use to authorize
 * realtime traffic. A disagreement here is one runtime letting through what
 * the other refuses.
 */
import { describe, expect, it } from 'vitest';
import { createRequire } from 'node:module';

import {
  TopicDecisionCache, decisionKey, refusalData, stampPublish, reauthAllowed, revokesSubscription, expiresAtMs,
} from '../../src/messaging-rules.js';
import { topicMatch } from '../../src/topics.js';
import { nativeAvailable } from '../../src/native.js';

interface NativeRules {
  messagingDecisionReplay(capacity: number, ops: string[]): string[];
  messagingDecisionKey(principalId: string | null, action: string, topic: string): string;
  messagingRefusal(unavailable: boolean, retryAfterMs: number | null): string;
  messagingStampPublish(messageJson: string, topic: string, principalId: string | null): string | null;
  messagingReauthAllowed(currentId: string | null, newId: string): boolean;
  messagingRevokesSubscription(patterns: string[], subscribed: string): boolean;
  messagingExpiresAtMs(claimsJson: string): number | null;
}
const native = (): NativeRules => createRequire(import.meta.url)('@gatecast/native') as NativeRules;

function rng(seed: number) {
  let s = seed >>> 0;
  return () => { s ^= s << 13; s >>>= 0; s ^= s >>> 17; s ^= s << 5; s >>>= 0; return s / 0x1_0000_0000; };
}
const pick = <T,>(r: () => number, xs: readonly T[]): T => xs[Math.floor(r() * xs.length)];

/** The TypeScript cache driven by the same script the Rust replay reads. */
function replayTs(capacity: number, ops: Record<string, unknown>[]): unknown[] {
  const cache = new TopicDecisionCache<string>(capacity);
  return ops.map((op) => {
    switch (op.op) {
      case 'get': return { hit: cache.get(op.key as string, op.now as number) ?? null };
      case 'store':
        cache.store(op.key as string, op.decision as string, op.ttl as number | undefined, op.unavailable as boolean, op.now as number);
        return { size: cache.size };
      default: return { forgot: cache.forget(op.principal as string | undefined) };
    }
  });
}

describe.runIf(nativeAvailable())('messaging rules — TypeScript vs Rust', () => {
  it('⚠ the decision cache agrees over 200 random scripts — expiry, unavailable, eviction order, forget', () => {
    const principals = ['alice', 'bob', undefined];
    for (let script = 0; script < 200; script += 1) {
      const r = rng(1000 + script);
      const capacity = 1 + Math.floor(r() * 5);
      let now = 0;
      const ops: Record<string, unknown>[] = [];
      for (let i = 0; i < 60; i += 1) {
        now += Math.floor(r() * 40);
        const key = decisionKey(pick(r, principals), pick(r, ['subscribe', 'publish']), pick(r, ['t1', 't2', 't3']));
        const kind = r();
        if (kind < 0.45) ops.push({ op: 'get', key, now });
        else if (kind < 0.93) ops.push({ op: 'store', key, decision: pick(r, ['allow', 'deny']), now, unavailable: r() < 0.15, ...(r() < 0.8 ? { ttl: Math.floor(r() * 120) } : {}) });
        else ops.push({ op: 'forget', ...(r() < 0.6 ? { principal: pick(r, ['alice', 'bob']) } : {}) });
      }
      const rust = native().messagingDecisionReplay(capacity, ops.map((o) => JSON.stringify(o))).map((s) => JSON.parse(s) as unknown);
      expect(rust, `script ${script}`).toEqual(replayTs(capacity, ops));
    }
  });

  it('decisionKey agrees, including the anonymous principal', () => {
    for (const p of ['alice', undefined, 'a|b']) {
      expect(native().messagingDecisionKey(p ?? null, 'publish', 'doc.1')).toBe(decisionKey(p, 'publish', 'doc.1'));
    }
  });

  it('refusals agree', () => {
    for (const unavailable of [true, false]) {
      for (const retry of [undefined, 0, 2000]) {
        expect(JSON.parse(native().messagingRefusal(unavailable, retry ?? null))).toEqual(refusalData(unavailable, retry));
      }
    }
  });

  it('⚠ sender stamping agrees — the verified principal overwrites a forged sender', () => {
    const messages = [{ data: 1 }, { data: 'x', sender: 'mallory' }, { topic: 'elsewhere', sender: 'mallory', nested: { a: [1, 2] } }];
    for (const m of messages) {
      for (const p of ['alice', undefined]) {
        const rust = JSON.parse(native().messagingStampPublish(JSON.stringify(m), 'doc.1', p ?? null)!);
        expect(rust).toEqual(stampPublish(m, 'doc.1', p));
      }
    }
  });

  it('re-authentication agrees', () => {
    for (const current of [undefined, 'alice']) {
      for (const next of ['alice', 'bob']) {
        expect(native().messagingReauthAllowed(current ?? null, next)).toBe(reauthAllowed(current, next));
      }
    }
  });

  it('⚠ revocation matching agrees on every pattern × subscription', () => {
    const patterns = [['doc.1'], ['doc.1', 'doc.1.**'], ['doc.*'], ['doc.**'], ['user.42']];
    const subs = ['doc.1', 'doc.1.notes', 'doc.10', 'doc.2', 'doc.1.notes.x', 'user.42', 'user.4'];
    for (const p of patterns) {
      for (const s of subs) {
        expect(native().messagingRevokesSubscription(p, s), `${p} ⊇ ${s}`).toBe(revokesSubscription(p, s, topicMatch));
      }
    }
  });

  it('credential expiry agrees', () => {
    for (const claims of [{ exp: 1_700_000_000 }, { exp: 1.5 }, { exp: 'soon' }, {}, { exp: -5 }]) {
      const rust = native().messagingExpiresAtMs(JSON.stringify(claims));
      const ts = expiresAtMs(claims);
      expect(rust ?? undefined, JSON.stringify(claims)).toBe(ts);
    }
  });
});
