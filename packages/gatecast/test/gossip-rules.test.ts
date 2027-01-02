/**
 * The gossip layer's rules (docs/GOSSIP.md) held to `fixtures/gossip.json` —
 * the file the Rust twin (`gatecast_core::gossip`, crates/gatecast-core/tests/gossip.rs)
 * reads too, generated from these rules by scripts/gen-gossip-fixture.mjs:
 * this test catches the TypeScript drifting from the file, the Rust test
 * catches Rust drifting from it.
 */
import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';

import * as rules from '../src/gossip-rules.js';
import {
  GOSSIP_HEADER_BYTES, GOSSIP_MAX_BYTES, GossipInbox, GossipMachine, GossipRandom, GossipReplayGuard, decodeGossip, decodeGossipBody,
  encodeGossip, encodeGossipBody, gossipConfigError, gossipOverrides, gossipRetransmits, gossipScale, gossipSeeds, gossipSize,
  gossipSuspicionMs, interestHash, isGossipAddr, resolveGossip, type GossipBody, type GossipMachineOptions, type GossipOut,
} from '../src/gossip-rules.js';
import { decodePeerFrame, peerConfigError, peerWantsSync } from '../src/peer-rules.js';

// eslint-disable-next-line @typescript-eslint/no-explicit-any
const fixture = JSON.parse(readFileSync(new URL('./fixtures/gossip.json', import.meta.url), 'utf8')) as any;
const bytes = (b64: string): Buffer => Buffer.from(b64, 'base64');

describe('gossip rules — held to fixtures/gossip.json', () => {
  it('every constant is in the fixture, so Rust compares each one', () => {
    const constants = Object.fromEntries(
      Object.entries(rules).filter(([name, value]) => /^[A-Z][A-Z0-9_]+$/.test(name) && (typeof value === 'number' || typeof value === 'string')).sort(),
    );
    expect(constants).toEqual(fixture.constants);
  });

  it('configuration, seeds, addresses', () => {
    for (const c of fixture.config) {
      expect(gossipConfigError(c.config, c.defaults) ?? null, JSON.stringify(c.config)).toBe(c.error);
      if (c.settings) expect(resolveGossip(c.config, c.defaults)).toEqual(c.settings);
      else expect(() => resolveGossip(c.config, c.defaults)).toThrow(c.error);
    }
    for (const c of fixture.seeds) expect(gossipSeeds(c.raw ?? undefined, c.port)).toEqual(c.result);
    for (const c of fixture.addrs) expect(isGossipAddr(c.addr), c.addr).toBe(c.ok);
  });

  it('scale, digests, which record wins, the random source', () => {
    for (const c of fixture.scale) {
      expect(gossipScale(c.live)).toBe(c.scale);
      expect(gossipSuspicionMs(c.live, 1000)).toBe(c.suspicionMs);
      expect(gossipRetransmits(c.live)).toBe(c.retransmits);
    }
    for (const c of fixture.hashes) expect(interestHash(c.patterns)).toBe(c.hash);
    for (const c of fixture.overrides) expect(gossipOverrides(c.incoming, c.current), JSON.stringify(c)).toBe(c.overrides);
    for (const c of fixture.random) {
      const r = new GossipRandom(c.seed);
      expect(Array.from({ length: c.values.length }, () => r.next())).toEqual(c.values);
      expect(c.below.map((_: number, i: number) => r.below(i + 1))).toEqual(c.below);
    }
  });

  it('⚠ the datagram codec: byte for byte, signed', () => {
    for (const c of fixture.encode) {
      expect(encodeGossipBody(c.body)).toBe(c.text);
      expect(gossipSize(c.body)).toBe(c.size);
      const datagram = encodeGossip(c.secret, c.body, c.pad);
      expect(datagram.toString('base64')).toBe(c.datagram);
      expect(datagram.length).toBe(Math.max(c.size, c.pad));
      expect(decodeGossip(c.secret, datagram, c.body.t)).toEqual({ body: c.body });
    }
    for (const c of fixture.bodies) expect(decodeGossipBody(c.text) ?? null, c.text).toEqual(c.body);
    for (const c of fixture.decode) expect(decodeGossip(fixture.secret, bytes(c.datagram), c.now)).toEqual(c.result);
  });

  it('⚠ the inbox: network, size, signature, timestamp, replay — in that order', () => {
    const inbox = new GossipInbox(fixture.inbox.secret, fixture.inbox.cidrs);
    for (const step of fixture.inbox.steps) expect(inbox.accept(bytes(step.datagram), step.from, step.now), step.from).toEqual(step.result);
  });

  it('the peer transport\'s sync frame', () => {
    for (const c of fixture.peer.frames) expect(decodePeerFrame(c.raw)).toEqual(c.frame);
    for (const c of fixture.peer.wantsSync) expect(peerWantsSync(c.mismatches)).toBe(c.sync);
    for (const c of fixture.peer.config) expect(peerConfigError(c.config, c.gossip) ?? null).toBe(c.error);
  });

  it('⚠ SWIM sequences: the same datagrams, events and members, step by step', () => {
    for (const sequence of fixture.machines) {
      const m = new GossipMachine(sequence.options as GossipMachineOptions);
      for (const [n, step] of (sequence.steps as Record<string, unknown>[]).entries()) {
        const where = `${sequence.name} #${n} (${step.op} at ${step.at})`;
        let out: GossipOut[] = [];
        switch (step.op) {
          case 'poll': out = m.poll(step.at as number); break;
          case 'receive': out = m.receive(step.at as number, step.from as string, step.body as GossipBody, step.bytes as number); break;
          case 'seeds': m.setSeeds(step.seeds as string[]); break;
          case 'digest': m.setDigest(step.version as number, (step.hash ?? undefined) as string | undefined); break;
          case 'leave': out = m.leave(step.at as number); break;
          default: throw new Error(String(step.op));
        }
        expect(out, where).toEqual(step.out);
        expect(m.takeEvents(), where).toEqual(step.events);
        expect(m.self(), where).toEqual(step.self);
        expect(m.list(), where).toEqual(step.members);
        expect(m.nextWake((step.at ?? 0) as number), where).toBe(step.wake);
      }
    }
  });
});

describe('gossip rules — properties', () => {
  it('⚠ no datagram a machine sends is over the limit, and no answer is larger than its question', () => {
    for (const sequence of fixture.machines) {
      for (const step of sequence.steps) {
        for (const out of step.out as GossipOut[]) {
          const size = Math.max(gossipSize(out.body), out.pad);
          expect(size).toBeLessThanOrEqual(GOSSIP_MAX_BYTES);
          if (step.op === 'receive' && ['ack', 'members'].includes(out.body.k) && out.to === step.from) {
            expect(size, `${sequence.name}: ${out.body.k} answering ${step.bytes} bytes`).toBeLessThanOrEqual(step.bytes);
          }
        }
      }
    }
  });

  it('a bad signature is refused before the body is read', () => {
    const body: GossipBody = { k: 'ping', f: 'aaaa', s: 1, t: 1000, p: 1 };
    const good = encodeGossip('s'.repeat(16), body);
    expect(decodeGossip('s'.repeat(16), good, 1000)).toEqual({ body });
    expect(decodeGossip('t'.repeat(16), good, 1000)).toEqual({ reject: 'signature' });
    for (let i = 0; i < good.length; i++) {
      const bad = Buffer.from(good);
      bad[i] ^= 0x20;
      const result = decodeGossip('s'.repeat(16), bad, 1000);
      expect('reject' in result, `byte ${i}`).toBe(true);
    }
    expect(good.length).toBe(GOSSIP_HEADER_BYTES + encodeGossipBody(body).length);
  });

  it('the replay guard forgets the least recently heard sender first', () => {
    const guard = new GossipReplayGuard(4, 2);
    expect(guard.accept('a', 10)).toBe(true);
    expect(guard.accept('b', 10)).toBe(true);
    expect(guard.accept('a', 11)).toBe(true); // a is now the most recent
    expect(guard.accept('c', 1)).toBe(true); // b is forgotten
    expect(guard.size).toBe(2);
    expect(guard.accept('b', 10)).toBe(true); // a is forgotten: c was heard more recently
    expect(guard.accept('c', 1)).toBe(false);
    expect(guard.accept('a', 11)).toBe(true);
    expect(guard.accept('b', 10)).toBe(true); // b was forgotten in turn
    expect(guard.accept('b', 6)).toBe(false); // 10 - 4
    expect(guard.accept('b', 7)).toBe(true);
  });

  it('a machine alone keeps asking its seeds; with others it probes one per period', () => {
    const m = new GossipMachine({ tag: 'aaaa', intervalMs: 100, seed: 5, seq: 1, now: 0 });
    m.setSeeds(['10.0.0.9:7946']);
    expect(m.poll(0).map((o) => o.body.k)).toEqual(['sync']);
    expect(m.poll(100).map((o) => o.body.k)).toEqual(['sync']);
    m.receive(101, '10.0.0.9:7946', { k: 'members', f: 'bbbb', s: 1, t: 101, me: { i: 'bbbb', n: 0, st: 'alive', v: 0 } }, 500);
    expect(m.poll(200).map((o) => `${o.body.k}→${o.to}`)).toEqual(['ping→10.0.0.9:7946']);
  });
});
