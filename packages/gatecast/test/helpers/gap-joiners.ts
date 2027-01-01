/**
 * A joiner whose state is followed by a gap waits for the next state
 * (docs/LEADERSHIP.md, "Joining"), run against one server in any leadership
 * mode: memory, Redis or transport-only. The server's route has topic state
 * on `doc.*` and replay keeping 3 messages, and `arm(topic)` stops a joiner
 * of `topic` at its join — after it is subscribed and its resume's replay is
 * read, before its state is read — so live messages can be published while
 * it is held. ⇄ Rust `gap_joiners_wait` (crates/gatecast-proxy/tests/leadership.rs).
 */
import { expect } from 'vitest';

type Frame = Record<string, unknown>;

export interface GapClient {
  id: string;
  frames: Frame[];
  /** Send `frame` and wait for the frame answering its `_ref`. */
  reply(frame: Frame): Promise<Frame>;
  close(): void;
}

export interface Gate { atGate: Promise<void>; open(): void }

async function until(check: () => boolean, what: string): Promise<void> {
  const deadline = Date.now() + 5000;
  while (!check()) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 5));
  }
}

const pause = (ms: number) => new Promise((r) => setTimeout(r, ms));

/**
 * Both causes of a gap after a state — `covers` trimmed from replay, and more
 * live messages held than the hold keeps — make the joiner wait like a
 * `state: null` joiner: the leader is asked once per term, and the next state
 * is pushed to it. An exact resume never waits. `settleMs`: how long a
 * publish takes to reach replay (Redis writes in the background).
 * `directed`: the transport is directed (Elasticsearch), whose memory replay
 * cannot vouch for a topic and answers every resume with a gap
 * (docs/REPLAY.md): the exact resume is not checked, and the overflow's join
 * is a gap for both causes at once.
 */
export async function gapJoinersWait(
  open: () => Promise<GapClient>,
  arm: (topic: string) => Gate,
  mode: string,
  { settleMs = 0, directed = false }: { settleMs?: number; directed?: boolean } = {},
): Promise<void> {
  const [a, b, c, d] = [await open(), await open(), await open(), await open()];
  let ref = 0;
  const publish = async (topic: string, n: number): Promise<string> => {
    const ack = await a.reply({ topic, n, _ref: `p${ref++}` });
    return (ack.data as { id: string }).id;
  };
  const set = async (topic: string, covers: string, term: number) => {
    expect(await a.reply({ topic, action: 'state', dataBase64: 'AQ==', covers, term, _ref: `st${ref++}` }), mode).toMatchObject({ ok: true });
  };
  const wanted = (topic: string) => a.frames.filter((f) => f.action === 'stateWanted' && f.topic === topic).length;
  const states = (who: GapClient, topic: string) => who.frames.filter((f) => f.action === 'state' && f.topic === topic && f._ref === undefined);

  // Covers trimmed from replay (it keeps 3).
  const term = ((await a.reply({ topic: 'doc.trim', action: 'subscribe', _ref: 'sa' })).leader as { term: number }).term;
  const id0 = await publish('doc.trim', 0);
  await set('doc.trim', id0, term);
  let last = '';
  for (const n of [1, 2, 3]) last = await publish('doc.trim', n);
  await pause(settleMs);
  expect((await b.reply({ topic: 'doc.trim', action: 'subscribe', _ref: 'sb' })).data, mode).toEqual({ replayed: 0, gap: true });
  expect(states(b, 'doc.trim'), mode).toMatchObject([{ state: { covers: id0 } }]);
  await until(() => wanted('doc.trim') > 0, `${mode}: the leader is asked`);
  // Another gap joiner in the same term: not asked again.
  expect((await c.reply({ topic: 'doc.trim', action: 'subscribe', _ref: 'sc' })).data, mode).toEqual({ replayed: 0, gap: true });
  await pause(30);
  expect(wanted('doc.trim'), `${mode}: once per term`).toBe(1);
  await set('doc.trim', last, term);
  for (const who of [b, c]) {
    await until(() => states(who, 'doc.trim').length === 2, `${mode}: the waiting gap joiner is sent the next state`);
    expect(states(who, 'doc.trim')[1], mode).toEqual({ topic: 'doc.trim', action: 'state', state: { dataBase64: 'AQ==', covers: last, term }, '$gatecast': true });
  }
  if (!directed) {
    // An exact resume is sent no state and does not wait: the leader is not asked.
    expect((await d.reply({ topic: 'doc.trim', action: 'subscribe', since: last, _ref: 'sd' })).data, mode).toEqual({ replayed: 0 });
    await pause(30);
    expect(states(d, 'doc.trim'), mode).toEqual([]);
    expect(wanted('doc.trim'), `${mode}: an exact resume does not ask`).toBe(1);
  }

  // More live messages held than the hold keeps (replay's 3), alone: while
  // the joiner is held the leader sets a state covering n3, so replay after
  // it is n4 (no trim), but n1…n4 were held: the overflow is the only gap.
  const overTerm = ((await a.reply({ topic: 'doc.over', action: 'subscribe', _ref: 'sa2' })).leader as { term: number }).term;
  await set('doc.over', await publish('doc.over', 0), overTerm);
  await pause(settleMs);
  const g = arm('doc.over');
  b.reply({ topic: 'doc.over', action: 'subscribe', _ref: 'sb2' }).catch(() => {});
  await g.atGate;
  let id3 = '';
  for (const n of [1, 2, 3]) id3 = await publish('doc.over', n);
  await set('doc.over', id3, overTerm);
  const newest = await publish('doc.over', 4);
  await pause(settleMs);
  g.open();
  await until(() => b.frames.some((f) => f._ref === 'sb2'), `${mode}: the reply`);
  expect(b.frames.find((f) => f._ref === 'sb2')!.data, `${mode}: covers found, the hold overflowed`).toEqual({ replayed: directed ? 0 : 1, gap: true });
  expect(states(b, 'doc.over'), mode).toMatchObject([{ state: { covers: id3 } }]);
  await until(() => wanted('doc.over') > 0, `${mode}: the leader is asked after the overflow`);
  await set('doc.over', newest, overTerm);
  await until(() => states(b, 'doc.over').length === 2, `${mode}: the overflowed joiner is sent the next state`);
  expect(states(b, 'doc.over')[1], mode).toMatchObject({ state: { covers: newest } });

  if (!directed) {
    // An exact resume whose hold overflows: replay had `since` (read before
    // the hold filled), so no state is sent, but the reply says gap: true —
    // it waits too, and the leader is asked.
    const exactTerm = ((await a.reply({ topic: 'doc.exact', action: 'subscribe', _ref: 'sa3' })).leader as { term: number }).term;
    const since = await publish('doc.exact', 0);
    await set('doc.exact', since, exactTerm);
    await pause(settleMs);
    const g2 = arm('doc.exact');
    d.reply({ topic: 'doc.exact', action: 'subscribe', since, _ref: 'sd3' }).catch(() => {});
    await g2.atGate;
    let held = '';
    for (const n of [1, 2, 3, 4]) held = await publish('doc.exact', n);
    await pause(settleMs);
    g2.open();
    await until(() => d.frames.some((f) => f._ref === 'sd3'), `${mode}: the exact resume's reply`);
    expect(d.frames.find((f) => f._ref === 'sd3')!.data, `${mode}: exact resume, the hold overflowed`).toEqual({ replayed: 0, gap: true });
    expect(states(d, 'doc.exact'), `${mode}: an exact resume is sent no state`).toEqual([]);
    await until(() => wanted('doc.exact') > 0, `${mode}: the leader is asked after the exact resume's overflow`);
    await set('doc.exact', held, exactTerm);
    await until(() => states(d, 'doc.exact').length === 1, `${mode}: the exact resume is sent the next state`);
    expect(states(d, 'doc.exact')[0], mode).toEqual({ topic: 'doc.exact', action: 'state', state: { dataBase64: 'AQ==', covers: held, term: exactTerm }, '$gatecast': true });
  }
  for (const x of [a, b, c, d]) x.close();
}
