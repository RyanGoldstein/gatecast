/**
 * Delivering a message once when it arrives more than once (README,
 * "Helpers"): every client publish carries a message id, `mid` =
 * `<connectionId>.<seq>` (`mid.ts`), and a copy can reach a client by more
 * than one way — straight from a peer over the mesh, from a sibling tab, and
 * from the gateway. `createDeduper()` remembers, per sender connection, the
 * highest `seq` seen and which of the `windowSize` before it were seen (a
 * bitmap), so memory is bounded however long a sender publishes.
 *
 * A `seq` older than the window cannot be told apart and is accepted: a copy
 * that late is delivered twice rather than a message never delivered (a CRDT
 * update applies twice harmlessly; a missing one is lost). Senders beyond
 * `maxSenders` are forgotten, least recently heard first. A message without a
 * well-formed `mid` is always accepted.
 *
 * @example
 *   const dedupe = createDeduper();
 *   function onCopy(message) { if (dedupe.accept(message.mid)) deliver(message); }
 */
import { parseMid } from './mid';

export interface DeduperOptions {
  /** How many sequence numbers before the highest are remembered, per sender. Default 1024. */
  windowSize?: number;
  /** How many senders are remembered. Default 1024. */
  maxSenders?: number;
}

export interface Deduper {
  /** True the first time `mid` is seen (deliver it); false for a copy already seen. True for anything not a message id. */
  accept(mid: unknown): boolean;
  /** Whether `mid` was seen, without recording it. */
  seen(mid: unknown): boolean;
  /** Forget one sender (a connection that is gone), or everyone. */
  forget(sender?: string): void;
  /** How many senders are remembered. */
  readonly size: number;
}

interface Window {
  /** The highest seq seen. */
  high: number;
  /** Bit i: `high - i` was seen (bit 0 is `high` itself). */
  bits: Uint32Array;
}

export function createDeduper(options: DeduperOptions = {}): Deduper {
  const windowSize = Math.max(32, Math.floor(options.windowSize ?? 1024));
  const words = Math.ceil(windowSize / 32);
  const maxSenders = Math.max(1, Math.floor(options.maxSenders ?? 1024));
  // A Map iterates in insertion order: re-inserting on use keeps it least-recently-used first.
  const senders = new Map<string, Window>();

  const bit = (w: Window, back: number): boolean => (w.bits[back >>> 5] & (1 << (back & 31))) !== 0;
  const set = (w: Window, back: number): void => { w.bits[back >>> 5] |= 1 << (back & 31); };

  /** Move the window up by `by`: bit i becomes bit i + by. */
  function shift(w: Window, by: number): void {
    if (by >= windowSize) { w.bits.fill(0); return; }
    const wordShift = by >>> 5;
    const bitShift = by & 31;
    for (let i = words - 1; i >= 0; i--) {
      const from = i - wordShift;
      let v = from >= 0 ? w.bits[from] << bitShift : 0;
      if (bitShift !== 0 && from - 1 >= 0) v |= w.bits[from - 1] >>> (32 - bitShift);
      w.bits[i] = v >>> 0;
    }
  }

  function accept(mid: unknown): boolean {
    const parsed = parseMid(mid);
    if (!parsed) return true;
    const { sender, seq } = parsed;
    let w = senders.get(sender);
    if (!w) {
      w = { high: seq, bits: new Uint32Array(words) };
      set(w, 0);
      senders.set(sender, w);
      if (senders.size > maxSenders) senders.delete(senders.keys().next().value as string);
      return true;
    }
    senders.delete(sender);
    senders.set(sender, w);
    if (seq > w.high) {
      shift(w, seq - w.high);
      w.high = seq;
      set(w, 0);
      return true;
    }
    const back = w.high - seq;
    // Older than the window: cannot tell; a late copy delivered twice beats a message lost.
    if (back >= windowSize) return true;
    if (bit(w, back)) return false;
    set(w, back);
    return true;
  }

  return {
    accept,
    // `seen`: whether the copy would be dropped.
    seen: (mid) => {
      const parsed = parseMid(mid);
      if (!parsed) return false;
      const w = senders.get(parsed.sender);
      if (!w || parsed.seq > w.high) return false;
      const back = w.high - parsed.seq;
      return back < windowSize && bit(w, back);
    },
    forget(sender) { if (sender === undefined) senders.clear(); else senders.delete(sender); },
    get size() { return senders.size; },
  };
}

export interface TopicDeduperOptions extends DeduperOptions {
  /** How many topics are remembered, least recently heard forgotten first. Default 4096. */
  maxTopics?: number;
}

/**
 * `createDeduper()` per topic: what a client delivers, once per message id
 * on each topic. A sender's `seq` counts its publishes on every topic, so a
 * window per topic holds only that topic's; forgetting a topic (the client
 * left it) forgets nothing of the others, and the topic's replay is then
 * delivered again when the client joins it afresh.
 */
export interface TopicDeduper {
  /** True the first time `mid` is seen on `topic`. True for anything not a message id. */
  accept(topic: string, mid: unknown): boolean;
  /** Whether `mid` was seen on `topic`, without recording it. */
  seen(topic: string, mid: unknown): boolean;
  /** Forget one topic. */
  forget(topic: string): void;
  /** Forget every topic `match` says (a pattern left). */
  forgetWhere(match: (topic: string) => boolean): void;
  /** Forget everything. */
  clear(): void;
  /** How many topics are remembered. */
  readonly size: number;
}

export function createTopicDeduper(options: TopicDeduperOptions = {}): TopicDeduper {
  const maxTopics = Math.max(1, Math.floor(options.maxTopics ?? 4096));
  const topics = new Map<string, Deduper>();
  return {
    accept(topic, mid) {
      if (!parseMid(mid)) return true;
      let d = topics.get(topic);
      if (d) {
        topics.delete(topic);
      } else {
        d = createDeduper(options);
        if (topics.size >= maxTopics) topics.delete(topics.keys().next().value as string);
      }
      topics.set(topic, d);
      return d.accept(mid);
    },
    seen: (topic, mid) => topics.get(topic)?.seen(mid) ?? false,
    forget(topic) { topics.delete(topic); },
    forgetWhere(match) { for (const topic of [...topics.keys()]) if (match(topic)) topics.delete(topic); },
    clear() { topics.clear(); },
    get size() { return topics.size; },
  };
}
