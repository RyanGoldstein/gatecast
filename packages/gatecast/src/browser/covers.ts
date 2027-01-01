/**
 * The `covers` rule (docs/LEADERSHIP.md, "covers: never too new"), on its
 * own: which replay id a leader's state may name as the last message it
 * includes. `collab()` uses it; an app keeping its own state on a topic
 * (`client.leadership()` and `setState`) can too.
 *
 * Feed it every replay id the client has (the messages received on the
 * topic, the ids in its own publishes' acks) and the `covers` of every state
 * it applied; ask it for `covers()` when encoding a state. It names the last
 * id, in arrival order, that arrived at least `lagMs` earlier: by then every
 * message recorded before it has arrived too (a message from another gateway
 * instance can trail one recorded after it by the time the transport between
 * them takes), so the state holds them all. A `covers` that is too old only
 * makes a joiner get a few messages twice; one that is too new would lose
 * messages, so it errs old.
 *
 * @example
 *   const covers = coversTracker();
 *   client.on('topic', 'counter.1', (m) => { if (m.id) covers.seen(m.id); apply(m.data); });
 *   lead.on('state', (s) => { if (s) { load(s.data); covers.applied(s.covers); } });
 *   lead.on('stateWanted', async () => {
 *     const wait = covers.waitMs();
 *     if (wait > 0) await new Promise((r) => setTimeout(r, wait));
 *     await lead.setState(encode(), covers.covers());
 *   });
 *   const ack = await client.publish('counter.1', change);
 *   if (ack?.data?.id) covers.seen(ack.data.id);
 */

export interface CoversTrackerOptions {
  /**
   * How old an id must be before a state may name it: at least the time a
   * message can trail one recorded after it between gateway instances.
   * Default 1000.
   */
  lagMs?: number;
  /** The clock (ms). Default `Date.now`. */
  now?: () => number;
}

/** The most ids kept before the settled ones are dropped. */
const MAX_MARKS = 4096;

export class CoversTracker {
  /** The ids received and not yet settled, in arrival order, with when they arrived (`-Infinity`: settled at once). */
  private _marks: { id: string; at: number }[] = [];
  private _settled = '';
  private readonly _lagMs: number;
  private readonly _now: () => number;

  constructor(options: CoversTrackerOptions = {}) {
    this._lagMs = options.lagMs ?? 1000;
    this._now = options.now ?? (() => Date.now());
  }

  /** A replay id arrived: a message received on the topic, or the id in this client's own publish ack. */
  seen(id: string, at: number = this._now()): void {
    if (typeof id !== 'string' || id === '') return;
    this._marks.push({ id, at });
    // Bounded: a settled id makes everything before it moot.
    if (this._marks.length > MAX_MARKS) this.covers(this._now());
  }

  /** A state was applied: everything up to its `covers` is in the document now. */
  applied(covers: string): void {
    if (typeof covers !== 'string' || covers === '') return;
    this._marks.push({ id: covers, at: -Infinity });
  }

  /** The id a state encoded now may name as `covers`: the last one that arrived at least `lagMs` ago; `''` while none has. */
  covers(at: number = this._now()): string {
    const cutoff = at - this._lagMs;
    for (let i = this._marks.length - 1; i >= 0; i--) {
      if (this._marks[i].at <= cutoff) {
        this._settled = this._marks[i].id;
        this._marks.splice(0, i + 1);
        break;
      }
    }
    return this._settled;
  }

  /**
   * How long to wait before a state is worth setting: when ids arrived but
   * none has settled yet, the ms until the first one does (a state set now
   * would name `''`, and its joiners would wait for the next one); else 0.
   */
  waitMs(at: number = this._now()): number {
    if (this.covers(at) !== '' || this._marks.length === 0) return 0;
    return Math.max(0, this._marks[0].at + this._lagMs - at);
  }

  /** How long until the newest id received settles (a state set then names it); 0 when every id has. */
  settleMs(at: number = this._now()): number {
    this.covers(at);
    if (this._marks.length === 0) return 0;
    return Math.max(0, this._marks[this._marks.length - 1].at + this._lagMs - at);
  }

  /** Forget everything (the topic was left). */
  reset(): void {
    this._marks = [];
    this._settled = '';
  }
}

/** A `CoversTracker`. */
export function coversTracker(options?: CoversTrackerOptions): CoversTracker {
  return new CoversTracker(options);
}
