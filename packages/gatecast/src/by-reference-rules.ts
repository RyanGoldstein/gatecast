/**
 * Large messages fetched by GET (docs/BY-REFERENCE.md): the pure rules. A
 * frame for one connection larger than its route's
 * `messaging.byReference.minBytes` is kept by the server, and the connection
 * gets `{ byRef: { url, bytes, contentType } }` in its place; the client GETs
 * the URL (the connection's message URL with `?ref=`) once, within `ttlMs`.
 *
 * Nothing here does I/O; `by-reference.ts` runs it. Held to
 * `test/fixtures/by-reference.json`, which the Rust twin
 * (`gatecast_core::by_reference`) reads too.
 */
import { gatecastFrame } from './frames.js';

/** How long a kept frame waits for its GET when not given: 30 s. ⇄ Rust `DEFAULT_TTL_MS`. */
export const BY_REFERENCE_DEFAULT_TTL_MS = 30_000;

/** The most bytes kept for one connection when not given: 16 MiB. ⇄ Rust `DEFAULT_MAX_HELD_BYTES`. */
export const BY_REFERENCE_DEFAULT_MAX_HELD_BYTES = 16 * 1024 * 1024;

/** What a kept frame is served as. */
export const BY_REFERENCE_CONTENT_TYPE = 'application/json';

/** `messaging.byReference` on a route. */
export interface ByReferenceOption {
  /** Frames larger than this many bytes go by reference. */
  minBytes: number;
  /** How long a kept frame waits for its GET. Default 30 000 ms. */
  ttlMs?: number;
  /** The most bytes kept for one connection; past it the oldest kept frames are dropped. Default 16 MiB. */
  maxHeldBytes?: number;
}

/** `messaging` on a route: `true`, or an object that turns it on with options. */
export interface MessagingOption {
  byReference?: ByReferenceOption;
}

/** `messaging.byReference`, checked. ⇄ Rust `ByReferenceRule`. */
export interface ByReferenceRule {
  minBytes: number;
  ttlMs: number;
  maxHeldBytes: number;
}

/**
 * Whether a route's `messaging` turns messaging on: `true`, or an options
 * object. Anything else — `"true"`, `1`, absent — is off (default-deny).
 * ⇄ Rust `messaging_enabled`.
 */
export function messagingEnabled(value: unknown): boolean {
  return value === true || (typeof value === 'object' && value !== null && !Array.isArray(value));
}

function positiveInteger(value: unknown, what: string): number {
  if (typeof value !== 'number' || !Number.isInteger(value) || value < 1 || value > Number.MAX_SAFE_INTEGER) {
    throw new Error(`${what} must be a positive whole number`);
  }
  return value;
}

/**
 * A route's `messaging`, checked: its `byReference` rule, or undefined when
 * it has none. Throws on a malformed option. ⇄ Rust `by_reference_rule`.
 */
export function byReferenceRule(messaging: unknown): ByReferenceRule | undefined {
  if (!messagingEnabled(messaging) || messaging === true) return undefined;
  const object = messaging as Record<string, unknown>;
  for (const key of Object.keys(object)) {
    if (key !== 'byReference') throw new Error(`messaging: unknown field ${JSON.stringify(key)}`);
  }
  const option = object.byReference;
  if (option === undefined) return undefined;
  if (typeof option !== 'object' || option === null || Array.isArray(option)) throw new Error('messaging.byReference must be an object');
  const fields = option as Record<string, unknown>;
  for (const key of Object.keys(fields)) {
    if (!['minBytes', 'ttlMs', 'maxHeldBytes'].includes(key)) throw new Error(`messaging.byReference: unknown field ${JSON.stringify(key)}`);
  }
  if (fields.minBytes === undefined) throw new Error('messaging.byReference.minBytes is required');
  return {
    minBytes: positiveInteger(fields.minBytes, 'messaging.byReference.minBytes'),
    ttlMs: fields.ttlMs === undefined ? BY_REFERENCE_DEFAULT_TTL_MS : positiveInteger(fields.ttlMs, 'messaging.byReference.ttlMs'),
    maxHeldBytes: fields.maxHeldBytes === undefined ? BY_REFERENCE_DEFAULT_MAX_HELD_BYTES : positiveInteger(fields.maxHeldBytes, 'messaging.byReference.maxHeldBytes'),
  };
}

/** Does a frame of `bytes` (UTF-8) go by reference? Larger than `minBytes`. ⇄ Rust `by_ref_wanted`. */
export function byRefWanted(bytes: number, rule: ByReferenceRule | undefined): boolean {
  return rule !== undefined && bytes > rule.minBytes;
}

/** The URL a kept frame is fetched at: the connection's message URL, `?ref=`. ⇄ Rust `by_ref_url`. */
export function byRefUrl(messageUrl: string, refId: string): string {
  return `${messageUrl}?ref=${refId}`;
}

/** The frame sent in a kept frame's place, naming the kept frame's topic when it has one. ⇄ Rust `by_ref_frame`. */
export function byRefFrame(url: string, bytes: number, topic?: string): string {
  return gatecastFrame({ byRef: { url, bytes, contentType: BY_REFERENCE_CONTENT_TYPE, ...(topic === undefined ? {} : { topic }) } });
}

/**
 * The topic a kept frame is about — its top-level string `topic` — for the
 * `byRef` frame in its place, so a client whose GET fails knows which topic
 * has a hole; undefined for any other frame. ⇄ Rust `frame_topic`.
 */
export function frameTopic(frame: string): string | undefined {
  try {
    const value = JSON.parse(frame) as unknown;
    if (!value || typeof value !== 'object' || Array.isArray(value)) return undefined;
    const topic = (value as { topic?: unknown }).topic;
    return typeof topic === 'string' ? topic : undefined;
  } catch {
    return undefined;
  }
}

/** A ref id as the server makes them: 22 base64url characters (128 random bits). */
const REF_ID = /^[A-Za-z0-9_-]{22}$/;

/**
 * The ref id a message URL's query names (`ref=`), or undefined when it names
 * none or not one the server could have made. ⇄ Rust `ref_query`.
 */
export function refQuery(query: string): string | undefined {
  for (const pair of query.replace(/^\?/, '').split('&')) {
    const eq = pair.indexOf('=');
    if (eq < 0 || pair.slice(0, eq) !== 'ref') continue;
    const value = pair.slice(eq + 1);
    return REF_ID.test(value) ? value : undefined;
  }
  return undefined;
}

/** A kept frame. */
interface Kept {
  id: string;
  body: string;
  bytes: number;
  /** Gone at this time (ms): valid while `now < expires`. */
  expires: number;
}

/**
 * One connection's kept frames: single use, gone after `ttlMs`, and at most
 * `maxHeldBytes` in all — past it the oldest are dropped (a frame larger than
 * the whole budget is kept alone). ⇄ Rust `RefStore`.
 */
export class RefStore {
  private readonly kept: Kept[] = [];
  private held = 0;

  constructor(private readonly maxHeldBytes: number, private readonly ttlMs: number) {}

  /** Keep `body` as `id`; the ids dropped to make room (or expired). */
  put(id: string, body: string, bytes: number, now: number): string[] {
    const dropped = this.expire(now);
    this.kept.push({ id, body, bytes, expires: now + this.ttlMs });
    this.held += bytes;
    while (this.held > this.maxHeldBytes && this.kept.length > 1) {
      const oldest = this.kept.shift()!;
      this.held -= oldest.bytes;
      dropped.push(oldest.id);
    }
    return dropped;
  }

  /** The frame kept as `id`, once: undefined when unknown, already taken, or expired. */
  take(id: string, now: number): string | undefined {
    const index = this.kept.findIndex((k) => k.id === id);
    if (index < 0) return undefined;
    const [kept] = this.kept.splice(index, 1);
    this.held -= kept.bytes;
    return now < kept.expires ? kept.body : undefined;
  }

  /** Drop what has expired; the ids dropped. */
  expire(now: number): string[] {
    const dropped: string[] = [];
    for (let i = 0; i < this.kept.length;) {
      if (now >= this.kept[i].expires) {
        this.held -= this.kept[i].bytes;
        dropped.push(this.kept[i].id);
        this.kept.splice(i, 1);
      } else {
        i += 1;
      }
    }
    return dropped;
  }

  /** The bytes kept now. */
  get heldBytes(): number {
    return this.held;
  }

  /** How many frames are kept now. */
  get size(): number {
    return this.kept.length;
  }

  /** When the next kept frame expires, if any. */
  get nextExpiry(): number | undefined {
    let next: number | undefined;
    for (const k of this.kept) if (next === undefined || k.expires < next) next = k.expires;
    return next;
  }
}
