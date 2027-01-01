/**
 * Message ids (`mid`): every client publish carries `mid: "<connectionId>.<seq>"`
 * — the publishing connection's id and a number that only grows on that
 * connection — so a message that reaches a client twice (directly from a
 * peer and from the gateway, or from a sibling tab and from the gateway) is
 * delivered once (`dedupe.ts`). The gateway keeps a publish's `mid` only when
 * its connection id is the publisher's own (`publishMid`, on the server), so
 * no client can send as another connection. ⇄ Rust `gatecast_core::frames::{parse_mid, publish_mid}`,
 * held to `test/fixtures/frames.json` (`mids`).
 */

/** The field. */
export const MID_FIELD = 'mid';

/** `seq`: a positive decimal integer, no leading zero, at most 16 digits (a safe integer). */
const SEQ = /^[1-9][0-9]{0,15}$/;

/** A message id: `<connectionId>.<seq>`. */
export function formatMid(connectionId: string, seq: number): string {
  return `${connectionId}.${seq}`;
}

/**
 * A message id's parts, or undefined when `mid` is not one: a string whose
 * part after the LAST `.` is a sequence number (1 … 2^53 − 1, no leading
 * zero) and whose part before it is a non-empty connection id.
 */
export function parseMid(mid: unknown): { sender: string; seq: number } | undefined {
  if (typeof mid !== 'string') return undefined;
  const dot = mid.lastIndexOf('.');
  if (dot <= 0) return undefined;
  const digits = mid.slice(dot + 1);
  if (!SEQ.test(digits)) return undefined;
  const seq = Number(digits);
  if (!Number.isSafeInteger(seq)) return undefined;
  return { sender: mid.slice(0, dot), seq };
}

/**
 * The `mid` a publish from `connectionId` keeps: the one it sent when that
 * names `connectionId` itself, else none (dropped, the publish still goes).
 * ⇄ Rust `gatecast_core::frames::publish_mid`.
 */
export function publishMid(mid: unknown, connectionId: string): string | undefined {
  return parseMid(mid)?.sender === connectionId ? (mid as string) : undefined;
}
