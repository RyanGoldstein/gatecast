/**
 * Keeping gatecast's own frames its own (docs/LEADERSHIP.md "Only the
 * gateway's frames"): every frame the gateway makes for a client — `leader`,
 * `state`, `stateWanted`, `presence`, `byRef`, `revoked`, `expired`, `signal`
 * — carries `"$gatecast": true`, last, and nothing anyone else sends may carry
 * it. Every topic message, whatever path published it, passes `contentMessage`
 * (in `recordForReplay`), which also drops the publisher's `_ref`; every
 * backend body pushed to a connection passes `contentPush` (in
 * `formatResponseForPush`). The greeting says so (`frames: 1`), and the
 * browser client then reads those frames only with the field.
 * ⇄ Rust `gatecast_core::frames`.
 */
import { GATECAST_FRAME } from './browser/frames.js';
import { MID_FIELD, publishMid } from './browser/mid.js';
import { EXPIRED_MESSAGE } from './messaging-rules.js';

export { GATECAST_FRAME };
export { MID_FIELD, parseMid, publishMid } from './browser/mid.js';

/**
 * The greeting's `frames`: this gateway marks its own frames. A client that
 * is not told so (an older gateway) reads `revoked`, `expired` and `signal`
 * frames without the field, as before. ⇄ Rust `FRAMES_MARKED`.
 */
export const FRAMES_MARKED = 1;

/** The first message on every connection. ⇄ Rust `websocket::connection_details`'s fields. */
export function greetingFrame(connectionId: string, callbackUrl: string | undefined, messageUrl: string): string {
  return JSON.stringify({ connectionId, callbackUrl, messageUrl, frames: FRAMES_MARKED });
}

function without(message: Record<string, unknown>, key: string): Record<string, unknown> {
  if (!Object.prototype.hasOwnProperty.call(message, key)) return message;
  const { [key]: _dropped, ...rest } = message;
  return rest;
}

/** `frame` as gatecast's own: `"$gatecast": true` added last. ⇄ Rust `gatecast_frame`. */
export function gatecastFrame(frame: Record<string, unknown>): string {
  return JSON.stringify({ ...without(frame, GATECAST_FRAME), [GATECAST_FRAME]: true });
}

/** A revoked subscription, as its connection is told. ⇄ Rust `revoked_frame`. */
export function revokedFrame(topic: string): string {
  return gatecastFrame({ topic, action: 'revoked' });
}

/** A credential past its `exp`, as its connection is told. ⇄ Rust `expired_frame`. */
export function expiredFrame(): string {
  return gatecastFrame({ ...EXPIRED_MESSAGE });
}

/**
 * A callback body that is a peer-mesh signal (`action: 'signal'` with a
 * topic), as gatecast's own frame: a directed transport delivers a topic's
 * signals to each member's callback URL, and the gateway has already refused
 * one the connection may not receive. The same cheap test as that refusal
 * (`{` first, `"signal"` spelled out), so a body one skips the other skips
 * too. Anything else: undefined. ⇄ Rust `signal_frame`.
 */
export function signalFrame(text: string): string | undefined {
  if (!text.startsWith('{') || !text.includes('"signal"')) return undefined;
  let parsed: unknown;
  try { parsed = JSON.parse(text); } catch { return undefined; }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return undefined;
  const message = parsed as Record<string, unknown>;
  return message.action === 'signal' && typeof message.topic === 'string' ? gatecastFrame(message) : undefined;
}

/**
 * A published message as subscribers get it: without gatecast's field and
 * without the publisher's `_ref` (the publisher's own, never theirs; the same
 * object when it has neither). ⇄ Rust `content_message`.
 */
export function contentMessage(message: Record<string, unknown>): Record<string, unknown> {
  return without(without(message, GATECAST_FRAME), '_ref');
}

/**
 * A connection's publish, its message id checked (`publishMid`): the `mid`
 * it sent, moved last, when it names `connectionId` itself; else the message
 * without one. Only a client publish passes here: a backend's, a webhook's
 * and another instance's messages keep theirs (the gateway trusts them, as it
 * trusts their `sender` and `id`). ⇄ Rust `stamp_mid`.
 */
export function stampMid(message: Record<string, unknown>, connectionId: string): Record<string, unknown> {
  const mid = publishMid(message[MID_FIELD], connectionId);
  const rest = without(message, MID_FIELD);
  return mid === undefined ? rest : { ...rest, [MID_FIELD]: mid };
}

/**
 * The copy of its own publish an `echo: true` publisher gets: the message as
 * delivered, with its `_ref` last, so the tab that published it knows it
 * (docs/SHARED-CONNECTION.md). ⇄ Rust `echo_copy`.
 */
export function echoCopy(message: Record<string, unknown>, ref: unknown): Record<string, unknown> {
  return typeof ref === 'string' ? { ...message, _ref: ref } : message;
}

/**
 * A JSON body pushed to a connection, without gatecast's field at its top
 * level. Only text that could spell the field (`gatecast`, or any `\u`
 * escape) is parsed; anything else is returned as it is. A body the gateway
 * cannot parse that could spell it is sent the way a non-JSON body is:
 * `{ contentType, data }`, its bytes in base64. ⇄ Rust `content_push`.
 */
export function contentPush(text: string): string {
  if (!text.includes('gatecast') && !text.includes('\\u')) return text;
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    return JSON.stringify({ contentType: 'application/json', data: Buffer.from(text, 'utf8').toString('base64') });
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed) || !Object.prototype.hasOwnProperty.call(parsed, GATECAST_FRAME)) return text;
  return JSON.stringify(without(parsed as Record<string, unknown>, GATECAST_FRAME));
}
