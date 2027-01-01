/**
 * gatecast's own frames (docs/LEADERSHIP.md "The wire", docs/PRESENCE.md,
 * docs/BY-REFERENCE.md): every frame the gateway itself makes for a client
 * — `leader`, `state`, `stateWanted`, `presence`, `byRef` — carries
 * `"$gatecast": true`, last. The gateway removes that field from everything
 * a publisher or a backend sends (topic messages on every path, callback and
 * backend pushes), so only the gateway can set it, and the client reads those
 * frames only when they carry it. ⇄ Rust `gatecast_core::frames`.
 */

/** The field only the gateway sets. ⇄ Rust `gatecast_core::frames::GATECAST_FRAME`. */
export const GATECAST_FRAME = '$gatecast';

/** Whether a frame is gatecast's own: it carries `"$gatecast": true`. */
export function isGatecastFrame(data: Record<string, unknown>): boolean {
  return data[GATECAST_FRAME] === true;
}

/**
 * Whether the greeting says the gateway marks its own frames (`frames: 1` or
 * more). ⇄ TypeScript `FRAMES_MARKED`, Rust `FRAMES_MARKED`.
 */
export function framesMarked(greeting: Record<string, unknown>): boolean {
  return typeof greeting.frames === 'number' && greeting.frames >= 1;
}

/**
 * Whether a `revoked`, `expired` or `signal` frame is the gateway's own: with
 * the field, or from a gateway whose greeting did not say it marks its frames
 * (an older one, which sent them without it). `leader`, `state`,
 * `stateWanted`, `presence` and `byRef` frames need the field whatever the
 * greeting said: only gateways that mark them send them.
 */
export function ownFrame(data: Record<string, unknown>, marked: boolean): boolean {
  return !marked || isGatecastFrame(data);
}
