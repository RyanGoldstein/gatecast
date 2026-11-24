import type { IncomingMessage } from 'node:http';
import type { ConnectionMetadata, RequestKind, SurfaceName } from './types.js';

/**
 * Describe the socket a request arrived on, for auth plugins that decide by
 * provenance rather than by credential.
 *
 * Everything here comes from the socket, never from a header. `X-Forwarded-For`
 * is attacker-controlled on any request that reaches the proxy directly, so a
 * plugin trusting it would let anyone claim to be internal; a plugin that wants
 * the forwarded chain can still read `req.headers` itself and decide how much to
 * believe it.
 */
export function connectionMetadata(
  req: IncomingMessage,
  surface: SurfaceName,
  kind: RequestKind,
  trusted = false,
): ConnectionMetadata {
  const socket = req.socket;
  return {
    remoteAddress: socket?.remoteAddress,
    remotePort: socket?.remotePort,
    localAddress: socket?.localAddress,
    localPort: socket?.localPort,
    encrypted: Boolean(socket && 'encrypted' in socket && socket.encrypted),
    surface,
    trusted,
    kind,
  };
}

/** Placeholder metadata for lifecycle calls that belong to no request. */
export const LIFECYCLE_CONNECTION: ConnectionMetadata = {
  encrypted: false,
  surface: 'main',
  trusted: false,
  kind: 'http',
};
