/**
 * The WebSocket subprotocols gatecast speaks (`docs/TYPED-STREAMS.md`). A
 * socket's protocol is fixed when it opens — what the client offers and the
 * route serves — and never guessed from its frames: a socket offering none of
 * the route's protocols is refused at the handshake. Shared by the server and
 * the browser client, so the two cannot drift. ⇄ Rust
 * `gatecast_core::messaging::GATECAST_JSON`.
 */

/** gatecast messaging: JSON envelopes in text frames. */
export const GATECAST_JSON = 'gatecast.json.v1';

/** The subprotocols in a `Sec-WebSocket-Protocol` header, in order. */
export function offeredProtocols(header: string | readonly string[] | undefined): string[] {
  const values = header === undefined ? [] : Array.isArray(header) ? header : [header as string];
  return values.flatMap((v) => v.split(',')).map((p) => p.trim()).filter((p) => p.length > 0);
}
