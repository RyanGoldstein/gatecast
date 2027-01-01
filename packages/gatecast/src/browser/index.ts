/**
 * `gatecast/client` — the browser tools as a module: real-time messaging
 * (subscribe, publish, request/response, peer mesh) over WebSocket or SSE, one
 * connection shared across tabs; the session token (`createSession`); and
 * `diagnose`. Import them from an app's own bundle; nothing here has side
 * effects, so a server render may import it too (connect only in the
 * browser). The same code is what a gateway serves at `/_/client.js`, as
 * `window.gatecast`.
 *
 * @example
 *   import { MessageClient, createSession } from 'gatecast/client';
 *   const session = createSession({ hosts: ['https://gateway.example.com'] });
 *   const client = MessageClient.init({ baseUrl: 'https://gateway.example.com', session });
 *   client.subscribe('doc.42');
 *   client.onTopicMessage('doc.42', (message) => render(message.data));
 */
export * from './client';
import { setYjsLoader } from './yjs-loader';
// `client.collab(topic)` with no adapter: `gatecast/yjs` (the yjs dependency),
// imported the first time it is needed — the app's bundler splits it out of
// its main chunk, and resolves the one yjs in node_modules.
setYjsLoader(() => import('gatecast/yjs'));
// One connection per browser, as an SDK (docs/SHARED-CONNECTION.md). Importing
// it makes `MessageClient.init` share the connection; `shared: false` opts out.
export * from './shared';
export { createSession, SessionError } from './session';
export type { Session, SessionOptions, SessionState, SessionStatus, SessionHostState, SessionEvent } from './session';
export { diagnose } from './diagnose';
export type { DiagnoseOptions, DiagnoseReport, DiagnoseCheck } from './diagnose';
export { retryAfterMs } from './retry-after';
// HTTP calls over the socket (docs/WEB-APPS.md, "Fetch over the socket").
export { createFetch, interceptFetch } from './fetch';
export type { GatecastFetchOptions, FetchMatch, RequestCarrier } from './fetch';
// WebSocket protocols and the binary frame codec (docs/TYPED-STREAMS.md).
export { GATECAST_JSON, GATECAST_BINARY, encodeBinaryFrame, decodeBinaryFrame } from './protocols';
export { GATECAST_FRAME, isGatecastFrame, framesMarked, ownFrame } from './frames';
export type { BinaryMetadata } from './protocols';
