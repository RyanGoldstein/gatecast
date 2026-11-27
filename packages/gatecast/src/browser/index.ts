/**
 * `gatecast/client` — the browser client as a module: real-time messaging
 * (subscribe, publish, request/response, peer mesh) over WebSocket or SSE, one
 * connection shared across tabs. Import it from an app's own bundle; it has no
 * side effects, so a server render may import it too (connect only in the
 * browser). The same code is what a gateway serves at `/_proxy/client`.
 *
 * @example
 *   import { MessageClient } from 'gatecast/client';
 *   const client = MessageClient.init({ baseUrl: 'https://gateway.example.com' });
 *   client.subscribe('doc.42');
 *   client.onTopicMessage('doc.42', (message) => render(message.data));
 */
export * from './client';
