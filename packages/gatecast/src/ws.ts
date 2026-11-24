import { IncomingMessage } from 'node:http';
import { Duplex } from 'node:stream';
import { WebSocketServer, WebSocket } from 'ws';
import { Context, ConnectionInfo } from './hooks.js';
import type { ClientMessageContext } from './hooks.js';
import { HttpHeaders } from './http.js';
import { ResolvedRoute } from './proxy.js';
import { createConnection, removeConnection, buildCallbackUrl, buildMessageUrl, scheduleDisconnect } from './connections.js';
import type { ControlUrlOptions } from './connections.js';
import { addSubscription, removeSubscription } from './topics.js';
import { handleClientMessage } from './message-handler.js';
import {
  parseRpcEnvelope, encodeRpcBody, rpcErrorFrame,
  reserveSlot, releaseSlot, type RpcLimits,
} from './rpc.js';
import { tryHandlePubSub } from './pubsub-handler.js';
import type { PubSubServerHooks, PubSubCaller } from './pubsub-handler.js';
import { connectionMetadata } from './auth/connection.js';
import { selectSubprotocol } from './auth/token-sources.js';
import { ProxyConfig } from './config.js';
import type { BackendEntry } from './config.js';
import { logPrefix } from './log.js';
import { debug } from './debug.js';
import { getInstruments, getTracer, extractTraceContext, recordBytes } from './telemetry.js';
import { context as otelContext } from '@opentelemetry/api';

/**
 * `handleProtocols` decides which subprotocol the handshake confirms.
 *
 * This matters for authentication, not just protocol negotiation: a browser has
 * no way to set an `Authorization` header on `new WebSocket(...)`, so the token
 * travels as a subprotocol entry — and a browser that offers subprotocols and
 * receives none back **closes the connection immediately**. Echoing the
 * credential entry is what makes that transport usable at all.
 */
const wss = new WebSocketServer({
  noServer: true,
  handleProtocols: (protocols) => selectSubprotocol(protocols),
});

/**
 * Handle the HTTP upgrade event for WebSocket connections.
 * Called after route matching and authorization have succeeded.
 */
export function handleUpgrade(
  req: IncomingMessage,
  socket: Duplex,
  head: Buffer,
  route: ResolvedRoute,
  reqCtx: Context,
  config: ProxyConfig,
  backends: Map<string, URL>,
  pubsubHooks: PubSubServerHooks = {},
  controlUrls?: { callback?: ControlUrlOptions; message?: ControlUrlOptions },
  rpcLimits: RpcLimits = { maxInFlight: 32, timeoutMs: 30_000 },
): void {
  // Captured before the upgrade completes — the frame handlers below need the
  // provenance of the original HTTP request, not of anything sent later.
  const origin = connectionMetadata(req, 'main', 'ws');
  wss.handleUpgrade(req, socket, head, (ws: WebSocket) => {
    const push = (data: string) => {
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(data);
      }
    };

    const entry = createConnection(route, reqCtx, push, 'ws');
    const callbackUrl = buildCallbackUrl(req.headers, entry.connectionId, controlUrls?.callback);
    const messageUrl = buildMessageUrl(req.headers, entry.connectionId, controlUrls?.message);
    entry.callbackUrl = callbackUrl;

    // Start a long-lived span for the WS connection
    const wsSpan = getTracer().startSpan('proxy.ws.connection');
    wsSpan.setAttribute('connection.id', entry.connectionId);
    wsSpan.setAttribute('connection.type', 'ws');
    debug('[ws] established connectionId=%s', entry.connectionId);

    // Send the connectionId, callbackUrl, and messageUrl as the first message
    push(JSON.stringify({ connectionId: entry.connectionId, callbackUrl, messageUrl }));

    // Fire-and-forget onConnected
    const info: ConnectionInfo = {
      connectionId: entry.connectionId,
      callbackUrl,
      subscribe: (pattern) => addSubscription(entry.connectionId, pattern),
      unsubscribe: (pattern) => removeSubscription(entry.connectionId, pattern),
      principal: entry.principal,
    };
    if (route.onConnected) {
      Promise.resolve(route.onConnected(info, reqCtx)).catch((err) => {
        console.error(`${logPrefix()}: onConnected error (ignored):`, err);
      });
    }

    ws.on('message', async (rawMessage: Buffer | ArrayBuffer | Buffer[]) => {
      const messageBuffer = Buffer.isBuffer(rawMessage)
        ? rawMessage
        : Buffer.from(rawMessage as ArrayBuffer);

      getInstruments().messagesReceived.add(1, { transport: 'ws' });
      // Counting messages says how often; this says how much. A throughput
      // regression usually shows up here first, as bigger messages at the same
      // rate rather than more of them.
      recordBytes('in', 'ws', messageBuffer.length);
      debug('[ws] message received connectionId=%s bytes=%d', entry.connectionId, messageBuffer.length);

      // Declared outside the try so the catch can correlate a failure, and the
      // finally can release a slot it may never have reserved.
      let ref: string | undefined;
      let reserved = false;
      let rpcStarted = 0;

      try {
        // Call onMessage if defined
        let processedBody = messageBuffer;
        let processedHeaders: HttpHeaders = { 'content-type': 'application/json' };
        let overrides: { backend?: string | BackendEntry; path?: string; method?: string } | undefined;
        if (route.onMessage) {
          const msgCtx: ClientMessageContext = {
            id: entry.connectionId,
            body: messageBuffer,
            headers: processedHeaders,
          };
          const msgResult = await route.onMessage(msgCtx);
          if (msgResult) {
            if (msgResult.body !== undefined) processedBody = msgResult.body;
            if (msgResult.headers !== undefined) processedHeaders = msgResult.headers;
            if (msgResult.backend !== undefined || msgResult.path !== undefined || msgResult.method !== undefined) {
              overrides = { backend: msgResult.backend, path: msgResult.path, method: msgResult.method };
            }
            // connectionId remap is ignored for WebSocket (connection is already known)
          }
        }

        // Try pub-sub interception first. The caller is the connection itself:
        // a WebSocket frame cannot claim to come from a different connection the
        // way a POST to the message endpoint can, so its principal is the one
        // established when this socket was authorized.
        const caller: PubSubCaller = { origin, principal: entry.principal };
        const pubsubResult = await tryHandlePubSub(
          entry.route, entry.connectionId, processedBody, pubsubHooks, caller,
        );
        if (pubsubResult) {
          push(JSON.stringify(pubsubResult));
          return;
        }

        // Request/response: a `_ref` + `request` envelope. Checked AFTER pub-sub,
        // which also uses `_ref`, so the narrower test never shadows it.
        const envelope = parseRpcEnvelope(processedBody);
        if (!envelope) {
          await handleClientMessage(entry, processedBody, processedHeaders, config, backends, overrides);
          return;
        }

        ref = envelope._ref;
        // Captured as a const: `ref` is a `let` shared with the catch/finally
        // blocks, so TypeScript cannot narrow it inside the closure below.
        const rpcRef = envelope._ref;

        // Bound the connection before doing any work. Without this a client can
        // open one socket and queue unbounded requests against the backend.
        if (!reserveSlot(entry, rpcLimits)) {
          // Counted separately from errors: the proxy deliberately said no, and
          // a rising rejection rate means the cap needs revisiting rather than
          // that something is broken.
          getInstruments().rpcRejected.add(1, { limit: rpcLimits.maxInFlight });
          push(rpcErrorFrame(
            ref, 429,
            `too many requests in flight on this connection (limit ${rpcLimits.maxInFlight})`,
          ));
          return;
        }
        reserved = true;
        rpcStarted = performance.now();
        getInstruments().rpcInFlight.add(1);

        const { request } = envelope;

        // Continue the caller's trace rather than starting a new one.
        //
        // A WebSocket carries no per-message headers, so an inbound
        // `traceparent` can only arrive inside the envelope. Without extracting
        // it here the backend call becomes the ROOT of a fresh trace, and a
        // browser span and the backend span it caused end up in two unrelated
        // traces — which is exactly the case distributed tracing exists for.
        const parentCtx = extractTraceContext(
          (request.headers ?? {}) as Record<string, string | string[] | undefined>,
        );

        await otelContext.with(parentCtx, () =>
          handleClientMessage(
            entry,
            encodeRpcBody(request.body),
            {
              ...processedHeaders,
              ...(request.headers ?? {}),
              // The verified principal is set in handleClientMessage, which
              // strips any the client wrote first.
            },
            config,
            backends,
            {
              backend: request.backend ?? overrides?.backend,
              path: request.path ?? overrides?.path,
              method: request.method ?? overrides?.method,
            },
            { ref: rpcRef, timeoutMs: rpcLimits.timeoutMs },
          ),
        );
        getInstruments().rpcRequests.add(1, { outcome: 'ok' });
      } catch (err) {
        getInstruments().errors.add(1, { source: 'ws' });
        console.error(`${logPrefix()}: WS message handling error:`, err);
        const status = (err as { statusCode?: number }).statusCode ?? 502;
        const message = err instanceof Error ? err.message : 'Internal proxy error';
        if (ref) {
          // A timeout is its own outcome: it means the backend never answered,
          // which is a different operational problem from a backend that did.
          getInstruments().rpcRequests.add(1, {
            outcome: status === 504 ? 'timeout' : 'error',
            status,
          });
        }
        // An RPC caller gets a correlated failure; anything else keeps the
        // untagged shape it has always had.
        push(ref ? rpcErrorFrame(ref, status, message) : JSON.stringify({ error: 'Internal proxy error' }));
      } finally {
        if (reserved) {
          releaseSlot(entry);
          getInstruments().rpcInFlight.add(-1);
          getInstruments().rpcDuration.record(performance.now() - rpcStarted);
        }
      }
    });

    ws.on('close', () => {
      debug('[ws] closed connectionId=%s', entry.connectionId);
      wsSpan.end();
      removeConnection(entry.connectionId);
      scheduleDisconnect(entry);
    });
  });
}

/**
 * Reject a WebSocket upgrade request with a 403 response.
 */
/** Status lines for the codes an upgrade can be refused with. */
const REJECT_REASONS: Record<number, string> = {
  403: 'Forbidden',
  404: 'Not Found',
  410: 'Gone',
  503: 'Service Unavailable',
};

/**
 * Refuse a WebSocket upgrade.
 *
 * Defaults to 403 (unauthorized). A disabled path passes 404 instead, so a path
 * that is switched off looks absent rather than advertising that it exists and is
 * being withheld.
 */
export function rejectUpgrade(socket: Duplex, status = 403): void {
  const reason = REJECT_REASONS[status] ?? 'Forbidden';
  socket.write(
    `HTTP/1.1 ${status} ${reason}\r\n` +
      'Content-Type: application/json\r\n' +
      'Connection: close\r\n' +
      '\r\n' +
      JSON.stringify({ error: reason }),
  );
  socket.destroy();
}
