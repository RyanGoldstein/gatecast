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
import { messagingPipelines } from './messaging-pipeline.js';
import { GATECAST_BINARY, GATECAST_JSON, binaryToMessage, decodeBinaryFrame, messageToBinary, offeredProtocols } from './browser/protocols.js';
import { GRAPHQL_WS_SUBPROTOCOL, GraphqlWsSession, type GraphqlWsAction } from './graphql/ws-session.js';
import type { GraphqlGuardPolicy } from './graphql/guard.js';
import { ProxyConfig } from './config.js';
import type { BackendEntry } from './config.js';
import { logPrefix, logError } from './log.js';
import { debug } from './debug.js';
import { GATECAST_FRAME, greetingFrame } from './frames.js';
import { connectionLimits, limitedAction } from './limits.js';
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
const servers = new Map<number, WebSocketServer>();

/**
 * The server for one message-size cap (`websocket.maxMessageBytes`): `ws`
 * takes it at construction. Past it the connection closes with 1009, as
 * Rust's does. ⚠ `ws` caps messages only; Rust also caps a single frame
 * (1 MiB), which `ws` cannot.
 */
function serverFor(maxMessageBytes: number): WebSocketServer {
  let server = servers.get(maxMessageBytes);
  if (!server) {
    server = new WebSocketServer({
      noServer: true,
      maxPayload: maxMessageBytes,
      // The protocol agreed before the handshake (`handleUpgrade`): the typed
      // one, never the credential entry (already read by admission).
      handleProtocols: (_protocols, req) => agreedProtocols.get(req) ?? false,
    });
    servers.set(maxMessageBytes, server);
  }
  return server;
}

/** `websocket.maxMessageBytes`' default. ⇄ Rust `WsLimits::default().max_message`. */
export const DEFAULT_WS_MAX_MESSAGE_BYTES = 8 * 1024 * 1024;

/** Whether a frame is one JSON object (what `gatecast.json.v1` frames are). */
function isJsonObject(frame: Buffer): boolean {
  try {
    const value: unknown = JSON.parse(frame.toString('utf8'));
    return value !== null && typeof value === 'object' && !Array.isArray(value);
  } catch {
    return false;
  }
}

/** The subprotocol each accepted upgrade speaks, decided before the handshake. */
const agreedProtocols = new WeakMap<IncomingMessage, string>();

/** A route's messaging protocols (its `protocols` option, `['json']` by default), by name. */
function messagingProtocols(route: { protocols?: readonly string[] }): string[] {
  const kinds = route.protocols ?? ['json'];
  return [...(kinds.includes('json') ? [GATECAST_JSON] : []), ...(kinds.includes('binary') ? [GATECAST_BINARY] : [])];
}

/**
 * The protocol a socket speaks: what the client offers and the route serves —
 * `graphql-transport-ws` on a route with a `graphql` option, else gatecast
 * messaging (`gatecast.binary.v1` or `gatecast.json.v1`, as the route's
 * `protocols` allow). Undefined: refused, there is no default.
 * ⇄ Rust `gatecast_core::messaging::agreed_protocol`.
 */
export function agreedProtocol(offered: readonly string[], route: { graphqlGuard?: unknown; protocols?: readonly string[] }): string | undefined {
  if (route.graphqlGuard && offered.includes(GRAPHQL_WS_SUBPROTOCOL)) return GRAPHQL_WS_SUBPROTOCOL;
  return messagingProtocols(route).find((p) => offered.includes(p));
}

/** What a route's sockets may offer, for the refusal. */
function servedProtocols(route: { graphqlGuard?: unknown; protocols?: readonly string[] }): string[] {
  return [...messagingProtocols(route), ...(route.graphqlGuard ? [GRAPHQL_WS_SUBPROTOCOL] : [])];
}

/** How long a GraphQL client has to send `connection_init`. */
const GRAPHQL_INIT_TIMEOUT_MS = 3_000;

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
  // Explicit protocols only (docs/TYPED-STREAMS.md): no offer the route
  // serves, no socket.
  const agreed = agreedProtocol(offeredProtocols(req.headers['sec-websocket-protocol']), route);
  if (agreed === undefined) {
    debug('[ws] refused: no WebSocket subprotocol this route serves was offered');
    rejectUpgrade(socket, 400, undefined, { error: 'Offer a WebSocket subprotocol this route serves', protocols: servedProtocols(route) });
    return;
  }
  agreedProtocols.set(req, agreed);
  serverFor(config.wsMaxMessageBytes ?? DEFAULT_WS_MAX_MESSAGE_BYTES).handleUpgrade(req, socket, head, (ws: WebSocket) => {
    // ⚠ A client breaking the protocol (a reserved opcode, an unmasked frame,
    // a message over the cap) makes `ws` emit `error`, then close the
    // connection itself (1002, 1009…). Unlistened, that `error` was an
    // uncaught exception: one six-byte frame stopped the process.
    ws.on('error', (err: Error & { code?: string }) => debug('[ws] protocol error, closing: %s', err.code ?? err.message));
    if (ws.protocol === GRAPHQL_WS_SUBPROTOCOL && route.graphqlGuard) {
      serveGraphqlWs(ws, route, route.graphqlGuard, reqCtx, pubsubHooks, { origin }, {
        config, backends, rpcLimits,
        // Where a query or mutation goes: the guard's path, or this socket's own.
        path: route.graphqlGuard.path ?? (req.url ?? '/').split('?')[0],
      });
      return;
    }
    // `gatecast.binary.v1`: every frame the gateway sends becomes a binary
    // frame (header, then any payload); the messages themselves are as for
    // JSON sockets — a payload travels as `dataBase64` inside the gateway.
    const binary = ws.protocol === GATECAST_BINARY;
    const push = (data: string) => {
      if (ws.readyState !== WebSocket.OPEN) return;
      if (!binary) {
        ws.send(data);
        return;
      }
      let message: unknown;
      try { message = JSON.parse(data); } catch { message = { data }; }
      ws.send(messageToBinary(message !== null && typeof message === 'object' && !Array.isArray(message) ? message as Record<string, unknown> : { data: message }), { binary: true });
    };

    const entry = createConnection(route, reqCtx, push, 'ws', connectionLimits(req, route, config));
    const callbackUrl = buildCallbackUrl(req.headers, entry.connectionId, controlUrls?.callback);
    const messageUrl = buildMessageUrl(req.headers, entry.connectionId, controlUrls?.message);
    entry.callbackUrl = callbackUrl;
    // Large frames by reference (docs/BY-REFERENCE.md): every frame after the
    // greeting, the replies to this socket's own frames too.
    // The `connect` phase of the route's messaging modules (`byReference`).
    const egress = messagingPipelines.for(route).connect(entry, push, messageUrl);
    if (egress !== push) entry.push = egress;
    const send = (data: string): void => entry.push(data);

    // Start a long-lived span for the WS connection
    const wsSpan = getTracer().startSpan('proxy.ws.connection');
    wsSpan.setAttribute('connection.id', entry.connectionId);
    wsSpan.setAttribute('connection.type', 'ws');
    debug('[ws] established connectionId=%s', entry.connectionId);

    // Send the connectionId, callbackUrl, and messageUrl as the first message
    push(greetingFrame(entry.connectionId, callbackUrl, messageUrl));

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
        logError(`${logPrefix()}: onConnected error (ignored):`, err);
      });
    }

    ws.on('message', async (rawMessage: Buffer | ArrayBuffer | Buffer[], isBinary: boolean) => {
      const messageBuffer = Buffer.isBuffer(rawMessage)
        ? rawMessage
        : Buffer.from(rawMessage as ArrayBuffer);

      // The protocol decides what a frame is — never its contents.
      // `gatecast.json.v1`: JSON objects in text frames. `gatecast.binary.v1`:
      // binary frames, a JSON header then the payload, made into the same
      // message (a payload as `dataBase64`, an RPC body as `bodyBase64`); one
      // with neither `topic` nor `_ref` goes to the backend as raw bytes.
      // ⇄ Rust `websocket::run`.
      let inbound = messageBuffer;
      let bareBytes: { body: Buffer; contentType: string } | undefined;
      if (binary) {
        if (!isBinary) {
          ws.close(1003, 'gatecast.binary.v1 carries binary frames');
          return;
        }
        const decoded = decodeBinaryFrame(messageBuffer);
        if ('error' in decoded) {
          ws.close(4400, `Invalid message: ${decoded.error}`);
          return;
        }
        const { header, payload } = decoded;
        try {
          if (typeof header._ref === 'string' && header.request && typeof header.request === 'object' && !Array.isArray(header.request)) {
            const request = { ...(header.request as Record<string, unknown>) };
            if (payload.length > 0) {
              request.bodyBase64 = Buffer.from(payload).toString('base64');
              request.headers = { ...(request.headers as Record<string, string> | undefined), 'content-type': typeof header.contentType === 'string' ? header.contentType : 'application/octet-stream' };
            }
            inbound = Buffer.from(JSON.stringify({ ...header, request }));
          } else if (typeof header.topic === 'string') {
            inbound = Buffer.from(JSON.stringify(binaryToMessage(header, payload)));
          } else {
            binaryToMessage(header, payload); // the metadata is checked all the same
            bareBytes = { body: Buffer.from(payload), contentType: typeof header.contentType === 'string' ? header.contentType : 'application/octet-stream' };
          }
        } catch (err) {
          ws.close(4400, `Invalid message: ${err instanceof Error ? err.message : 'malformed'}`.slice(0, 123));
          return;
        }
      } else {
        if (isBinary) {
          ws.close(1003, 'gatecast.json.v1 carries text frames');
          return;
        }
        if (!isJsonObject(messageBuffer)) {
          ws.close(4400, 'Invalid message: not a JSON object');
          return;
        }
      }

      getInstruments().messagesReceived.add(1, { transport: 'ws' });
      // Counting messages says how often; this says how much. A throughput
      // regression usually shows up here first, as bigger messages at the same
      // rate rather than more of them.
      recordBytes('in', 'ws', messageBuffer.length);
      debug('[ws] message received connectionId=%s bytes=%d', entry.connectionId, messageBuffer.length);

      // `limits.rate` on messages: every client frame counts, before anything
      // acts on it. ⇄ Rust `handle_frame`.
      const messageLimited = await limitedAction(entry, 'messages', '', undefined);
      if (messageLimited) {
        send(JSON.stringify(messageLimited));
        return;
      }

      // Declared outside the try so the catch can correlate a failure, and the
      // finally can release a slot it may never have reserved.
      let ref: string | undefined;
      let reserved = false;
      let rpcStarted = 0;

      try {
        // Call onMessage if defined
        let processedBody = bareBytes?.body ?? inbound;
        let processedHeaders: HttpHeaders = { 'content-type': bareBytes?.contentType ?? 'application/json' };
        let overrides: { backend?: string | BackendEntry; path?: string; method?: string } | undefined;
        if (route.onMessage) {
          const msgCtx: ClientMessageContext = {
            id: entry.connectionId,
            body: processedBody,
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
        // Raw bytes for the backend (a binary frame naming no topic and no
        // `_ref`): never read as pub-sub or RPC, whatever they contain.
        if (bareBytes) {
          await handleClientMessage(entry, processedBody, processedHeaders, config, backends, overrides);
          return;
        }
        const pubsubResult = await tryHandlePubSub(
          entry.route, entry.connectionId, processedBody, pubsubHooks, caller,
        );
        if (pubsubResult) {
          send(JSON.stringify(pubsubResult));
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
          send(rpcErrorFrame(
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
            // `bodyBase64`: a body as bytes — how a binary frame's payload
            // reaches the backend untouched (any socket may send one).
            typeof request.bodyBase64 === 'string' ? Buffer.from(request.bodyBase64, 'base64') : encodeRpcBody(request.body),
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
        logError(`${logPrefix()}: WS message handling error:`, err);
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
        send(ref ? rpcErrorFrame(ref, status, message) : JSON.stringify({ error: 'Internal proxy error' }));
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
  400: 'Bad Request',
  403: 'Forbidden',
  429: 'Too Many Requests',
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
export function rejectUpgrade(socket: Duplex, status = 403, retryAfter?: number, body?: Record<string, unknown>): void {
  const reason = REJECT_REASONS[status] ?? 'Forbidden';
  socket.write(
    `HTTP/1.1 ${status} ${reason}\r\n` +
      'Content-Type: application/json\r\n' +
      (retryAfter === undefined ? '' : `Retry-After: ${retryAfter}\r\n`) +
      'Connection: close\r\n' +
      '\r\n' +
      JSON.stringify(body ?? { error: reason }),
  );
  // Ended, then destroyed once flushed: the response is not lost, and the
  // connection closes at once (a handed-over socket ends on `end`).
  socket.once('finish', () => socket.destroy());
  socket.end();
}

/**
 * A connection speaking `graphql-transport-ws` (`graphql/ws-session.ts`):
 * the session decides; this carries its actions out. Subscribing goes through
 * the same path — and the same topic authorization — as a gatecast
 * `subscribe` frame; deliveries and revocations reach the session, not the
 * client. ⇄ Rust `gatecast_proxy::control` (`serve_graphql_ws`).
 */
function serveGraphqlWs(
  ws: WebSocket,
  route: ResolvedRoute,
  policy: GraphqlGuardPolicy,
  reqCtx: Context,
  pubsubHooks: PubSubServerHooks,
  caller: { origin: ReturnType<typeof connectionMetadata> },
  backend: { config: ProxyConfig; backends: Map<string, URL>; rpcLimits: RpcLimits; path: string },
): void {
  const session = new GraphqlWsSession();
  // A query or mutation's answer arrives as an RPC response frame under this ref.
  const OPERATION_REF = 'graphql:';
  // Frames handled strictly in order: a subscribe awaits its authorization.
  let queue: Promise<void> = Promise.resolve();
  const enqueue = (work: () => Promise<void> | void) => {
    queue = queue.then(work).catch((err) => logError(`${logPrefix()}: graphql-ws error:`, err));
  };
  const pubsub = (action: 'subscribe' | 'unsubscribe', topic: string) =>
    tryHandlePubSub(route, entry.connectionId, Buffer.from(JSON.stringify({ action, topic })), pubsubHooks, { origin: caller.origin, principal: entry.principal });
  const run = async (actions: GraphqlWsAction[]): Promise<void> => {
    for (const action of actions) {
      if ('send' in action) {
        if (ws.readyState === WebSocket.OPEN) ws.send(action.send);
      } else if ('close' in action) {
        ws.close(action.close[0], action.close[1]);
      } else if ('execute' in action) {
        execute(...action.execute);
      } else if ('subscribe' in action) {
        const [id, topic] = action.subscribe;
        // `requireAuth`: a caller the route admitted anonymously is refused.
        if (policy.requireAuth.includes('subscription') && !entry.principal) {
          await run(session.subscribed(id, false));
          continue;
        }
        const result = await pubsub('subscribe', topic);
        await run(session.subscribed(id, result?.action === 'subscribed'));
      } else {
        await pubsub('unsubscribe', action.unsubscribe);
      }
    }
  };
  /**
   * A query or mutation: POSTed to the route's backend as an RPC request —
   * the same path a `client.request` takes, so the caller's identity, the
   * connection's in-flight cap and the timeout apply. Not awaited: an
   * operation never holds up the frames after it. `requireAuth` first.
   */
  const execute = (id: string, kind: string, body: string) => {
    if (policy.requireAuth.includes(kind as 'query' | 'mutation') && !entry.principal) {
      enqueue(() => run(session.failed(id, 'this operation needs a signed-in caller', 'UNAUTHENTICATED')));
      return;
    }
    if (!reserveSlot(entry, backend.rpcLimits)) {
      getInstruments().rpcRejected.add(1, { limit: backend.rpcLimits.maxInFlight });
      enqueue(() => run(session.failed(id, `too many requests in flight on this connection (limit ${backend.rpcLimits.maxInFlight})`, 'TOO_MANY_REQUESTS')));
      return;
    }
    void handleClientMessage(
      entry, Buffer.from(body, 'utf8'), { 'content-type': 'application/json', accept: 'application/json' },
      backend.config, backend.backends, { path: backend.path, method: 'POST' },
      { ref: `${OPERATION_REF}${id}`, timeoutMs: backend.rpcLimits.timeoutMs },
    ).catch((err: unknown) => {
      const status = (err as { statusCode?: number }).statusCode;
      enqueue(() => run(session.failed(id, status === 504 ? 'the backend did not answer in time' : 'the backend could not be reached', 'BACKEND_ERROR')));
    }).finally(() => releaseSlot(entry));
  };

  // What gatecast pushes to this connection: a published message
  // (`{ topic, data, id? }`), a revocation (`{ topic, action: 'revoked' }`),
  // or a query or mutation's answer (`{ _ref: 'graphql:<id>', response }`).
  const deliver = (frame: string) => {
    let message: unknown;
    try { message = JSON.parse(frame); } catch { return; }
    if (!message || typeof message !== 'object') return;
    const r = message as { _ref?: unknown; response?: { status?: unknown; body?: unknown } };
    if (typeof r._ref === 'string' && r._ref.startsWith(OPERATION_REF)) {
      const id = r._ref.slice(OPERATION_REF.length);
      const status = typeof r.response?.status === 'number' ? r.response.status : 502;
      const body = r.response?.body as unknown;
      // A JSON body arrives as a value (`rpcResponseFrame`). Another JSON type —
      // `application/graphql-response+json`, GraphQL over HTTP's own — as base64.
      const encoded = body as { contentType?: unknown; data?: unknown } | null;
      const text = encoded && typeof encoded === 'object' && typeof encoded.contentType === 'string' && typeof encoded.data === 'string'
        ? (/[/+]json\b/i.test(encoded.contentType) ? Buffer.from(encoded.data, 'base64').toString('utf8') : null)
        : body !== null && typeof body === 'object' ? JSON.stringify(body) : null;
      enqueue(() => run(session.executed(id, status, text)));
      return;
    }
    const m = message as { topic?: unknown; action?: unknown; data?: unknown };
    if (typeof m.topic !== 'string') return;
    const topic = m.topic;
    // Only gatecast's own revocation: a published message cannot carry the field.
    if (m.action === 'revoked' && (m as Record<string, unknown>)[GATECAST_FRAME] === true) enqueue(() => run(session.revoked(topic)));
    else if ('data' in m && m.action === undefined) enqueue(() => run(session.publish(topic, JSON.stringify(m.data ?? null))));
  };
  const entry = createConnection(route, reqCtx, deliver, 'ws');
  debug('[ws] graphql-transport-ws connectionId=%s', entry.connectionId);
  const timer = setTimeout(() => enqueue(() => run(session.timeout())), GRAPHQL_INIT_TIMEOUT_MS);
  timer.unref?.();

  ws.on('message', (raw: Buffer | ArrayBuffer | Buffer[], isBinary: boolean) => {
    const text = (Buffer.isBuffer(raw) ? raw : Buffer.from(raw as ArrayBuffer)).toString('utf8');
    getInstruments().messagesReceived.add(1, { transport: 'ws' });
    // The protocol is text; a binary frame is not one of its messages.
    enqueue(() => run(isBinary ? [{ close: [4400, 'Invalid message received'] }] : session.frame(text, policy)));
  });
  ws.on('close', () => {
    clearTimeout(timer);
    removeConnection(entry.connectionId);
    scheduleDisconnect(entry);
  });
}

