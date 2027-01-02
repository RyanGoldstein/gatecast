import { IncomingMessage, ServerResponse } from 'node:http';
import { Context, ConnectionInfo } from './hooks.js';
import { ResolvedRoute } from './proxy.js';
import { createConnection, removeConnection, buildCallbackUrl, buildMessageUrl, scheduleDisconnect } from './connections.js';
import { messagingPipelines } from './messaging-pipeline.js';
import type { ControlUrlOptions } from './connections.js';
import { addSubscription, removeSubscription } from './topics.js';
import { logPrefix, logError } from './log.js';
import { debug } from './debug.js';
import { greetingFrame } from './frames.js';
import { getTracer } from './telemetry.js';

/**
 * Detect whether an incoming request is an SSE connection request.
 */
export function isSSERequest(req: IncomingMessage): boolean {
  const accept = req.headers.accept ?? '';
  return accept.includes('text/event-stream');
}

/**
 * Establish an SSE connection.
 * Called after route matching and authorization have already succeeded.
 */
export function establishSSE(
  req: IncomingMessage,
  res: ServerResponse,
  route: ResolvedRoute,
  reqCtx: Context,
  controlUrls?: { callback?: ControlUrlOptions; message?: ControlUrlOptions },
  limits?: import('./limits.js').ConnectionLimits,
  /** A comment line every this many ms while the stream lives (0 or unset: none). */
  keepAliveMs?: number,
): void {
  res.writeHead(200, {
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-cache',
    'Connection': 'keep-alive',
    'X-Accel-Buffering': 'no',
  });
  res.flushHeaders();

  const push = (data: string) => {
    if (!res.destroyed) {
      res.write(`data: ${data}\n\n`);
    }
  };

  const entry = createConnection(route, reqCtx, push, 'sse', limits);
  const callbackUrl = buildCallbackUrl(req.headers, entry.connectionId, controlUrls?.callback);
  const messageUrl = buildMessageUrl(req.headers, entry.connectionId, controlUrls?.message);
  entry.callbackUrl = callbackUrl;
  // Large frames by reference (docs/BY-REFERENCE.md): every frame after the greeting.
  // The `connect` phase of the route's messaging modules (`byReference`).
  const egress = messagingPipelines.for(route).connect(entry, push, messageUrl);
  if (egress !== push) entry.push = egress;

  // Start a long-lived span for the SSE connection
  const sseSpan = getTracer().startSpan('proxy.sse.connection');
  sseSpan.setAttribute('connection.id', entry.connectionId);
  sseSpan.setAttribute('connection.type', 'sse');
  debug('[sse] established connectionId=%s', entry.connectionId);

  // Send the connectionId, callbackUrl, and messageUrl as the first SSE event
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

  // `: keepalive` comments: EventSource ignores them, and a proxy in front
  // (CloudFront's origin read timeout) sees bytes instead of a silent stream.
  // ⇄ Rust `open_sse`.
  const keepAlive = keepAliveMs && keepAliveMs > 0
    ? setInterval(() => { if (!res.destroyed) res.write(': keepalive\n\n'); }, keepAliveMs)
    : undefined;
  keepAlive?.unref();

  // Cleanup on disconnect
  req.on('close', () => {
    if (keepAlive) clearInterval(keepAlive);
    debug('[sse] closed connectionId=%s', entry.connectionId);
    sseSpan.end();
    removeConnection(entry.connectionId);
    scheduleDisconnect(entry);
  });
}
