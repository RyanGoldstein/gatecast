import { Context, ProxyResponseContext } from './hooks.js';
import { HttpHeaders } from './http.js';
import { ProxyConfig } from './config.js';
import type { BackendEntry } from './config.js';
import { createLazyBody, forwardRequest, resolveBackend } from './proxy.js';
import { lazyBody } from './module.js';
import { ConnectionEntry, formatResponseForPush } from './connections.js';
import { rpcResponseFrame } from './rpc.js';
import { applyPrincipalHeader } from './principal-header.js';
import { debug } from './debug.js';
import { getInstruments, getTracer, injectTraceContext, SpanStatusCode } from './telemetry.js';
import { SpanKind } from '@opentelemetry/api';

/**
 * Process a client message through the hook pipeline and push the response.
 *
 * `onRequest` and `onMessage` have already fired at the server/ws level.
 * This function handles: resolve backend → forward → onResponse → push.
 */
export async function handleClientMessage(
  entry: ConnectionEntry,
  messageBody: Buffer,
  messageHeaders: HttpHeaders,
  config: ProxyConfig,
  backends: Map<string, URL>,
  overrides?: { backend?: string | BackendEntry; path?: string; method?: string },
  /**
   * Present when the client sent an RPC envelope. The reply is then wrapped with
   * the caller's `_ref` instead of being pushed as a bare body, and the forward
   * is bounded by `timeoutMs`.
   *
   * Errors still THROW rather than being turned into frames here — the caller
   * holds the ref and is the one that knows whether a failure should become an
   * RPC error frame or the legacy bare error.
   */
  rpc?: { ref: string; timeoutMs: number },
): Promise<void> {
  return getTracer().startActiveSpan('proxy.clientMessage', async (span) => {
    try {
      span.setAttribute('connection.id', entry.connectionId);
      debug('[message] handling client message connectionId=%s', entry.connectionId);

      const route = entry.route;
      const originalCtx = entry.requestContext;

      // Determine method, path, and backend from overrides or stored context
      const finalMethod = overrides?.method ?? 'POST';
      const finalPath = overrides?.path ?? originalCtx.path;
      const backendSpec = overrides?.backend ?? originalCtx.backend;

      // ⚠ `backend` is optional on a Context because a request has none before
      // routing picks one. Here it must be set; saying so explicitly turns what
      // would be an `undefined` reaching the resolver into a named error.
      const resolved = backendSpec === undefined ? undefined : await resolveBackend(backendSpec, backends);
      if (!resolved) {
        const label = typeof backendSpec === 'string' ? backendSpec : JSON.stringify(backendSpec);
        entry.push(JSON.stringify({ error: `Unknown backend: ${label}` }));
        span.setStatus({ code: SpanStatusCode.ERROR, message: `Unknown backend: ${label}` });
        span.end();
        return;
      }

      // ⚠ A client never names the principal. The HTTP pipeline strips the
      // header unconditionally; a client message used to forward whatever the
      // client sent — every header of an SSE client's POST, and an RPC
      // request's `headers` in any casing — so on a route with no principal a
      // client chose its own identity for the backend. Lower-cased first so the
      // strip catches `Proxy-Principal-Id` too. An RPC carries the identity
      // established when the connection was authorized; a bare message, none.
      const headers: Record<string, string | string[] | undefined> = {};
      for (const [name, value] of Object.entries(messageHeaders)) headers[name.toLowerCase()] = value;
      headers['content-type'] ??= 'application/json';
      applyPrincipalHeader(headers, rpc ? entry.principal : undefined, config.principalHeader);

      const reqCtx: Context = {
        method: finalMethod,
        path: finalPath,
        headers,
        backend: backendSpec,
        // Already in hand here — a client message arrives whole, so there is no
        // stream to defer. `lazyBody` still owns the read-once and replacement
        // bookkeeping so every Context behaves the same however it was built.
        ...lazyBody(async () => messageBody),
      };

      const finalHeaders: Record<string, string | string[] | undefined> = {
        ...reqCtx.headers,
        host: resolved.url.host,
      };

      // Forward to backend with trace context injection
      const backendStart = performance.now();
      await getTracer().startActiveSpan('proxy.clientMessage.forward', { kind: SpanKind.CLIENT }, async (fwdSpan) => {
        try {
          fwdSpan.setAttribute('http.method', finalMethod);
          fwdSpan.setAttribute('http.url', `${resolved.url.origin}${finalPath}`);
          injectTraceContext(finalHeaders);

          const backendResponse = await forwardRequest(
            resolved.url, finalMethod, finalPath, finalHeaders, messageBody, rpc?.timeoutMs,
          );
          const elapsed = performance.now() - backendStart;
          getInstruments().backendRequestDuration.record(elapsed, { backend: resolved.name });
          getInstruments().messagesForwarded.add(1);

          debug('[message] forwarded connectionId=%s backend=%s %s %s status=%d elapsed=%sms',
            entry.connectionId, resolved.name, finalMethod, finalPath,
            backendResponse.statusCode, elapsed.toFixed(2));

          // Lazy-load the backend response body
          const lazyRes = createLazyBody(backendResponse);

          // Build ProxyResponseContext
          const resCtx: ProxyResponseContext = {
            statusCode: backendResponse.statusCode ?? 502,
            headers: { ...backendResponse.headers },
            body: lazyRes.body,
          };

          // Call onResponse hook
          const resResult = await route.onResponse(resCtx, reqCtx);

          // Format and push
          const finalResBody = resResult?.body ?? await lazyRes.body();
          const finalResHeaders = resResult?.headers ?? resCtx.headers;
          const contentType = finalResHeaders['content-type'] as string | undefined;
          entry.push(
            rpc
              ? rpcResponseFrame(
                  rpc.ref,
                  resResult?.statusCode ?? resCtx.statusCode,
                  finalResHeaders,
                  finalResBody,
                )
              : formatResponseForPush(contentType, finalResBody),
          );

          fwdSpan.end();
        } catch (err) {
          fwdSpan.setStatus({ code: SpanStatusCode.ERROR, message: err instanceof Error ? err.message : 'Unknown error' });
          fwdSpan.end();
          throw err;
        }
      });

      span.end();
    } catch (err) {
      span.setStatus({ code: SpanStatusCode.ERROR, message: err instanceof Error ? err.message : 'Unknown error' });
      span.end();
      throw err;
    }
  });
}
