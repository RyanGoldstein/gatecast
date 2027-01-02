/**
 * The request path as MODULES — the stages `createProxyHandler` runs through
 * `Pipeline.run()`:
 *
 * ```text
 *   ┌─────────┬───────────┬────────────┬───────┬─────────┐
 *   │ respond │ authorize │ pathFilter │ hooks │ forward │   → request phase
 *   └─────────┴───────────┴────────────┴───────┴─────────┘
 *        ▲ response phase runs in REVERSE, so `respond` — first in, last out —
 *          delivers whatever the unwind leaves in `ctx.response`.
 * ```
 *
 * ⚠ `respond` is FIRST on purpose. The controller unwinds response phases in
 * reverse over the modules that ran, so the first module's response phase is
 * the last thing to execute — which makes it the one place that writes to the
 * socket. Every exit goes through it: a 403 from `authorize`, a hook's own
 * `respond`, a 502 the forwarder classified, a streamed 200. Before this there
 * were nineteen `writeHead` sites in one function, and the property "every
 * response carries `Alt-Svc`" had to be true of all of them.
 *
 * ⚠ Provenance gates the response hook. `hooks.onResponse` runs over a
 * response that came from a LATER module (`forward` — the backend's answer, or
 * the forwarder's own classified failure), and never over one its own
 * `onRequest` produced, matching the pre-pipeline dispatch. A short circuit
 * from `authorize` or `pathFilter` never reaches it either, because `hooks`
 * never RAN for that request and the unwind covers only the modules that did.
 *
 * ⚠ COMPILED, once per route — at startup and on reconfigure (`PipelineTable`
 * in `proxy.ts`) — and shared by every request on it. A factory here takes only
 * what configuration decides (the route, the policies, the forwarder); what a
 * request brings arrives through the Context: its data, and the request handle
 * at `ctx.request` that a module CALLS for the URL, the client's headers and
 * address, the body and the socket. Until 0.6.0 these were closures over `req`,
 * built per request; a value that differs per request has no business in a
 * module now, and one that needs to outlive a phase (CORS's "this origin was
 * allowed", transcoding's "this call was translated") goes in `ctx.locals`.
 *
 * `respond` is a single shared instance that only knows `ctx.deliver`, and the
 * listener that owns the socket supplies that.
 */

import { forwardGrpc } from './grpc-upstream.js';
import type { IncomingMessage } from 'node:http';
import { SpanKind } from '@opentelemetry/api';
import type { ProxyConfig } from './config.js';
import type { HttpHeaders } from './http.js';
import { debug } from './debug.js';
import { http3Ineligible } from './http3-eligible.js';
import { assertFlow, incomingOf, localOf, next, reject, respond, setLocal, type Context, type Flow, type Module, type ModuleHost } from './module.js';
import type { ProxyResponseContext } from './hooks.js';
import type { ResolvedRoute } from './proxy.js';
import { getAuthFailure, getPrincipal } from './auth/principal.js';
import type { RequestAuthorizer } from './auth/gate.js';
import type { PathFilter } from './paths.js';
import { applyPrincipalHeader } from './principal-header.js';
import { upstreamSecureContext } from './upstream-tls.js';
import { shouldRetry } from './retry.js';
import { getInstruments, getTracer, injectTraceContext, recordRefusal, SpanStatusCode } from './telemetry.js';
import { refusalOf, rejectionOf } from './origins.js';
import { logRejection } from './rejection-log.js';
import { ipPermits } from './ip-list.js';
import { corsAllows, corsPreflightHeaders, corsResponseHeaders, isCorsPreflight, type CorsPolicy } from './cors-core.js';
import type { NativeForwarder } from './native.js';
import { forwardNatively } from './native-forwarder.js';
import {
  classifyUpstreamError,
  collectBody,
  failureResponse,
  firstHeader,
  forwardRequest,
  noteUpstream,
  resolveBackend,
  upstreamOf,
} from './upstream.js';
import { tapUpstreamBody, upstreamLogLine } from './upstream-log.js';
import { routeAllowRefusal, type RouteAllow } from './paths.js';
import { awsRegionOfHost, resolveAwsCredentials, signAwsRequest } from './aws/sigv4.js';
import { logPrefix, logWarn } from './log.js';

/** The name `forward` reports itself under — what `hooks` gates on. */
export const FORWARD = 'forward';


const JSON_HEADERS: HttpHeaders = { 'Content-Type': 'application/json' };

function jsonResponse(status: number, body: object): Flow {
  return respond(status, Buffer.from(JSON.stringify(body)), { ...JSON_HEADERS });
}

/**
 * Deliver `ctx.response` to the client — the ONLY module that does.
 *
 * Shared, not per request: it holds nothing. The socket is behind
 * `ctx.deliver`, which the handler constructs, exactly as `body()` hides the
 * request stream.
 */
export const respondStage: Module = {
  name: 'respond',
  engine: 'js',
  hasResponsePhase: true,
  onRequest: () => next,
  async onResponse(ctx) {
    if (ctx.response === undefined) {
      // Nothing produced a response and nothing threw. The forwarder always
      // sets one, so this is a broken pipeline, not a broken request — say so
      // rather than hang the socket.
      throw new Error('gatecast: pipeline finished without a response');
    }
    if (ctx.deliver === undefined) {
      throw new Error('gatecast: context has no deliver(); the listener must supply one');
    }
    await ctx.deliver(ctx.response);
    return next;
  },
};

/**
 * Establish who is calling, and refuse if the route says no.
 *
 * Records the principal on the context — `authorize()` is what establishes it
 * — and nothing else. Asserting it upstream is `forward`'s job: see the
 * principal-header note there for why the LAST module before the wire is the
 * one that stamps identity.
 */
export function authorizeStage(route: ResolvedRoute, authorize: RequestAuthorizer, host: ModuleHost = 'portable'): Module {
  return {
    name: 'authorize',
    engine: 'js',
    host,
    async onRequest(ctx) {
      // The authorizer's plugins read cookies and the TLS peer from the
      // request itself — the one built-in that hands the request on.
      const req = incomingOf(ctx, 'authorize');
      debug('[proxy] authorize %s %s', req.method, req.url);
      const authorized = await authorize(req, route);
      if (!authorized) {
        getInstruments().httpUnauthorized.add(1);
        // ⇄ Rust's AuthModule: 401 for no valid credential, 503 when it could not
        // be checked (our outage — never tell a caller a good token is bad), and
        // 403 when authentication passed but the route's onAuthorize said no.
        switch (getAuthFailure(req)) {
          case 'unauthenticated':
            recordRefusal(refusalOf(req));
            // The rejection line (docs/REJECTIONS.md) is this stage's own:
            // `materialize` logs a reject at debug only.
            logRejection(req, 401, rejectionOf(req), 'http', route.name);
            return reject(401, 'unauthenticated');
          case 'unavailable':
            logRejection(req, 503, 'auth_unavailable', 'http', route.name);
            return respond(503, Buffer.from(JSON.stringify({ error: 'authentication is temporarily unavailable' })),
              { 'content-type': 'application/json' });
          default:
            recordRefusal(refusalOf(req));
            logRejection(req, 403, rejectionOf(req), 'http', route.name);
            return reject(403, 'unauthorized');
        }
      }
      getInstruments().httpAuthorized.add(1);
      ctx.principal = getPrincipal(req);
      return next;
    },
  };
}




/**
 * A route's `cors` (`docs/CORS.md`), before authentication: a CORS preflight
 * is answered here (204; with the CORS headers for an allowed origin, without
 * them for any other) and never forwarded; an allowed origin's response —
 * a refusal included — gets the response headers. ⇄ Rust `CorsModule`.
 */
export function corsStage(policy: CorsPolicy, local?: number): Module {
  return {
    name: 'cors',
    engine: 'js',
    // An `origins` function is handed the request.
    host: policy.check !== undefined ? 'node' : 'portable',
    hasResponsePhase: true,
    local,
    async onRequest(ctx) {
      const request = ctx.request;
      const origin = request?.header('origin');
      if (origin === undefined) return next;
      let allowed = policy.check === undefined
        ? await corsAllows(policy, origin, undefined as unknown as IncomingMessage)
        : await corsAllows(policy, origin, incomingOf(ctx, 'cors'));
      if (!isCorsPreflight(ctx.method, origin, request?.header('access-control-request-method'))) {
        // What the response phase needs: the origin it answers, kept for this
        // request only.
        if (allowed) setLocal(ctx, local, origin);
        return next;
      }
      const headers = allowed ? Object.fromEntries(corsPreflightHeaders(policy, origin, request?.header('access-control-request-headers'))) : {};
      allowed = false; // the answer carries its own headers
      return respond(204, Buffer.alloc(0), headers);
    },
    onResponse(ctx) {
      const origin = localOf(ctx, local);
      if (origin === undefined || !ctx.response) return next;
      for (const [name, value] of corsResponseHeaders(policy, origin)) {
        if (name === 'vary') {
          const existing = ctx.response.headers.vary ?? ctx.response.headers.Vary;
          ctx.response.headers.vary = existing ? `${String(existing)}, Origin` : 'Origin';
          delete ctx.response.headers.Vary;
        } else ctx.response.headers[name] = value;
      }
      return next;
    },
  };
}

/**
 * A route's IP lists (`docs/LIMITS.md` §6), before authentication: 403 for an
 * address they refuse. ⇄ Rust's check in the routed request.
 */
export function ipListStage(route: ResolvedRoute): Module {
  const list = route.ipList!;
  return {
    name: 'ipList',
    engine: 'js',
    onRequest(ctx) {
      if (ipPermits(list, ctx.request?.clientAddress())) return next;
      recordRefusal('ip_denied');
      logRejection(incomingOf(ctx, 'ipList'), 403, 'ip_denied', 'http', route.name);
      return respond(403, Buffer.from(JSON.stringify({ error: 'Forbidden' })), { 'content-type': 'application/json' });
    },
  };
}

/**
 * `limits.rate` with `count: 'requests'` (`docs/LIMITS.md` §2), after
 * authentication so a `user` key knows the caller. ⇄ Rust `RateLimitModule`.
 */
export function rateLimitStage(route: ResolvedRoute, config: ProxyConfig): Module {
  const limiter = config.limiter!;
  const routeName = route.name ?? 'route';
  return {
    name: 'rateLimit',
    engine: 'js',
    async onRequest(ctx) {
      const request = ctx.request;
      const limited = await limiter.check('requests', request?.url ?? ctx.path, {
        address: request?.clientAddress(),
        user: ctx.principal?.id,
        route: routeName,
        header: (name) => request?.header(name),
      });
      if (!limited) return next;
      recordRefusal('rate_limited');
      logRejection(incomingOf(ctx, 'rateLimit'), 429, 'rate_limited', 'http', route.name);
      return respond(429, Buffer.from(JSON.stringify({ error: 'Too many requests' })), {
        'content-type': 'application/json',
        'retry-after': String(limited.retryAfterSecs),
      });
    },
  };
}

/**
 * Backend-scoped deny rules.
 *
 * Evaluated here rather than at the front door because the rules are scoped
 * to a ROUTE, which is only known once the router has resolved one — and a
 * scoped rule is meaningless before then. Control endpoints never reach this
 * code, which is correct: they have no route. Scoped on the route, not the
 * backend it happens to select: the handler is what configuration names and
 * what a reader can find; the backend is downstream of it, and a route may
 * pick one per request.
 *
 * A denial is a `respond`, not a `reject`, because its status is configured
 * (`pathFilter.status`, typically 404 so the path's existence is not
 * confirmed) and its body says "Not found" to match.
 */
export function pathFilterStage(route: ResolvedRoute, pathFilter: PathFilter): Module {
  return {
    name: 'pathFilter',
    engine: 'js',
    onRequest(ctx) {
      const url = ctx.request?.url ?? ctx.path;
      if (pathFilter.allowsForRoute(url, route.name)) return next;
      debug('[proxy] path disabled for route %s: %s', route.name, url);
      recordRefusal('path_filtered');
      // No route in the line: the Rust pipeline refuses before naming one.
      logRejection(incomingOf(ctx, 'pathFilter'), pathFilter.status, 'path_denied', 'http');
      return jsonResponse(pathFilter.status, { error: 'Not found' });
    },
  };
}

/**
 * A route's own allow lists (`allowPaths`, `allowMethods`): anything else is
 * refused 404 — the path's existence not confirmed — and never forwarded.
 * After `authorize`, so only a caller the route admits learns even that.
 * ⇄ Rust `AllowModule`.
 */
export function allowStage(route: ResolvedRoute, allow: RouteAllow): Module {
  return {
    name: 'allow',
    engine: 'js',
    onRequest(ctx) {
      const refusal = routeAllowRefusal(allow, ctx.method, ctx.path);
      if (refusal === undefined) return next;
      debug('[proxy] %s not allowed on route %s: %s %s', refusal, route.name, ctx.method, ctx.path);
      recordRefusal('path_filtered');
      logRejection(incomingOf(ctx, 'allow'), 404, refusal === 'path' ? 'path_denied' : 'method_denied', 'http', route.name);
      return jsonResponse(404, { error: 'Not found' });
    },
  };
}

/**
 * Sign the forwarded request with AWS SigV4 (`signAws`, `docs/AWS.md`): the
 * caller's `Authorization` and any `x-amz-*` replaced, `Host` the backend's.
 * Signs `host`, `content-type` and the `x-amz-*` headers only, so nothing a
 * hop adds or drops later breaks the signature. ⇄ Rust `SignAwsModule`.
 */
async function signForAws(
  rule: NonNullable<ResolvedRoute['signAws']>,
  config: ProxyConfig,
  method: string,
  backendUrl: URL,
  path: string,
  headers: HttpHeaders,
  body: Buffer,
): Promise<Flow | undefined> {
  const region = rule.region ?? awsRegionOfHost(backendUrl.host);
  if (config.awsCredentials === undefined || region === undefined) {
    logWarn(`${logPrefix()}: signAws: ${region === undefined ? `no region for ${backendUrl.host} (set signAws.region)` : 'no awsCredentials configured'}`);
    return jsonResponse(502, { error: 'Bad gateway' });
  }
  let credentials;
  try {
    credentials = await resolveAwsCredentials(config.awsCredentials);
  } catch (err) {
    logWarn(`${logPrefix()}: signAws: no AWS credentials: ${err instanceof Error ? err.message : String(err)}`);
    return jsonResponse(502, { error: 'Bad gateway' });
  }
  for (const name of Object.keys(headers)) {
    const lower = name.toLowerCase();
    if (lower === 'authorization' || lower === 'host' || lower.startsWith('x-amz-')) delete headers[name];
  }
  const contentType = headers['content-type'];
  const signed = signAwsRequest({
    method,
    url: `${backendUrl.origin}${path}`,
    headers: typeof contentType === 'string' ? { 'content-type': contentType } : {},
    body,
    region,
    service: rule.service,
  }, credentials);
  Object.assign(headers, signed);
  return undefined;
}

/**
 * The consumer's hooks: `onRequest` on the way in, `onResponse` on the way out.
 *
 * Worth its own series because it is the one stage whose cost is not ours — a
 * slow hook in the host application looks exactly like a slow proxy from the
 * outside. `node` unless the hooks were declared `portable` (module-host.ts).
 */
export function hookStage(route: ResolvedRoute, host: ModuleHost = 'node'): Module {
  return {
    name: 'hooks',
    engine: 'js',
    host,
    hasResponsePhase: true,
    async onRequest(ctx) {
      // The body stays lazy — see `lazyBody`: a hook that never calls
      // `body()` leaves the request streamable. Timed as a module
      // (`proxy.pipeline.module.duration`, module="hooks") — the one stage
      // whose cost is not ours.
      return assertFlow(await route.onRequest(ctx), route.name ?? ctx.path);
    },
    async onResponse(ctx) {
      // ⚠ Only over a response from LATER in the pipeline. A response this
      // module's own `onRequest` produced is delivered as written — the hook
      // author answered the request and does not expect to be asked about it
      // again. `authorize` and `pathFilter` short circuits never get here at
      // all: this module did not run, so it is not unwound.
      if (ctx.respondedBy !== FORWARD || ctx.response === undefined) return next;
      const response = ctx.response;

      // The pre-3.0.0 response-hook shape, kept for hook authors: lazy `body()`
      // that buffers only if called, so an untouched response still streams.
      let buffered: Promise<Buffer> | undefined;
      const resCtx: ProxyResponseContext = {
        statusCode: response.status,
        headers: response.headers,
        body() {
          buffered ??= response.body !== undefined
            ? Promise.resolve(response.body)
            : response.bodyStream !== undefined
              ? collectBody(response.bodyStream)
              : Promise.resolve(Buffer.alloc(0));
          return buffered;
        },
      };

      const result = await route.onResponse(resCtx, ctx);

      response.status = result?.statusCode ?? resCtx.statusCode;
      response.headers = result?.headers ?? resCtx.headers;
      if (result?.body !== undefined) {
        // Replaced — the stream, if there was one, is no longer what we send.
        response.body = result.body;
        delete response.bodyStream;
      } else if (buffered !== undefined) {
        // Read but not replaced — the stream has been consumed into the buffer,
        // so the buffer is now the only copy.
        response.body = await buffered;
        delete response.bodyStream;
      }
      return next;
    },
  };
}

/**
 * The backend routing chose, resolved by the listener before the pipeline ran
 * (it set the `Host` header from it) — carried on the Node request handle.
 */
export interface ResolvedBackend {
  /** The backend routing chose, before any hook could override it. */
  spec: NonNullable<Context['backend']>;
  /** Its URL, if it resolved. `null` is not yet fatal — see `forwardStage`. */
  resolved: { url: URL; name: string } | null;
}

/** The handle's routing result, when the listener attached one. */
function routedBackend(ctx: Context): ResolvedBackend | undefined {
  return (ctx.request as { backend?: ResolvedBackend } | undefined)?.backend;
}

/**
 * Send the request upstream and put the backend's answer in `ctx.response`.
 *
 * Always terminal in practice, and always produces a response: the backend's,
 * or a classified failure (`failureResponse`) when none arrived. Either way
 * `ctx.respondedBy` is `'forward'`, which is what the response hook keys on —
 * a 503 the forwarder produced because the backend was down is still the
 * response the request is getting, and a hook that adds headers to responses
 * should see it.
 */
export function forwardStage(
  route: ResolvedRoute,
  config: ProxyConfig,
  parsedBackends: Map<string, URL>,
  /**
   * The native forwarder, when this route's `forwarder` stage is `native` and
   * the addon provides one. ⚠ Its presence IS the engine: the module reports
   * `engine: 'native'` so `crossings()` counts the boundary that is really
   * crossed, and nothing else in the stage changes — backend resolution,
   * identity, telemetry and the response contract are the same code.
   */
  native?: NativeForwarder,
): Module {
  const engine = native === undefined ? 'js' : 'native';
  // ⚠ Built once: the backend instruments' attributes per backend, and the
  // crossing's for a native forward (this route, js → native and back).
  const crossing = native === undefined ? undefined : {
    marshal: Object.freeze({ route: route.name ?? 'route', from_engine: 'js', to_engine: 'native', direction: 'request', boundary: 'module', step: 'marshal' }),
    unmarshal: Object.freeze({ route: route.name ?? 'route', from_engine: 'native', to_engine: 'js', direction: 'response', boundary: 'module', step: 'unmarshal' }),
  };
  const attributesFor = new Map<string, { backend: string; engine: string }>();
  const backendAttributes = (backend: string) => {
    let attrs = attributesFor.get(backend);
    if (attrs === undefined) {
      attrs = Object.freeze({ backend, engine });
      attributesFor.set(backend, attrs);
    }
    return attrs;
  };
  return {
    name: FORWARD,
    engine,
    async onRequest(ctx) {
      const req = incomingOf(ctx, FORWARD);
      // The hook did not answer, so this request really is going upstream —
      // NOW an unresolvable backend is fatal. Not before: a route whose hook
      // answers every request never needed a backend, and the built-in 404
      // fallback is exactly that. 502-ing it earlier reported "Unknown
      // backend: default" for a request whose only problem was having no
      // route.
      const routed = routedBackend(ctx);
      const initialSpec = routed?.spec ?? route.backend ?? 'default';
      const initialResolved = routed !== undefined ? routed.resolved : await resolveBackend(initialSpec, parsedBackends);
      if (!initialResolved) return unknownBackend(initialSpec);

      // Resolve final backend. A hook overrides by ASSIGNING `ctx.backend`, so
      // "was it overridden" is "does it still hold what routing chose".
      const overrodeBackend = ctx.backend !== initialSpec;
      let backendUrl: URL;
      let backendName: string;
      if (overrodeBackend && ctx.backend !== undefined) {
        const finalResolved = await resolveBackend(ctx.backend, parsedBackends);
        if (!finalResolved) return unknownBackend(ctx.backend);
        backendUrl = finalResolved.url;
        backendName = finalResolved.name;
      } else {
        backendUrl = initialResolved.url;
        backendName = initialResolved.name;
      }

      const method = ctx.method;
      const path = ctx.path;
      // If the hook redirected to another backend, the Host header has to
      // follow it — leaving the old one sends a request the new backend may
      // not route.
      const outgoingHeaders: HttpHeaders = overrodeBackend
        ? { ...ctx.headers, host: backendUrl.host }
        : { ...ctx.headers };

      // ⚠ Identity is asserted HERE, by the last module before the wire, from
      // `ctx.principal` — not by `authorize`, which only establishes it. Strip
      // any caller-supplied value, then add the verified one. ALWAYS strips,
      // including when nothing authenticated: that is the dangerous case,
      // because there is no verified value to overwrite a forged one. Doing
      // it in the forwarder rather than earlier means no module added later —
      // and no route that skips authentication — can leave a forged header
      // in place. Same place, same rule, as the Rust forwarder.
      applyPrincipalHeader(outgoingHeaders, ctx.principal, config.principalHeader);
      // Last, over the final headers: a signature covers what is sent.
      if (route.signAws) {
        const refused = await signForAws(route.signAws, config, ctx.method, backendUrl, ctx.path, outgoingHeaders, await ctx.body());
        if (refused !== undefined) return refused;
      }

      debug('[proxy] forwarding %s %s -> %s%s', method, req.url, backendUrl.origin, path);
      const backendStart = performance.now();
      // ⚠ `engine` on every backend instrument. "Which engine forwarded this"
      // is otherwise unobservable from outside — the two forwarders are
      // indistinguishable to the backend by design — and an operator who set
      // `forwarder: 'native'` needs a number that moves, not a summary line.
      const attrs = backendAttributes(backendName);
      // Paired with the release below. `backendName` is already resolved here,
      // so both sides carry the same attribute and the gauge nets to zero.
      getInstruments().backendInFlight.add(1, attrs);

      try {
        if (native !== undefined) {
          // ── The native forwarder ──────────────────────────────────────
          //
          // Everything above this line — resolution, identity, the outgoing
          // header map — is shared with the JavaScript path; from here the
          // bytes cross the boundary. HTTP/3 upstream, Alt-Svc discovery and
          // retries live on the Rust side of it (`forward_upstream`), which
          // is why none of the JavaScript machinery below runs: one
          // forwarder owns those decisions per request, never both.
          injectTraceContext(outgoingHeaders);
          const response = await forwardNatively(native, {
            method,
            path,
            headers: outgoingHeaders,
            backend: backendName,
            principal: ctx.principal,
            body: ctx.bodyWasRead() ? await ctx.body() : req,
          }, crossing);
          const backendElapsed = performance.now() - backendStart;
          getInstruments().backendInFlight.add(-1, attrs);
          getInstruments().backendRequestDuration.record(backendElapsed, attrs);
          debug('[proxy] backend responded status=%d elapsed=%sms (native)', response.status, backendElapsed.toFixed(2));
          ctx.response = response;
          ctx.respondedBy = FORWARD;
          logUpstreamAnswer(req, route, ctx, method, path, outgoingHeaders);
          return next;
        }

        // ⚠ Computed once for BOTH forward paths. The buffered and streaming
        // branches build their requests separately, so a certificate wired
        // into only one works for some requests and fails for others on the
        // same route — which looks like an intermittent backend fault, not a
        // config error.
        const upstreamTls = upstreamSecureContext(config.upstreamTls);

        // A gRPC backend served to REST clients (`transcode.expose: 'rest'`):
        // native gRPC over HTTP/2, the stage's framed message, trailers kept.
        if (route.transcode?.expose === 'rest') {
          injectTraceContext(outgoingHeaders);
          const answer = await forwardGrpc(backendUrl, path, outgoingHeaders, await ctx.body(), config.backendTimeoutMs, upstreamTls);
          getInstruments().backendInFlight.add(-1, attrs);
          getInstruments().backendRequestDuration.record(performance.now() - backendStart, attrs);
          ctx.response = { status: answer.status, headers: answer.headers, body: answer.body, trailers: answer.trailers };
          ctx.respondedBy = FORWARD;
          return next;
        }

        const h3 = await forwardOverHttp3(req, route, config, ctx, backendUrl, backendName, path, outgoingHeaders);
        if (h3 !== undefined) {
          getInstruments().backendInFlight.add(-1, attrs);
          ctx.response = h3;
          ctx.respondedBy = FORWARD;
          return next;
        }

        const backendResponse = await getTracer().startActiveSpan(
          'proxy.forwardRequest',
          { kind: SpanKind.CLIENT },
          async (fwdSpan) => {
            try {
              fwdSpan.setAttribute('http.method', method);
              fwdSpan.setAttribute('http.url', `${backendUrl.origin}${path}`);
              // Inject trace context inside the CLIENT span so the backend
              // sees it as parent.
              injectTraceContext(outgoingHeaders);
              // ⚠ ONE question. `bodyWasRead()` is true if a hook read the
              // body OR replaced it, so a rewritten payload can no longer be
              // missed by a check that only asked whether the original was
              // consumed.
              let resp: IncomingMessage;
              if (ctx.bodyWasRead()) {
                const buffered = await ctx.body();
                // ⚠ A hook may have REPLACED the body. The inbound
                // Content-Length then describes bytes that are not being
                // sent, and Node's client would either truncate or error on
                // the mismatch. The buffer's own length is the truth.
                outgoingHeaders['content-length'] = String(buffered.length);
                delete outgoingHeaders['transfer-encoding'];
                resp = await forwardBuffered(backendUrl, method, path, outgoingHeaders, buffered, upstreamTls, backendName, config.backendTimeoutMs);
              } else {
                resp = await forwardRequest(backendUrl, method, path, outgoingHeaders, null, config.backendTimeoutMs, upstreamTls, req);
              }
              fwdSpan.setAttribute('http.status_code', resp.statusCode ?? 0);
              fwdSpan.end();
              noteUpstream(req, backendUrl, resp);
              return resp;
            } catch (err) {
              fwdSpan.setStatus({ code: SpanStatusCode.ERROR, message: err instanceof Error ? err.message : 'Unknown error' });
              fwdSpan.end();
              throw err;
            }
          },
        );

        const backendElapsed = performance.now() - backendStart;
        getInstruments().backendInFlight.add(-1, attrs);
        getInstruments().backendRequestDuration.record(backendElapsed, attrs);
        debug('[proxy] backend responded status=%d elapsed=%sms', backendResponse.statusCode, backendElapsed.toFixed(2));

        // ⚠ Learn whether this BACKEND speaks HTTP/3, from its own `Alt-Svc`.
        //
        // Recorded before the response hook so a hook cannot accidentally hide
        // the discovery by rewriting headers — what we learn should reflect
        // what the backend said, not what we decided to pass on. Acted on by
        // `forwardOverHttp3` on the NEXT request to this backend.
        if (config.upstreamAltSvc !== undefined) {
          const discovered = config.upstreamAltSvc.record(
            backendName,
            firstHeader(backendResponse.headers['alt-svc']),
            Date.now(),
          );
          if (discovered) {
            debug('[proxy] backend %s advertises HTTP/3 (%s)', backendName,
              config.upstreamAltSvc.h3For(backendName, Date.now()));
            getInstruments().upstreamAltSvcDiscovered.add(1, { backend: backendName });
          }
        }

        ctx.response = {
          status: backendResponse.statusCode ?? 502,
          headers: { ...backendResponse.headers },
          // A STREAM, not a buffer: the body is piped to the client unless a
          // response-phase module asks for it.
          bodyStream: backendResponse,
        };
        ctx.respondedBy = FORWARD;
        logUpstreamAnswer(req, route, ctx, method, path, outgoingHeaders);
        return next;
      } catch (err) {
        getInstruments().backendInFlight.add(-1, attrs);
        const failure = failureResponse(err);
        return respond(failure.status, failure.body, failure.headers);
      }
    },
  };
}

/**
 * `logUpstream`: when the backend's status is one the route logs, the body is
 * tapped on its way to the client and the line written once it has passed.
 */
function logUpstreamAnswer(req: IncomingMessage, route: ResolvedRoute, ctx: Context, method: string, path: string, requestHeaders: HttpHeaders): void {
  const log = route.upstreamLog;
  const response = ctx.response;
  if (log === undefined || response === undefined || !log.logs(response.status)) return;
  const capture = {
    prefix: logPrefix(), at: Date.now(), route: route.name ?? '?', method, path, status: response.status,
    upstream: upstreamOf(req), requestHeaders: { ...requestHeaders }, responseHeaders: { ...response.headers },
  };
  const write = (body: Buffer, bodyLength: number) => logWarn(upstreamLogLine({ ...capture, body, bodyLength }));
  if (response.bodyStream !== undefined) {
    response.bodyStream = tapUpstreamBody(response.bodyStream, log.bodyBytes, write);
  } else {
    const body = response.body === undefined ? Buffer.alloc(0) : Buffer.from(response.body as Uint8Array);
    write(body.subarray(0, log.bodyBytes), body.length);
  }
}

function unknownBackend(spec: NonNullable<Context['backend']>): Flow {
  const label = typeof spec === 'string' ? spec : JSON.stringify(spec);
  return jsonResponse(502, { error: `Unknown backend: ${label}` });
}

/**
 * The buffered forward, with retries.
 *
 * ⚠ Only the BUFFERED path retries, and that is not an oversight. A retry has
 * to send the body again; the streaming path piped the request straight
 * through, so by the time it fails the bytes are gone. Buffering a body just
 * to enable a retry would trade a rare recovery for memory on every request.
 */
async function forwardBuffered(
  backendUrl: URL,
  method: string,
  path: string,
  headers: HttpHeaders,
  body: Buffer,
  upstreamTls: ReturnType<typeof upstreamSecureContext>,
  backendName: string,
  timeoutMs: number | undefined,
): Promise<IncomingMessage> {
  for (let attempt = 1; ; attempt += 1) {
    try {
      return await forwardRequest(backendUrl, method, path, headers, body, timeoutMs, upstreamTls);
    } catch (err) {
      const decision = shouldRetry(method, classifyUpstreamError(err), attempt);
      if (!decision.retry) {
        getInstruments().forwardRetriesSkipped.add(1, {
          backend: backendName, reason: decision.reason ?? 'unknown',
        });
        throw err;
      }
      debug('[proxy] retrying %s %s to %s', method, path, backendName);
      getInstruments().forwardRetries.add(1, { backend: backendName });
    }
  }
}

/**
 * HTTP/3 upstream, when this backend was DISCOVERED to speak it. Returns the
 * response, or `undefined` to fall through to HTTP/1.1 — because the backend
 * has not advertised HTTP/3, because this request is not eligible, or because
 * the QUIC path failed and the request must still be served.
 *
 * ⚠ Not a faster path by default, and chosen per backend for that reason.
 * Every request here crosses the napi boundary and BUFFERS its body on both
 * sides, against a Node forwarder that streams and crosses nothing. HTTP/3
 * wins it back only under concurrency to one backend, where a pooled QUIC
 * connection multiplexes requests that HTTP/1.1 would queue.
 *
 * ⚠ It also GIVES UP STREAMING. The client is unary — a whole body in, a whole
 * body out — so a large upload that would have been piped is held in memory
 * instead. That is the sharpest edge of this upgrade, and the reason an
 * operator can opt a backend out without a release.
 */
async function forwardOverHttp3(
  req: IncomingMessage,
  route: ResolvedRoute,
  config: ProxyConfig,
  ctx: Context,
  backendUrl: URL,
  backendName: string,
  path: string,
  outgoingHeaders: HttpHeaders,
): Promise<NonNullable<Context['response']> | undefined> {
  const h3Authority = config.upstreamAltSvc?.h3For(backendName, Date.now());
  const h3Client = config.http3Client;
  if (h3Authority === undefined || h3Client === undefined) return undefined;

  // ⚠ Per REQUEST, not per backend. The client buffers, so a streaming
  // response over it never arrives — see `http3-eligible.ts`. Discovery is per
  // backend, so without this a backend that earned the upgrade with its REST
  // endpoints would have its SSE ones broken by it.
  const ineligible = http3Ineligible(req, route);
  if (ineligible !== undefined) {
    debug('[proxy] not upgrading %s to HTTP/3: %s', backendName, ineligible);
    getInstruments().upstreamHttp3Skipped.add(1, { backend: backendName, reason: ineligible });
    return undefined;
  }

  injectTraceContext(outgoingHeaders);
  // ⚠ Through `ctx.body()`, NOT `collectBody(req)` directly. The lazy body
  // records the read, so if QUIC fails and this falls back to HTTP/1.1 the
  // forwarder sees `bodyWasRead()` and sends the buffered bytes. Reading `req`
  // directly here consumed the stream without recording it, and the fallback
  // then PIPED an already-drained request — the backend got an empty body.
  const bodyToSend = await ctx.body();
  const flat: Record<string, string> = {};
  for (const [name, value] of Object.entries(outgoingHeaders)) {
    if (value === undefined) continue;
    flat[name] = Array.isArray(value) ? value.join(', ') : value;
  }
  // ⚠ Resolved OUTSIDE the try, deliberately.
  //
  // `h3=":443"` means "me, on 443" — RFC 7838 lets the alt-authority omit the
  // host — so a port-only advertisement is completed with the backend's own
  // hostname. Doing it inside the try would let a bug here be caught by the
  // fallback below and reported as an upstream failure: the request would
  // quietly succeed over TCP, the backend would be opted out of HTTP/3
  // forever, and the only trace would be a debug line. A mutation that
  // ignored discovery entirely passed the whole suite that way, because the
  // resulting TypeError looked exactly like a QUIC problem.
  //
  // The catch below is for UPSTREAM failures. Anything else is ours and must
  // surface.
  const h3Target = h3Authority.startsWith(':')
    ? `${backendUrl.hostname}${h3Authority}`
    : h3Authority;
  const h3Url = `https://${backendUrl.hostname}${path}`;

  try {
    const h3Response = await h3Client.request(
      h3Target,
      ctx.method,
      h3Url,
      flat,
      bodyToSend.length > 0 ? bodyToSend : null,
    );
    getInstruments().upstreamHttp3Requests.add(1, { backend: backendName });
    return { status: h3Response.status, headers: h3Response.headers, body: Buffer.from(h3Response.body) };
  } catch (err) {
    // ⚠ Fall back to HTTP/1.1 rather than failing the request. A QUIC path
    // that breaks — a backend that stopped serving h3, a network that drops
    // UDP — must not take the request with it when a working TCP path is
    // sitting right there. The advertisement is dropped so the next request
    // does not pay the same failure again.
    config.upstreamAltSvc?.optOut(backendName);
    getInstruments().upstreamHttp3Failures.add(1, { backend: backendName });
    debug('[proxy] http3 to %s failed, falling back to HTTP/1.1: %s',
      backendName, err instanceof Error ? err.message : String(err));
    return undefined;
  }
}
