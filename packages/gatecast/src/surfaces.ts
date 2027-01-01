import { ROUTABLE_ENDPOINTS, parseRoutedPath, routedEndpoint } from './cluster-route.js';
import { logPrefix } from './log.js';
import { parseProxyPath, parsePublishPath } from './connections.js';
import { PEER_PATH } from './peer-rules.js';

/**
 * Surfaces — named ways into the proxy.
 *
 * A surface is a named group of control endpoints bound to an address, with its
 * own trust level and its own authentication. Requests are tagged with the surface
 * they arrived through, which is what lets a plugin authenticate by provenance.
 *
 * It is deliberately *not* called a listener or a server: two surfaces may share a
 * port and differ only by prefix, so neither name would be true. What a surface
 * names is the way in, not the socket.
 *
 * This replaces a hardcoded `frontend`/`backend` pair. That pair could not express
 * the arrangement most deployments actually want — `publish` reachable by AWS SNS
 * from the public internet while `callback` stays inside the VPC — because it
 * welded those two endpoints together. Endpoint placement is now data.
 */

/** The control endpoints a surface can host. */
export const CONTROL_ENDPOINTS = ['publish', 'callback', 'message', 'client', 'worker', 'config', 'ready'] as const;
export type ControlEndpoint = (typeof CONTROL_ENDPOINTS)[number];

/** Endpoints backends call. */
export const BACKEND_ENDPOINTS: readonly ControlEndpoint[] = ['publish', 'callback'];
/**
 * Endpoints an OPERATOR calls, never a browser or a backend.
 *
 * ⚠ Deliberately its own group, and not in {@link BACKEND_ENDPOINTS}. `config`
 * CHANGES the proxy's behaviour, so it belongs wherever the fewest things can
 * reach — which is usually not where backends post callbacks. Anyone able to
 * reach it can alter how every request is served, so it is opt-in per surface
 * and absent from every default list.
 */
export const OPERATOR_ENDPOINTS: readonly ControlEndpoint[] = ['config'];
/** Endpoints browsers call. */
export const FRONTEND_ENDPOINTS: readonly ControlEndpoint[] = ['message', 'client', 'worker'];

export const DEFAULT_PREFIX = '/_';

export interface SurfaceConfig {
  /**
   * Port to bind. Omit to share the main proxy port, in which case the surface is
   * distinguished by `prefix` alone — and, importantly, inherits that port's
   * exposure. A surface sharing a public port is not private however it is named.
   */
  port?: number;

  /** Path prefix for this surface's control endpoints. Default: `/_`. */
  prefix?: string;

  /** Control endpoints hosted here. A given endpoint belongs to exactly one surface. */
  endpoints?: readonly ControlEndpoint[];

  /**
   * How this surface authenticates its control endpoints — the same selector a
   * route takes, so several methods and optional authentication work here too.
   * `false` for none.
   *
   * This is what replaced the one-off `publishAuth` option: rather than a special
   * case for a single endpoint, the surface hosting it says how it authenticates.
   */
  auth?: string | readonly string[] | false | { methods: readonly string[]; required?: boolean };

  /**
   * Terminate TLS on this surface's own port. Inherits the server-wide setting;
   * set `false` to keep one surface plaintext.
   *
   * The case for opting out: an internal surface bound to a ClusterIP-only port
   * is reachable only from inside the cluster, so it gains little from TLS and
   * would otherwise need the certificate to carry a name that resolves in-cluster
   * as well as publicly.
   */
  tls?: boolean;

  /**
   * Declares that requests arriving here came from somewhere the public cannot
   * reach — an internal-only Service, a VPC-bound port.
   *
   * Trust is explicit rather than inferred from the name, because a surface that
   * shares a port with a public one is reachable by anyone regardless of what it
   * is called. `resolveSurfaces` warns when a trusted surface shares a port with
   * an untrusted one, which is the configuration that would quietly hand the
   * internet an internal principal.
   */
  trusted?: boolean;

  /** Whether this surface serves the proxying route pipeline. Default: false. */
  proxy?: boolean;
}

/** A surface with every default filled in. */
export interface ResolvedSurface {
  name: string;
  port: number;
  prefix: string;
  /** `false` when this surface opted out of server-wide TLS termination. */
  tls?: boolean;
  endpoints: ReadonlySet<ControlEndpoint>;
  /** Same selector form a route takes — several methods, and optional auth. */
  auth?: string | readonly string[] | false | { methods: readonly string[]; required?: boolean };
  trusted: boolean;
  proxy: boolean;
  /** True when this surface has a port to itself. */
  dedicated: boolean;
}

/** Normalise a prefix to a leading slash and no trailing slash. */
function normalizePrefix(prefix: string): string {
  const withSlash = prefix.startsWith('/') ? prefix : `/${prefix}`;
  return withSlash.length > 1 && withSlash.endsWith('/') ? withSlash.slice(0, -1) : withSlash;
}

export interface ResolveSurfacesInput {
  /** Explicit surface configuration. */
  surfaces?: Record<string, SurfaceConfig>;
  /** The proxy's main port, used by surfaces that do not name one. */
  proxyPort: number;
  /** Name of the surface that serves proxied traffic when none is declared. */
  defaultName?: string;

  /**
   * What the loaded routes can actually do. When given, a surface that lists no
   * `endpoints` of its own receives the ones these capabilities require — and
   * an endpoint nothing needs is not served at all.
   */
  capabilities?: RouteCapabilities;
}

/** What the loaded route handlers between them are able to do. */
export interface RouteCapabilities {
  /** Some route may hold a WebSocket or SSE connection. */
  messaging?: boolean;
  /**
   * Some route publishes through a cross-instance transport. Required for the
   * `publish` endpoint to exist at all — see `endpointsFor`.
   */
  pubsub?: boolean;
  /**
   * The browser tools are wanted without messaging: a session (mint or accept)
   * is configured, or `browserTools: true`. The served script carries
   * `gatecast.session()` and `gatecast.diagnose()` as well as the messaging
   * client, so `client` and `worker` are served — but not `message`, the
   * messaging write path.
   */
  browserTools?: boolean;
}

/**
 * Which of the needed endpoints belong to one surface.
 *
 * Backend-facing endpoints go to the surface declared `trusted`, when there is
 * one — `trusted` already means "not reachable from the public internet", which
 * is precisely the question, so no second concept is invented for it. With no
 * trusted surface everything lands on the surface that serves proxied traffic,
 * which is the single-surface shape, and the existing startup warning about an
 * ungated `publish` is what says so.
 */
function derivedFor(
  name: string,
  needed: ReadonlySet<ControlEndpoint>,
  trustedName: string | undefined,
  allNames: readonly string[],
): ControlEndpoint[] {
  const backendHost = trustedName ?? allNames[0];
  const frontendHost = allNames.find((n) => n !== trustedName) ?? allNames[0];
  return [...needed].filter((endpoint) =>
    BACKEND_ENDPOINTS.includes(endpoint) ? name === backendHost : name === frontendHost,
  );
}

/**
 * The control endpoints a set of route capabilities requires.
 *
 * Derivation, not configuration: which endpoints are needed follows from what
 * the routes do, and an endpoint nothing needs should not be reachable. The
 * proxy served an anonymous message bus on a telemetry hostname for exactly as
 * long as `publish` and `callback` existed on a deployment with no route using
 * them.
 */
export function endpointsFor(capabilities: RouteCapabilities): Set<ControlEndpoint> {
  const needed = new Set<ControlEndpoint>();

  // Topic publishing requires a transport, and deliberately so. Local fan-out is
  // not a standalone feature — it is the optimisation that skips a network hop
  // for the subscribers that happen to be on this pod, which is why every
  // transport excludes them (broadcast ones tag `_source` with the instance id
  // and drop their own echo; the directed one filters its own instance out of
  // the subscriber list). Serving `publish` without a transport would therefore
  // mean serving the optimisation with nothing to optimise: on any deployment
  // with more than one replica it silently reaches only the subscribers that
  // share a pod with the publisher. Absent beats silently lossy.
  if (capabilities.pubsub) needed.add('publish');

  // Readiness (ready.ts): every surface a load balancer or kubelet might probe.
  needed.add('ready');

  // The served script without messaging: sessions and diagnose.
  if (capabilities.browserTools) {
    needed.add('client');
    needed.add('worker');
  }

  if (!capabilities.messaging) return needed;

  // Browser-facing: the client bundle, the SharedWorker it starts, and the
  // client's write path.
  for (const endpoint of FRONTEND_ENDPOINTS) needed.add(endpoint);

  // Backend-facing, and NOT pub-sub-specific: `callback` is how a backend
  // service pushes a message to ONE browser connection — the basic
  // server-to-browser primitive, needed by any route holding a connection.
  needed.add('callback');
  return needed;
}

/**
 * Resolve surface configuration into a complete, validated set.
 *
 * Throws on configuration that cannot mean anything — two surfaces claiming the
 * same endpoint, an unknown endpoint name — because those are typos that would
 * otherwise show up as a 404 on an endpoint someone believed they had configured.
 */
export function resolveSurfaces(input: ResolveSurfacesInput): ResolvedSurface[] {
  const defaultName = input.defaultName ?? 'main';
  const declared = input.surfaces;

  // Nothing configured: one surface hosting everything, exactly as before.
  if (!declared || Object.keys(declared).length === 0) {
    return [{
      name: defaultName,
      port: input.proxyPort,
      prefix: DEFAULT_PREFIX,
      // Everything the routes need, on the one surface there is. With no
      // capabilities supplied the whole set is served, which is the pre-3.0
      // shape and what a caller passing hooks directly gets.
      endpoints: input.capabilities ? endpointsFor(input.capabilities) : new Set(CONTROL_ENDPOINTS),
      trusted: false,
      proxy: true,
      // Shares the proxy port by definition — it IS the proxy port. Marking it
      // dedicated would both spawn a redundant server on that port (EADDRINUSE)
      // and make callback URLs rewrite a port the caller set deliberately.
      dedicated: false,
    }];
  }

  const resolved: ResolvedSurface[] = [];

  // Endpoints a surface does not enumerate are derived from what the routes
  // need, and placed by AUDIENCE. That split is intrinsic — `publish` and
  // `callback` are called by backends, `client`/`worker`/`message` by browsers —
  // so it is a property of the endpoint, never of the deployment. What IS
  // deployment-specific is which address a backend can reach and a browser
  // cannot, and that is already declared: `trusted`.
  const needed = input.capabilities ? endpointsFor(input.capabilities) : undefined;
  const derivable = needed !== undefined
    && Object.values(declared).every((config) => config.endpoints === undefined);
  const trustedName = Object.entries(declared).find(([, c]) => c.trusted === true)?.[0];

  for (const [name, config] of Object.entries(declared)) {
    for (const endpoint of config.endpoints ?? []) {
      if (!CONTROL_ENDPOINTS.includes(endpoint)) {
        throw new Error(
          `Surface "${name}" lists unknown control endpoint "${endpoint}". ` +
            `Valid endpoints: ${CONTROL_ENDPOINTS.join(', ')}.`,
        );
      }
    }
    const port = config.port ?? input.proxyPort;
    resolved.push({
      name,
      port,
      prefix: normalizePrefix(config.prefix ?? DEFAULT_PREFIX),
      endpoints: new Set(
        config.endpoints
          ?? (derivable ? derivedFor(name, needed!, trustedName, Object.keys(declared)) : []),
      ),
      auth: config.auth,
      trusted: config.trusted === true,
      proxy: config.proxy === true,
      tls: config.tls,
      dedicated: port !== input.proxyPort,
    });
  }

  // An endpoint hosted twice has no defined winner; a typo here would surface as
  // a mystery 404 rather than as the configuration error it is.
  const owner = new Map<ControlEndpoint, string>();
  for (const surface of resolved) {
    for (const endpoint of surface.endpoints) {
      const existing = owner.get(endpoint);
      if (existing) {
        throw new Error(
          `Control endpoint "${endpoint}" is claimed by both surface "${existing}" and ` +
            `surface "${surface.name}". Each endpoint belongs to exactly one surface.`,
        );
      }
      owner.set(endpoint, surface.name);
    }
  }

  // Exactly one surface serves proxied traffic. `find` would silently take the
  // first, leaving the second declared-but-inert — a wrong answer with no error.
  const proxying = resolved.filter((surface) => surface.proxy);
  if (proxying.length > 1) {
    throw new Error(
      `Surfaces ${proxying.map((s) => `"${s.name}"`).join(', ')} all set \`proxy: true\`, but ` +
        `only one surface can serve proxied traffic. Pick one; the others host control ` +
        `endpoints only.`,
    );
  }

  // ⚠ Proxied traffic is served on the PROXY port. A proxying surface given a
  // port of its own left both ports refusing it — nothing served, nothing said.
  const dedicatedProxy = proxying.find((surface) => surface.dedicated);
  if (dedicatedProxy) {
    throw new Error(
      `Surface "${dedicatedProxy.name}" sets \`proxy: true\` and its own port ${dedicatedProxy.port}, but ` +
        `proxied traffic is served on the proxy port ${input.proxyPort}. Drop its \`port\`, or set ` +
        `\`proxy\` on a surface without one.`,
    );
  }

  // Two surfaces may share a port AND a prefix. That is not ambiguous: dispatch
  // is by endpoint, and the check above already guarantees each endpoint has
  // exactly one owner. It is how `controlPath: { backend: 3001, frontend: 3001 }`
  // expresses itself — one port serving both groups.

  return resolved;
}

/**
 * Ports needing their own `http.Server` — everything but the proxy port.
 *
 * A surface sharing the proxy port must never appear here: binding a second
 * server to it is EADDRINUSE, and the proxy's own server already serves it.
 */
export function dedicatedPorts(surfaces: readonly ResolvedSurface[]): number[] {
  return Array.from(
    new Set(surfaces.filter((surface) => surface.dedicated).map((surface) => surface.port)),
  ).sort((a, b) => a - b);
}

/**
 * The surfaces bound to `port`, LONGEST prefix first — `/_/ingest` must be
 * tried before `/_`, or the shorter prefix swallows its requests.
 */
export function surfacesOn(surfaces: readonly ResolvedSurface[], port: number): ResolvedSurface[] {
  return surfaces
    .filter((surface) => surface.port === port)
    .sort((a, b) => b.prefix.length - a.prefix.length);
}

/**
 * Which control endpoint `url` addresses on `surface`, if it hosts it.
 *
 * ⚠ The query is cut for `publish` (a topic) and the connection paths, but
 * `client`/`worker`/`config` match the WHOLE url — as the dispatcher does.
 */
export function controlEndpointAt(url: string, surface: ResolvedSurface): ControlEndpoint | undefined {
  const { prefix, endpoints } = surface;
  const hosted = (endpoint: ControlEndpoint): ControlEndpoint | undefined =>
    endpoints.has(endpoint) ? endpoint : undefined;
  if (parsePublishPath(url, prefix) !== null) return hosted('publish');
  // A pod-addressed URL names the endpoint after its tag (docs/CLUSTER.md).
  const routed = parseRoutedPath(url, prefix);
  if (routed) {
    const endpoint = routedEndpoint(routed.rest);
    return ROUTABLE_ENDPOINTS.includes(endpoint) ? hosted(endpoint as ControlEndpoint) : undefined;
  }
  const parsed = parseProxyPath(url, prefix);
  if (parsed) return hosted(parsed.type);
  // The peer transport's listener (docs/PEER-TRANSPORT.md) rides on the
  // surface hosting `callback`: other instances already reach that one.
  if (url === `${prefix}${PEER_PATH}` || url.startsWith(`${prefix}${PEER_PATH}?`)) return hosted('callback');
  const bundle = bundlePath(url, prefix);
  if (bundle) return hosted(bundle.endpoint);
  if (url === `${prefix}/config`) return hosted('config');
  if (url === `${prefix}/ready` || url.startsWith(`${prefix}/ready?`)) return hosted('ready');
  return undefined;
}

/**
 * A control path belonging to a surface bound to ANOTHER port — refused rather
 * than proxied, since forwarding it would hand control-plane traffic to an
 * upstream backend. Without this, moving `publish` to its own port leaves the
 * old URL falling through to the proxying pipeline.
 *
 * ⚠ Only endpoints that surface HOSTS — see `surface-routing.test.ts`. A
 * control-SHAPED path under a prefix whose surface does not host that endpoint
 * (`/_api/client.js` where `_api` serves no client bundle) is ordinary proxy
 * traffic, because the prefix scopes the namespace to its own surface. This
 * used to refuse ANY publish-shaped path regardless, which contradicted that;
 * and it ignored `config`, so an operator endpoint moved to its own port was
 * forwarded upstream from the others. Rust twin:
 * `gatecast_core::surfaces::is_control_path_elsewhere`.
 *
 * When NO surface hosts an endpoint the path is FORWARDED, not refused — the
 * startup warning says so.
 */
export function isControlPathElsewhere(url: string, surfaces: readonly ResolvedSurface[], port: number): boolean {
  return surfaces.some((surface) => surface.port !== port && controlEndpointAt(url, surface) !== undefined);
}

/** The surface hosting a given control endpoint, if any. */
export function surfaceFor(
  surfaces: readonly ResolvedSurface[],
  endpoint: ControlEndpoint,
): ResolvedSurface | undefined {
  return surfaces.find((surface) => surface.endpoints.has(endpoint));
}

/**
 * Warn about configurations that are legal but almost certainly not intended.
 *
 * Kept separate from the throwing validation above: these are judgement calls
 * about exposure rather than statements that cannot be executed, and a deployment
 * may have a reason. They are loud because the failure mode is silent.
 */
export function warnAboutSurfaces(surfaces: readonly ResolvedSurface[], pathFilter?: { allows(url: string): boolean; status: number }): string[] {
  const warnings: string[] = [];
  const pfx = logPrefix();

  for (const surface of surfaces) {
    if (!surface.trusted) continue;

    const sharing = surfaces.filter(
      (other) => other !== surface && other.port === surface.port && !other.trusted,
    );
    if (sharing.length > 0) {
      warnings.push(
        `${pfx}: surface "${surface.name}" is marked trusted but shares port ${surface.port} ` +
          `with untrusted surface(s) ${sharing.map((s) => `"${s.name}"`).join(', ')}. ` +
          `Anything that can reach that port can reach "${surface.name}", so the trust is ` +
          `not real — give it its own port.`,
      );
    }
    if (surface.proxy) {
      warnings.push(
        `${pfx}: surface "${surface.name}" is marked trusted and also serves proxied traffic. ` +
          `A surface that accepts public proxy requests should not be trusted.`,
      );
    }
  }

  const unreachable = surfaces.filter((s) => s.endpoints.size === 0 && !s.proxy);
  for (const surface of unreachable) {
    warnings.push(
      `${pfx}: surface "${surface.name}" hosts no endpoints and does not proxy — it will ` +
        `answer nothing.`,
    );
  }

  for (const endpoint of CONTROL_ENDPOINTS) {
    // ⚠ An OPERATOR endpoint absent is the DEFAULT, not a problem. `config`
    // changes how requests are served, so it is opt-in per surface — warning
    // that it is not hosted would fire on every boot of every deployment and
    // teach readers that this whole section is noise, which is expensive
    // because the other warnings here are real.
    if (OPERATOR_ENDPOINTS.includes(endpoint)) continue;
    if (!surfaceFor(surfaces, endpoint)) {
      // Refused by the path filter on every surface's prefix: not forwarded.
      const prefixes = [...new Set(surfaces.map((s) => s.prefix))];
      if (pathFilter && prefixes.every((p) => !pathFilter.allows(`${p}/${endpoint}/probe`) && !pathFilter.allows(`${p}/${endpoint}`))) {
        warnings.push(`${pfx}: no surface hosts the "${endpoint}" endpoint, and the path filter refuses it (${pathFilter.status}).`);
        continue;
      }
      // ⚠ "not served" rather than "unavailable". The old wording read as
      // "refused", and an operator auditing an environment would conclude the
      // path was closed. It is not: a control path no surface hosts falls
      // through to the PROXYING pipeline and is forwarded to the backend, so
      // `/_/publish` reaches upstream with that path. Harmless against a
      // backend that has no such route, and the route's own auth still applies
      // — but it is forwarding, not refusal, and the summary has to say which.
      warnings.push(
        `${pfx}: no surface hosts the "${endpoint}" endpoint — it is not served here, and a `
          + `request to that path is FORWARDED to the backend rather than refused.`,
      );
    }
  }

  return warnings;
}



/** One of the browser bundles' paths, parsed (`bundlePath`). */
export interface BundlePath {
  endpoint: 'client' | 'worker';
  /** `client.d.ts`, the client's types, rather than a script. */
  types: boolean;
  /** The content hash in a versioned path (`client.<hash>.js`), when it has one. */
  hash?: string;
  /** `frame.html` (or `frame`): the page a cross-origin app embeds to reach the worker (`frameHtml`). */
  frame?: boolean;
  /**
   * `yjs.js` (or `yjs`, `yjs.<hash>.js`): the embedded Yjs a served client
   * loads for `client.collab(topic)` with no adapter. Hosted with the client.
   */
  yjs?: boolean;
}

/**
 * The frame page (docs/SHARED-CONNECTION.md, case 2): a page on another
 * origin embeds it hidden as `<prefix>/frame.html?origin=<its origin>`; it
 * starts the gateway's SharedWorker (`workerFile`, beside it) and hands the
 * worker's port to the parent, posting ONLY to the origin named — a parent
 * that is not that origin never receives it. `frame-ancestors` (`frameCsp`)
 * keeps any origin off the allowlist from embedding it at all. Rust twin:
 * `gatecast_core::surfaces::frame_html`, held to `test/fixtures/frame.json`.
 */
export function frameHtml(workerFile: string): string {
  return '<!doctype html><meta charset="utf-8"><title>gatecast</title><script>'
    + '(function(){var o=new URLSearchParams(location.search).get("origin");'
    + 'if(!o||parent===window)return;'
    + `var w=new SharedWorker(${JSON.stringify('./' + workerFile)},{name:"gatecast"});`
    + 'parent.postMessage({gatecast:"frame-port"},o,[w.port]);})();'
    + '</script>';
}

/**
 * The frame's Content-Security-Policy: only the allowlisted origins may embed
 * it, it runs only its own inline script and its own worker. Undefined — the
 * frame is not served — when there is no allowlist, or it admits any origin
 * (`*`): a frame any site could embed would lend it the user's connection.
 */
export function frameCsp(allowedOrigins: readonly string[]): string | undefined {
  if (allowedOrigins.length === 0 || allowedOrigins.includes('*')) return undefined;
  return `default-src 'none'; script-src 'unsafe-inline'; worker-src 'self'; frame-ancestors ${allowedOrigins.join(' ')}`;
}

/** A versioned bundle's hash: 16 lowercase hex digits (`bundleHash`). */
const BUNDLE_HASH = /^[0-9a-f]{16}$/;

/**
 * Which browser bundle a path names, the WHOLE url (no query), or undefined:
 * `<prefix>/client`, `client.js`, `client.<hash>.js`, `client.d.ts`,
 * `client.<hash>.d.ts`, `worker`, `worker.js`, `worker.<hash>.js`, `yjs`,
 * `yjs.js`, `yjs.<hash>.js`. A hash is
 * 16 lowercase hex digits; anything else is not a bundle path. Rust twin:
 * `gatecast_core::surfaces::bundle_path`, held to `test/fixtures/bundle-paths.json`.
 */
export function bundlePath(url: string, prefix: string): BundlePath | undefined {
  if (!url.startsWith(prefix + '/')) return undefined;
  const file = url.slice(prefix.length + 1);
  // The embedded Yjs is the client's: hosted with it.
  if (file === 'yjs' || file === 'yjs.js') return { endpoint: 'client', types: false, yjs: true };
  if (file.startsWith('yjs.') && file.endsWith('.js')) {
    const hash = file.slice('yjs.'.length, -'.js'.length);
    return BUNDLE_HASH.test(hash) ? { endpoint: 'client', types: false, yjs: true, hash } : undefined;
  }
  // The frame is the worker's, for a page on another origin: hosted with it.
  if (file === 'frame' || file === 'frame.html' || file.startsWith('frame.html?') || file.startsWith('frame?')) {
    return { endpoint: 'worker', types: false, frame: true };
  }
  for (const endpoint of ['client', 'worker'] as const) {
    if (file === endpoint) return { endpoint, types: false };
    if (!file.startsWith(endpoint + '.')) continue;
    let rest = file.slice(endpoint.length + 1);
    let types = false;
    if (endpoint === 'client' && rest.endsWith('d.ts')) {
      types = true;
      rest = rest.slice(0, -'d.ts'.length);
    } else if (rest.endsWith('js')) {
      rest = rest.slice(0, -'js'.length);
    } else {
      return undefined;
    }
    if (rest === '') return { endpoint, types };
    if (!rest.endsWith('.')) return undefined;
    const hash = rest.slice(0, -1);
    return BUNDLE_HASH.test(hash) ? { endpoint, types, hash } : undefined;
  }
  return undefined;
}
