/**
 * The served script (`/_/client.js`): everything a page needs from its
 * gateway, as `window.gatecast` —
 *
 *   gatecast.MessageClient   real-time messaging (and Message, Channel, …)
 *   gatecast.session()       the page's session token: minted, handed to each
 *                            host, kept fresh, cleared on sign-out
 *   gatecast.diagnose()      what works between this page and its gateways
 *   gatecast.interceptFetch() matching fetch calls over the socket (createFetch)
 *   gatecast.yjsAdapter()    a Yjs document for `client.collab(topic, adapter)`
 *   gatecast.coversTracker() the `covers` rule, for an app's own state loop
 *   gatecast.createDeduper(), createTabChannel(), loadYjs()   building blocks
 *                            of direct and tab delivery and the embedded Yjs
 *   gatecast.isPubSubError(), toBase64(), fromBase64()   small helpers
 *   gatecast.served          the gateway that served this script
 *
 * Bundled as an IIFE by `browser-bundle.ts`. `window.MessageClient` stays as
 * an alias of `gatecast.MessageClient`. Apps that bundle their own code import
 * `gatecast/client` instead (index.ts), which installs nothing.
 */
import { MessageClient, Message, Channel, yjsAdapter, COLLAB_ORIGIN, COLLAB_CONTENT_TYPE, COLLAB_GZIP_CONTENT_TYPE, coversTracker, isPubSubError, toBase64, fromBase64, createDeduper, createTabChannel, tabChannelName, formatMid, parseMid, loadYjs, setYjsLoader, scriptYjsLoader, type MessageClientOptions } from './client';
import * as shared from './shared';
const { SharedConnection } = shared;
import { servedBase } from './served';
import { createSession, type Session, type SessionOptions } from './session';
import { diagnose, type DiagnoseOptions } from './diagnose';
import { createFetch, interceptFetch } from './fetch';

declare const __CONTROL_PREFIX__: string;
declare const __DEFAULT_PATH__: string;
const servedPrefix = typeof __CONTROL_PREFIX__ !== 'undefined' ? __CONTROL_PREFIX__ : '/_';
const servedPath = typeof __DEFAULT_PATH__ !== 'undefined' ? __DEFAULT_PATH__ : '/';

const servedFrom = servedBase(
  typeof document !== 'undefined' ? (document.currentScript as HTMLScriptElement | null)?.src || undefined : undefined,
  typeof location !== 'undefined' ? location.href : undefined,
  servedPrefix,
);
const served = servedFrom === undefined ? undefined : { baseUrl: servedFrom, prefix: servedPrefix, path: servedPath };

// `client.collab(topic)` with no adapter: the gateway's embedded Yjs
// (`<prefix>/yjs.js`, a separate asset), loaded the first time it is needed.
if (servedFrom !== undefined) setYjsLoader(scriptYjsLoader(`${servedFrom}${servedPrefix}/yjs.js`));

const withServedBase = (options?: MessageClientOptions): MessageClientOptions | undefined =>
  servedFrom && options?.baseUrl === undefined ? { ...options, baseUrl: servedFrom } : options;

class ServedMessageClient extends MessageClient {
  /** The gateway that served this script (`ServedInfo`): what a page needs given only the script's URL. */
  static readonly served = served;
  constructor(options?: MessageClientOptions) {
    super(withServedBase(options));
  }
}
const init = MessageClient.init;
MessageClient.init = (pathOrOptions?: string | MessageClientOptions, options?: MessageClientOptions) =>
  typeof pathOrOptions === 'string'
    ? init(pathOrOptions, withServedBase(options) ?? (servedFrom ? { baseUrl: servedFrom } : undefined))
    : init(withServedBase(pathOrOptions));

/** The gateway that served this script, first, then the page's own hosts — each once. */
const withServedHost = (hosts: readonly string[] | undefined): string[] =>
  [...new Set([...(servedFrom ? [servedFrom] : []), ...(hosts ?? [])].map((h) => h.replace(/\/+$/, '')))];

let pageSession: Session | null = null;
let pageSessionKey = '';

/**
 * The page's session. The first call creates it (the gateway that served this
 * script is always one of its hosts); a later call with the same options
 * returns it, and with different ones replaces it. No options: the current
 * one, or a new one over the served gateway alone.
 */
function session(options?: SessionOptions): Session {
  const resolved: SessionOptions = { prefix: servedPrefix, ...options, hosts: withServedHost(options?.hosts) };
  const key = JSON.stringify([resolved.mintUrl ?? '', resolved.prefix, [...(resolved.hosts ?? [])].sort()]);
  if (pageSession && (options === undefined || key === pageSessionKey)) return pageSession;
  pageSession?.close();
  pageSession = createSession(resolved);
  pageSessionKey = key;
  return pageSession;
}

const gatecast = {
  MessageClient: ServedMessageClient,
  Message,
  Channel,
  SharedConnection,
  /** The shared connection's pieces (docs/SHARED-CONNECTION.md, "As an SDK"). */
  shared,
  session,
  createSession: (options?: SessionOptions): Session =>
    createSession({ prefix: servedPrefix, ...options, hosts: withServedHost(options?.hosts) }),
  diagnose: (options?: DiagnoseOptions) =>
    diagnose({
      prefix: servedPrefix,
      session: pageSession ?? undefined,
      client: MessageClient.instance,
      ...options,
      hosts: withServedHost(options?.hosts ?? (pageSession ? Object.keys(pageSession.state.hosts) : undefined)),
    }),
  createFetch,
  interceptFetch,
  /** Collaborative editing (docs/LEADERSHIP.md): a Yjs document as `client.collab()`'s adapter, given the page's own Yjs. */
  yjsAdapter,
  COLLAB_ORIGIN,
  /** The content types of collab updates (plain and gzipped), for an app's own topic listeners to skip them. */
  COLLAB_CONTENT_TYPE,
  COLLAB_GZIP_CONTENT_TYPE,
  /** The `covers` rule for an app's own state loop on `client.leadership()` (docs/LEADERSHIP.md). */
  coversTracker,
  /** Each message once, by its `mid` (README, "Helpers"): what the client uses for every topic delivery. */
  createDeduper,
  /** Publishes between this browser's tabs without a shared connection (docs/SHARED-CONNECTION.md). */
  createTabChannel,
  tabChannelName,
  formatMid,
  parseMid,
  /** The embedded Yjs (`<prefix>/yjs.js`), loaded on demand: what `collab(topic)` with no adapter uses. */
  loadYjs,
  setYjsLoader,
  /** Whether an error is a pub-sub error, of a given code (README, "Errors"). */
  isPubSubError,
  /** Bytes as base64 and back, as the wire's `dataBase64`. */
  toBase64,
  fromBase64,
  served,
};

const target = (typeof globalThis !== 'undefined' ? globalThis : self) as unknown as Record<string, unknown>;
target.gatecast = gatecast;
target.MessageClient = ServedMessageClient;
// Globals only: this file is a browser script. Code that imports the client
// uses the `gatecast/client` module.
