'use client';

import { useState, useEffect, useRef } from 'react';
import type { ReactNode } from 'react';
import { MessageClientContext } from './context';
import type { MessageClientContextValue } from './context';
import type { IMessageClientConstructor, ISession, MessageClientOptions, SessionOptions } from './types';

export interface MessageClientProviderProps {
  /** Base URL of the proxy server (e.g. "" for same-origin or "https://proxy.example.com"). Not needed with `scriptUrl`. */
  baseUrl?: string | undefined;
  /**
   * The gateway's served script, e.g. `https://messages.example.com/_/client.js`.
   * Loaded as is, and everything else — the gateway's base URL, its control
   * prefix, its connection path — comes from the script (`MessageClient.served`),
   * so this one URL is the whole configuration. `baseUrl` and `controlPath` are
   * ignored with it.
   */
  scriptUrl?: string;
  /** Control endpoint path prefix (without leading slash). Default: '_'. */
  controlPath?: string;
  /** When true (default), connection hooks create live connections. Set to false to load the client script without connecting. */
  enabled?: boolean;
  /**
   * Credential for the connection.
   *
   * Pass a **function** rather than a string wherever the token can change:
   * neither `EventSource` nor `WebSocket` can set headers, so the credential is
   * read at connect time and again on every reconnect. A string is pinned to the
   * value it had when the provider mounted, which will outlive a refresh.
   */
  token?: MessageClientOptions['token'];
  /** How to present the token. Default: `auto` (subprotocol on WS, query on SSE). */
  tokenTransport?: MessageClientOptions['tokenTransport'];
  /** Query parameter for `query` transport. Default: `access_token`. */
  tokenQueryParam?: string;
  /** Subprotocol prefix for `subprotocol` transport. Default: `bearer.`. */
  tokenSubprotocolPrefix?: string;
  /** Send cookies on a cross-origin SSE connection. */
  withCredentials?: boolean;
  /**
   * Where the connection is opened. Default: the path the gateway built into
   * its script, or `/`. An attached gateway (`attachGateway`) listens on
   * `/_` by default.
   */
  path?: string;
  /**
   * The client class to use, imported from `gatecast/client` — bundled with the
   * app instead of loaded from the gateway's `/{controlPath}/client.js`. With
   * it, `baseUrl` may be `""` or omitted (same origin) and no script is
   * injected. Without it, the script is loaded as before.
   */
  client?: IMessageClientConstructor;
  /**
   * Session tokens for the connection and for `useSession()`. Options: the
   * served script's page session (`gatecast.session(options)`), with the
   * gateway that served it always among the hosts. An instance: used as is —
   * the way with a bundled `client` (`createSession` from `gatecast/client`).
   *
   * Followed when it changes — signing in or out without a reload: the
   * connection is made again with the new session. An instance is compared by
   * identity, options by value (their functions are not compared), so a new
   * object literal with the same options on every render changes nothing.
   */
  session?: SessionOptions | ISession;
  children: ReactNode;
}

function isSession(s: unknown): s is ISession {
  return s != null && typeof (s as ISession).ready === 'function';
}

/** What identifies a `session` prop: an instance by identity, options by value. */
function sessionKeyOf(s: SessionOptions | ISession | undefined): unknown {
  if (!s) return null;
  return isSession(s) ? s : JSON.stringify(s);
}

/** Check whether window.MessageClient is the real client (has .init) vs our stub */
function isRealClient(mc: unknown): mc is IMessageClientConstructor {
  return mc != null && typeof (mc as IMessageClientConstructor).init === 'function';
}

export function MessageClientProvider({
  baseUrl,
  scriptUrl,
  controlPath,
  enabled = true,
  token,
  tokenTransport,
  tokenQueryParam,
  tokenSubprotocolPrefix,
  withCredentials,
  path,
  client,
  session,
  children,
}: MessageClientProviderProps) {
  const normalizedBaseUrl = scriptUrl ? undefined : baseUrl?.replace(/\/$/, '');
  const [deferredBaseUrl, setDeferredBaseUrl] = useState<string>();
  const activeBaseUrl = normalizedBaseUrl || deferredBaseUrl;
  const prefix = controlPath ?? '_';

  // Held in a ref so a new inline `token` function on re-render does not retrigger
  // the load effect — the client calls it lazily at connect time either way.
  const credentials = useRef<Partial<MessageClientOptions>>({});
  credentials.current = { token, tokenTransport, tokenQueryParam, tokenSubprotocolPrefix, withCredentials, ...(path ? { path } : {}) };
  const sessionProp = useRef(session);
  sessionProp.current = session;
  const sessionKey = sessionKeyOf(session);
  /** The session the client was initialised with (its key); null before the first init. */
  const initialisedWith = useRef<{ key: unknown } | null>(null);

  /** The session to use, once the client is there: an instance as is; options through the served script. */
  const resolveSession = (): ISession | null => {
    const s = sessionProp.current;
    if (!s) return null;
    if (isSession(s)) return s;
    if (typeof window !== 'undefined' && window.gatecast) return window.gatecast.session(s);
    console.warn('[gatecast] session options need the served script; with a bundled client pass a session from createSession');
    return null;
  };
  /** The init options: the credentials, and the session when there is one. */
  const initOptions = (): { options: Partial<MessageClientOptions>; session: ISession | null } => {
    initialisedWith.current = { key: sessionKeyOf(sessionProp.current) };
    const s = resolveSession();
    return { options: { ...credentials.current, ...(s ? { session: s } : {}) }, session: s };
  };

  const [value, setValue] = useState<MessageClientContextValue>({
    MessageClient: null,
    isReady: false,
    error: null,
    enabled,
    baseUrl: activeBaseUrl,
  });
  // Tracks which baseUrl we loaded client.js from (undefined = not yet loaded by us)
  const loadedFromRef = useRef<string | undefined>(undefined);

  // A bundled client (`gatecast/client`): initialise it directly — no script,
  // no window global.
  useEffect(() => {
    if (!client) return;
    // Same origin, spelled out: the client treats an empty baseUrl as "not
    // configured yet" and will not connect.
    const base = normalizedBaseUrl || window.location.origin;
    const { options, session: s } = initOptions();
    client.init({ baseUrl: base, controlPrefix: prefix, ...options });
    setValue({ MessageClient: client, isReady: true, error: null, enabled, baseUrl: base, session: s });
  }, [client, normalizedBaseUrl, prefix, enabled]);

  // When no baseUrl is configured, install a stub on window.MessageClient
  // with a baseUrl setter that triggers deferred script loading.
  useEffect(() => {
    if (client || scriptUrl) return;
    if (activeBaseUrl) return;
    if (isRealClient(window.MessageClient)) return;

    const stub = {};
    Object.defineProperty(stub, 'baseUrl', {
      set(url: string) { setDeferredBaseUrl(url.replace(/\/$/, '')); },
      configurable: true,
    });
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    (window as any).MessageClient = stub;

    return () => {
      if (!isRealClient(window.MessageClient)) {
        // eslint-disable-next-line @typescript-eslint/no-explicit-any
        delete (window as any).MessageClient;
      }
    };
  }, [activeBaseUrl, scriptUrl]);

  // `scriptUrl`: load the script itself; it knows its gateway.
  useEffect(() => {
    if (client || !scriptUrl) return;
    const ready = () => {
      const served = window.MessageClient.served;
      // The script fills the base URL in itself (`served.baseUrl`).
      const { options, session: s } = initOptions();
      window.MessageClient.init({ ...options });
      setValue({ MessageClient: window.MessageClient, isReady: true, error: null, enabled, baseUrl: served?.baseUrl, session: s });
    };
    if (isRealClient(window.MessageClient) && (loadedFromRef.current === undefined || loadedFromRef.current === scriptUrl)) {
      loadedFromRef.current = scriptUrl;
      ready();
      return;
    }
    loadedFromRef.current = scriptUrl;
    const script = document.createElement('script');
    script.src = scriptUrl;
    script.async = true;
    script.onload = () => {
      if (isRealClient(window.MessageClient)) ready();
      else setValue({ MessageClient: null, isReady: false, error: new Error('MessageClient not found on window after script load'), enabled: false, baseUrl: undefined });
    };
    script.onerror = () => {
      setValue({ MessageClient: null, isReady: false, error: new Error(`Failed to load MessageClient script: ${scriptUrl}`), enabled: false, baseUrl: undefined });
    };
    document.head.appendChild(script);
  }, [scriptUrl, enabled, client]);

  // Load client.js when we have a baseUrl
  useEffect(() => {
    if (client || scriptUrl) return;
    if (!activeBaseUrl) return;

    // Real client already available and loaded from this baseUrl (or pre-loaded via script tag) — just re-init
    if (isRealClient(window.MessageClient) && (!loadedFromRef.current || loadedFromRef.current === activeBaseUrl)) {
      loadedFromRef.current = activeBaseUrl;
      const { options, session: s } = initOptions();
      window.MessageClient.init({ baseUrl: activeBaseUrl, ...options });
      setValue({ MessageClient: window.MessageClient, isReady: true, error: null, enabled, baseUrl: activeBaseUrl, session: s });
      return;
    }

    // Load (or reload from a different baseUrl) client.js
    loadedFromRef.current = activeBaseUrl;

    const src = `${activeBaseUrl}/${prefix}/client.js`;
    const script = document.createElement('script');
    script.src = src;
    script.async = true;

    script.onload = () => {
      if (isRealClient(window.MessageClient)) {
        const { options, session: s } = initOptions();
        window.MessageClient.init({ baseUrl: activeBaseUrl, ...options });
        setValue({ MessageClient: window.MessageClient, isReady: true, error: null, enabled, baseUrl: activeBaseUrl, session: s });
      } else {
        setValue({ MessageClient: null, isReady: false, error: new Error('MessageClient not found on window after script load'), enabled: false, baseUrl: activeBaseUrl });
      }
    };

    script.onerror = () => {
      setValue({ MessageClient: null, isReady: false, error: new Error(`Failed to load MessageClient script: ${src}`), enabled: false, baseUrl: activeBaseUrl });
    };

    document.head.appendChild(script);
  }, [activeBaseUrl, enabled, prefix, client, scriptUrl]);

  // A `session` prop that changes once the client is up (signing in without a
  // reload): the client takes its session — and the cookie transport — when the
  // connection is created, so the connection is made again with the new one.
  // The hooks follow the context's `session`.
  useEffect(() => {
    const MC = value.MessageClient;
    if (!value.isReady || !MC || !initialisedWith.current) return;
    if (initialisedWith.current.key === sessionKeyOf(sessionProp.current)) return;
    const { options, session: s } = initOptions();
    MC.destroy();
    // The base URL as the first init gave it: a script from `scriptUrl` fills its own in.
    MC.init({ ...(scriptUrl ? {} : { baseUrl: value.baseUrl }), ...(client ? { controlPrefix: prefix } : {}), ...options });
    setValue((prev) => ({ ...prev, session: s }));
  }, [sessionKey, value.isReady, value.MessageClient]);

  // Update enabled flag if it changes after initial load
  useEffect(() => {
    setValue((prev) => {
      if (prev.enabled === enabled) return prev;
      return { ...prev, enabled };
    });
  }, [enabled]);

  return <MessageClientContext.Provider value={value}>{children}</MessageClientContext.Provider>;
}
