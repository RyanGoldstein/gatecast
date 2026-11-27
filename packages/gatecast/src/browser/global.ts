/**
 * The served script (`/_proxy/client`): the client as `window.MessageClient`,
 * for a page that loads it with a <script> tag. Bundled as an IIFE by
 * `browser-bundle.ts`. Apps that bundle their own code import
 * `gatecast/client` instead (index.ts), which installs nothing.
 */
import { MessageClient, type MessageClientOptions } from './client';

/**
 * The gateway that served this script — so a page needs no `baseUrl` for the
 * gateway it loaded the client from (its own origin, when same-origin). Only a
 * baseUrl never given is defaulted: an explicit `''` still means "not known
 * yet", for a page that sets it later.
 */
const servedFrom = ((): string | undefined => {
  try {
    const script = typeof document !== 'undefined' ? document.currentScript as HTMLScriptElement | null : null;
    if (script?.src) return new URL(script.src, location.href).origin;
    return typeof location !== 'undefined' && /^https?:$/.test(location.protocol) ? location.origin : undefined;
  } catch {
    return undefined;
  }
})();

const withServedBase = (options?: MessageClientOptions): MessageClientOptions | undefined =>
  servedFrom && options?.baseUrl === undefined ? { ...options, baseUrl: servedFrom } : options;

class ServedMessageClient extends MessageClient {
  constructor(options?: MessageClientOptions) {
    super(withServedBase(options));
  }
}
const init = MessageClient.init;
MessageClient.init = (pathOrOptions?: string | MessageClientOptions, options?: MessageClientOptions) =>
  typeof pathOrOptions === 'string'
    ? init(pathOrOptions, withServedBase(options) ?? (servedFrom ? { baseUrl: servedFrom } : undefined))
    : init(withServedBase(pathOrOptions));

const target = (typeof globalThis !== 'undefined' ? globalThis : self) as unknown as Record<string, unknown>;
target.MessageClient = ServedMessageClient;

declare const module: { exports: unknown } | undefined;
if (typeof module !== 'undefined' && module.exports) {
  module.exports = ServedMessageClient;
}
