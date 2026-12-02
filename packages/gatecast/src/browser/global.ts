/**
 * The served script (`/_/client`): the client as `window.MessageClient`,
 * for a page that loads it with a <script> tag. Bundled as an IIFE by
 * `browser-bundle.ts`. Apps that bundle their own code import
 * `gatecast/client` instead (index.ts), which installs nothing.
 */
import { MessageClient, type MessageClientOptions } from './client';
import { servedBase } from './served';

declare const __CONTROL_PREFIX__: string;
declare const __DEFAULT_PATH__: string;
const servedPrefix = typeof __CONTROL_PREFIX__ !== 'undefined' ? __CONTROL_PREFIX__ : '/_';
const servedPath = typeof __DEFAULT_PATH__ !== 'undefined' ? __DEFAULT_PATH__ : '/';

const servedFrom = servedBase(
  typeof document !== 'undefined' ? (document.currentScript as HTMLScriptElement | null)?.src || undefined : undefined,
  typeof location !== 'undefined' ? location.href : undefined,
  servedPrefix,
);

const withServedBase = (options?: MessageClientOptions): MessageClientOptions | undefined =>
  servedFrom && options?.baseUrl === undefined ? { ...options, baseUrl: servedFrom } : options;

class ServedMessageClient extends MessageClient {
  /** The gateway that served this script (`ServedInfo`): what a page needs given only the script's URL. */
  static readonly served = servedFrom === undefined ? undefined : { baseUrl: servedFrom, prefix: servedPrefix, path: servedPath };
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
