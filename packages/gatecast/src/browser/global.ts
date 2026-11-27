/**
 * The served script (`/_proxy/client`): the client as `window.MessageClient`,
 * for a page that loads it with a <script> tag. Bundled as an IIFE by
 * `browser-bundle.ts`. Apps that bundle their own code import
 * `gatecast/client` instead (index.ts), which installs nothing.
 */
import { MessageClient } from './client';

const target = (typeof globalThis !== 'undefined' ? globalThis : self) as unknown as Record<string, unknown>;
target.MessageClient = MessageClient;

declare const module: { exports: unknown } | undefined;
if (typeof module !== 'undefined' && module.exports) {
  module.exports = MessageClient;
}
