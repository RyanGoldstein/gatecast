/** A plugin that does nothing — the per-call cost of a plugin (docs/PERFORMANCE.md). */
import { definePlugin, next } from 'gatecast/plugin';

export default definePlugin({
  name: 'noop',
  host: 'portable',
  onRequest: () => next,
});
