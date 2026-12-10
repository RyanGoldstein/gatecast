import { debuglog } from 'node:util';
import { timestampPrefix } from './log.js';

const base = debuglog('gatecast');

/**
 * `NODE_DEBUG=gatecast` lines. With `logTimestamps`, the time follows Node's
 * own `GATECAST <pid>:` prefix.
 */
function debug(format: string, ...args: unknown[]): void {
  if (!base.enabled) return;
  const stamp = timestampPrefix();
  base(stamp ? `${stamp}${format}` : format, ...args);
}

export { debug };
