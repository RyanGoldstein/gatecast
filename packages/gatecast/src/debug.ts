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

/** Whether `NODE_DEBUG=gatecast` is on (the native addon is told at load). */
function debugEnabled(): boolean {
  return base.enabled;
}

export { debug, debugEnabled };
