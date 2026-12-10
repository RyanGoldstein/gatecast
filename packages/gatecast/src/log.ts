let _prefix = 'gatecast';

export function setLogPrefix(prefix: string): void {
  _prefix = prefix;
}

export function logPrefix(): string {
  return _prefix;
}

/**
 * Where gatecast's own lines go (`ServerOptions.logger`): an application that
 * logs JSON (Powertools, pino, …) passes its logger, and gatecast's lines —
 * the startup summary, drains, errors — join its stream instead of the
 * console. Unset: the console, as always. ⇄ Rust `gatecast_core::log::set_logger`.
 */
export interface GatecastLogger {
  info(message: string, ...rest: unknown[]): void;
  warn(message: string, ...rest: unknown[]): void;
  error(message: string, ...rest: unknown[]): void;
}

let _logger: GatecastLogger | undefined;
let _timestamps = false;

/**
 * Start each printed line with the time, ISO 8601 in UTC
 * (`2026-12-09T21:30:00.123Z `), so gatecast's lines can be lined up with a
 * backend's (`ServerOptions.logTimestamps`). Off by default. Lines handed to a
 * logger are not stamped: the logger keeps its own time. Covers the
 * `NODE_DEBUG=gatecast` lines too. ⇄ Rust `gatecast_core::log::set_timestamps`.
 */
export function setLogTimestamps(on: boolean): void {
  _timestamps = on;
}

/** The stamp a printed line starts with, or '' when timestamps are off. */
export function timestampPrefix(): string {
  return _timestamps ? `${new Date().toISOString()} ` : '';
}

function stamped(message: unknown): unknown {
  return _timestamps ? `${timestampPrefix()}${typeof message === 'string' ? message : String(message)}` : message;
}

/** Install (or, with undefined, remove) the logger. Process-wide, as the prefix is. */
export function setLogger(logger: GatecastLogger | undefined): void {
  _logger = logger;
}

/** `console.log`, or the logger's `info`. */
export function logInfo(message: unknown, ...rest: unknown[]): void {
  if (_logger) _logger.info(String(message), ...rest);
  else console.log(stamped(message), ...rest);
}

/** `console.warn`, or the logger's `warn`. */
export function logWarn(message: unknown, ...rest: unknown[]): void {
  if (_logger) _logger.warn(String(message), ...rest);
  else console.warn(stamped(message), ...rest);
}

/** `console.error`, or the logger's `error`. */
export function logError(message: unknown, ...rest: unknown[]): void {
  if (_logger) _logger.error(String(message), ...rest);
  else console.error(stamped(message), ...rest);
}
