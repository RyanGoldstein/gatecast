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

/** Install (or, with undefined, remove) the logger. Process-wide, as the prefix is. */
export function setLogger(logger: GatecastLogger | undefined): void {
  _logger = logger;
}

/** `console.log`, or the logger's `info`. */
export function logInfo(message: unknown, ...rest: unknown[]): void {
  if (_logger) _logger.info(String(message), ...rest);
  else console.log(message, ...rest);
}

/** `console.warn`, or the logger's `warn`. */
export function logWarn(message: unknown, ...rest: unknown[]): void {
  if (_logger) _logger.warn(String(message), ...rest);
  else console.warn(message, ...rest);
}

/** `console.error`, or the logger's `error`. */
export function logError(message: unknown, ...rest: unknown[]): void {
  if (_logger) _logger.error(String(message), ...rest);
  else console.error(message, ...rest);
}
