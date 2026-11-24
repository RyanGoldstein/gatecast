let _prefix = 'gatecast';

export function setLogPrefix(prefix: string): void {
  _prefix = prefix;
}

export function logPrefix(): string {
  return _prefix;
}
