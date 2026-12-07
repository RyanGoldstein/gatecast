/**
 * `gatecast version`: this package's version, Node's, and what the native
 * side can do on this machine — the addon (loaded, not installed, or why it
 * failed), each pub-sub transport (native or JavaScript) and HTTP/3.
 */
import { createRequire } from 'node:module';
import { loadNative } from '../native.js';
import { nativePubSubAvailable } from '../pubsub/native-plugin.js';

const require = createRequire(import.meta.url);

/** Every pub-sub transport, in the order the docs list them. */
export const TRANSPORTS = ['redis', 'elasticsearch', 'kafka', 'nats', 'mqtt', 'amqp', 'kinesis', 'gcp-pubsub', 'sns', 'postgres', 'multicast'] as const;

function packageVersion(name: string): string | undefined {
  try { return (require(`${name}/package.json`) as { version?: string }).version; } catch { return undefined; }
}

export function version(out = process.stdout): number {
  const own = (require('../../package.json') as { version: string }).version;
  out.write(`gatecast ${own} (Node ${process.versions.node}, ${process.platform}-${process.arch})\n`);
  const status = loadNative();
  const addon = packageVersion('@gatecast/native');
  if (status.bindings) out.write(`native addon: loaded, @gatecast/native ${addon ?? '?'} (ABI ${status.bindings.abiVersion()})\n`);
  else out.write(`native addon: ${status.reason}${status.reason === 'not-installed' ? '' : ` (${status.detail})`}; the JavaScript engine serves everything\n`);
  out.write(`HTTP/3: ${status.bindings?.Http3Listener ? 'available (the addon has a QUIC listener)' : 'unavailable (needs the native addon)'}\n`);
  out.write('pub-sub transports:\n');
  for (const name of TRANSPORTS) {
    const native = nativePubSubAvailable(name);
    const pkg = name === 'redis' || name === 'elasticsearch' ? undefined : packageVersion(`@gatecast/native-${name}`);
    out.write(`  ${name.padEnd(13)} ${native ? `native${pkg ? ` (@gatecast/native-${name} ${pkg})` : ''}` : 'JavaScript'}\n`);
  }
  return 0;
}
