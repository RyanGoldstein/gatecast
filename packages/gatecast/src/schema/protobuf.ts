/**
 * `protobufjs`, loaded on first use. It is an optional peer: only route
 * transcoding and the schema tools need it, so importing `gatecast` must not
 * (Node fails `import 'gatecast'` with ERR_MODULE_NOT_FOUND otherwise).
 */
import { createRequire } from 'node:module';
import type * as Protobuf from 'protobufjs';

const load = createRequire(import.meta.url);
let loaded: typeof Protobuf | undefined;
let descriptor: unknown;

function missing(err: unknown): Error {
  return new Error("gatecast: transcoding and the schema tools need the optional peer 'protobufjs' (npm install protobufjs)", { cause: err });
}

/** The `protobufjs` module. Throws, naming the package to install, when it is absent. */
export function pb(): typeof Protobuf {
  if (!loaded) {
    try {
      loaded = load('protobufjs') as typeof Protobuf;
      // Its descriptor extension too: loading it adds `Root.fromDescriptor` and
      // `toDescriptor`, as the static import used to as a side effect.
      descriptor = load('protobufjs/ext/descriptor/index.js') as unknown;
    } catch (err) {
      throw missing(err);
    }
  }
  return loaded;
}

/** `protobufjs/ext/descriptor`. */
export function descriptorExt(): unknown {
  if (descriptor === undefined) {
    try { descriptor = load('protobufjs/ext/descriptor/index.js') as unknown; } catch (err) { throw missing(err); }
  }
  return descriptor;
}
