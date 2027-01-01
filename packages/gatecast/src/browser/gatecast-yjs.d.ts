// `gatecast/yjs` (the package's own subpath, built by scripts/build-client.mjs):
// the yjs dependency, re-exported. Declared here so the browser sources
// typecheck before dist is built.
declare module 'gatecast/yjs' {
  export * from 'yjs';
}
