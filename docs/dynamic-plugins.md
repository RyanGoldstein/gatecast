# Dynamic plugins in the Rust runtime — assessment (2026-10-05)

**Superseded 2026-12-31:** runtime plugins exist as WebAssembly components,
the recommended option below, in both runtimes (`docs/PLUGINS.md`). Native
dynamic libraries stay out for the reasons below.

**Decision (2026-10-05): not now.** Recorded so the question does not have to be
re-researched when it comes back.

## The question

TypeScript loads plugins at runtime: a folder is enumerated and every file must
export an object with the expected interface (`pubsubPluginsDir`, auth
plugins, route handlers). Could the Rust runtime do the same — enumerate a
folder of compiled libraries, each exporting a type that implements our trait?

## Why not today

There is no product need. Every plugin is first-party, the original embedding application is the only
consumer, and every build is ours — so "add a plugin" already means "add code
and rebuild", which compile-time registration does with no `unsafe`, no ABI
risk and full optimisation. The optional transports are cargo features
(`transport-*`) for exactly this reason.

## What changes the answer

Reopen this when one of these becomes true:

- Someone OUTSIDE this codebase must extend the binary without rebuilding it.
- Untrusted extension code (customer-written auth or routing rules) must run
  in-process, which needs a sandbox, not just a loader.
- A plugin must ship on its own release cadence, independent of the proxy's.

## Options, if it comes back

| Approach | Fit | Cost |
|---|---|---|
| **WebAssembly components** (`wasmtime` + a WIT interface) — the recommended runtime plugin model | Hooks: auth methods, route handlers, message filters, codecs. A WIT world is our interface declaration; each `.wasm` in the folder is checked against it at load. Sandboxed (capabilities granted explicitly), one artifact for every platform, any source language | A boundary crossing per call; `wasmtime` adds tens of MB (never in the napi addon). Poor fit for broker clients — most cannot target WASI yet |
| **Native dylibs over a C ABI** (`libloading` + `abi_stable` / `stabby`) | Fast in-process hooks | Rust has NO stable ABI: a `dyn Trait` across separately built libraries is sound only with the same compiler and dependency versions, and a mismatch corrupts memory instead of erroring. Each dylib links its OWN tokio, so a plugin cannot safely share the host runtime — fatal for anything async (every transport). Needs `unsafe`, a build per platform, and gives no isolation |
| **Out-of-process plugins** (gRPC / Unix socket, as go-plugin, Envoy ext_proc) | Strong isolation, any language, independent releases | A round trip per call; process supervision |
| **Compile-time discovery** (`inventory` / `linkme`, a `plugins/` folder of crates found by `build.rs`) | The "drop it in a folder" experience for first-party code | A rebuild — which today is no cost at all |

If it is built: WASM components for the TypeScript-style extension points
(start with auth plugins, whose interface is small and synchronous-friendly),
cargo features for transports, and never native dylibs for anything async.

## Note on the TypeScript runtime

Folder-loaded TypeScript plugins already work with the native engine: a route
whose hooks are JavaScript is delegated to the JavaScript pipeline, so the
Rust addon never needs to load them itself.
