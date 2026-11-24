# @gatecast/native

Optional native (Rust) accelerators for `gatecast`.

**Never required.** gatecast runs every stage in JavaScript when this package
is absent, or when its ABI does not match, or when `DYNAMIC_PROXY_NO_NATIVE` is
set. A missing optional binary must not be the difference between a proxy that
serves traffic and one that does not.

## Layout

```
crates/gatecast-core/   pure Rust, no napi types — builds and tests with `cargo test`
crates/gatecast-napi/   the N-API shim (cdylib); thin by design
```

The split matters: `gatecast-core` can be tested on any machine with a Rust toolchain,
with no Node and no addon build in the loop. Only `gatecast-napi` needs napi.

## ABI

The loader (`gatecast/src/native.ts`) refuses an addon whose ABI major does
not match gatecast's, rather than warning — a differing major means these
signatures have been through a breaking change, so loading would corrupt rather
than error.

**`abiVersion` is a FUNCTION, not a constant.** napi-rs v2 emits the TypeScript
declaration and the JS glue for a `#[napi] const`, but never registers the value,
so it arrives as `undefined` and every addon is rejected as invalid. Found by
building one. Do not "tidy" it back into a const.

## Building

```bash
npm install
npm run build:debug     # or: npm run build   (release, LTO, stripped)
cargo test              # gatecast-core only; no Node required
```

⚠ **`cargo` must be on `PATH` for the shell npm spawns.** `@napi-rs/cli` shells
out with `/bin/sh`, which does not read your interactive profile, so a rustup
install that works in your terminal can still fail here with
`cargo: command not found`. Either export it first:

```bash
export PATH="$HOME/.cargo/bin:$PATH" && npm run build
```

…or install Rust somewhere already on the system PATH. This is the same class of
problem `scripts/push-proxy` documents for nvm on the bastion.

## Using a local build from gatecast

Symlink rather than `npm install`, so the lockfile is untouched — `npm install`
of a sibling path rewrites it to `"link": true`, which resolves nowhere inside the
Docker build and makes `npm install --omit=dev` silently omit the package
(guarded by `scripts/check-package-locks`):

```bash
ln -sfn ../../../gatecast-native \
  ../gatecast/node_modules/@gatecast/native
```

With it linked, the conformance suite's `rust` arms run instead of skipping —
`gatecast` goes from 945 passed / 25 skipped to 970 passed. Both states are
green on purpose: CI without a toolchain must not fail.

## Cross-compiling

Six targets, and the two musl ones are **not optional**: an Alpine-based image (musl)
builds on `node:22-alpine`, so a glibc-only matrix ships a package that fails to
load in an Alpine image and falls back to JavaScript with no error.

```
x86_64-apple-darwin        aarch64-apple-darwin        (developer machines)
x86_64-unknown-linux-gnu   aarch64-unknown-linux-gnu   (EKS nodes)
x86_64-unknown-linux-musl  aarch64-unknown-linux-musl  (the alpine image)
```

No Docker Desktop is needed for any of it. See `scripts/build-all` for the cross-compile recipe.
