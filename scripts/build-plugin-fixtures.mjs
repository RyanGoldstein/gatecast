#!/usr/bin/env node
// Rebuild the Rust-authored plugin fixture, crates/gatecast-components/tests/fixtures/sandbox.wasm,
// from crates/gatecast-components/tests/guest (docs/PLUGINS.md).
//
// Needs the wasm32-wasip2 target: rustup target add wasm32-wasip2
//
// The build has its own target directory, under the OS temporary folder and
// removed afterwards: the guest is not a workspace member, and its build must
// not share (or leave behind) the workspace's.
import { execFileSync } from 'node:child_process';
import { copyFileSync, mkdtempSync, rmSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('..', import.meta.url));
const guest = join(root, 'crates/gatecast-components/tests/guest');
const out = join(root, 'crates/gatecast-components/tests/fixtures/sandbox.wasm');
const target = mkdtempSync(join(tmpdir(), 'gatecast-plugin-guest-'));
try {
  execFileSync('cargo', ['build', '--release', '--target', 'wasm32-wasip2', '--target-dir', target], { cwd: guest, stdio: 'inherit' });
  copyFileSync(join(target, 'wasm32-wasip2/release/gatecast_plugin_sandbox.wasm'), out);
  console.log(`${out} (${statSync(out).size} bytes)`);
} finally {
  rmSync(target, { recursive: true, force: true });
}
