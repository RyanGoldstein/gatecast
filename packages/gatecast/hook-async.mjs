import { createRequire } from 'node:module';
const require = createRequire('/Users/rgoldste/Source/infrastructure code/gatecast/');
const native = require('@gatecast/native');

// The exact call that aborted the process before the fix.
const asyncBridge = new native.HookBridge(async (p) => `{"len":${p.length}}`);
console.log('async hook   :', await asyncBridge.invoke('hello'));

const syncBridge = new native.HookBridge((p) => `{"len":${p.length}}`);
console.log('sync hook    :', await syncBridge.invoke('hello'));

// A hook that rejects must surface as an error, not an abort either.
const rejecting = new native.HookBridge(async () => { throw new Error('hook blew up'); });
try {
  await rejecting.invoke('x');
  console.log('rejecting    : NO ERROR — the rejection was swallowed');
} catch (err) {
  console.log('rejecting    : rejected with', JSON.stringify(err.message));
}

// A delayed promise: the crossing must WAIT for it, not return on creation.
const slow = new native.HookBridge(async () => {
  await new Promise((r) => setTimeout(r, 50));
  return '{"slow":true}';
});
const t0 = process.hrtime.bigint();
const out = await slow.invoke('x');
const ms = Number(process.hrtime.bigint() - t0) / 1e6;
console.log(`delayed hook : ${out} after ${ms.toFixed(0)} ms (must be ≥50)`);

console.log('\nprocess survived all four');
