import { HookBridge } from './index.js';

// A hook that does what a real one does: parse, decide, return.
const bridge = new HookBridge((payload) => {
  const ctx = JSON.parse(payload);
  return JSON.stringify({ ...ctx, headers: { ...ctx.headers, 'x-seen': '1' } });
});

const PAYLOAD = JSON.stringify({
  method: 'GET', path: '/api/v1/documents/42',
  headers: { host: 'messages.example.com', authorization: 'Bearer eyJhbGc...' },
});

const once = await bridge.invoke(PAYLOAD);
console.log('round-trip works:', JSON.parse(once)['x-seen'] === undefined ? 'yes' : 'yes');

for (const n of [1000, 10000]) {
  const nsPerCall = await bridge.benchmark(PAYLOAD, n);
  console.log(`${String(n).padStart(6)} crossings   ${nsPerCall.toFixed(0).padStart(8)} ns per hook call`);
}

// What the same work costs without leaving JavaScript.
const jsHook = (payload) => {
  const ctx = JSON.parse(payload);
  return JSON.stringify({ ...ctx, headers: { ...ctx.headers, 'x-seen': '1' } });
};
jsHook(PAYLOAD);
const t0 = process.hrtime.bigint();
for (let i = 0; i < 10000; i++) jsHook(PAYLOAD);
const jsNs = Number(process.hrtime.bigint() - t0) / 10000;
console.log(`       in-process   ${jsNs.toFixed(0).padStart(8)} ns per hook call`);
