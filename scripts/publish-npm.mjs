#!/usr/bin/env node
// Publish the npm packages in dependency order, one at a time: for every native
// addon (the main one, then one per broker client) its platform packages, then
// its loader; gatecast last. A version the registry already holds is skipped, so
// a run that stopped partway (an expired one-time code, a 429) is finished by
// running it again.
//
//   node scripts/publish-npm.mjs --plan                  what would happen (reads the registry only)
//   node scripts/publish-npm.mjs --stage                 stage every package (npm stage publish: no 2FA)
//   node scripts/publish-npm.mjs --approve --otp=123456  approve the staged packages of this version
//   node scripts/publish-npm.mjs                         publish directly: a DRY RUN unless PUBLISH=1 (CI)
//
// What is done is remembered, so a rerun asks npm nothing about it: a state
// file per version in the temp folder (printed at the start; --fresh starts
// over) records each package staged, approved or published. "Already
// published?" is asked of the PUBLIC registry, anonymously
// (registry.npmjs.org/<name>/<version>), never through an authenticated npm
// command: those count toward the account's rate limit, and every 409 from
// re-staging a staged package did. A 409 "already staged" is recorded too.
//
// Every authenticated npm request is paced (--pace=<seconds>, default 20),
// whatever it answered: short bursts set off npm's rate limit, which looks like
// a 5-minute window. A 429 (too many requests) waits out that window (--backoff=<seconds>,
// default 300) and retries, up to three times. Other arguments go to npm (--otp,
// --tag). NPM_PROVENANCE=1 adds --provenance to a direct publish (CI only).
// When npm answers that the one-time code expired (EOTP), the script asks for a
// fresh code in the terminal and retries the same package, so one run finishes;
// without a terminal (CI) it stops, and running it again finishes the job.
//
// Each package goes out at its OWN version (npm run release:version decides
// them: an unchanged addon keeps its version, which npm already holds, so it
// is skipped for free). Refuses when an addon's loader (index.js, index.d.ts)
// was not generated, and, when staging or publishing for real:
//   - when a platform package has no built binary: a loader whose platform
//     package is missing installs with no addon and silently runs everything in
//     JavaScript (--allow-missing skips such platform packages instead);
//   - when a build is STALE — a binary older than the newest source it is built
//     from, or gatecast's dist older than its src (a pull without a rebuild);
//   - when a loader's recorded fingerprint (`gatecastSource`) is not its
//     source's: the sources changed after release:version, so run it again.
import { spawn } from 'node:child_process';
import { existsSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline/promises';
import { familySources, families, fingerprint, newest, publishedManifest, walk } from './release-lib.mjs';

const root = new URL('..', import.meta.url).pathname;
const args = process.argv.slice(2);
const mode = args.includes('--approve') ? 'approve' : args.includes('--stage') ? 'stage' : args.includes('--plan') ? 'plan' : 'publish';
const live = mode === 'stage' || mode === 'approve' || (mode === 'publish' && process.env.PUBLISH === '1');
const allowMissing = args.includes('--allow-missing');
const provenance = process.env.NPM_PROVENANCE === '1';
const seconds = (flag, fallback) => {
  const given = args.find((a) => a.startsWith(`${flag}=`));
  const n = given ? Number(given.slice(flag.length + 1)) : fallback;
  if (!Number.isFinite(n) || n < 0) {
    console.error(`${flag} takes a number of seconds`);
    process.exit(1);
  }
  return n * 1000;
};
const PACE = seconds('--pace', 20);
const BACKOFF = seconds('--backoff', 300);
const OWN = ['--approve', '--stage', '--plan', '--allow-missing', '--fresh'];
const passThrough = args.filter((a) => !OWN.includes(a) && !a.startsWith('--pace=') && !a.startsWith('--backoff=') && !a.startsWith('--otp'));
let otp = (args.find((a) => a.startsWith('--otp=')) ?? '').slice('--otp='.length);
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const WAITS = [BACKOFF, BACKOFF, BACKOFF];
const read = (dir) => JSON.parse(readFileSync(join(dir, 'package.json'), 'utf8'));
// ⚠ Only npm's own error lines are read for a verdict. `npm stage publish` and
// `npm publish` print the package's whole file listing first — names and hashes
// — and a hash containing "429" or "409" read as a rate limit or "already
// staged", which recorded a FAILED stage as staged (aigile found it, 12-04).
const errorsOf = (out) => out.split('\n').filter((l) => /^npm (error|ERR!)/.test(l)).join('\n');
const expiredOtp = (out) => /EOTP|one-time pass/i.test(errorsOf(out));

/** A fresh one-time code typed at the terminal; null without a terminal or when left blank. */
async function askOtp() {
  if (!process.stdin.isTTY) return null;
  const rl = createInterface({ input: process.stdin, output: process.stdout });
  const answer = (await rl.question('the one-time code expired: enter a fresh code (blank to stop): ')).trim();
  rl.close();
  return /^\d{6,8}$/.test(answer) ? answer : null;
}

/** npm with the current --otp; on an expired code, ask for a fresh one and retry the same command. */
async function npmWithOtp(argv, opts) {
  for (;;) {
    const r = await npm([...argv, ...(otp ? [`--otp=${otp}`] : [])], opts);
    if (r.ok || !expiredOtp(r.out)) return r;
    const fresh = await askOtp();
    if (!fresh) return r;
    otp = fresh;
  }
}

// The packages in publish order, each { dir, name, version }: per addon family
// its platform packages, then its loader; gatecast last.
const order = [];
const missing = [];
const stale = [];
const drifted = [];
const familyList = families();
for (const family of familyList) {
  // Sources only: the loader's index.js and index.d.ts are tracked but GENERATED —
  // release:build writes them after every binary (the loader step), so counting
  // them made every platform package look stale.
  const generated = new Set(['index.js', 'index.d.ts'].map((f) => join(family.dir, f)));
  // Nor the manifests: release:version rewrites them (version, fingerprint) and
  // that made a build taken BEFORE it look stale, forcing a second hour-long
  // build for a version number. What in a manifest bears on the build is in
  // the fingerprint, which the drift check below compares (0.3.0, 12-07).
  const sources = newest(familySources(family).filter((f) => !generated.has(f) && !f.endsWith('package.json')));
  for (const dir of family.platforms) {
    const pkg = read(dir);
    if (!existsSync(join(dir, pkg.main))) {
      missing.push(`${pkg.name} (no ${pkg.main})`);
      continue;
    }
    if (newest([join(dir, pkg.main)]).time < sources.time) {
      stale.push(`${pkg.name}: ${pkg.main} is older than ${sources.file.slice(root.length)}`);
    }
    order.push({ dir, name: pkg.name, version: pkg.version });
  }
  for (const file of ['index.js', 'index.d.ts']) {
    if (!existsSync(join(family.dir, file))) {
      console.error(`✖ ${family.dir.slice(root.length)}${file} is missing: the napi build generates the loader (npm run release:build)`);
      process.exit(1);
    }
  }
  const pkg = read(family.dir);
  // No fingerprint: versioned before release:version recorded them (0.1.0).
  if (pkg.gatecastSource !== undefined && pkg.gatecastSource !== fingerprint(family)) drifted.push(pkg.name);
  order.push({ dir: family.dir, name: pkg.name, version: pkg.version });
}
{
  const dir = join(root, 'packages/gatecast');
  const pkg = read(dir);
  if (!existsSync(join(dir, 'dist'))) {
    console.error('✖ packages/gatecast/dist is missing: build it first (npm run release:build)');
    process.exit(1);
  }
  const src = newest(walk(join(dir, 'src')));
  if (newest(walk(join(dir, 'dist'))).time < src.time) stale.push(`gatecast: dist is older than ${src.file.slice(root.length)}`);
  order.push({ dir, name: pkg.name, version: pkg.version });
}

// The release is named after the product's version.
const version = order.at(-1).version;
const forReal = mode === 'stage' || (mode === 'publish' && live);
if (missing.length) {
  console.log(`platform packages with no built binary:\n  ${missing.join('\n  ')}`);
  if (forReal && !allowMissing) {
    console.error('✖ refusing to publish without every binary (npm run release:build), or pass --allow-missing to skip them');
    process.exit(1);
  }
}
if (stale.length) {
  console.log(`stale builds (built before their newest source):\n  ${stale.join('\n  ')}`);
  if (forReal) {
    console.error('✖ refusing to publish stale builds: npm run release:build');
    process.exit(1);
  }
}
if (drifted.length) {
  console.log(`sources changed since release:version: ${drifted.join(', ')}`);
  if (forReal) {
    console.error('✖ refusing: run npm run release:version -- <x.y.z> again, then release:build');
    process.exit(1);
  }
}

/** One npm run: its output shown live when `show` (so npm's own 2FA prompt reaches the person) and kept for reading. */
function run(argv, { cwd, show }) {
  return new Promise((resolve) => {
    const child = spawn('npm', argv, { cwd: cwd ?? root, stdio: ['inherit', 'pipe', 'pipe'] });
    let out = '';
    child.stdout.on('data', (d) => ((out += d), show && process.stdout.write(d)));
    child.stderr.on('data', (d) => ((out += d), show && process.stderr.write(d)));
    child.on('close', (status) => resolve({ ok: status === 0, out, status }));
  });
}

/** Run npm, pausing after every request and retrying while the registry answers 429; the last result. */
async function npm(argv, opts = {}) {
  for (let attempt = 0; ; attempt++) {
    const r = await run(argv, opts);
    if (PACE > 0) await sleep(PACE);
    if (r.ok || !/\bE?429\b|Too Many Requests/i.test(errorsOf(r.out)) || attempt >= WAITS.length) return r;
    console.log(`  the registry answered 429 (too many requests); waiting ${WAITS[attempt] / 1000} s`);
    await sleep(WAITS[attempt]);
  }
}

/** Whether name@version is on the PUBLIC registry (anonymously; release-lib.mjs). */
async function onRegistry(name, at) {
  return (await publishedManifest(name, at)) !== null;
}

// What is done, per package, at this version: `staged`, `approved` or
// `published` — so a rerun skips it without asking npm.
const statePath = join(tmpdir(), `gatecast-release-${version}.json`);
if (args.includes('--fresh')) rmSync(statePath, { force: true });
let state = {};
try { state = JSON.parse(readFileSync(statePath, 'utf8')); } catch { state = {}; }
// Keyed name@version: each package has its own.
const remember = (key, what) => {
  state[key] = what;
  writeFileSync(statePath, JSON.stringify(state, null, 2) + '\n');
};

/** The ids of name's staged packages at this version, from npm stage list --json; null when the list cannot be read. */
async function stagedIds(name, at) {
  const r = await npm(['stage', 'list', name, '--json']);
  if (!r.ok) return null;
  try {
    const parsed = JSON.parse(r.out.slice(r.out.search(/[[{]/)));
    const items = Array.isArray(parsed) ? parsed : (parsed.staged ?? parsed.objects ?? parsed.packages ?? Object.values(parsed));
    return items.filter((i) => i && (i.version === at || i.package?.version === at)).map((i) => i.id ?? i.stageId ?? i.stage_id).filter(Boolean);
  } catch {
    return null;
  }
}

const label = { plan: 'plan for', stage: 'staging', approve: 'approving staged', publish: live ? 'publishing' : 'DRY RUN of publishing' }[mode];
console.log(`${label} gatecast ${version}: ${order.length} packages, each at its own version (one npm request every ${PACE / 1000} s)`);
console.log(`state: ${statePath}${Object.keys(state).length ? ` (${Object.keys(state).length} remembered; --fresh to forget)` : ''}`);

let failed = 0;
let stop = false;
for (const p of order) {
  if (stop) break;
  const key = `${p.name}@${p.version}`;
  const known = state[key];
  if (known === 'published' || known === 'approved') {
    console.log(`- ${key}: ${known} (remembered), skipped`);
    continue;
  }
  if (known === 'staged' && mode === 'stage') {
    console.log(`- ${key}: staged (remembered), skipped`);
    continue;
  }
  let done;
  try {
    done = await onRegistry(p.name, p.version);
  } catch (err) {
    console.error(`✖ ${p.name}: ${err.message}`);
    failed++;
    break;
  }
  if (done) {
    if (mode !== 'plan') remember(key, 'published');
    console.log(`- ${key}: already published, skipped`);
    continue;
  }
  if (mode === 'plan') {
    console.log(`• ${key}: to publish`);
    continue;
  }
  if (mode === 'approve') {
    const ids = await stagedIds(p.name, p.version);
    if (ids === null) {
      console.error(`✖ ${p.name}: could not read its staged packages; run: npm stage list ${p.name}, then npm stage approve <stage-id> --otp=<code>`);
      failed++;
      continue;
    }
    if (ids.length === 0) {
      console.log(`- ${key}: nothing staged`);
      continue;
    }
    for (const id of ids) {
      const r = await npmWithOtp(['stage', 'approve', id, ...passThrough], { show: true });
      console.log(r.ok ? `✓ ${p.name}: approved ${id}` : `✖ ${p.name}: approving ${id} failed:\n${r.out.trim().split('\n').slice(-3).join('\n')}`);
      if (r.ok) remember(key, 'approved');
      if (!r.ok) {
        failed++;
        if (expiredOtp(r.out)) {
          console.error('stopped: run the same command again with a fresh --otp (done packages are skipped)');
          stop = true;
          break;
        }
      }
    }
    continue;
  }
  // Platform packages are not workspaces, so every package runs in its own folder.
  const argv = mode === 'stage'
    ? ['stage', 'publish', ...passThrough]
    : ['publish', '--access', 'public', ...(provenance ? ['--provenance'] : []), ...(live ? [] : ['--dry-run']), ...passThrough];
  const r = await npmWithOtp(argv, { cwd: p.dir, show: true });
  if (r.ok) {
    console.log(`✓ ${p.name}: ${mode === 'stage' ? 'staged' : live ? 'published' : 'dry run ok'}`);
    if (mode === 'stage') remember(key, 'staged');
    else if (live) remember(key, 'published');
  } else if (mode === 'stage' && /already (exists|staged)|staged version|\bE?409\b|Conflict/i.test(errorsOf(r.out))) {
    remember(key, 'staged');
    console.log(`- ${key}: already staged, skipped (remembered)`);
  }
  else {
    console.error(`✖ ${p.name}: ${mode} failed:\n${r.out.trim().split('\n').slice(-5).join('\n')}`);
    failed++;
    // An expired one-time code fails every package after it: stop, and run again with a fresh one.
    if (expiredOtp(r.out)) {
      console.error('stopped: run the same command again with a fresh --otp (done packages are skipped)');
      break;
    }
  }
}
if (failed) {
  console.error(`${failed} package(s) not done; run the same command again to finish (done packages are skipped)`);
  process.exit(1);
}
console.log(mode === 'stage' ? 'staged; now run: npm run release:approve -- --otp=<code>' : 'done');
