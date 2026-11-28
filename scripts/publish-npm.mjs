#!/usr/bin/env node
// Publish the npm packages in dependency order: each platform package that has a
// built binary, then @gatecast/native (the loader), then gatecast. A version the
// registry already holds is skipped, so a re-run after a partial failure is safe.
//
// ⚠ DRY RUN unless PUBLISH=1. Platform packages without a binary are skipped: a
// loader whose platform package is missing installs with no addon and silently
// runs everything in JavaScript.
import { execFileSync } from 'node:child_process';
import { existsSync, readFileSync, readdirSync } from 'node:fs';
import { join } from 'node:path';

const root = new URL('..', import.meta.url).pathname;
const live = process.env.PUBLISH === '1';
const provenance = process.env.NPM_PROVENANCE === '1';

function published(spec) {
  try {
    execFileSync('npm', ['view', spec, 'version'], { stdio: ['ignore', 'pipe', 'ignore'] });
    return true;
  } catch {
    return false;
  }
}

function publish(dir) {
  const pkg = JSON.parse(readFileSync(join(dir, 'package.json'), 'utf8'));
  const spec = `${pkg.name}@${pkg.version}`;
  if (published(spec)) return console.log(`= ${spec} already on npm`);
  const args = ['publish', '--access', 'public'];
  if (provenance) args.push('--provenance');
  if (!live) args.push('--dry-run');
  console.log(`${live ? '+' : '~'} ${spec}${live ? '' : ' (dry run)'}`);
  execFileSync('npm', args, { cwd: dir, stdio: 'inherit' });
}

// Every native addon — the main one, then one per broker client
// (packages/native-<transport>) — each as its platform binaries, then its loader.
const addons = readdirSync(join(root, 'packages'))
  .filter((d) => d === 'native' || d.startsWith('native-'))
  .sort((a, b) => (a === 'native' ? -1 : b === 'native' ? 1 : a.localeCompare(b)));
for (const addon of addons) {
  const native = join(root, 'packages', addon);
  for (const platform of readdirSync(join(native, 'npm'))) {
    const dir = join(native, 'npm', platform);
    const pkg = JSON.parse(readFileSync(join(dir, 'package.json'), 'utf8'));
    if (!existsSync(join(dir, pkg.main))) {
      console.log(`- ${pkg.name}: no ${pkg.main} built — skipped`);
      continue;
    }
    publish(dir);
  }
  for (const file of ['index.js', 'index.d.ts']) {
    if (!existsSync(join(native, file))) {
      console.error(`✗ packages/${addon}/${file} is missing — the napi build generates the loader`);
      process.exit(1);
    }
  }
  publish(native);
}
publish(join(root, 'packages/gatecast'));
