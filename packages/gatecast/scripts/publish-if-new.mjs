#!/usr/bin/env node
/**
 * publish-if-new — the pipeline's publish step. Publishes package.json's version
 * if the registry does not already have it; otherwise says so and exits 0.
 *
 * Idempotent on purpose: `main` builds on every merge, and most merges do not
 * bump the version. The version IS the release decision — bump it in the PR
 * that should ship (scripts/release-npm does that with guards from a checkout).
 * Nothing here bumps, commits or tags: a pipeline that invents versions leaves
 * the registry holding numbers no commit can name.
 */
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';

const pkg = JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8'));
const spec = `${pkg.name}@${pkg.version}`;
const tag = process.env.NPM_DIST_TAG ?? 'latest';

let published = false;
try {
  execFileSync('npm', ['view', spec, 'version'], { stdio: ['ignore', 'pipe', 'ignore'] });
  published = true;
} catch {
  published = false;
}
if (published) {
  console.log(`${spec} is already on the registry — nothing to publish (bump package.json to release)`);
  process.exit(0);
}
console.log(`publishing ${spec} (dist-tag ${tag})`);
execFileSync('npm', ['publish', '--tag', tag, ...(process.env.NPM_PUBLISH_ARGS ? process.env.NPM_PUBLISH_ARGS.split(' ') : [])], { stdio: 'inherit' });
console.log(`✓ ${spec} published`);
