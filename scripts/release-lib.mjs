// What release:version and publish-npm share: the npm packages as units, what
// each is built from, its source fingerprint, and the public registry.
//
// A UNIT is published together and versioned together:
//   - an addon family: its loader (packages/native, packages/native-<transport>)
//     and its six platform packages, pinned to each other exactly;
//   - gatecast, the product.
// A family's FINGERPRINT is a SHA-256 over what its binaries and loader are
// built from — every workspace crate its napi crate reaches (sources, not
// tests), the exact versions of the external crates it reaches, and the
// loader's and platform packages' own files with versions left out. Binaries
// differ on every build, so their bytes cannot say "changed"; this can. It is
// stored in the loader's package.json as `gatecastSource` and read back from
// the published manifest.
import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { readFileSync, readdirSync, statSync } from 'node:fs';
import { join, relative } from 'node:path';

export const root = new URL('..', import.meta.url).pathname;
export const rel = (p) => join(root, p);
export const readJson = (file) => JSON.parse(readFileSync(file, 'utf8'));

/** The addon families, `native` first: { dir, loader, platforms: [dir], crate }. */
export function families() {
  return readdirSync(rel('packages'))
    .filter((d) => d === 'native' || d.startsWith('native-'))
    .sort((a, b) => (a === 'native' ? -1 : b === 'native' ? 1 : a.localeCompare(b)))
    .map((d) => {
      const dir = rel(`packages/${d}`);
      const loader = readJson(join(dir, 'package.json'));
      const cwd = /--cargo-cwd\s+(\S+)/.exec(loader.scripts?.build ?? '')?.[1];
      if (!cwd) throw new Error(`packages/${d}: its build script names no --cargo-cwd`);
      return {
        dir,
        name: loader.name,
        crate: join(dir, cwd),
        platforms: readdirSync(join(dir, 'npm')).sort().map((p) => join(dir, 'npm', p)),
      };
    });
}

let metadata;
/** `cargo metadata`, offline, once. */
function cargoMetadata() {
  metadata ??= JSON.parse(execFileSync('cargo', ['metadata', '--format-version', '1', '--offline'], { cwd: root, maxBuffer: 256 * 1024 * 1024 }).toString());
  return metadata;
}

/** What a crate is built from: workspace crate dirs and external `name@version`s (normal and build edges, never dev). */
export function buildInputs(crateDir) {
  const m = cargoMetadata();
  const byId = new Map(m.packages.map((p) => [p.id, p]));
  const nodes = new Map(m.resolve.nodes.map((n) => [n.id, n]));
  const start = m.packages.find((p) => p.manifest_path === join(crateDir, 'Cargo.toml'));
  if (!start) throw new Error(`no crate at ${crateDir}`);
  const seen = new Set([start.id]);
  const queue = [start.id];
  while (queue.length) {
    for (const dep of nodes.get(queue.shift())?.deps ?? []) {
      if (!dep.dep_kinds.some((k) => k.kind !== 'dev')) continue;
      if (!seen.has(dep.pkg)) { seen.add(dep.pkg); queue.push(dep.pkg); }
    }
  }
  const local = [];
  const external = [];
  for (const id of seen) {
    const p = byId.get(id);
    if (p.source === null) local.push(join(p.manifest_path, '..'));
    else external.push(`${p.name}@${p.version}`);
  }
  return { local: local.sort(), external: external.sort() };
}

/** Tracked files under `dir` that go into a build: not tests, benches, examples or docs. */
function sourceFiles(dir) {
  return execFileSync('git', ['ls-files', '-z', '--', dir], { cwd: root }).toString().split('\0').filter(Boolean)
    .filter((f) => !/(^|\/)(tests|benches|examples)\//.test(relative(dir, join(root, f))) && !/\.md$/i.test(f))
    .map((f) => join(root, f));
}

/** A package.json as it bears on a build: no version, internal ranges blanked, no fingerprint. */
function manifestShape(file) {
  return manifestShapeOf(readJson(file));
}

function manifestShapeOf(pkg) {
  delete pkg.version;
  delete pkg.gatecastSource;
  for (const field of ['dependencies', 'optionalDependencies', 'peerDependencies']) {
    for (const dep of Object.keys(pkg[field] ?? {})) {
      if (dep === 'gatecast' || dep.startsWith('@gatecast/')) pkg[field][dep] = '*';
    }
  }
  return JSON.stringify(pkg);
}

/** A Cargo.toml without the versions on gatecast's own crates (a release may set them). */
function cargoShape(file) {
  return cargoShapeOf(readFileSync(file, 'utf8'));
}

function cargoShapeOf(text) {
  return text
    .replace(/(gatecast-[a-z0-9-]+ = \{[^}\n]*?), version = "[^"]*"/g, '$1')
    .replace(/^(\[package\][^[]*?\nversion = )"[^"]*"/m, '$1""');
}

/** Every file a family's fingerprint covers (for the stale-build guard too). */
export function familySources(family) {
  const { local } = buildInputs(family.crate);
  const loaderFiles = sourceFiles(family.dir).filter((f) => !f.startsWith(join(family.dir, 'npm') + '/'));
  return [...local.flatMap(sourceFiles), ...loaderFiles].sort();
}

/** A family's source fingerprint (hex SHA-256). */
export function fingerprint(family) {
  const hash = createHash('sha256');
  const { external } = buildInputs(family.crate);
  for (const file of familySources(family)) {
    hash.update(`${relative(root, file)}\0`);
    hash.update(file.endsWith('package.json') ? manifestShape(file) : file.endsWith('Cargo.toml') ? cargoShape(file) : readFileSync(file));
    hash.update('\0');
  }
  for (const dir of family.platforms) {
    hash.update(`${relative(root, dir)}/package.json\0${manifestShape(join(dir, 'package.json'))}\0`);
  }
  hash.update(`external\0${external.join('\n')}\0`);
  return hash.digest('hex');
}

/**
 * Whether a family's sources are unchanged since the git tag `tag` — for a
 * version published before fingerprints were recorded (0.1.0): its tag stands
 * in for the fingerprint. Every file the fingerprint covers, its platform
 * packages' manifests, and Cargo.lock (the external crate versions), compared
 * with `git diff`. False when the tag does not exist.
 */
export function unchangedSinceTag(family, tag) {
  try {
    execFileSync('git', ['rev-parse', '--verify', '--quiet', `${tag}^{commit}`], { cwd: root, stdio: 'ignore' });
  } catch {
    return false;
  }
  const paths = [
    ...familySources(family).map((f) => relative(root, f)),
    ...family.platforms.map((d) => relative(root, join(d, 'package.json'))),
    'Cargo.lock',
  ];
  // Version-only edits in a manifest are not changes: compare their shapes.
  const manifests = paths.filter((p) => p.endsWith('package.json') || p.endsWith('Cargo.toml'));
  const others = paths.filter((p) => !manifests.includes(p));
  try {
    execFileSync('git', ['diff', '--quiet', tag, '--', ...others], { cwd: root, stdio: 'ignore' });
  } catch {
    return false;
  }
  for (const path of manifests) {
    let then;
    try {
      then = execFileSync('git', ['show', `${tag}:${path}`], { cwd: root, stdio: ['ignore', 'pipe', 'ignore'] }).toString();
    } catch {
      return false;
    }
    const now = readFileSync(join(root, path), 'utf8');
    const shape = (text) => (path.endsWith('package.json') ? manifestShapeOf(JSON.parse(text)) : cargoShapeOf(text));
    if (shape(then) !== shape(now)) return false;
  }
  return true;
}

/**
 * The PUBLISHED manifest of name@version, anonymously from the public registry
 * (no account, no 2FA, not the account's rate limit): the object, or null when
 * that version is not published. A 429 waits 30 s, up to three times.
 */
export async function publishedManifest(name, version) {
  const url = `https://registry.npmjs.org/${name.replace('/', '%2F')}/${version}`;
  for (let attempt = 0; ; attempt++) {
    let res;
    try {
      res = await fetch(url, { headers: { accept: 'application/json' }, cache: 'no-store' });
    } catch (err) {
      throw new Error(`could not reach ${url}: ${err.message}`);
    }
    if (res.status === 200) return res.json();
    if (res.status === 404) return null;
    if (res.status === 429 && attempt < 3) {
      console.log('  the public registry answered 429; waiting 30 s');
      await new Promise((r) => setTimeout(r, 30_000));
      continue;
    }
    throw new Error(`${url} answered ${res.status}`);
  }
}

/** The newest modification time among `files` (ms), and which. */
export function newest(files) {
  let best = { file: null, time: 0 };
  for (const file of files) {
    let time;
    try { time = statSync(file).mtimeMs; } catch { continue; }
    if (time > best.time) best = { file, time };
  }
  return best;
}

/** Every file under `dir`, recursively. */
export function walk(dir) {
  let out = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const path = join(dir, entry.name);
    out = entry.isDirectory() ? out.concat(walk(path)) : out.concat(path);
  }
  return out;
}

/** x.y.z bumped: `patch` or `minor` (0.x: a minor is the breaking step). */
export function bump(version, kind) {
  const [major, minor, patch] = version.split('-')[0].split('.').map(Number);
  return kind === 'minor' ? `${major}.${minor + 1}.0` : `${major}.${minor}.${patch + 1}`;
}
