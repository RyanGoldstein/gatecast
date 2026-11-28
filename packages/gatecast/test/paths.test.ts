import { describe, it, expect, vi } from 'vitest';
import {
  createPathFilter,
  matchesPathRule,
  pathFilterFromEnv,
  pathOf,
  warnIfControlPathsExcluded,
  stripPathPrefix,
} from '../src/paths.js';

describe('pathOf', () => {
  it('strips the query string', () => {
    expect(pathOf('/api/x?a=1&b=2')).toBe('/api/x');
  });
  it('strips a fragment', () => {
    expect(pathOf('/api/x#frag')).toBe('/api/x');
  });
  it('leaves a bare path alone', () => {
    expect(pathOf('/api/x')).toBe('/api/x');
  });
});

describe('matchesPathRule — prefixes', () => {
  it('matches the prefix itself and anything beneath it', () => {
    expect(matchesPathRule('/api', '/api')).toBe(true);
    expect(matchesPathRule('/api', '/api/v1/users')).toBe(true);
  });

  it('respects segment boundaries', () => {
    // A plain startsWith would disable /apiary too — the kind of surprise that
    // only shows up in production.
    expect(matchesPathRule('/api', '/apiary')).toBe(false);
    expect(matchesPathRule('/api', '/api-internal')).toBe(false);
    expect(matchesPathRule('/events', '/eventsourcing')).toBe(false);
  });

  it('treats a dot as a boundary, so one rule covers both spellings', () => {
    // The proxy serves /_/client and /_/client.js as ONE endpoint.
    // A kill switch that blocked only one would look like it worked.
    expect(matchesPathRule('/_/client', '/_/client.js')).toBe(true);
    expect(matchesPathRule('/_/worker', '/_/worker.js')).toBe(true);
    expect(matchesPathRule('/api', '/api.json')).toBe(true);
  });

  it('a trailing slash means strictly beneath', () => {
    expect(matchesPathRule('/api/', '/api/v1')).toBe(true);
    expect(matchesPathRule('/api/', '/api.json')).toBe(false);
  });

  it('tolerates a trailing slash on the rule', () => {
    expect(matchesPathRule('/api/', '/api/v1')).toBe(true);
  });

  it('does not match an unrelated path', () => {
    expect(matchesPathRule('/api', '/health')).toBe(false);
  });
});

describe('matchesPathRule — wildcards', () => {
  it('matches within a segment with *', () => {
    expect(matchesPathRule('/api/*.json', '/api/users.json')).toBe(true);
    expect(matchesPathRule('/api/*.json', '/api/users.xml')).toBe(false);
  });

  it('does not let * cross a segment boundary', () => {
    expect(matchesPathRule('/api/*', '/api/v1')).toBe(true);
    expect(matchesPathRule('/api/*', '/api/v1/users')).toBe(false);
  });

  it('crosses segments with **', () => {
    expect(matchesPathRule('/api/**', '/api/v1/users')).toBe(true);
    expect(matchesPathRule('/_/**', '/_/message/abc-123')).toBe(true);
  });

  it('treats * and /** as match-everything', () => {
    expect(matchesPathRule('*', '/anything/at/all')).toBe(true);
    expect(matchesPathRule('/**', '/anything/at/all')).toBe(true);
  });
});

describe('createPathFilter', () => {
  it('allows everything when nothing is configured', () => {
    const filter = createPathFilter();
    expect(filter.active).toBe(false);
    expect(filter.allows('/anything')).toBe(true);
  });

  it('refuses anything outside the allow list', () => {
    const filter = createPathFilter({ allow: ['/api', '/health'] });
    expect(filter.allows('/api/v1')).toBe(true);
    expect(filter.allows('/health')).toBe(true);
    expect(filter.allows('/admin')).toBe(false);
  });

  it('refuses a denied path', () => {
    const filter = createPathFilter({ deny: ['/_/message'] });
    expect(filter.allows('/_/message/abc')).toBe(false);
    expect(filter.allows('/_/publish/topic')).toBe(true);
  });

  it('lets deny win over allow', () => {
    // Deny is what someone reaches for in a hurry; a broader allow written weeks
    // earlier must not silently override it.
    const filter = createPathFilter({ allow: ['/**'], deny: ['/_/message'] });
    expect(filter.allows('/api/x')).toBe(true);
    expect(filter.allows('/_/message/abc')).toBe(false);
  });

  it('accepts a comma-separated string as well as an array', () => {
    const filter = createPathFilter({ deny: '/a, /b ,/c' });
    for (const path of ['/a/1', '/b/2', '/c/3']) expect(filter.allows(path)).toBe(false);
    expect(filter.allows('/d')).toBe(true);
  });

  it('ignores blank entries', () => {
    const filter = createPathFilter({ deny: '/a,,  ,/b' });
    expect(filter.denyRules).toEqual(['/a', '/b']);
  });

  it('matches on the path, ignoring the query string', () => {
    const filter = createPathFilter({ deny: ['/_/message'] });
    expect(filter.allows('/_/message/abc?token=x')).toBe(false);
  });

  it('defaults to 404 so a disabled path looks absent', () => {
    expect(createPathFilter({ deny: ['/x'] }).status).toBe(404);
  });

  it('honours a configured status', () => {
    expect(createPathFilter({ deny: ['/x'], status: 503 }).status).toBe(503);
  });

  it('describes itself for the startup log', () => {
    const filter = createPathFilter({ allow: ['/api'], deny: ['/api/admin'] });
    expect(filter.describe()).toBe('allow=[/api] deny=[/api/admin]');
    expect(createPathFilter().describe()).toBe('no path restrictions');
  });

  it('can disable an entire control surface with one wildcard', () => {
    const filter = createPathFilter({ deny: ['/_/**'] });
    expect(filter.allows('/_/message/abc')).toBe(false);
    expect(filter.allows('/_/publish/t')).toBe(false);
    expect(filter.allows('/_/client.js')).toBe(false);
    expect(filter.allows('/')).toBe(true);
  });
});


describe('warnIfControlPathsExcluded', () => {
  it('warns when an allow list would lock out the control endpoints', () => {
    // The symptom (404 on /_/...) looks nothing like the cause.
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    try {
      warnIfControlPathsExcluded(createPathFilter({ allow: ['/api'] }), ['/_']);
      expect(warn).toHaveBeenCalledWith(expect.stringContaining('/_'));
    } finally {
      warn.mockRestore();
    }
  });

  it('stays quiet when the control prefix is covered', () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    try {
      warnIfControlPathsExcluded(createPathFilter({ allow: ['/api', '/_/**'] }), ['/_']);
      expect(warn).not.toHaveBeenCalled();
    } finally {
      warn.mockRestore();
    }
  });

  it('stays quiet when there is no allow list at all', () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    try {
      warnIfControlPathsExcluded(createPathFilter({ deny: ['/x'] }), ['/_']);
      expect(warn).not.toHaveBeenCalled();
    } finally {
      warn.mockRestore();
    }
  });
});

describe('stripPathPrefix', () => {
  it.each([
    ['/api/v1?x=1', '/api', '/v1?x=1'],
    ['/api', '/api', '/'],
    ['/api?x=1', '/api', '/?x=1'],
    ['/apiary', '/api', '/apiary'],
    ['/other', '/api', '/other'],
    ['/api/v1', '/api/', '/v1'],
    ['/x', '/', '/x'],
    ['/x', '', '/x'],
  ])('%s without %j is %s — only at a boundary, always a path (⇄ Rust strip_path_prefix)', (target, prefix, out) => {
    expect(stripPathPrefix(target, prefix)).toBe(out);
  });
});
