import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { createServer, request as httpReq, IncomingMessage, Server } from 'node:http';
import { mergeRules, createPathFilter } from '../src/paths.js';
import { startServer, type StartServerResult } from '../src/server.js';
import type { AuthPlugin } from '../src/auth/types.js';

describe('mergeRules', () => {
  it('combines several sources in order', () => {
    expect(mergeRules(['/a'], ['/b'])).toEqual(['/a', '/b']);
  });

  it('accepts strings, arrays and undefined together', () => {
    expect(mergeRules('/a,/b', ['/c'], undefined)).toEqual(['/a', '/b', '/c']);
  });

  it('drops duplicates so a rule stated twice is not applied twice', () => {
    expect(mergeRules(['/a', '/b'], ['/b', '/c'])).toEqual(['/a', '/b', '/c']);
  });

  it('trims and ignores blanks', () => {
    expect(mergeRules(' /a , ', ['', '/b'])).toEqual(['/a', '/b']);
  });

  it('is empty when every source is', () => {
    expect(mergeRules(undefined, '', [])).toEqual([]);
  });
});

// ── Composition over a live server ───────────────────────────────────

function body(res: IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    res.on('data', (c: Buffer) => chunks.push(c));
    res.on('end', () => resolve(Buffer.concat(chunks).toString()));
    res.on('error', reject);
  });
}

function get(port: number, path: string, headers: Record<string, string> = {}) {
  return new Promise<number>((resolve, reject) => {
    httpReq({ hostname: '127.0.0.1', port, path, headers }, async (res) => {
      await body(res);
      resolve(res.statusCode ?? 0);
    }).on('error', reject).end();
  });
}

const tokenAuth: AuthPlugin = {
  name: 'token',
  authenticate: (req) => (req.headers['authorization'] === 'Bearer good' ? { id: 'alice' } : null),
};
const GOOD = { authorization: 'Bearer good' };

describe('options alone drive the filters', () => {
  // Composing a code baseline with an environment variable used to happen inside
  // startServer. The host application now owns that merge — it is the one
  // reading the environment — and `mergeRules` is exported for it. What the
  // library still guarantees is the precedence between the lists it is handed.

  it('deny beats allow, whatever their origin', () => {
    const filter = createPathFilter({ allow: ['/**'], deny: ['/locked'] });
    expect(filter.allows('/anything')).toBe(true);
    expect(filter.allows('/locked')).toBe(false);
  });

  it('a merged list behaves as one list', () => {
    const filter = createPathFilter({ deny: mergeRules('/from-code', '/from-config') });
    expect(filter.allows('/from-code')).toBe(false);
    expect(filter.allows('/from-config')).toBe(false);
    expect(filter.allows('/elsewhere')).toBe(true);
  });
});
