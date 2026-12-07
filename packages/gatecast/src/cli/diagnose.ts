/**
 * `gatecast diagnose`: what works between this machine and a gateway, as a
 * table — reachability (and whether HTTP/3 is advertised), readiness, the
 * served client, and a socket on each protocol through to its greeting. The
 * terminal's counterpart of the browser's `gatecast.diagnose()`.
 */
import { WebSocket } from 'ws';
import { GATECAST_BINARY, GATECAST_JSON } from '../browser/protocols.js';
import { checkFlags, one, parseArgs, UsageError } from './args.js';
import { socketUrl } from './connect.js';

export const DIAGNOSE_USAGE = `gatecast diagnose <url> [--prefix /_] [--token-env <VAR>] [--cookie-env <VAR>] [--timeout <ms>]`;

type Verdict = 'ok' | 'fail' | 'info';
export interface Check { name: string; verdict: Verdict; detail: string }

const MARK: Record<Verdict, string> = { ok: '✓', fail: '✖', info: '○' };

const VALUE = new Set(['prefix', 'token-env', 'cookie-env', 'timeout']);

async function timed<T>(ms: number, work: (signal: AbortSignal) => Promise<T>): Promise<T> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(new Error(`no answer within ${ms} ms`)), ms);
  try { return await work(controller.signal); } finally { clearTimeout(timer); }
}

function socket(url: string, protocol: string, token: string | undefined, cookie: string | undefined, ms: number): Promise<Check> {
  const name = `socket (${protocol})`;
  return new Promise((resolve) => {
    const ws = new WebSocket(url, [protocol, ...(token ? [`bearer.${token}`] : [])], { headers: cookie ? { cookie } : {} });
    const done = (verdict: Verdict, detail: string) => { clearTimeout(timer); ws.terminate(); resolve({ name, verdict, detail }); };
    const timer = setTimeout(() => done('fail', `no greeting within ${ms} ms`), ms);
    ws.on('unexpected-response', (_req, res) => {
      const chunks: Buffer[] = [];
      res.on('data', (c: Buffer) => chunks.push(c));
      res.on('end', () => {
        const body = Buffer.concat(chunks).toString('utf8');
        let detail = `refused: HTTP ${res.statusCode}`;
        try {
          const parsed = JSON.parse(body) as { error?: string; protocols?: string[] };
          if (parsed.protocols) detail += ` — this route serves ${parsed.protocols.join(', ') || 'no messaging protocol'}`;
          else if (parsed.error) detail += ` — ${parsed.error}`;
        } catch { /* not JSON */ }
        if (res.statusCode === 401 || res.statusCode === 403) detail += token || cookie ? ' (the credential was refused)' : ' (no credential sent: --token-env or --cookie-env)';
        // A binary socket refused while JSON works is the route's choice, not a fault.
        done(protocol === GATECAST_BINARY && res.statusCode === 400 ? 'info' : 'fail', detail);
      });
    });
    ws.on('error', (e) => done('fail', e.message));
    ws.on('message', (data: Buffer, isBinary: boolean) => {
      if (isBinary) { done('ok', `open (${ws.protocol}); a binary greeting`); return; }
      try {
        const hello = JSON.parse(data.toString('utf8')) as { connectionId?: string };
        done('ok', `open (${ws.protocol}), connection ${hello.connectionId ?? '?'}`);
      } catch { done('ok', `open (${ws.protocol})`); }
    });
  });
}

/** The checks, in order. Never throws for a network failure: that is a check's result. */
export async function runDiagnose(target: string, options: { prefix?: string; token?: string; cookie?: string; timeoutMs?: number } = {}): Promise<Check[]> {
  const ms = options.timeoutMs ?? 5_000;
  const prefix = `/${(options.prefix ?? '/_').replace(/^\/+|\/+$/g, '')}`;
  const ws = socketUrl(target);
  const http = new URL(ws);
  http.protocol = http.protocol === 'wss:' ? 'https:' : 'http:';
  const origin = http.origin;
  const headers: Record<string, string> = { ...(options.cookie ? { cookie: options.cookie } : {}) };
  const checks: Check[] = [];
  const get = (path: string, redirect: RequestRedirect = 'follow') => timed(ms, (signal) => fetch(`${origin}${path}`, { headers, redirect, signal }));

  try {
    const res = await get(http.pathname || '/');
    const altSvc = res.headers.get('alt-svc');
    checks.push({ name: 'reach', verdict: 'ok', detail: `HTTP ${res.status} from ${origin}` });
    checks.push({ name: 'HTTP/3', verdict: 'info', detail: altSvc && /h3/.test(altSvc) ? `advertised: ${altSvc}` : 'not advertised (no Alt-Svc h3)' });
  } catch (e) {
    checks.push({ name: 'reach', verdict: 'fail', detail: `${origin}: ${e instanceof Error ? (e.cause instanceof Error ? e.cause.message : e.message) : String(e)}` });
    return checks;
  }

  try {
    const res = await get(`${prefix}/ready`);
    const text = (await res.text()).trim();
    checks.push(res.status === 200 ? { name: 'ready', verdict: 'ok', detail: `${prefix}/ready: 200` }
      : res.status === 404 ? { name: 'ready', verdict: 'info', detail: `${prefix}/ready is not served here (404)` }
      : { name: 'ready', verdict: 'fail', detail: `${prefix}/ready: ${res.status} ${text.slice(0, 80)}` });
  } catch (e) {
    checks.push({ name: 'ready', verdict: 'fail', detail: e instanceof Error ? e.message : String(e) });
  }

  try {
    const res = await get(`${prefix}/client.js`, 'manual');
    const location = res.headers.get('location');
    if (res.status === 302 && location) {
      // A relative Location (`client.<hash>.js`) is relative to the script's own URL.
      const target = new URL(location, `${origin}${prefix}/client.js`).pathname;
      const versioned = await get(target);
      const cache = versioned.headers.get('cache-control') ?? '';
      checks.push(versioned.ok
        ? { name: 'client script', verdict: 'ok', detail: `${prefix}/client.js → ${target} (${cache.includes('immutable') ? 'immutable' : `cache-control: ${cache || 'none'}`})` }
        : { name: 'client script', verdict: 'fail', detail: `${location}: ${versioned.status}` });
    } else {
      checks.push(res.status === 404 ? { name: 'client script', verdict: 'info', detail: `${prefix}/client.js is not served here (404)` } : { name: 'client script', verdict: 'fail', detail: `${prefix}/client.js: ${res.status}` });
    }
  } catch (e) {
    checks.push({ name: 'client script', verdict: 'fail', detail: e instanceof Error ? e.message : String(e) });
  }

  checks.push(await socket(ws, GATECAST_JSON, options.token, options.cookie, ms));
  checks.push(await socket(ws, GATECAST_BINARY, options.token, options.cookie, ms));
  return checks;
}

/** Exit status: 0 nothing failed, 1 a check failed. */
export async function diagnose(argv: readonly string[], out = process.stdout): Promise<number> {
  const p = parseArgs(argv, VALUE);
  checkFlags(p, VALUE);
  const [target, extra] = p.positional;
  if (!target || extra) throw new UsageError('give one gateway URL');
  const env = (flag: string) => {
    const name = one(p, flag);
    if (!name) return undefined;
    if (!process.env[name]) throw new UsageError(`--${flag} ${name}: that variable is not set`);
    return process.env[name];
  };
  const checks = await runDiagnose(target, { prefix: one(p, 'prefix'), token: env('token-env'), cookie: env('cookie-env'), timeoutMs: Number(one(p, 'timeout') ?? 5_000) });
  const width = Math.max(...checks.map((c) => c.name.length));
  for (const c of checks) out.write(`${MARK[c.verdict]} ${c.name.padEnd(width)}  ${c.detail}\n`);
  return checks.some((c) => c.verdict === 'fail') ? 1 : 0;
}
