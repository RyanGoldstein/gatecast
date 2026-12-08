/**
 * `gatecast.diagnose()`: what works between this page and its gateways, and
 * what does not, in one table — for the cross-site setups (CORS, cookies,
 * session tokens) whose failures the browser otherwise reports as a bare
 * "network error". Read-only apart from the session check, which mints and
 * hands over a token exactly as the page's session would.
 */
import { createSession, type Session } from './session';

export interface DiagnoseCheck {
  /** `reach`, `session.mint`, `session.accept` or `messaging`. */
  check: string;
  /** The URL or host the check is about. */
  target: string;
  /** `true` passed, `false` failed, `null` skipped. */
  ok: boolean | null;
  detail: string;
}

export interface DiagnoseReport {
  ok: boolean;
  checks: DiagnoseCheck[];
}

export interface DiagnoseOptions {
  /** Gateway base URLs to check. The served script adds the one that served it. */
  hosts?: readonly string[];
  /** The gateways' control prefix. Default: `/_` (the served script: its own). */
  prefix?: string;
  /**
   * The session to check — its `refresh()` is called. `true`: a throwaway
   * session over `hosts`. Default: the page's session (`gatecast.session()`)
   * if it has one, else none.
   */
  session?: Session | boolean;
  /** Where a throwaway session (`session: true`) mints. Default: this page's origin + prefix. */
  mintUrl?: string;
  /** A client whose connection to report. Default: the page's (`MessageClient.instance`). */
  client?: { isConnected: boolean; connectionId: string | null; sharedMode?: string } | null;
  /** Print the table to the console. Default: true. */
  log?: boolean;
  /** For tests. Default: the global `fetch`. */
  fetch?: typeof fetch;
}

function trimBase(url: string): string {
  return url.replace(/\/+$/, '');
}

export async function diagnose(options: DiagnoseOptions = {}): Promise<DiagnoseReport> {
  const prefix = '/' + (options.prefix ?? '/_').replace(/^\/+|\/+$/g, '');
  const hosts = [...new Set((options.hosts ?? []).map(trimBase))];
  const fetcher: typeof fetch = options.fetch ?? ((input, init) => fetch(input, init));
  const checks: DiagnoseCheck[] = [];

  // Reachable at all: an opaque answer is enough — CORS is the session check's.
  await Promise.all(hosts.map(async (host) => {
    const target = host + prefix + '/health';
    try {
      await fetcher(target, { mode: 'no-cors', credentials: 'omit', cache: 'no-store' });
      checks.push({ check: 'reach', target: host, ok: true, detail: 'answered' });
    } catch (err) {
      checks.push({ check: 'reach', target: host, ok: false, detail: `no answer from ${target} (${String(err)})` });
    }
  }));

  let session: Session | undefined;
  let throwaway = false;
  if (options.session === true) {
    session = createSession({ hosts, prefix, mintUrl: options.mintUrl, fetch: fetcher, autoStart: false });
    throwaway = true;
  } else if (options.session) {
    session = options.session;
  }
  if (session) {
    try {
      const state = await session.refresh();
      checks.push({ check: 'session.mint', target: 'mint', ok: true, detail: `token until ${new Date(state.expiresAt ?? 0).toISOString()}` });
    } catch (err) {
      const e = err as { step?: string; status?: number; message?: string };
      if (e.step === 'mint') {
        checks.push({
          check: 'session.mint', target: 'mint', ok: false,
          detail: e.status === 401 ? '401: not signed in on this site (no credential the mint route accepts)' : String(e.message),
        });
      } else {
        checks.push({ check: 'session.mint', target: 'mint', ok: true, detail: 'minted' });
      }
    }
    const state = session.state;
    for (const [host, answer] of Object.entries(state.hosts)) {
      checks.push(answer === null
        ? { check: 'session.accept', target: host, ok: null, detail: 'not tried (the mint failed)' }
        : {
            check: 'session.accept', target: host, ok: answer.ok,
            detail: answer.ok ? `${answer.status}: cookie set`
              : answer.status === 0 ? 'blocked: unreachable, or this page\'s origin is not allowed (CORS / WEB_ORIGINS)'
              : answer.status === 403 ? '403: this page\'s origin may not hand a token over'
              : `${answer.status}`,
          });
    }
    if (throwaway) session.close();
  } else {
    checks.push({ check: 'session', target: '-', ok: null, detail: 'no session on this page' });
  }

  const client = options.client;
  if (client) {
    checks.push({
      check: 'messaging', target: 'connection',
      ok: client.isConnected,
      detail: (client.isConnected ? `connected as ${client.connectionId}` : 'not connected (see the console for the client\'s own log)')
        + (client.sharedMode ? `; shared: ${client.sharedMode}` : ''),
    });
  } else {
    checks.push({ check: 'messaging', target: '-', ok: null, detail: 'no client on this page' });
  }

  const report: DiagnoseReport = { ok: checks.every((c) => c.ok !== false), checks };
  if (options.log !== false && typeof console !== 'undefined') {
    console.log(`[gatecast] diagnose: ${report.ok ? 'all good' : 'problems found'}`);
    if (typeof console.table === 'function') console.table(checks);
    else for (const c of checks) console.log(c);
  }
  return report;
}
