/**
 * `<prefix>/ready` — readiness: can this process proxy, right now, and is it
 * staying? (`docs/READINESS.md`)
 *
 * A real request, not a port check: gatecast runs a tiny echo backend bound to
 * the loopback interface on an ephemeral port — reachable from this process
 * only — and each probe sends it a random nonce through `forwardRequest`, the
 * client every proxied request uses (connection setup, timeout, headers). 200
 * only when the nonce comes back in time. It depends on nothing outside the
 * process: a backend that is down must not take every pod out of rotation.
 *
 * ⚠ Drain-aware. From the moment a drain begins (`stop()`, SIGTERM) it answers
 * 503 while the process keeps serving through its pre-stop window, so a load
 * balancer and the kubelet stop sending NEW connections before the listener
 * stops accepting them — the handover that otherwise surfaces as a client's
 * "socket hang up". Liveness (an application's health route) is separate and
 * stays up.
 *
 * ⇄ Rust `gatecast_proxy::ready`.
 */
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { randomUUID } from 'node:crypto';
import { collectBody, forwardRequest } from './upstream.js';

/** The longest a probe waits for its echo. */
export const READY_TIMEOUT_MS = 1_000;
/** The header the nonce travels in. */
export const READY_NONCE_HEADER = 'x-gatecast-ready';

export type ReadyOutcome = { ok: true } | { ok: false; reason: 'draining' | 'echo-failed' | 'echo-mismatch' | 'not-started' };

export interface ReadyCheck {
  /** Start the echo backend (127.0.0.1, ephemeral port). */
  start(): Promise<void>;
  /** From now on every probe answers draining. Not reversible. */
  drain(): void;
  readonly draining: boolean;
  /** One probe. */
  probe(): Promise<ReadyOutcome>;
  /** Stop the echo backend. */
  close(): Promise<void>;
}

export function createReadyCheck(timeoutMs: number = READY_TIMEOUT_MS): ReadyCheck {
  let echo: Server | undefined;
  let port = 0;
  let draining = false;
  return {
    async start() {
      echo = createServer((req, res) => {
        req.resume();
        const nonce = req.headers[READY_NONCE_HEADER];
        res.writeHead(200, { 'content-type': 'text/plain', 'cache-control': 'no-store' });
        res.end(typeof nonce === 'string' ? nonce : '');
      });
      // Never keep the process alive on its own account.
      echo.unref();
      await new Promise<void>((resolve, reject) => {
        echo!.once('error', reject);
        echo!.listen(0, '127.0.0.1', () => resolve());
      });
      port = (echo.address() as AddressInfo).port;
    },
    drain() {
      draining = true;
    },
    get draining() {
      return draining;
    },
    async probe() {
      if (draining) return { ok: false, reason: 'draining' };
      if (!echo || port === 0) return { ok: false, reason: 'not-started' };
      const nonce = randomUUID();
      try {
        const res = await forwardRequest(new URL(`http://127.0.0.1:${port}`), 'GET', '/', { [READY_NONCE_HEADER]: nonce, host: `127.0.0.1:${port}` }, null, timeoutMs);
        const body = (await collectBody(res)).toString();
        return res.statusCode === 200 && body === nonce ? { ok: true } : { ok: false, reason: 'echo-mismatch' };
      } catch {
        return { ok: false, reason: 'echo-failed' };
      }
    },
    async close() {
      if (!echo) return;
      const server = echo;
      echo = undefined;
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}
