/**
 * Connection draining, for zero-downtime rollouts.
 *
 * ## ⚠ What this replaces
 *
 * the host application's SIGTERM handler used to flush telemetry and call `process.exit(0)`.
 * The server was never closed, so on every rollout every in-flight request was
 * severed, every SSE stream dropped and every WebSocket cut — mid-response. It
 * looked like a clean shutdown because the process exited 0.
 *
 * ## ⚠ Draining is the SECOND half. The first is waiting to be unrouted.
 *
 * Kubernetes removes a terminating pod from its Service endpoints and sends
 * SIGTERM **concurrently**, and endpoint removal has to propagate to every
 * kube-proxy and ingress before traffic stops arriving. A process that stops
 * accepting the instant SIGTERM lands will refuse connections that were routed
 * to it microseconds earlier — which is a 502 for the client, caused by shutting
 * down too promptly.
 *
 * So the sequence is:
 *
 * ```text
 *   SIGTERM  →  keep serving for `preStopDelayMs`   ← endpoints propagate
 *            →  stop accepting new connections
 *            →  wait for in-flight work to finish   ← up to `drainTimeoutMs`
 *            →  flush telemetry, exit
 * ```
 *
 * The delay must be shorter than the pod's `terminationGracePeriodSeconds`, or
 * the kubelet sends SIGKILL in the middle of the drain and the whole exercise is
 * wasted.
 */
import type { Server } from 'node:http';

export interface DrainOptions {
  /**
   * How long to keep accepting after SIGTERM, while the endpoint removal
   * propagates. ⚠ Zero means "stop accepting immediately", which is the
   * behaviour that causes the 502s this exists to prevent.
   */
  preStopDelayMs?: number;
  /** How long to wait for in-flight work once accepting has stopped. */
  drainTimeoutMs?: number;
  log?: (message: string) => void;
}

/** Defaults chosen to fit inside a 30s grace period with room to spare. */
export const DEFAULT_PRE_STOP_DELAY_MS = 5_000;
export const DEFAULT_DRAIN_TIMEOUT_MS = 15_000;

/**
 * Stop a server accepting, then wait for what it is already doing.
 *
 * Returns once everything has finished or the timeout expires — never hangs, so
 * a wedged connection cannot turn a rollout into a SIGKILL.
 */
export async function drainServer(
  servers: readonly Server[],
  options: DrainOptions = {},
): Promise<{ drained: boolean; remaining: number }> {
  const log = options.log ?? (() => {});
  const preStop = options.preStopDelayMs ?? DEFAULT_PRE_STOP_DELAY_MS;
  const timeout = options.drainTimeoutMs ?? DEFAULT_DRAIN_TIMEOUT_MS;

  if (preStop > 0) {
    log(`draining: still accepting for ${preStop}ms while endpoints propagate`);
    await new Promise((resolve) => setTimeout(resolve, preStop));
  }

  // `close()` stops accepting and fires its callback once every connection has
  // ended. It does NOT close idle keep-alive connections, which is why
  // `closeIdleConnections` is called too — otherwise a pooled client that sends
  // nothing holds the drain open for the full timeout.
  log('draining: no longer accepting');
  const closing = servers.map(
    (server) =>
      new Promise<void>((resolve) => {
        server.close(() => resolve());
        server.closeIdleConnections();
      }),
  );

  let timer: NodeJS.Timeout | undefined;
  const expired = new Promise<'timeout'>((resolve) => {
    timer = setTimeout(() => resolve('timeout'), timeout);
  });

  const outcome = await Promise.race([Promise.all(closing).then(() => 'done' as const), expired]);
  if (timer) clearTimeout(timer);

  if (outcome === 'done') {
    log('draining: all connections finished');
    return { drained: true, remaining: 0 };
  }

  // ⚠ Timed out. Say so rather than exiting quietly: a rollout that always
  // hits this is one where something never finishes, and the only trace is
  // this line.
  log(`draining: timed out after ${timeout}ms — closing what is left`);
  for (const server of servers) server.closeAllConnections();
  return { drained: false, remaining: servers.length };
}

/**
 * Wire SIGTERM and SIGINT to a drain.
 *
 * ⚠ `once`, not `on`: a second signal during a drain means somebody is impatient
 * or the orchestrator has escalated, and the right response is to let the
 * default handler kill the process rather than to start a second drain.
 */
export function onShutdown(
  handler: () => Promise<void>,
  signals: readonly NodeJS.Signals[] = ['SIGTERM', 'SIGINT'],
): void {
  for (const signal of signals) {
    process.once(signal, () => {
      void handler().finally(() => process.exit(0));
    });
  }
}
