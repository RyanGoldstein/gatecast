/**
 * Where rate-limit buckets live (`docs/LIMITS.md` §2): this process, or Redis
 * for the whole fleet (`limits.store: 'redis'`), falling back to this process
 * when Redis cannot answer in time. ⇄ Rust `gatecast_proxy::rate_store`.
 */
import { logError } from './log.js';
import type { Decision } from './rate-limit-core.js';
import { getInstruments } from './telemetry.js';

/** How long one Redis step may take before the local bucket answers instead. ⇄ Rust `FLEET_STEP`. */
export const FLEET_STEP_MS = 50;
/** After a Redis failure, how long the local buckets answer alone. ⇄ Rust `FLEET_RETRY`. */
export const FLEET_RETRY_MS = 5_000;

/**
 * GCRA as a Redis script, on Redis's own clock so every pod agrees. ⚠ The
 * same text as Rust's `gatecast_core::rate_limit::GCRA_LUA` (a test holds
 * them equal).
 */
export const GCRA_LUA = `-- gatecast GCRA
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000000 + tonumber(t[2])
local interval = tonumber(ARGV[1])
local burst = math.max(1, tonumber(ARGV[2]))
local tat = tonumber(redis.call('GET', KEYS[1]))
if tat == nil or tat < now then tat = now end
local nxt = tat + interval
local allow_at = nxt - burst * interval
if allow_at < 0 then allow_at = 0 end
if now < allow_at then return {0, allow_at - now} end
redis.call('SET', KEYS[1], string.format('%.0f', nxt), 'PX', math.floor((nxt - now) / 1000) + 1)
return {1, 0}
`;

interface RedisEval {
  connect(): Promise<unknown>;
  eval(script: string, options: { keys: string[]; arguments: string[] }): Promise<unknown>;
  quit?(): Promise<unknown>;
  on?(event: 'error', listener: (err: unknown) => void): unknown;
}

function bounded<T>(promise: Promise<T>): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('redis: timed out')), FLEET_STEP_MS);
    timer.unref?.();
    promise.then((v) => { clearTimeout(timer); resolve(v); }, (e) => { clearTimeout(timer); reject(e); });
  });
}

/** Buckets in Redis, under `<keyBase>:ratelimit:<bucket>`. */
export class FleetStore {
  private client?: RedisEval;
  private connecting?: Promise<RedisEval | undefined>;
  private downUntil = 0;

  constructor(private readonly url: string, private readonly keyBase: string) {}

  /**
   * The decision, or undefined when Redis cannot make it (the caller's local
   * bucket answers). A failure is counted once, then Redis rests.
   */
  async check(bucket: string, intervalUs: number, burst: number): Promise<Decision | undefined> {
    if (Date.now() < this.downUntil) return undefined;
    try {
      const client = await this.connect();
      if (!client) return undefined;
      const reply = await bounded(client.eval(GCRA_LUA, { keys: [`${this.keyBase}:ratelimit:${bucket}`], arguments: [String(intervalUs), String(burst)] }));
      if (!Array.isArray(reply) || reply.length !== 2) throw new Error('redis: the rate-limit script answered something else');
      return Number(reply[0]) === 1 ? { allow: true, tat: 0 } : { allow: false, retryAfterUs: Math.max(0, Number(reply[1])) };
    } catch (err) {
      this.down(err);
      return undefined;
    }
  }

  private async connect(): Promise<RedisEval | undefined> {
    if (this.client) return this.client;
    this.connecting ??= (async () => {
      const { createClient } = (await import('redis')) as unknown as {
        createClient(o: { url: string; socket?: { reconnectStrategy?: false; connectTimeout?: number } }): RedisEval;
      };
      const client = createClient({ url: this.url, socket: { reconnectStrategy: false, connectTimeout: FLEET_STEP_MS } });
      client.on?.('error', (err) => this.down(err));
      await bounded(client.connect());
      this.client = client;
      return client;
    })().finally(() => { this.connecting = undefined; });
    return this.connecting;
  }

  private down(err: unknown): void {
    if (Date.now() >= this.downUntil) {
      logError(`gatecast: rate-limit store: ${err instanceof Error ? err.message : String(err)}; local buckets answer for ${FLEET_RETRY_MS / 1000}s`);
      getInstruments().limitsStoreErrors.add(1);
    }
    this.downUntil = Date.now() + FLEET_RETRY_MS;
    const client = this.client;
    this.client = undefined;
    void client?.quit?.().catch(() => undefined);
  }
}
