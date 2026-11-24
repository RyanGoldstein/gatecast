/**
 * Reading configuration from the environment.
 *
 * An empty environment variable means "not set". That is not merely a
 * convention — it is forced by how configuration reaches a container: a
 * rendered config map or Secret has a value for every key it declares, so an
 * unconfigured knob arrives as `FOO=""` rather than as an absent variable.
 *
 * `process.env.FOO ?? default` does the wrong thing with that, because `??`
 * falls back only on `undefined`. The failure is quiet and specific to whatever
 * the empty string happens to mean downstream:
 *
 *   - `REDIS_KEY_PREFIX=""` → keys become `:userId` instead of `proxy:connections:userId`
 *   - `DISCONNECT_DELAY_MS=""` → `parseInt('')` → `NaN`
 *   - `PUBSUB_PLUGIN=""` → read as "select no transport", silently disabling
 *     cross-instance delivery
 *
 * Everything that reads the environment goes through here so that class of bug
 * has one place to not exist.
 */

/** Read a variable, treating empty and whitespace-only as unset. */
export function readEnv(name: string, source: NodeJS.ProcessEnv = process.env): string | undefined {
  const raw = source[name];
  if (raw === undefined) return undefined;
  const trimmed = raw.trim();
  return trimmed.length > 0 ? trimmed : undefined;
}

/** An `env` accessor over a given environment, for injection into plugins. */
export function envReader(source: NodeJS.ProcessEnv = process.env): (name: string) => string | undefined {
  return (name) => readEnv(name, source);
}

/** Read an integer, falling back when unset or unparseable. */
export function readIntEnv(
  name: string,
  fallback: number,
  source: NodeJS.ProcessEnv = process.env,
): number {
  const raw = readEnv(name, source);
  if (raw === undefined) return fallback;
  const parsed = Number.parseInt(raw, 10);
  return Number.isFinite(parsed) ? parsed : fallback;
}

/** Read a boolean. Anything but a recognised true/false spelling falls back. */
export function readBoolEnv(
  name: string,
  fallback: boolean,
  source: NodeJS.ProcessEnv = process.env,
): boolean {
  const raw = readEnv(name, source)?.toLowerCase();
  if (raw === undefined) return fallback;
  if (raw === 'true' || raw === '1' || raw === 'yes') return true;
  if (raw === 'false' || raw === '0' || raw === 'no') return false;
  return fallback;
}
