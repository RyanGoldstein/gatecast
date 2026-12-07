/**
 * The command line's arguments: positionals, `--flag value`, `--flag=value`,
 * boolean `--flag`, and repeatable flags (every value kept, in order).
 */
export interface Parsed {
  positional: string[];
  /** Every value of each flag, in order; a boolean flag is `['true']`. */
  flags: Map<string, string[]>;
}

/**
 * Parse `argv` (without the node and script paths). `takesValue` names the
 * flags that consume the next argument; any other flag is boolean. `--`
 * ends the flags.
 */
export function parseArgs(argv: readonly string[], takesValue: ReadonlySet<string>): Parsed {
  const positional: string[] = [];
  const flags = new Map<string, string[]>();
  const add = (name: string, value: string) => flags.set(name, [...(flags.get(name) ?? []), value]);
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--') { positional.push(...argv.slice(i + 1)); break; }
    if (!arg.startsWith('--') || arg === '--') { positional.push(arg); continue; }
    const eq = arg.indexOf('=');
    const name = arg.slice(2, eq < 0 ? undefined : eq);
    if (eq >= 0) { add(name, arg.slice(eq + 1)); continue; }
    if (takesValue.has(name)) {
      const value = argv[i + 1];
      if (value === undefined) throw new UsageError(`--${name} needs a value`);
      add(name, value);
      i++;
      continue;
    }
    add(name, 'true');
  }
  return { positional, flags };
}

/** A mistake in how a command was called: printed with its usage, exit 2. */
export class UsageError extends Error {}

export const one = (p: Parsed, name: string): string | undefined => p.flags.get(name)?.at(-1);
export const all = (p: Parsed, name: string): string[] => p.flags.get(name) ?? [];
export const has = (p: Parsed, name: string): boolean => p.flags.has(name);

/** Flags this command does not know: a usage error, so a typo is never silently ignored. */
export function checkFlags(p: Parsed, known: ReadonlySet<string>): void {
  const unknown = [...p.flags.keys()].filter((f) => !known.has(f));
  if (unknown.length > 0) throw new UsageError(`unknown option${unknown.length > 1 ? 's' : ''}: ${unknown.map((f) => `--${f}`).join(', ')}`);
}
