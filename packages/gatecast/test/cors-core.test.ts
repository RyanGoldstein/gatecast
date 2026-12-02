/**
 * The CORS decisions against the shared corpus `fixtures/cors.json` (Rust:
 * `crates/gatecast-core/tests/cors.rs`), and TypeScript's own RegExp and
 * custom-check origins.
 */
import { describe, expect, it } from 'vitest';
import { readFileSync } from 'node:fs';
import type { IncomingMessage } from 'node:http';
import { checkCorsHostnames, corsAllows, corsOriginAllowed, corsPreflightHeaders, corsResponseHeaders, resolveCors, type CorsOption } from '../src/cors-core.js';

const corpus = JSON.parse(readFileSync(new URL('./fixtures/cors.json', import.meta.url), 'utf8')) as {
  originAllowed: { origin: string; hostnames: string[]; expected: boolean }[];
  checkHostnames: { valid: string[][]; invalid: string[][] };
  preflight: { policy: CorsOption; origin: string; requested: string | null; expected: [string, string][] }[];
  response: { policy: CorsOption; origin: string; expected: [string, string][] }[];
};

describe('cors (shared corpus)', () => {
  it.each(corpus.originAllowed)('$origin on $hostnames → $expected', ({ origin, hostnames, expected }) => {
    expect(corsOriginAllowed(origin, hostnames)).toBe(expected);
  });
  it.each(corpus.checkHostnames.valid)('accepts %j', (...hosts) => expect(() => checkCorsHostnames(hosts)).not.toThrow());
  it.each(corpus.checkHostnames.invalid)('⚠ refuses %j', (...hosts) => expect(() => checkCorsHostnames(hosts)).toThrow(/cors.origins/));
  it.each(corpus.preflight)('preflight %#', ({ policy, origin, requested, expected }) => {
    expect(corsPreflightHeaders(resolveCors(policy), origin, requested ?? undefined)).toEqual(expected);
  });
  it.each(corpus.response)('response %#', ({ policy, origin, expected }) => {
    expect(corsResponseHeaders(resolveCors(policy), origin)).toEqual(expected);
  });
});

describe('cors (TypeScript only)', () => {
  const req = {} as IncomingMessage;
  it('a RegExp tests the whole origin; a function decides', async () => {
    const byPattern = resolveCors({ origins: [/^https:\/\/[a-z]+\.example$/] });
    expect(await corsAllows(byPattern, 'https://app.example', req)).toBe(true);
    expect(await corsAllows(byPattern, 'https://app.example.evil', req)).toBe(false);
    const byCheck = resolveCors({ origins: async (origin) => origin.endsWith('.trusted.test') });
    expect(await corsAllows(byCheck, 'https://a.trusted.test', req)).toBe(true);
    expect(await corsAllows(byCheck, 'https://a.other.test', req)).toBe(false);
  });
  it('⚠ refuses a wrong option', () => {
    expect(() => resolveCors({ origins: ['*'] })).toThrow(/cors.origins/);
    expect(() => resolveCors({ origins: ['a.test'], methodz: [] } as never)).toThrow(/unknown field/);
    expect(() => resolveCors({} as never)).toThrow(/origins is required/);
  });
});
