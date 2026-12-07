/**
 * `logger` (ServerOptions): gatecast's own lines — the startup summary, drain
 * notices, errors — go to the application's logger instead of the console,
 * so an app logging JSON (Powertools) keeps one stream. ⇄ Rust
 * `gatecast_core::log::set_logger`.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { startServer } from '../src/server.js';
import { setLogger } from '../src/log.js';

afterEach(() => { setLogger(undefined); vi.restoreAllMocks(); });

describe('the logger option', () => {
  it('⚠ the startup summary and the drain go to the logger, none to the console', async () => {
    const lines: [string, string][] = [];
    const logger = {
      info: (m: string) => { lines.push(['info', m]); },
      warn: (m: string) => { lines.push(['warn', m]); },
      error: (m: string) => { lines.push(['error', m]); },
    };
    const consoleLog = vi.spyOn(console, 'log');
    const consoleWarn = vi.spyOn(console, 'warn');
    const server = await startServer({
      port: 0, logPrefix: 'logged', handlersDir: false, backends: { default: 'http://127.0.0.1:9' },
      hooks: { name: 'chat', shouldHandle: '/', auth: false, messaging: true }, logger,
    });
    // The summary is written once listening, after startServer resolves.
    for (let i = 0; i < 100 && !lines.some(([, m]) => m.startsWith('logged: effective policy')); i++) await new Promise((r) => setTimeout(r, 10));
    await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    const ours = (spy: typeof consoleLog) => spy.mock.calls.filter((c) => String(c[0]).startsWith('logged'));
    expect(ours(consoleLog)).toEqual([]);
    expect(ours(consoleWarn)).toEqual([]);
    expect(lines.some(([level, m]) => level === 'info' && m.startsWith('logged: effective policy'))).toBe(true);
    expect(lines.some(([, m]) => m.includes('draining'))).toBe(true);
  });

  it('without one, the console as before', async () => {
    const consoleLog = vi.spyOn(console, 'log');
    const server = await startServer({
      port: 0, logPrefix: 'plain', handlersDir: false, backends: { default: 'http://127.0.0.1:9' },
      hooks: { name: 'chat', shouldHandle: '/', auth: false, messaging: true },
    });
    const logged = () => consoleLog.mock.calls.some((c) => String(c[0]).startsWith('plain: effective policy'));
    for (let i = 0; i < 100 && !logged(); i++) await new Promise((r) => setTimeout(r, 10));
    await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    expect(consoleLog.mock.calls.some((c) => String(c[0]).startsWith('plain: effective policy'))).toBe(true);
  });
});
