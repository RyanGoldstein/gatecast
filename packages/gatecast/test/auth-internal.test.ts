import { describe, it, expect } from 'vitest';
import { IncomingMessage } from 'node:http';
import { Socket } from 'node:net';
import internal from '../src/auth/plugins/internal.js';
import { matchesRule } from '../src/auth/net.js';
import type { AuthPluginContext, ConnectionMetadata } from '../src/auth/types.js';

function context(
  config: Record<string, unknown> = {},
  connection: Partial<ConnectionMetadata> = {},
): AuthPluginContext<never> {
  return {
    config: config as never,
    log: { info: () => {}, warn: () => {}, error: () => {} },
    connection: {
      encrypted: false,
      surface: 'main',
      trusted: false,
      kind: 'publish',
      ...connection,
    },
  };
}

const req = () => new IncomingMessage(new Socket());

describe('internal auth plugin — surface provenance', () => {
  it('trusts a surface declared trusted', () => {
    const principal = internal.authenticate(
      req(), context({}, { surface: 'internal', trusted: true }),
    );
    expect(principal).toMatchObject({ internal: true, id: 'internal:internal' });
  });

  it('trusts nothing by default', () => {
    // Installing the plugin grants nothing until a surface is deliberately
    // declared trusted — otherwise it would silently trust the internet.
    expect(internal.authenticate(req(), context({}, { surface: 'main' }))).toBeNull();
  });

  it('does not trust a surface merely because of its name', () => {
    // Trust is declared, not inferred: a surface called "internal" that shares a
    // public port is reachable by anyone.
    expect(
      internal.authenticate(req(), context({}, { surface: 'internal', trusted: false })),
    ).toBeNull();
  });

  it('records which surface matched', () => {
    const principal = internal.authenticate(
      req(), context({}, { surface: 'vpc', trusted: true }),
    );
    expect(principal?.claims).toMatchObject({ surface: 'vpc', matchedBy: 'surface' });
  });
});

describe('internal auth plugin — network provenance', () => {
  it('trusts a peer inside a configured CIDR', () => {
    const ctx = context(
      { cidrs: '10.0.0.0/8' },
      { surface: 'main', remoteAddress: '10.4.5.6' },
    );
    expect(internal.authenticate(req(), ctx)).toMatchObject({
      internal: true,
      claims: { matchedBy: 'network', remoteAddress: '10.4.5.6' },
    });
  });

  it('rejects a peer outside every configured CIDR', () => {
    const ctx = context(
      { cidrs: '10.0.0.0/8' },
      { surface: 'main', remoteAddress: '8.8.8.8' },
    );
    expect(internal.authenticate(req(), ctx)).toBeNull();
  });

  it('expands the `private` shorthand to loopback and RFC1918', () => {
    const inside = context(
      { cidrs: 'private' },
      { surface: 'main', remoteAddress: '192.168.7.7' },
    );
    const outside = context(
      { cidrs: 'private' },
      { surface: 'main', remoteAddress: '203.0.113.4' },
    );
    expect(internal.authenticate(req(), inside)).toMatchObject({ internal: true });
    expect(internal.authenticate(req(), outside)).toBeNull();
  });

  it('matches an IPv4-mapped peer address', () => {
    const ctx = context(
      { cidrs: '10.0.0.0/8' },
      { surface: 'main', remoteAddress: '::ffff:10.1.1.1' },
    );
    expect(internal.authenticate(req(), ctx)).toMatchObject({ internal: true });
  });

  it('accepts either surface or network — they are independent', () => {
    const bySurfaceOnly = context(
      { cidrs: '10.0.0.0/8' },
      { surface: 'internal', trusted: true, remoteAddress: '8.8.8.8' },
    );
    expect(internal.authenticate(req(), bySurfaceOnly)).toMatchObject({
      claims: { matchedBy: 'surface' },
    });
  });

  it('trusts nothing when no CIDR is configured and the surface is untrusted', () => {
    const ctx = context({}, { surface: 'main', remoteAddress: '10.0.0.1' });
    expect(internal.authenticate(req(), ctx)).toBeNull();
  });

  it('never infers trust from a forwarded-for header', () => {
    // The plugin reads the socket, so a spoofed header changes nothing.
    const message = req();
    message.headers['x-forwarded-for'] = '10.0.0.1';
    const ctx = context(
      { cidrs: 'private' },
      { surface: 'main', remoteAddress: '203.0.113.9' },
    );
    expect(internal.authenticate(message, ctx)).toBeNull();
  });
});

describe('internal auth plugin — shape', () => {
  it('marks its principal internal so endpoints can gate on provenance', () => {
    const principal = internal.authenticate(
      req(), context({}, { surface: 'internal', trusted: true }),
    );
    expect(principal?.internal).toBe(true);
  });

  it('is always activatable — its defaults are already a policy', () => {
    expect(internal.canActivate?.(context())).toBe(true);
  });
});

describe('CIDR rules that are wrong in dangerous ways', () => {
  it('refuses a rule with a bare trailing slash instead of trusting everything', () => {
    // ⚠ THE BUG THIS LOCKS DOWN. `Number('')` is 0, so `10.0.0.0/` used to take
    // the `bits === 0` branch and match EVERY address — a truncated or
    // mistyped INTERNAL_CIDRS entry silently trusted the entire internet, and an
    // internal caller may assert any identity.
    expect(matchesRule('8.8.8.8', '10.0.0.0/')).toBe(false);
    expect(matchesRule('10.0.0.1', '10.0.0.0/')).toBe(false);
  });

  it('refuses a prefix that only `Number` would accept', () => {
    // `Number` is lenient in several directions, and each one makes a rule mean
    // something other than it appears to.
    for (const rule of ['10.0.0.0/ 8', '10.0.0.0/0x10', '10.0.0.0/+8', '10.0.0.0/8.0']) {
      expect(matchesRule('10.0.0.1', rule), rule).toBe(false);
    }
  });

  it('still trims whitespace around the WHOLE rule', () => {
    // `'10.0.0.0/8 '` is a valid rule with stray whitespace, which config values
    // routinely carry — trimmed before parsing, and unaffected by the fix above.
    // (My first version of the test above wrongly expected this to be refused.)
    expect(matchesRule('10.0.0.1', ' 10.0.0.0/8 ')).toBe(true);
  });

  it('still accepts an honest /0', () => {
    // Written out, `/0` genuinely means "any" and must keep working — the fix is
    // about refusing an ABSENT prefix, not a deliberate one.
    expect(matchesRule('8.8.8.8', '0.0.0.0/0')).toBe(true);
  });

  it('refuses an out-of-range or non-numeric prefix', () => {
    for (const rule of ['10.0.0.0/33', '10.0.0.0/abc', '10.0.0.0/-1']) {
      expect(matchesRule('10.0.0.1', rule), rule).toBe(false);
    }
  });
});
