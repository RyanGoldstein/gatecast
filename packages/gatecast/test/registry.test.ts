/**
 * The connection registry (docs/REGISTRY.md): the setting, the key, the
 * Redis calls a connection makes, and a server keeping one for a route —
 * against a recording fake Redis (the `RegistryRedis` calls node-redis has).
 * ⇄ Rust `gatecast_core::registry` / `gatecast_proxy::registry`.
 */
import { describe, expect, it } from 'vitest';
import { ConnectionRegistry, registryKey, registryRule, withRegistry, REGISTRY_DEFAULT_TTL_SECONDS, type RegistryRedis } from '../src/registry.js';

class FakeRedis implements RegistryRedis {
  readonly calls: string[] = [];
  readonly sets = new Map<string, Set<string>>();
  fail = false;
  private check(call: string) {
    this.calls.push(call);
    if (this.fail) throw new Error('redis down');
  }
  async sAdd(key: string, member: string) { this.check(`SADD ${key} ${member}`); (this.sets.get(key) ?? this.sets.set(key, new Set()).get(key)!).add(member); }
  async expire(key: string, seconds: number) { this.check(`EXPIRE ${key} ${seconds}`); }
  async sRem(key: string, member: string) { this.check(`SREM ${key} ${member}`); this.sets.get(key)?.delete(member); }
  async sCard(key: string) { this.check(`SCARD ${key}`); return this.sets.get(key)?.size ?? 0; }
  async del(key: string) { this.check(`DEL ${key}`); this.sets.delete(key); }
  async sMembers(key: string) { this.check(`SMEMBERS ${key}`); return [...(this.sets.get(key) ?? [])]; }
}

describe('the setting and the key', () => {
  it('registryRule', () => {
    expect(registryRule(undefined)).toBeUndefined();
    expect(registryRule(false)).toBeUndefined();
    expect(registryRule(true)).toEqual({ ttlSeconds: REGISTRY_DEFAULT_TTL_SECONDS });
    expect(registryRule({ keyPrefix: 'app:dev:', ttlSeconds: 60 })).toEqual({ keyPrefix: 'app:dev:', ttlSeconds: 60, url: undefined });
    expect(() => registryRule({ ttl: 1 })).toThrow(/unknown field "ttl"/);
    expect(() => registryRule({ ttlSeconds: 0 })).toThrow(/positive whole number/);
    expect(() => registryRule('yes')).toThrow(/true or an object/);
  });

  it('keys follow the pub-sub transport\'s prefix rule (⇄ Rust registry_key)', () => {
    expect(registryKey(undefined, 'u1')).toBe('proxy:connections:u1');
    expect(registryKey('', 'u1')).toBe('proxy:connections:u1');
    expect(registryKey('app:dev:', 'u1')).toBe('app:dev:u1');
    expect(registryKey('app:dev', 'u1')).toBe('app:dev:u1');
    expect(registryKey('a::', 'u1')).toBe('a::u1');
  });
});

describe('ConnectionRegistry', () => {
  it('connect, lookup, disconnect — the set goes when its last connection does', async () => {
    const redis = new FakeRedis();
    const registry = new ConnectionRegistry({ url: 'redis://unused', keyPrefix: 'app:', ttlSeconds: 60 }, async () => redis);
    await registry.connected('u1', 'https://gw/_/callback/a');
    await registry.connected('u1', 'https://gw/_/callback/b');
    expect((await registry.lookup('u1')).sort()).toEqual(['https://gw/_/callback/a', 'https://gw/_/callback/b']);
    await registry.disconnected('u1', 'https://gw/_/callback/a');
    await registry.disconnected('u1', 'https://gw/_/callback/b');
    expect(redis.calls).toEqual([
      'SADD app:u1 https://gw/_/callback/a', 'EXPIRE app:u1 60',
      'SADD app:u1 https://gw/_/callback/b', 'EXPIRE app:u1 60',
      'SMEMBERS app:u1',
      'SREM app:u1 https://gw/_/callback/a', 'SCARD app:u1',
      'SREM app:u1 https://gw/_/callback/b', 'SCARD app:u1', 'DEL app:u1',
    ]);
  });

  it('withRegistry: the route\'s hooks still run; no principal, no entry; a Redis failure is logged, never thrown', async () => {
    const redis = new FakeRedis();
    const registry = new ConnectionRegistry({ url: 'redis://unused', ttlSeconds: 5 }, async () => redis);
    const order: string[] = [];
    const route = withRegistry({
      onConnected: async () => { order.push('route connected'); },
      onDisconnected: async () => { order.push('route disconnected'); },
    }, registry, 'messages');
    const info = { callbackUrl: 'https://gw/_/callback/c', principal: { id: 'u2' } };
    await route.onConnected!(info, undefined as never);
    await route.onDisconnected!(info, undefined as never);
    expect(order).toEqual(['route connected', 'route disconnected']);
    expect(redis.calls[0]).toBe('SADD proxy:connections:u2 https://gw/_/callback/c');
    redis.calls.length = 0;
    await route.onConnected!({ callbackUrl: 'x' }, undefined as never);
    expect(redis.calls).toEqual([]);
    redis.fail = true;
    await expect(route.onConnected!(info, undefined as never)).resolves.toBeUndefined();
    expect(order).toContain('route connected');
  });
});
