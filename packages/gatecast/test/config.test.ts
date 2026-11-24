import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { parseBackends, resolveBackendUrl, loadConfig, BackendEntry } from '../src/config.js';

// Mock dns/promises for SRV lookup tests
vi.mock('node:dns/promises', () => ({
  resolveSrv: vi.fn(),
}));

import { resolveSrv } from 'node:dns/promises';

const mockedResolveSrv = vi.mocked(resolveSrv);

describe('parseBackends', () => {
  beforeEach(() => {
  });

  afterEach(() => {
  });

  it('parses BACKENDS with URL strings', () => {
        const result = parseBackends('{"default":"http://api:80","analytics":"http://stats:9090"}');
    expect(result.default).toEqual({ url: 'http://api:80' });
    expect(result.analytics).toEqual({ url: 'http://stats:9090' });
  });

  it('parses BACKENDS with structured entries', () => {
        const result = parseBackends('{"default":{"service":"api-svc","protocol":"http","port":8080}}');
    expect(result.default).toEqual({ service: 'api-svc', protocol: 'http', port: 8080 });
  });

  it('parses mixed URL strings and structured entries', () => {
        const result = parseBackends('{"default":"http://api:80","analytics":{"service":"stats-svc"}}');
    expect(result.default).toEqual({ url: 'http://api:80' });
    expect(result.analytics).toEqual({ service: 'stats-svc' });
  });

  it('throws when BACKENDS is not set', () => {
    expect(() => parseBackends()).toThrow('backends are required');
  });

  it('throws when BACKENDS is empty', () => {
        expect(() => parseBackends('{}')).toThrow('at least one entry');
  });

  it('allows backends without a default entry', () => {
        const result = parseBackends('{"analytics":"http://stats:9090"}');
    expect(result.analytics).toEqual({ url: 'http://stats:9090' });
    expect(result.default).toBeUndefined();
  });
});

describe('resolveBackendUrl', () => {
  beforeEach(() => {
    mockedResolveSrv.mockReset();
  });

  it('returns url directly when provided', async () => {
    const entry: BackendEntry = { url: 'http://my-service:8080' };
    expect(await resolveBackendUrl('default', entry)).toBe('http://my-service:8080');
    expect(mockedResolveSrv).not.toHaveBeenCalled();
  });

  it('uses explicit port without SRV lookup', async () => {
    const entry: BackendEntry = { service: 'api-svc', port: 8080 };
    expect(await resolveBackendUrl('default', entry)).toBe('http://api-svc:8080');
    expect(mockedResolveSrv).not.toHaveBeenCalled();
  });

  it('uses explicit port with https protocol', async () => {
    const entry: BackendEntry = { service: 'api-svc', port: 8443, protocol: 'https' };
    expect(await resolveBackendUrl('default', entry)).toBe('https://api-svc:8443');
  });

  it('defaults protocol to http', async () => {
    const entry: BackendEntry = { service: 'api-svc', port: 3000 };
    expect(await resolveBackendUrl('default', entry)).toBe('http://api-svc:3000');
  });

  it('performs SRV lookup when port is not specified', async () => {
    mockedResolveSrv.mockResolvedValue([{ name: 'api-svc', port: 9090, priority: 0, weight: 0 }]);
    const entry: BackendEntry = { service: 'api-svc' };
    expect(await resolveBackendUrl('default', entry)).toBe('http://api-svc:9090');
    expect(mockedResolveSrv).toHaveBeenCalledWith('_http._tcp.api-svc');
  });

  it('uses https SRV query when protocol is https', async () => {
    mockedResolveSrv.mockResolvedValue([{ name: 'api-svc', port: 8443, priority: 0, weight: 0 }]);
    const entry: BackendEntry = { service: 'api-svc', protocol: 'https' };
    expect(await resolveBackendUrl('default', entry)).toBe('https://api-svc:8443');
    expect(mockedResolveSrv).toHaveBeenCalledWith('_https._tcp.api-svc');
  });

  it('falls back to port 80 when SRV lookup fails for http', async () => {
    mockedResolveSrv.mockRejectedValue(new Error('ENOTFOUND'));
    const entry: BackendEntry = { service: 'api-svc' };
    expect(await resolveBackendUrl('default', entry)).toBe('http://api-svc:80');
  });

  it('falls back to port 443 when SRV lookup fails for https', async () => {
    mockedResolveSrv.mockRejectedValue(new Error('ENOTFOUND'));
    const entry: BackendEntry = { service: 'api-svc', protocol: 'https' };
    expect(await resolveBackendUrl('default', entry)).toBe('https://api-svc:443');
  });

  it('falls back to port 80 when SRV returns empty results', async () => {
    mockedResolveSrv.mockResolvedValue([]);
    const entry: BackendEntry = { service: 'api-svc' };
    expect(await resolveBackendUrl('default', entry)).toBe('http://api-svc:80');
  });

  it('throws when neither url nor service is provided', async () => {
    await expect(resolveBackendUrl('bad', {})).rejects.toThrow('must have either');
  });
});

describe('loadConfig', () => {
  beforeEach(() => {
    mockedResolveSrv.mockReset();
  });

  afterEach(() => {
  });

  it('resolves URL backends without SRV lookup', async () => {
        const config = await loadConfig({ rawBackends: '{"default":"http://api:8080"}' });
    expect(config.backends.default).toBe('http://api:8080');
    expect(mockedResolveSrv).not.toHaveBeenCalled();
  });

  it('resolves service backends with SRV discovery', async () => {
    mockedResolveSrv.mockResolvedValue([{ name: 'api-svc', port: 9090, priority: 0, weight: 0 }]);
    const config = await loadConfig({ rawBackends: '{"default":{"service":"api-svc"}}' });
    expect(config.backends.default).toBe('http://api-svc:9090');
  });

  it('resolves service backends with explicit port (no SRV)', async () => {
        const config = await loadConfig({ rawBackends: '{"default":{"service":"api-svc","port":8080}}' });
    expect(config.backends.default).toBe('http://api-svc:8080');
    expect(mockedResolveSrv).not.toHaveBeenCalled();
  });

  it('takes port and stripPrefix from options', async () => {
    const config = await loadConfig({
      rawBackends: '{"default":"http://api:80"}',
      port: 9000,
      stripPrefix: '/proxy',
    });
    expect(config.port).toBe(9000);
    expect(config.stripPrefix).toBe('/proxy');
  });
});
