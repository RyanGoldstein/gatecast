/**
 * AWS (`gatecast/aws`, docs/AWS.md), held to `fixtures/aws.json` — the file
 * the Rust twin (`gatecast_core::aws`, crates/gatecast-core/tests/aws.rs)
 * reads too. Its signatures come from the AWS SDK's own signer
 * (scripts/gen-aws-fixture.mjs), so both runtimes are held to AWS's.
 *
 * Also: the credential chain's HTTP calls against a fake STS and container
 * endpoint; the KMS signer giving the same signature as the local Ed25519
 * signer; and a route's `signAws` signing what reaches the backend.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createServer, request as httpRequest, type IncomingMessage, type Server } from 'node:http';
import { generateKeyPairSync, sign as cryptoSign } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import {
  awsCredentials, awsCredentialSource, awsRegionOfHost, awsServiceEndpoint, jsonCredentialsAnswer, kmsEd25519Signer,
  kmsSignAnswer, kmsSignRequest, signAwsRequest, webIdentityAnswer, webIdentityRequest, awsSigner, awsCredentialsFresh,
} from '../src/aws/index.js';
import { localEd25519Signer } from '../src/session.js';
import { startServer, type StartServerResult } from '../src/server.js';

// eslint-disable-next-line @typescript-eslint/no-explicit-any
const fixture = JSON.parse(readFileSync(new URL('./fixtures/aws.json', import.meta.url), 'utf8')) as any;

describe('SigV4 — the AWS SDK\'s signatures (fixtures/aws.json)', () => {
  for (const c of fixture.sigv4) {
    it(c.name, () => {
      const headers = signAwsRequest({
        method: c.method, url: c.url, headers: c.headers, body: c.body, region: c.region, service: c.service, unixSeconds: c.unixSeconds,
      }, c.credentials);
      expect(headers).toEqual(c.expect);
    });
  }

  it('a signer takes the region from the host, and refuses a host that names none', async () => {
    const c = fixture.sigv4[0];
    const signer = awsSigner({ service: 'execute-api', credentials: c.credentials });
    expect((await signer({ method: 'GET', url: c.url, headers: c.headers })).authorization).toMatch(/\/us-west-2\/execute-api\//);
    await expect(signer({ method: 'GET', url: 'http://127.0.0.1:1/' })).rejects.toThrow(/names no AWS region/);
  });
});

describe('AWS decisions (fixtures/aws.json)', () => {
  it('the region of a host', () => {
    for (const [host, region] of fixture.regionOfHost) expect(awsRegionOfHost(host), host).toBe(region ?? undefined);
  });

  it('the credential chain\'s source', () => {
    for (const c of fixture.credentialSource) {
      const source = awsCredentialSource(c.env, c.sessionName) as Record<string, unknown>;
      const { credentials: _credentials, ...shown } = source;
      expect(shown, c.name).toEqual(c.expect);
    }
  });

  it('service endpoints', () => {
    for (const c of fixture.serviceEndpoint) expect(awsServiceEndpoint(c.env, c.service, c.region)).toBe(c.expect);
  });

  it('STS: the request, the answer, and an error naming only its code', () => {
    const r = fixture.webIdentityRequest;
    expect(webIdentityRequest(r.roleArn, r.sessionName, r.token)).toBe(r.expect);
    for (const a of fixture.webIdentityAnswer) {
      if (a.error) expect(() => webIdentityAnswer(a.status, a.body)).toThrow(a.error);
      else expect(webIdentityAnswer(a.status, a.body)).toEqual(a.expect);
    }
  });

  it('container and instance answers', () => {
    for (const a of fixture.jsonCredentialsAnswer) {
      if (a.error) expect(() => jsonCredentialsAnswer(a.what, a.status, a.body)).toThrow();
      else expect(jsonCredentialsAnswer(a.what, a.status, a.body)).toEqual(a.expect);
    }
  });

  it('KMS Sign: the request and the answers', () => {
    const k = fixture.kms;
    expect(kmsSignRequest(k.keyId, Buffer.from(k.message))).toBe(k.request);
    for (const a of k.answers) {
      if (a.error) expect(() => kmsSignAnswer(a.status, a.body)).toThrow(a.error);
      else expect(Buffer.from(kmsSignAnswer(a.status, a.body)).toString('hex')).toBe(a.signatureHex);
    }
  });

  it('credentials are renewed five minutes before they expire', () => {
    expect(awsCredentialsFresh({ accessKeyId: 'a', secretAccessKey: 's' }, 1e12)).toBe(true);
    expect(awsCredentialsFresh({ accessKeyId: 'a', secretAccessKey: 's', expiresAt: 1000 }, 699)).toBe(true);
    expect(awsCredentialsFresh({ accessKeyId: 'a', secretAccessKey: 's', expiresAt: 1000 }, 700)).toBe(false);
  });
});

describe('the credential chain over HTTP (fake AWS)', () => {
  let dir: string;
  beforeAll(() => {
    dir = mkdtempSync(join(tmpdir(), 'gatecast-aws-'));
  });
  afterAll(() => rmSync(dir, { recursive: true, force: true }));

  it('IRSA: one STS call for concurrent callers, cached until near expiry', async () => {
    const tokenFile = join(dir, 'token');
    writeFileSync(tokenFile, 'web-identity-token\n');
    const calls: { url: string; body: string }[] = [];
    let now = 1_796_640_000;
    const answer = fixture.webIdentityAnswer[0];
    const fetchFake = (async (url: string, init: { body: string }) => {
      calls.push({ url: String(url), body: String(init.body) });
      return new Response(answer.body, { status: 200 });
    }) as unknown as typeof fetch;
    const provider = awsCredentials({ env: { AWS_ROLE_ARN: 'arn:aws:iam::1:role/r', AWS_WEB_IDENTITY_TOKEN_FILE: tokenFile, AWS_REGION: 'us-west-2' }, sessionName: 'svc', fetch: fetchFake, now: () => now });
    expect(provider.source.kind).toBe('web-identity');
    const [a, b] = await Promise.all([provider(), provider()]);
    expect(a).toEqual(answer.expect);
    expect(b).toBe(a);
    expect(calls).toHaveLength(1);
    expect(calls[0].url).toBe('https://sts.us-west-2.amazonaws.com/');
    expect(calls[0].body).toBe(webIdentityRequest('arn:aws:iam::1:role/r', 'svc', 'web-identity-token'));
    await provider();
    expect(calls).toHaveLength(1);
    now = answer.expect.expiresAt - 100;
    await provider();
    expect(calls).toHaveLength(2);
  });

  it('a container endpoint with a token file', async () => {
    const tokenFile = join(dir, 'pod-token');
    writeFileSync(tokenFile, 'pod-token\n');
    let seen: Record<string, string> = {};
    const fetchFake = (async (_url: string, init: { headers: Record<string, string> }) => {
      seen = init.headers;
      return new Response(fixture.jsonCredentialsAnswer[0].body, { status: 200 });
    }) as unknown as typeof fetch;
    const provider = awsCredentials({ env: { AWS_CONTAINER_CREDENTIALS_FULL_URI: 'http://169.254.170.23/v1/credentials', AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE: tokenFile }, fetch: fetchFake });
    expect(await provider()).toEqual(fixture.jsonCredentialsAnswer[0].expect);
    expect(seen.authorization).toBe('pod-token');
  });

  it('none: refused with why', async () => {
    await expect(awsCredentials({ env: { AWS_EC2_METADATA_DISABLED: 'true' } })()).rejects.toThrow(/no AWS credentials/);
  });
});

describe('kmsEd25519Signer', () => {
  it('signs exactly as the local Ed25519 signer does, with a SigV4-signed KMS call', async () => {
    const key = generateKeyPairSync('ed25519');
    const pem = key.privateKey.export({ format: 'pem', type: 'pkcs8' }) as string;
    let request: { url: string; headers: Record<string, string>; body: string } | undefined;
    // A fake KMS holding the key: what real KMS does for ED25519_SHA_512 over a RAW message.
    const fakeKms = (async (url: string, init: { headers: Record<string, string>; body: string }) => {
      request = { url: String(url), headers: init.headers, body: init.body };
      const message = Buffer.from(JSON.parse(init.body).Message, 'base64');
      return new Response(JSON.stringify({ KeyId: 'k', Signature: cryptoSign(null, message, key.privateKey).toString('base64'), SigningAlgorithm: 'ED25519_SHA_512' }), { status: 200 });
    }) as unknown as typeof fetch;
    const credentials = fixture.sigv4[0].credentials;
    const signer = kmsEd25519Signer('alias/session', { region: 'us-west-2', credentials, fetch: fakeKms });
    const input = Buffer.from('eyJhbGciOiJFZERTQSJ9.eyJ1aWQiOiJhbGljZSJ9');
    const viaKms = Buffer.from(await signer(input));
    const local = Buffer.from(await localEd25519Signer(pem)(input));
    expect(viaKms.equals(local)).toBe(true);
    expect(request!.url).toBe('https://kms.us-west-2.amazonaws.com/');
    expect(request!.headers['x-amz-target']).toBe('TrentService.Sign');
    expect(request!.headers.authorization).toMatch(/^AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE\/\d{8}\/us-west-2\/kms\/aws4_request, SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date;x-amz-security-token;x-amz-target, Signature=[0-9a-f]{64}$/);
    expect(request!.headers.host).toBeUndefined();
    expect(JSON.parse(request!.body)).toMatchObject({ KeyId: 'alias/session', MessageType: 'RAW', SigningAlgorithm: 'ED25519_SHA_512' });
  });

  it('a KMS refusal rejects, naming only its error type', async () => {
    const refusing = (async () => new Response('{"__type":"AccessDeniedException","message":"secret detail"}', { status: 400 })) as unknown as typeof fetch;
    const signer = kmsEd25519Signer('k', { region: 'us-west-2', credentials: { accessKeyId: 'a', secretAccessKey: 's' }, fetch: refusing });
    await expect(signer(Buffer.from('x'))).rejects.toThrow('KMS Sign: HTTP 400 AccessDeniedException');
  });
});

describe('signAws on a route', () => {
  let backend: Server;
  let dir: string;
  let server: StartServerResult;
  let last: { headers: IncomingMessage['headers']; body: string; url: string; method: string } | undefined;
  const credentials = { accessKeyId: 'AKIDEXAMPLE', secretAccessKey: 'wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY', sessionToken: 'tok' };

  beforeAll(async () => {
    backend = createServer((req, res) => {
      let body = '';
      req.on('data', (c: Buffer) => { body += c.toString(); });
      req.on('end', () => {
        last = { headers: req.headers, body, url: req.url!, method: req.method! };
        res.end('ok');
      });
    });
    await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
    dir = mkdtempSync(join(tmpdir(), 'gatecast-sign-aws-'));
    const routes = join(dir, 'routes');
    mkdirSync(routes);
    writeFileSync(join(routes, 'a.js'), `export default { name: 'lambda', shouldHandle: '/fn', backend: 'fn', auth: false, signAws: { service: 'lambda', region: 'us-west-2' } };`);
    writeFileSync(join(routes, 'b.js'), `export default { name: 'noregion', shouldHandle: '/nr', backend: 'fn', auth: false, signAws: { service: 'lambda' } };`);
    server = await startServer({
      port: 0, handlersDir: routes, logPrefix: 'sign-aws',
      backends: { fn: `http://127.0.0.1:${(backend.address() as AddressInfo).port}` },
      awsCredentials: async () => credentials,
    });
  });

  afterAll(async () => {
    await server?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    await new Promise<void>((r) => backend.close(() => r()));
    rmSync(dir, { recursive: true, force: true });
  });

  const send = (path: string, headers: Record<string, string>, body?: string) => new Promise<{ status: number }>((resolve, reject) => {
    const req = httpRequest({ host: '127.0.0.1', port: (server.server.address() as AddressInfo).port, method: body === undefined ? 'GET' : 'POST', path, agent: false, headers }, (res) => {
      res.resume();
      res.on('end', () => resolve({ status: res.statusCode! }));
    });
    req.on('error', reject);
    req.end(body);
  });

  it('the backend gets a valid SigV4 signature over what it received, the caller\'s Authorization replaced', async () => {
    const res = await send('/fn/events?b=2&a=1', { 'content-type': 'application/json', authorization: 'Bearer caller', 'x-amz-date': 'forged', 'x-amz-meta-caller': 'forged' }, '{"x":1}');
    expect(res.status).toBe(200);
    const h = last!.headers;
    const backendHost = `127.0.0.1:${(backend.address() as AddressInfo).port}`;
    expect(h.host).toBe(backendHost);
    expect(h['x-amz-security-token']).toBe('tok');
    expect(h['x-amz-date']).not.toBe('forged');
    expect(h['x-amz-meta-caller']).toBeUndefined();   // a caller's other x-amz-* never reaches the backend
    // Re-sign what arrived, at the date it carries: the same Authorization.
    const date = String(h['x-amz-date']);
    const unixSeconds = Date.UTC(+date.slice(0, 4), +date.slice(4, 6) - 1, +date.slice(6, 8), +date.slice(9, 11), +date.slice(11, 13), +date.slice(13, 15)) / 1000;
    const again = signAwsRequest({ method: last!.method, url: `http://${backendHost}${last!.url}`, headers: { 'content-type': String(h['content-type']) }, body: last!.body, region: 'us-west-2', service: 'lambda', unixSeconds }, credentials);
    expect(h.authorization).toBe(again.authorization);
    expect(h.authorization).toMatch(/SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date;x-amz-security-token,/);
  });

  it('a backend host naming no region, and no signAws.region: 502, never forwarded unsigned', async () => {
    last = undefined;
    expect((await send('/nr', {})).status).toBe(502);
    expect(last).toBeUndefined();
  });
});
