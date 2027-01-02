#!/usr/bin/env node
// Regenerates packages/gatecast/test/fixtures/aws.json (docs/AWS.md): SigV4
// requests signed by the AWS SDK's own signer (@smithy/signature-v4) at a
// fixed clock, and the credential chain's and KMS's decisions. Both runtimes
// are held to it (packages/gatecast/test/aws.test.ts, crates/gatecast-core/tests/aws.rs).
//
// The signatures come from the AWS SDK, not from gatecast — so the fixture
// proves both signers against AWS's, not against each other. The decisions
// are held here as literal expectations.
//   node scripts/gen-aws-fixture.mjs
// Only regenerate for an intended change, and read the diff. The credentials
// are AWS's documentation example values, not real ones.
import { createHash, createHmac } from 'node:crypto';
import { writeFileSync } from 'node:fs';
import { SignatureV4 } from '@smithy/signature-v4';

const OUT = new URL('../packages/gatecast/test/fixtures/aws.json', import.meta.url);

class Sha256 {
  constructor(secret) {
    this.hash = secret === undefined ? createHash('sha256') : createHmac('sha256', secret);
  }
  update(data) {
    this.hash.update(data);
  }
  async digest() {
    return new Uint8Array(this.hash.digest());
  }
}

const IRSA = { accessKeyId: 'AKIDEXAMPLE', secretAccessKey: 'wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY', sessionToken: 'session-token-example' };
const STATIC = { accessKeyId: 'AKIDEXAMPLE', secretAccessKey: 'wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY' };

async function sign(c) {
  const url = new URL(c.url);
  const query = {};
  for (const [name, value] of url.searchParams) {
    const prior = query[name];
    query[name] = prior === undefined ? value : [...(Array.isArray(prior) ? prior : [prior]), value];
  }
  const signer = new SignatureV4({ service: c.service, region: c.region, credentials: c.credentials, sha256: Sha256 });
  const signed = await signer.sign({
    method: c.method,
    protocol: url.protocol,
    hostname: url.hostname,
    ...(url.port ? { port: Number(url.port) } : {}),
    path: url.pathname,
    query,
    headers: { ...c.headers, host: url.host, 'x-amz-content-sha256': createHash('sha256').update(c.body ?? '').digest('hex') },
    ...(c.body !== undefined ? { body: c.body } : {}),
  }, { signingDate: new Date(c.unixSeconds * 1000) });
  return Object.fromEntries(Object.entries(signed.headers).map(([k, v]) => [k.toLowerCase(), v]));
}

const kmsBody = JSON.stringify({
  KeyId: 'arn:aws:kms:us-west-2:111111111111:key/example',
  Message: Buffer.from('eyJhbGciOiJFZERTQSJ9.eyJ1aWQiOiJhbGljZSJ9').toString('base64'),
  MessageType: 'RAW',
  SigningAlgorithm: 'ED25519_SHA_512',
});

const inputs = [
  // API Gateway (execute-api), as a gateway calls an internal API.
  { name: 'execute-api GET through a VPC endpoint, with a session token', credentials: IRSA, unixSeconds: 1796641809, method: 'GET', region: 'us-west-2', service: 'execute-api', url: 'https://lysew8lk54-vpce-0abc123def4567890.execute-api.us-west-2.amazonaws.com/dev/vault/documents/access?userId=00ubkzuygiUBHqflN0x7&tenantId=t1&documentIds=713aa563-dd73-43b9-b7af-6d586a5b3012', headers: { accept: 'application/json' } },
  { name: 'a query needing encoding (+, /, space, ~, *), keys out of order; no session token', credentials: STATIC, unixSeconds: 1796641809, method: 'GET', region: 'us-west-2', service: 'execute-api', url: 'https://abc123.execute-api.us-west-2.amazonaws.com/dev/x?z=1&a=b+c&path=%2Fa%2Fb&t=~x*y&a=a', headers: { accept: 'application/json' } },
  { name: 'a query with +, %2F, ~ and *', credentials: STATIC, unixSeconds: 1796641809, method: 'GET', region: 'us-west-2', service: 'execute-api', url: 'https://abc123-vpce-1.execute-api.us-west-2.amazonaws.com/dev/items?userId=a+b&tenantId=t%2F1&ids=x~y*z', headers: { accept: 'application/json' } },
  { name: 'another region, another day', credentials: IRSA, unixSeconds: 1798761600, method: 'GET', region: 'eu-central-1', service: 'execute-api', url: 'https://q1w2e3r4t5.execute-api.eu-central-1.amazonaws.com/prod/ping', headers: { accept: 'application/json' } },
  // KMS Sign, as the session mint's signer sends it.
  { name: 'KMS Sign, with a session token', credentials: IRSA, unixSeconds: 1796641809, method: 'POST', region: 'us-west-2', service: 'kms', url: 'https://kms.us-west-2.amazonaws.com/', headers: { 'content-type': 'application/x-amz-json-1.1', 'x-amz-target': 'TrentService.Sign' }, body: kmsBody },
  { name: 'KMS Sign at an endpoint override with a port; static keys', credentials: STATIC, unixSeconds: 1796641809, method: 'POST', region: 'us-west-2', service: 'kms', url: 'http://127.0.0.1:4566/', headers: { 'content-type': 'application/x-amz-json-1.1', 'x-amz-target': 'TrentService.Sign' }, body: kmsBody },
  // gatecast's own: what a route's signAws forwards.
  { name: 'a Lambda function URL POST with a JSON body', credentials: IRSA, unixSeconds: 1796641809, method: 'POST', region: 'us-west-2', service: 'lambda', url: 'https://abcdefghijklmnopqrstuvwxyz012345.lambda-url.us-west-2.on.aws/events/ingest', headers: { 'content-type': 'application/json' }, body: '{"event":"x","n":1}' },
  { name: 'a path needing encoding, encoded again; empty and dot segments normalized', credentials: STATIC, unixSeconds: 1796641809, method: 'PUT', region: 'us-west-2', service: 'execute-api', url: 'https://abc123.execute-api.us-west-2.amazonaws.com/dev//a%20b/%C3%BC/x%2Fy/./z/', headers: { 'content-type': 'text/plain' }, body: 'hello' },
  { name: 'header values signed canonical (trimmed, runs as one space), sent as given', credentials: STATIC, unixSeconds: 1796641809, method: 'GET', region: 'us-west-2', service: 'execute-api', url: 'https://abc123.execute-api.us-west-2.amazonaws.com/dev/', headers: { 'x-note': '  a   b  c ', accept: 'application/json' } },
];

const sigv4 = [];
for (const c of inputs) sigv4.push({ ...c, expect: await sign(c) });

const fixture = {
  about: 'AWS (docs/AWS.md): SigV4 signed by the AWS SDK (@smithy/signature-v4) at a fixed clock, and the credential chain, STS, container/instance and KMS decisions. Generated by scripts/gen-aws-fixture.mjs. The credentials are AWS documentation example values, not real ones.',
  sigv4,
  regionOfHost: [
    ['abc123.execute-api.us-west-2.amazonaws.com', 'us-west-2'],
    ['lysew8lk54-vpce-0abc123def4567890.execute-api.us-west-2.amazonaws.com', 'us-west-2'],
    ['abcdefghijklmnopqrstuvwxyz012345.lambda-url.eu-west-1.on.aws', 'eu-west-1'],
    ['kms.ap-southeast-2.amazonaws.com', 'ap-southeast-2'],
    ['kms.us-west-2.amazonaws.com:443', 'us-west-2'],
    ['sts.amazonaws.com', null],
    ['localhost:4566', null],
    ['example.com', null],
    ['abc.execute-api.amazonaws.com', null],
  ],
  credentialSource: [
    { name: 'static keys win', env: { AWS_ACCESS_KEY_ID: 'AKIDEXAMPLE', AWS_SECRET_ACCESS_KEY: 'secret', AWS_SESSION_TOKEN: 'tok', AWS_ROLE_ARN: 'arn:aws:iam::1:role/r', AWS_WEB_IDENTITY_TOKEN_FILE: '/t' }, expect: { kind: 'static' } },
    { name: 'IRSA: web identity through regional STS, the given session name', sessionName: 'svc', env: { AWS_ROLE_ARN: 'arn:aws:iam::1:role/r', AWS_WEB_IDENTITY_TOKEN_FILE: '/var/run/token', AWS_REGION: 'us-west-2' }, expect: { kind: 'web-identity', roleArn: 'arn:aws:iam::1:role/r', tokenFile: '/var/run/token', sessionName: 'svc', stsUrl: 'https://sts.us-west-2.amazonaws.com/' } },
    { name: 'web identity: AWS_ROLE_SESSION_NAME wins; an STS endpoint override', sessionName: 'svc', env: { AWS_ROLE_ARN: 'arn:aws:iam::1:role/r', AWS_WEB_IDENTITY_TOKEN_FILE: '/t', AWS_ROLE_SESSION_NAME: 'mine', AWS_ENDPOINT_URL_STS: 'http://localhost:4566' }, expect: { kind: 'web-identity', roleArn: 'arn:aws:iam::1:role/r', tokenFile: '/t', sessionName: 'mine', stsUrl: 'http://localhost:4566/' } },
    { name: 'web identity without a region: us-east-1, the default session name', env: { AWS_ROLE_ARN: 'arn:aws:iam::1:role/r', AWS_WEB_IDENTITY_TOKEN_FILE: '/t' }, expect: { kind: 'web-identity', roleArn: 'arn:aws:iam::1:role/r', tokenFile: '/t', sessionName: 'gatecast', stsUrl: 'https://sts.us-east-1.amazonaws.com/' } },
    { name: 'ECS: the relative URI on the container host', env: { AWS_CONTAINER_CREDENTIALS_RELATIVE_URI: '/v2/credentials/abc' }, expect: { kind: 'container', url: 'http://169.254.170.2/v2/credentials/abc' } },
    { name: 'EKS Pod Identity: the full URI and a token file', env: { AWS_CONTAINER_CREDENTIALS_FULL_URI: 'http://169.254.170.23/v1/credentials', AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE: '/var/run/pod-identity/token' }, expect: { kind: 'container', url: 'http://169.254.170.23/v1/credentials', tokenFile: '/var/run/pod-identity/token' } },
    { name: 'nothing set: instance metadata', env: {}, expect: { kind: 'instance', endpoint: 'http://169.254.169.254' } },
    { name: 'instance metadata at an override', env: { AWS_EC2_METADATA_SERVICE_ENDPOINT: 'http://[fd00:ec2::254]' }, expect: { kind: 'instance', endpoint: 'http://[fd00:ec2::254]' } },
    { name: 'instance metadata disabled: none', env: { AWS_EC2_METADATA_DISABLED: 'true' }, expect: { kind: 'none' } },
    { name: 'a half set of static keys is not static keys', env: { AWS_ACCESS_KEY_ID: 'AKIDEXAMPLE', AWS_EC2_METADATA_DISABLED: 'true' }, expect: { kind: 'none' } },
  ],
  serviceEndpoint: [
    { env: {}, service: 'kms', region: 'us-west-2', expect: 'https://kms.us-west-2.amazonaws.com/' },
    { env: { AWS_ENDPOINT_URL: 'http://localhost:4566' }, service: 'kms', region: 'us-west-2', expect: 'http://localhost:4566/' },
    { env: { AWS_ENDPOINT_URL: 'http://localhost:4566', AWS_ENDPOINT_URL_KMS: 'http://kms.local:9000/' }, service: 'kms', region: 'us-west-2', expect: 'http://kms.local:9000/' },
  ],
  webIdentityRequest: {
    roleArn: 'arn:aws:iam::111111111111:role/gatecast',
    sessionName: 'svc',
    token: 'eyJ.a+b/c=',
    expect: 'Action=AssumeRoleWithWebIdentity&Version=2011-06-15&RoleArn=arn%3Aaws%3Aiam%3A%3A111111111111%3Arole%2Fgatecast&RoleSessionName=svc&WebIdentityToken=eyJ.a%2Bb%2Fc%3D',
  },
  webIdentityAnswer: [
    { status: 200, body: '<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>ASIAEXAMPLE</AccessKeyId><SecretAccessKey>secret</SecretAccessKey><SessionToken>tok</SessionToken><Expiration>2026-12-07T12:30:09Z</Expiration></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>', expect: { accessKeyId: 'ASIAEXAMPLE', secretAccessKey: 'secret', sessionToken: 'tok', expiresAt: 1796646609 } },
    { status: 403, body: '<ErrorResponse><Error><Type>Sender</Type><Code>AccessDenied</Code><Message>Not authorized</Message></Error></ErrorResponse>', error: 'STS AssumeRoleWithWebIdentity: HTTP 403 AccessDenied' },
  ],
  jsonCredentialsAnswer: [
    { what: 'container credentials', status: 200, body: '{"AccessKeyId":"ASIAEXAMPLE","SecretAccessKey":"secret","Token":"tok","Expiration":"2026-12-07T12:30:09Z"}', expect: { accessKeyId: 'ASIAEXAMPLE', secretAccessKey: 'secret', sessionToken: 'tok', expiresAt: 1796646609 } },
    { what: 'instance credentials', status: 200, body: '{"Code":"Success","AccessKeyId":"ASIAEXAMPLE","SecretAccessKey":"secret","Token":"tok","Expiration":"2026-12-07T12:30:09Z"}', expect: { accessKeyId: 'ASIAEXAMPLE', secretAccessKey: 'secret', sessionToken: 'tok', expiresAt: 1796646609 } },
    { what: 'instance credentials', status: 200, body: '{"Code":"Failure"}', error: true },
    { what: 'container credentials', status: 500, body: 'oops', error: true },
  ],
  kms: {
    keyId: 'arn:aws:kms:us-west-2:111111111111:key/example',
    message: 'eyJhbGciOiJFZERTQSJ9.eyJ1aWQiOiJhbGljZSJ9',
    request: kmsBody,
    answers: [
      { status: 200, body: JSON.stringify({ KeyId: 'k', Signature: Buffer.alloc(64, 7).toString('base64'), SigningAlgorithm: 'ED25519_SHA_512' }), signatureHex: Buffer.alloc(64, 7).toString('hex') },
      { status: 400, body: '{"__type":"AccessDeniedException","message":"no"}', error: 'KMS Sign: HTTP 400 AccessDeniedException' },
      { status: 200, body: '{"KeyId":"k"}', error: 'KMS returned no Ed25519 signature' },
    ],
  },
};

writeFileSync(OUT, `${JSON.stringify(fixture, null, 2)}\n`);
console.log(`wrote ${OUT.pathname}: ${sigv4.length} signed requests`);
