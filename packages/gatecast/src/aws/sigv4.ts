/**
 * AWS request signing (Signature Version 4), with `node:crypto` only: no AWS
 * SDK. Signs a request to any AWS service in any region — a route's
 * forwarded request (`signAws`), a hook's own call, a KMS `Sign`.
 * `docs/AWS.md`.
 *
 * ⇄ Rust `gatecast_core::aws::sign`, both held to the shared corpus
 * `test/fixtures/aws.json`, whose signatures the AWS SDK's own signer
 * (`@smithy/signature-v4`) generated (`scripts/gen-aws-fixture.mjs`).
 */
import { createHash, createHmac } from 'node:crypto';

/** AWS credentials. `expiresAt` in seconds since the epoch; absent: they do not expire. */
export interface AwsCredentials {
  accessKeyId: string;
  secretAccessKey: string;
  sessionToken?: string;
  expiresAt?: number;
}

/** Credentials, or something that gives current ones (and renews them). */
export type AwsCredentialSource = AwsCredentials | (() => Promise<AwsCredentials> | AwsCredentials);

/** What to sign. `url` is absolute; `headers` are signed as given (names lowercased). */
export interface AwsSignInput {
  method: string;
  url: string | URL;
  headers?: Readonly<Record<string, string>>;
  body?: Uint8Array | string;
  region: string;
  service: string;
  /** Seconds since the epoch; default now. */
  unixSeconds?: number;
}

/** Lowercase hex SHA-256 — the payload hash SigV4 carries. */
export function sha256Hex(data: Uint8Array | string): string {
  return createHash('sha256').update(data).digest('hex');
}

const hmac = (key: Uint8Array | string, data: string): Buffer => createHmac('sha256', key).update(data).digest();

/** RFC 3986 percent-encoding of UTF-8 bytes: everything but the unreserved characters. */
function uriEncode(text: string): string {
  let out = '';
  for (const b of Buffer.from(text, 'utf8')) {
    const c = String.fromCharCode(b);
    out += /[A-Za-z0-9\-_.~]/.test(c) ? c : `%${b.toString(16).toUpperCase().padStart(2, '0')}`;
  }
  return out;
}

const hexDigit = (b: number): number | undefined => {
  const c = String.fromCharCode(b);
  return /[0-9a-fA-F]/.test(c) ? Number.parseInt(c, 16) : undefined;
};

/** `application/x-www-form-urlencoded` decoding of one query component (bad escapes kept). */
function formDecode(text: string): string {
  const bytes = Buffer.from(text, 'utf8');
  const out: number[] = [];
  for (let i = 0; i < bytes.length; i++) {
    const b = bytes[i];
    if (b === 0x2b) out.push(0x20);
    else if (b === 0x25 && i + 2 < bytes.length && hexDigit(bytes[i + 1]) !== undefined && hexDigit(bytes[i + 2]) !== undefined) {
      out.push((hexDigit(bytes[i + 1])! << 4) | hexDigit(bytes[i + 2])!);
      i += 2;
    } else out.push(b);
  }
  return Buffer.from(out).toString('utf8');
}

/** Seconds since the epoch → `YYYYMMDD'T'HHMMSS'Z'`. ⇄ Rust `amz_date`. */
export function amzDate(unixSeconds: number): string {
  return new Date(unixSeconds * 1000).toISOString().replace(/[-:]/g, '').replace(/\.\d{3}/, '');
}

/** `2026-12-07T12:10:09Z` (fractional seconds allowed) → seconds since the epoch, or undefined. ⇄ Rust `parse_iso8601`. */
export function parseIso8601(text: string): number | undefined {
  const m = /^(\d+)-(\d+)-(\d+)T(\d+):(\d+):(\d+)(?:\.\d+)?Z*$/.exec(text.trim());
  if (!m) return undefined;
  const [y, mo, d, h, mi, s] = m.slice(1).map(Number);
  if (mo < 1 || mo > 12 || d < 1 || d > 31 || h > 23 || mi > 59 || s > 60) return undefined;
  const at = Date.UTC(y, mo - 1, d, h, mi, s) / 1000;
  return at >= 0 ? at : undefined;
}

/** A header value as SigV4 canonicalizes it: trimmed, runs of whitespace as one space. */
const canonicalValue = (value: string): string => value.trim().replace(/\s+/g, ' ');

/**
 * The headers to send: those given (names lowercased) plus `host`,
 * `x-amz-content-sha256` (the body's hash), `x-amz-date`,
 * `x-amz-security-token` (with a session token) and `authorization`. Every
 * header given is signed; a given `host`, `x-amz-*` or `authorization` is
 * replaced. Path segments are encoded again, as for every service but S3.
 */
export function signAwsRequest(input: AwsSignInput, credentials: AwsCredentials): Record<string, string> {
  const url = typeof input.url === 'string' ? new URL(input.url) : input.url;
  const body = input.body ?? '';
  const payloadHash = sha256Hex(body);
  const date = amzDate(input.unixSeconds ?? Math.floor(Date.now() / 1000));
  const day = date.slice(0, 8);
  const replaced = new Set(['host', 'x-amz-date', 'x-amz-security-token', 'x-amz-content-sha256', 'authorization']);
  // Sent as given; signed in canonical form (trimmed, whitespace runs as one).
  const all: [string, string][] = Object.entries(input.headers ?? {})
    .map(([k, v]): [string, string] => [k.toLowerCase(), String(v)])
    .filter(([k]) => !replaced.has(k));
  all.push(['host', url.host], ['x-amz-content-sha256', payloadHash], ['x-amz-date', date]);
  if (credentials.sessionToken) all.push(['x-amz-security-token', credentials.sessionToken]);
  const byPair = (a: [string, string], b: [string, string]) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : a[1] < b[1] ? -1 : a[1] > b[1] ? 1 : 0);
  all.sort(byPair);

  // Normalized as the AWS SDK does (no empty or dot segments), then each
  // segment encoded again, as for every service but S3.
  const segments: string[] = [];
  for (const segment of url.pathname.split('/')) {
    if (segment === '' || segment === '.') continue;
    if (segment === '..') segments.pop();
    else segments.push(segment);
  }
  const path = `/${segments.map(uriEncode).join('/')}${segments.length > 0 && url.pathname.endsWith('/') ? '/' : ''}`;
  const rawQuery = url.search.startsWith('?') ? url.search.slice(1) : url.search;
  const query = rawQuery.split('&').filter((p) => p !== '').map((p): [string, string] => {
    const at = p.indexOf('=');
    const [k, v] = at < 0 ? [p, ''] : [p.slice(0, at), p.slice(at + 1)];
    return [uriEncode(formDecode(k)), uriEncode(formDecode(v))];
  }).sort(byPair);
  const canonicalQuery = query.map(([k, v]) => `${k}=${v}`).join('&');
  const signedHeaders = all.map(([k]) => k).join(';');
  const canonicalHeaders = all.map(([k, v]) => `${k}:${canonicalValue(v)}\n`).join('');
  const canonical = `${input.method.toUpperCase()}\n${path}\n${canonicalQuery}\n${canonicalHeaders}\n${signedHeaders}\n${payloadHash}`;

  const scope = `${day}/${input.region}/${input.service}/aws4_request`;
  const toSign = `AWS4-HMAC-SHA256\n${date}\n${scope}\n${sha256Hex(canonical)}`;
  let key: Buffer = hmac(`AWS4${credentials.secretAccessKey}`, day);
  for (const part of [input.region, input.service, 'aws4_request']) key = hmac(key, part);
  const signature = hmac(key, toSign).toString('hex');
  const out: Record<string, string> = Object.fromEntries(all);
  out.authorization = `AWS4-HMAC-SHA256 Credential=${credentials.accessKeyId}/${scope}, SignedHeaders=${signedHeaders}, Signature=${signature}`;
  return out;
}

/**
 * The region an AWS hostname names, for the services a gateway forwards to:
 * `….execute-api.<region>.amazonaws.com` (API Gateway, a VPC endpoint's name
 * included), `….lambda-url.<region>.on.aws` (a Lambda function URL) and
 * `<service>.<region>.amazonaws.com`. ⇄ Rust `region_of_host`.
 */
export function awsRegionOfHost(hostWithPort: string): string | undefined {
  let host = hostWithPort.toLowerCase();
  const colon = host.lastIndexOf(':');
  if (colon >= 0 && /^\d*$/.test(host.slice(colon + 1))) host = host.slice(0, colon);
  // `us-west-2`, `eu-central-1`, `us-gov-west-1`: letters, words, a number.
  const regionOk = (r: string) => /^[a-z]{2}(-[a-z]+)+-[0-9]+$/.test(r);
  if (host.endsWith('.amazonaws.com')) {
    const rest = host.slice(0, -'.amazonaws.com'.length);
    const api = rest.lastIndexOf('.execute-api.');
    if (api >= 0) {
      const region = rest.slice(api + '.execute-api.'.length);
      return regionOk(region) ? region : undefined;
    }
    const labels = rest.split('.');
    if (labels.length >= 2) {
      const region = labels[labels.length - 1];
      return regionOk(region) ? region : undefined;
    }
    return undefined;
  }
  if (host.endsWith('.on.aws')) {
    const rest = host.slice(0, -'.on.aws'.length);
    const at = rest.lastIndexOf('.lambda-url.');
    if (at >= 0) {
      const region = rest.slice(at + '.lambda-url.'.length);
      return regionOk(region) ? region : undefined;
    }
  }
  return undefined;
}

/** Current credentials from a source. */
export async function resolveAwsCredentials(source: AwsCredentialSource): Promise<AwsCredentials> {
  return typeof source === 'function' ? await source() : source;
}

/** A request signer: `(request) → the headers to send`, credentials resolved per call. */
export type AwsSigner = (request: { method: string; url: string | URL; headers?: Readonly<Record<string, string>>; body?: Uint8Array | string }) => Promise<Record<string, string>>;

/**
 * A signer for one service. `region` defaults to the one each request's host
 * names (`awsRegionOfHost`); a host that names none is an error.
 */
export function awsSigner(options: { service: string; region?: string; credentials: AwsCredentialSource }): AwsSigner {
  return async (request) => {
    const url = typeof request.url === 'string' ? new URL(request.url) : request.url;
    const region = options.region ?? awsRegionOfHost(url.host);
    if (!region) throw new Error(`signAws: ${url.host} names no AWS region; give one`);
    return signAwsRequest({ ...request, url, region, service: options.service }, await resolveAwsCredentials(options.credentials));
  };
}

/** `fetch`, signed: the signer's headers, the body sent as signed. */
export function awsFetch(signer: AwsSigner, fetchImpl: typeof fetch = fetch): (url: string | URL, init?: { method?: string; headers?: Record<string, string>; body?: Uint8Array | string }) => Promise<Response> {
  return async (url, init = {}) => {
    const method = init.method ?? 'GET';
    const headers = await signer({ method, url, headers: init.headers, body: init.body });
    const { host: _host, ...send } = headers;
    return fetchImpl(url, { method, headers: send, ...(init.body !== undefined ? { body: init.body as BodyInit } : {}) });
  };
}
