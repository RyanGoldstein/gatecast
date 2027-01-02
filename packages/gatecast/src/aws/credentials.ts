/**
 * The AWS credential chain, as the AWS SDKs walk it, with `fetch` only (no
 * AWS SDK): static keys, IRSA web identity (STS `AssumeRoleWithWebIdentity`),
 * the container endpoint (ECS, EKS Pod Identity) and the EC2 instance
 * metadata service (IMDSv2). `docs/AWS.md`.
 *
 * gatecast reads no environment: the caller hands over the variables
 * (`awsCredentials({ env: process.env })`). Temporary credentials are cached
 * and renewed five minutes before they expire; a web identity token file is
 * re-read each time (Kubernetes rotates it).
 *
 * The decisions (`awsCredentialSource`, the answer parsers) are Rust's
 * `gatecast_core::aws` too, held to `test/fixtures/aws.json`. Any AWS SDK
 * credential provider is an `AwsCredentialSource` as well.
 */
import { readFile } from 'node:fs/promises';
import { parseIso8601, type AwsCredentials } from './sigv4.js';

/** Where the chain finds credentials. ⇄ Rust `CredentialSource`. */
export type AwsCredentialSourceKind =
  | { kind: 'static'; credentials: AwsCredentials }
  | { kind: 'web-identity'; tokenFile: string; roleArn: string; sessionName: string; stsUrl: string }
  | { kind: 'container'; url: string; token?: string; tokenFile?: string }
  | { kind: 'instance'; endpoint: string }
  | { kind: 'none' };

/** The variables the chain reads. An empty value is unset. */
export type AwsEnv = Readonly<Record<string, string | undefined>>;

export const AWS_CONTAINER_HOST = 'http://169.254.170.2';
export const AWS_INSTANCE_ENDPOINT = 'http://169.254.169.254';
/** The role session name when `AWS_ROLE_SESSION_NAME` is unset. */
export const AWS_DEFAULT_SESSION_NAME = 'gatecast';
/** Renew this long before expiry. */
export const AWS_REFRESH_BEFORE_SECONDS = 300;

const getter = (env: AwsEnv) => (name: string): string | undefined => {
  const v = env[name]?.trim();
  return v ? v : undefined;
};
const withSlash = (url: string) => (url.endsWith('/') ? url : `${url}/`);

/** `AWS_REGION`, else `AWS_DEFAULT_REGION`. */
export function awsRegionFromEnv(env: AwsEnv): string | undefined {
  const get = getter(env);
  return get('AWS_REGION') ?? get('AWS_DEFAULT_REGION');
}

/**
 * A service's endpoint as the AWS SDKs resolve it: `AWS_ENDPOINT_URL_<SERVICE>`,
 * else `AWS_ENDPOINT_URL`, else `https://<service>.<region>.amazonaws.com/`.
 */
export function awsServiceEndpoint(env: AwsEnv, service: string, region: string): string {
  const get = getter(env);
  const own = get(`AWS_ENDPOINT_URL_${service.toUpperCase().replace(/-/g, '_')}`) ?? get('AWS_ENDPOINT_URL');
  return own ? withSlash(own) : `https://${service}.${region}.amazonaws.com/`;
}

/** Which source the chain uses for these variables. ⇄ Rust `CredentialSource::from_env`. */
export function awsCredentialSource(env: AwsEnv, sessionName?: string): AwsCredentialSourceKind {
  const get = getter(env);
  const id = get('AWS_ACCESS_KEY_ID');
  const secret = get('AWS_SECRET_ACCESS_KEY');
  if (id && secret) {
    const token = get('AWS_SESSION_TOKEN');
    return { kind: 'static', credentials: { accessKeyId: id, secretAccessKey: secret, ...(token ? { sessionToken: token } : {}) } };
  }
  const tokenFile = get('AWS_WEB_IDENTITY_TOKEN_FILE');
  const roleArn = get('AWS_ROLE_ARN');
  if (tokenFile && roleArn) {
    const region = awsRegionFromEnv(env) ?? 'us-east-1';
    const sts = get('AWS_ENDPOINT_URL_STS');
    return {
      kind: 'web-identity', tokenFile, roleArn,
      sessionName: get('AWS_ROLE_SESSION_NAME') ?? sessionName ?? AWS_DEFAULT_SESSION_NAME,
      stsUrl: sts ? withSlash(sts) : `https://sts.${region}.amazonaws.com/`,
    };
  }
  const relative = get('AWS_CONTAINER_CREDENTIALS_RELATIVE_URI');
  const url = relative !== undefined ? `${AWS_CONTAINER_HOST}${relative.startsWith('/') ? '' : '/'}${relative}` : get('AWS_CONTAINER_CREDENTIALS_FULL_URI');
  if (url !== undefined) {
    const token = get('AWS_CONTAINER_AUTHORIZATION_TOKEN');
    const file = get('AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE');
    return { kind: 'container', url, ...(token ? { token } : {}), ...(file ? { tokenFile: file } : {}) };
  }
  if (get('AWS_EC2_METADATA_DISABLED')?.toLowerCase() === 'true') return { kind: 'none' };
  return { kind: 'instance', endpoint: get('AWS_EC2_METADATA_SERVICE_ENDPOINT')?.replace(/\/+$/, '') ?? AWS_INSTANCE_ENDPOINT };
}

/** For logs and the fixture: the source and its non-secret settings. ⇄ Rust `describe`. */
export function describeAwsCredentialSource(source: AwsCredentialSourceKind): string {
  switch (source.kind) {
    case 'static': return `static (${source.credentials.accessKeyId}${source.credentials.sessionToken ? ', session token' : ''})`;
    case 'web-identity': return `web identity (${source.roleArn} as ${source.sessionName} at ${source.stsUrl})`;
    case 'container': return `container (${source.url}${source.tokenFile ? ', token file' : source.token ? ', token' : ''})`;
    case 'instance': return `instance (${source.endpoint})`;
    case 'none': return 'none';
  }
}

const rfc3986 = (text: string) => encodeURIComponent(text).replace(/[!'()*]/g, (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`);

/** STS `AssumeRoleWithWebIdentity`'s form body. ⇄ Rust `web_identity_request`. */
export function webIdentityRequest(roleArn: string, sessionName: string, token: string): string {
  return ([['Action', 'AssumeRoleWithWebIdentity'], ['Version', '2011-06-15'], ['RoleArn', roleArn], ['RoleSessionName', sessionName], ['WebIdentityToken', token.trim()]] as const)
    .map(([k, v]) => `${rfc3986(k)}=${rfc3986(v)}`).join('&');
}

function tag(xml: string, name: string): string | undefined {
  const open = `<${name}>`;
  const start = xml.indexOf(open);
  if (start < 0) return undefined;
  const end = xml.indexOf(`</${name}>`, start + open.length);
  return end < 0 ? undefined : xml.slice(start + open.length, end).trim();
}

/** STS's answer → credentials; throws naming STS's error code, never the body. ⇄ Rust `web_identity_answer`. */
export function webIdentityAnswer(status: number, xml: string): AwsCredentials {
  if (status !== 200) throw new Error(`STS AssumeRoleWithWebIdentity: HTTP ${status} ${tag(xml, 'Code') ?? ''}`.trimEnd());
  const field = (name: string) => {
    const v = tag(xml, name);
    if (!v) throw new Error(`STS answer has no ${name}`);
    return v;
  };
  const accessKeyId = field('AccessKeyId');
  const secretAccessKey = field('SecretAccessKey');
  const sessionToken = field('SessionToken');
  const expiresAt = parseIso8601(field('Expiration'));
  if (expiresAt === undefined) throw new Error('STS answer has an unreadable Expiration');
  return { accessKeyId, secretAccessKey, sessionToken, expiresAt };
}

/** A container or instance endpoint's JSON answer → credentials. ⇄ Rust `json_answer`. */
export function jsonCredentialsAnswer(what: string, status: number, body: string): AwsCredentials {
  if (status !== 200) throw new Error(`${what}: HTTP ${status}`);
  let parsed: unknown;
  try {
    parsed = JSON.parse(body);
  } catch {
    throw new Error(`${what}: not JSON`);
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) throw new Error(`${what}: not a JSON object`);
  const o = parsed as Record<string, unknown>;
  const text = (name: string) => (typeof o[name] === 'string' && o[name] !== '' ? (o[name] as string) : undefined);
  const code = text('Code');
  if (code !== undefined && code !== 'Success') throw new Error(`${what}: ${code}`);
  const need = (name: string) => {
    const v = text(name);
    if (v === undefined) throw new Error(`${what}: no ${name}`);
    return v;
  };
  const accessKeyId = need('AccessKeyId');
  const secretAccessKey = need('SecretAccessKey');
  const sessionToken = text('Token') ?? text('SessionToken');
  const expiration = text('Expiration');
  let expiresAt: number | undefined;
  if (expiration !== undefined) {
    expiresAt = parseIso8601(expiration);
    if (expiresAt === undefined) throw new Error(`${what}: an unreadable Expiration`);
  }
  return { accessKeyId, secretAccessKey, ...(sessionToken ? { sessionToken } : {}), ...(expiresAt !== undefined ? { expiresAt } : {}) };
}

/** Whether credentials are still good at `now` (renewed five minutes early). ⇄ Rust `fresh`. */
export function awsCredentialsFresh(credentials: AwsCredentials, now: number): boolean {
  return credentials.expiresAt === undefined || now + AWS_REFRESH_BEFORE_SECONDS < credentials.expiresAt;
}

export interface AwsCredentialsOptions {
  /** The variables to read, e.g. `process.env`. */
  env: AwsEnv;
  /** The role session name when `AWS_ROLE_SESSION_NAME` is unset. Default `gatecast`. */
  sessionName?: string;
  /** For tests: the HTTP client. */
  fetch?: typeof fetch;
  /** For tests: the clock, seconds since the epoch. */
  now?: () => number;
}

/** A provider: call it for current credentials. `source` says where it looks. */
export interface AwsCredentialProvider {
  (): Promise<AwsCredentials>;
  readonly source: AwsCredentialSourceKind;
}

const STEP_MS = 5_000;
const INSTANCE_STEP_MS = 1_000;

/**
 * The credential chain over `env`. Static keys are returned as they are;
 * temporary credentials are cached (one request at a time) until five
 * minutes before they expire.
 */
export function awsCredentials(options: AwsCredentialsOptions): AwsCredentialProvider {
  const source = awsCredentialSource(options.env, options.sessionName);
  const fetchImpl = options.fetch ?? fetch;
  const now = options.now ?? (() => Math.floor(Date.now() / 1000));
  let cached: AwsCredentials | undefined;
  let pending: Promise<AwsCredentials> | undefined;

  const timed = (ms: number) => AbortSignal.timeout(ms);
  const load = async (): Promise<AwsCredentials> => {
    switch (source.kind) {
      case 'static': return source.credentials;
      case 'none': throw new Error('no AWS credentials (static keys, web identity, a container endpoint; the instance service is disabled)');
      case 'web-identity': {
        const token = await readFile(source.tokenFile, 'utf8');
        const res = await fetchImpl(source.stsUrl, {
          method: 'POST',
          headers: { 'content-type': 'application/x-www-form-urlencoded', accept: 'application/xml' },
          body: webIdentityRequest(source.roleArn, source.sessionName, token),
          signal: timed(STEP_MS),
        });
        return webIdentityAnswer(res.status, await res.text());
      }
      case 'container': {
        const token = source.tokenFile ? (await readFile(source.tokenFile, 'utf8')).trim() : source.token;
        const res = await fetchImpl(source.url, { headers: token ? { authorization: token } : {}, signal: timed(STEP_MS) });
        return jsonCredentialsAnswer('container credentials', res.status, await res.text());
      }
      case 'instance': {
        const tokenRes = await fetchImpl(`${source.endpoint}/latest/api/token`, { method: 'PUT', headers: { 'x-aws-ec2-metadata-token-ttl-seconds': '21600' }, signal: timed(INSTANCE_STEP_MS) });
        if (tokenRes.status !== 200) throw new Error(`instance metadata token: HTTP ${tokenRes.status}`);
        const token = (await tokenRes.text()).trim();
        const base = `${source.endpoint}/latest/meta-data/iam/security-credentials/`;
        const roleRes = await fetchImpl(base, { headers: { 'x-aws-ec2-metadata-token': token }, signal: timed(INSTANCE_STEP_MS) });
        if (roleRes.status !== 200) throw new Error(`instance role: HTTP ${roleRes.status}`);
        const role = (await roleRes.text()).split('\n')[0].trim();
        if (!role) throw new Error('instance role: none attached');
        const res = await fetchImpl(`${base}${encodeURIComponent(role)}`, { headers: { 'x-aws-ec2-metadata-token': token }, signal: timed(INSTANCE_STEP_MS) });
        return jsonCredentialsAnswer('instance credentials', res.status, await res.text());
      }
    }
  };

  const provider = (async () => {
    if (cached && awsCredentialsFresh(cached, now())) return cached;
    pending ??= load().then((c) => {
      cached = c;
      return c;
    }).finally(() => {
      pending = undefined;
    });
    return pending;
  }) as AwsCredentialProvider;
  Object.defineProperty(provider, 'source', { value: source, enumerable: true });
  return provider;
}
