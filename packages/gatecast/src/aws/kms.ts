/**
 * A session signer in AWS KMS: an Ed25519 key (`ECC_NIST_EDWARDS25519`), pure
 * EdDSA (`ED25519_SHA_512`, `MessageType: RAW`), so each signature is the one
 * `localEd25519Signer` makes with the same key — and the private key never
 * leaves KMS. One SigV4-signed JSON POST per mint, with `fetch` only (no AWS
 * SDK). `docs/AWS.md`, `docs/SESSION.md`.
 *
 * ⇄ Rust `gatecast_proxy::aws::KmsEd25519Signer`; the request body and the
 * answer's reading are `gatecast_core::aws::kms_sign_request`/`_answer`,
 * held to `test/fixtures/aws.json`.
 */
import type { SessionSigner } from '../session.js';
import { awsRegionFromEnv, awsServiceEndpoint, type AwsEnv } from './credentials.js';
import { resolveAwsCredentials, signAwsRequest, type AwsCredentialSource } from './sigv4.js';

/** The KMS `Sign` request body for `message`, as the AWS SDK serializes `SignCommand`. ⇄ Rust `kms_sign_request`. */
export function kmsSignRequest(keyId: string, message: Uint8Array): string {
  return JSON.stringify({ KeyId: keyId, Message: Buffer.from(message).toString('base64'), MessageType: 'RAW', SigningAlgorithm: 'ED25519_SHA_512' });
}

/** KMS's answer → the 64-byte signature; throws naming KMS's error type, never the body. ⇄ Rust `kms_sign_answer`. */
export function kmsSignAnswer(status: number, body: string): Uint8Array {
  let parsed: unknown;
  try {
    parsed = JSON.parse(body);
  } catch {
    parsed = undefined;
  }
  const field = (name: string): string | undefined => {
    const o = parsed as Record<string, unknown> | undefined;
    return o && typeof o === 'object' && typeof o[name] === 'string' ? (o[name] as string) : undefined;
  };
  if (status !== 200) {
    const kind = field('__type')?.split('#').pop() ?? '';
    throw new Error(`KMS Sign: HTTP ${status} ${kind}`.trimEnd());
  }
  const signature = field('Signature');
  const bytes = signature !== undefined && /^[A-Za-z0-9+/]*={0,2}$/.test(signature) ? Buffer.from(signature, 'base64') : undefined;
  if (!bytes || bytes.length !== 64) throw new Error('KMS returned no Ed25519 signature');
  return new Uint8Array(bytes);
}

export interface KmsSignerOptions {
  /** The key's region. Default: `env`'s `AWS_REGION` / `AWS_DEFAULT_REGION`. */
  region?: string;
  /** Who signs: credentials or a provider (`awsCredentials({ env })`, any AWS SDK provider). */
  credentials: AwsCredentialSource;
  /** KMS's URL. Default: `env`'s `AWS_ENDPOINT_URL_KMS` / `AWS_ENDPOINT_URL`, else `https://kms.<region>.amazonaws.com/`. */
  endpoint?: string;
  /** Variables for the region and endpoint defaults. */
  env?: AwsEnv;
  /** How long one `Sign` may take. Default 5000 ms. */
  timeoutMs?: number;
  /** For tests. */
  fetch?: typeof fetch;
}

/**
 * `kmsEd25519Signer(keyId, …)`: a `SessionSigner` (`session.mint.sign`)
 * over the KMS key `keyId` (id, ARN or alias). A failure rejects, so the
 * mint answers 503 and never a short token.
 */
export function kmsEd25519Signer(keyId: string, options: KmsSignerOptions): SessionSigner {
  const region = options.region ?? (options.env ? awsRegionFromEnv(options.env) : undefined);
  if (!region) throw new Error('kmsEd25519Signer: no region (give `region`, or AWS_REGION in `env`)');
  const endpoint = options.endpoint ? (options.endpoint.endsWith('/') ? options.endpoint : `${options.endpoint}/`) : awsServiceEndpoint(options.env ?? {}, 'kms', region);
  const fetchImpl = options.fetch ?? fetch;
  const timeoutMs = options.timeoutMs ?? 5_000;
  return async (signingInput) => {
    const body = kmsSignRequest(keyId, signingInput);
    const headers = signAwsRequest({
      method: 'POST', url: endpoint, region, service: 'kms', body,
      headers: { 'content-type': 'application/x-amz-json-1.1', 'x-amz-target': 'TrentService.Sign' },
    }, await resolveAwsCredentials(options.credentials));
    const { host: _host, ...send } = headers;
    const res = await fetchImpl(endpoint, { method: 'POST', headers: send, body, signal: AbortSignal.timeout(timeoutMs) });
    return kmsSignAnswer(res.status, await res.text());
  };
}
