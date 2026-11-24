import { createVerify } from 'node:crypto';

/**
 * AWS SNS message signature verification.
 *
 * The publish endpoint has to be reachable from the public internet for SNS to
 * deliver to it at all — SNS posts from AWS's own address space, not from inside
 * the VPC — so network provenance cannot protect it. The signature is what
 * distinguishes a genuine SNS delivery from anyone who guessed the URL, which
 * otherwise would be a direct injection into every subscriber's message stream.
 *
 * Underscore-prefixed so the plugin loader treats it as a helper rather than a
 * plugin.
 */

/** Fields signed for each message type, in the exact order AWS specifies. */
const SIGNED_FIELDS: Record<string, readonly string[]> = {
  Notification: ['Message', 'MessageId', 'Subject', 'Timestamp', 'TopicArn', 'Type'],
  SubscriptionConfirmation: ['Message', 'MessageId', 'SubscribeURL', 'Timestamp', 'Token', 'TopicArn', 'Type'],
  UnsubscribeConfirmation: ['Message', 'MessageId', 'SubscribeURL', 'Timestamp', 'Token', 'TopicArn', 'Type'],
};

/** SignatureVersion → digest algorithm. */
const ALGORITHMS: Record<string, string> = {
  '1': 'RSA-SHA1',
  '2': 'RSA-SHA256',
};

export interface VerifyOptions {
  /** Restrict to one topic ARN. Strongly recommended. */
  topicArn?: string;
  /**
   * Hosts permitted to serve the signing certificate.
   * Defaults to AWS-owned SNS hosts; an unexpected host means the "certificate"
   * is attacker-controlled and the signature proves nothing.
   */
  certHostPattern?: RegExp;
  /** Reject messages older than this. Default: 1 hour, per AWS guidance. */
  maxAgeMs?: number;
  /** Injected for tests. Defaults to global fetch. */
  fetchCert?: (url: string) => Promise<string>;
}

/**
 * Only AWS-owned hosts may serve the signing certificate.
 *
 * Without this the check is worthless: an attacker posts a message signed with
 * their own key and points `SigningCertURL` at a certificate they control, and
 * the maths verifies perfectly.
 */
export const DEFAULT_CERT_HOST = /^sns\.[a-z0-9-]+\.amazonaws\.com(\.cn)?$/;

/** Certificates are long-lived and re-fetched per message otherwise. */
const certCache = new Map<string, string>();

/** Clear the certificate cache (tests). */
export function clearCertCache(): void {
  certCache.clear();
}

async function defaultFetchCert(url: string): Promise<string> {
  const response = await fetch(url);
  if (!response.ok) throw new Error(`certificate fetch failed: HTTP ${response.status}`);
  return response.text();
}

/**
 * Build the string AWS signed: each present field as `Name\nValue\n`, in the
 * documented order. Absent optional fields (`Subject`) are omitted entirely
 * rather than included empty.
 */
export function stringToSign(message: Record<string, unknown>): string {
  const type = String(message.Type ?? '');
  const fields = SIGNED_FIELDS[type];
  if (!fields) throw new Error(`unsupported SNS message type: ${type || '(missing)'}`);

  let out = '';
  for (const field of fields) {
    const value = message[field];
    if (value === undefined || value === null) continue;
    out += `${field}\n${String(value)}\n`;
  }
  return out;
}

export interface VerificationResult {
  valid: boolean;
  /** Why it failed, for logging. Never surfaced to the caller. */
  reason?: string;
}

/**
 * Verify an SNS envelope's signature.
 *
 * Returns a reason rather than throwing so the caller can log precisely while
 * answering the request with nothing more than a rejection.
 */
export async function verifySnsSignature(
  message: Record<string, unknown>,
  options: VerifyOptions = {},
): Promise<VerificationResult> {
  const signature = message.Signature;
  const certUrl = message.SigningCertURL ?? message.SigningCertUrl;
  const version = String(message.SignatureVersion ?? '1');

  if (typeof signature !== 'string' || signature.length === 0) {
    return { valid: false, reason: 'missing Signature' };
  }
  if (typeof certUrl !== 'string' || certUrl.length === 0) {
    return { valid: false, reason: 'missing SigningCertURL' };
  }

  const algorithm = ALGORITHMS[version];
  if (!algorithm) {
    return { valid: false, reason: `unsupported SignatureVersion ${version}` };
  }

  // Topic pinning: a valid signature only proves AWS sent it, not that it came
  // from OUR topic. Anyone with an SNS account could otherwise sign a message.
  if (options.topicArn && message.TopicArn !== options.topicArn) {
    return { valid: false, reason: `unexpected TopicArn ${String(message.TopicArn)}` };
  }

  let parsed: URL;
  try {
    parsed = new URL(certUrl);
  } catch {
    return { valid: false, reason: 'malformed SigningCertURL' };
  }
  if (parsed.protocol !== 'https:') {
    return { valid: false, reason: 'SigningCertURL is not https' };
  }
  const hostPattern = options.certHostPattern ?? DEFAULT_CERT_HOST;
  if (!hostPattern.test(parsed.hostname)) {
    return { valid: false, reason: `SigningCertURL host not trusted: ${parsed.hostname}` };
  }

  // Replay window. A captured message stays validly signed forever otherwise.
  const maxAge = options.maxAgeMs ?? 3_600_000;
  if (typeof message.Timestamp === 'string') {
    const age = Date.now() - Date.parse(message.Timestamp);
    if (Number.isFinite(age) && age > maxAge) {
      return { valid: false, reason: 'message too old' };
    }
  }

  let pem = certCache.get(certUrl);
  if (!pem) {
    try {
      pem = await (options.fetchCert ?? defaultFetchCert)(certUrl);
    } catch (err) {
      return { valid: false, reason: `certificate fetch failed: ${String(err)}` };
    }
    certCache.set(certUrl, pem);
  }

  let payload: string;
  try {
    payload = stringToSign(message);
  } catch (err) {
    return { valid: false, reason: err instanceof Error ? err.message : 'cannot build signing string' };
  }

  try {
    const verifier = createVerify(algorithm);
    verifier.update(payload, 'utf8');
    const valid = verifier.verify(pem, signature, 'base64');
    return valid ? { valid: true } : { valid: false, reason: 'signature mismatch' };
  } catch (err) {
    return { valid: false, reason: `verification error: ${String(err)}` };
  }
}
