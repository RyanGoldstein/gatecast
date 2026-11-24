import { describe, it, expect, beforeEach, vi } from 'vitest';
import { generateKeyPairSync, createSign } from 'node:crypto';
import {
  clearCertCache,
  stringToSign,
  verifySnsSignature,
} from '../src/pubsub/plugins/_sns-signature.js';

/**
 * Signed with a real RSA key and verified through node:crypto — a mock here would
 * only prove the mock agrees with itself, and the whole point of this code is that
 * the maths is right.
 */

const { privateKey, publicKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });

/** A self-signed certificate is not needed: verify() accepts a public key PEM. */
const CERT_PEM = publicKey.export({ type: 'spki', format: 'pem' }).toString();
const CERT_URL = 'https://sns.us-west-2.amazonaws.com/SimpleNotificationService-abc.pem';
const TOPIC_ARN = 'arn:aws:sns:us-west-2:123456789012:app-messages';

const fetchCert = vi.fn(async () => CERT_PEM);

/** Build an envelope and sign it exactly as AWS would. */
function signedEnvelope(
  overrides: Record<string, unknown> = {},
  opts: { version?: '1' | '2'; corrupt?: boolean } = {},
): Record<string, unknown> {
  const version = opts.version ?? '1';
  const envelope: Record<string, unknown> = {
    Type: 'Notification',
    MessageId: 'm-1',
    TopicArn: TOPIC_ARN,
    Message: JSON.stringify({ topic: 'user.42', event: 'saved' }),
    Timestamp: new Date().toISOString(),
    SignatureVersion: version,
    SigningCertURL: CERT_URL,
    ...overrides,
  };
  const signer = createSign(version === '2' ? 'RSA-SHA256' : 'RSA-SHA1');
  signer.update(stringToSign(envelope), 'utf8');
  const signature = signer.sign(privateKey, 'base64');
  envelope.Signature = opts.corrupt ? Buffer.from('nope').toString('base64') : signature;
  return envelope;
}

beforeEach(() => {
  clearCertCache();
  fetchCert.mockClear();
});

describe('stringToSign', () => {
  it('emits the signed fields in AWS order as Name\\nValue\\n pairs', () => {
    const out = stringToSign({
      Type: 'Notification', MessageId: 'm', TopicArn: 't',
      Message: 'body', Timestamp: 'ts', Signature: 'ignored',
    });
    expect(out).toBe('Message\nbody\nMessageId\nm\nTimestamp\nts\nTopicArn\nt\nType\nNotification\n');
  });

  it('omits an absent optional field entirely rather than signing it empty', () => {
    const withSubject = stringToSign({
      Type: 'Notification', MessageId: 'm', TopicArn: 't',
      Message: 'body', Timestamp: 'ts', Subject: 's',
    });
    expect(withSubject).toContain('Subject\ns\n');
    expect(stringToSign({
      Type: 'Notification', MessageId: 'm', TopicArn: 't', Message: 'body', Timestamp: 'ts',
    })).not.toContain('Subject');
  });

  it('uses the confirmation field set for a SubscriptionConfirmation', () => {
    const out = stringToSign({
      Type: 'SubscriptionConfirmation', MessageId: 'm', TopicArn: 't',
      Message: 'body', Timestamp: 'ts', Token: 'tok', SubscribeURL: 'https://x',
    });
    expect(out).toContain('Token\ntok\n');
    expect(out).toContain('SubscribeURL\nhttps://x\n');
  });

  it('refuses an unknown message type', () => {
    expect(() => stringToSign({ Type: 'Nonsense' })).toThrow(/unsupported SNS message type/);
  });
});

describe('verifySnsSignature — genuine messages', () => {
  it('accepts a correctly signed SignatureVersion 1 message', async () => {
    const result = await verifySnsSignature(signedEnvelope(), { topicArn: TOPIC_ARN, fetchCert });
    expect(result.valid).toBe(true);
  });

  it('accepts a correctly signed SignatureVersion 2 message', async () => {
    const envelope = signedEnvelope({}, { version: '2' });
    const result = await verifySnsSignature(envelope, { topicArn: TOPIC_ARN, fetchCert });
    expect(result.valid).toBe(true);
  });

  it('accepts a signed SubscriptionConfirmation', async () => {
    const envelope = signedEnvelope({
      Type: 'SubscriptionConfirmation',
      Token: 'tok',
      SubscribeURL: 'https://sns.us-west-2.amazonaws.com/?Action=ConfirmSubscription',
    });
    const result = await verifySnsSignature(envelope, { topicArn: TOPIC_ARN, fetchCert });
    expect(result.valid).toBe(true);
  });

  it('caches the certificate instead of refetching per message', async () => {
    await verifySnsSignature(signedEnvelope(), { topicArn: TOPIC_ARN, fetchCert });
    await verifySnsSignature(signedEnvelope(), { topicArn: TOPIC_ARN, fetchCert });
    expect(fetchCert).toHaveBeenCalledTimes(1);
  });
});

describe('verifySnsSignature — forgeries and tampering', () => {
  it('rejects a corrupted signature', async () => {
    const result = await verifySnsSignature(signedEnvelope({}, { corrupt: true }), { fetchCert });
    expect(result).toMatchObject({ valid: false, reason: 'signature mismatch' });
  });

  it('rejects a message whose body was altered after signing', async () => {
    const envelope = signedEnvelope();
    envelope.Message = JSON.stringify({ topic: 'user.victim', event: 'spoofed' });
    const result = await verifySnsSignature(envelope, { fetchCert });
    expect(result.valid).toBe(false);
  });

  it('rejects a message signed by a different key', async () => {
    const other = generateKeyPairSync('rsa', { modulusLength: 2048 });
    const envelope: Record<string, unknown> = {
      Type: 'Notification', MessageId: 'm', TopicArn: TOPIC_ARN,
      Message: 'evil', Timestamp: new Date().toISOString(),
      SignatureVersion: '1', SigningCertURL: CERT_URL,
    };
    const signer = createSign('RSA-SHA1');
    signer.update(stringToSign(envelope), 'utf8');
    envelope.Signature = signer.sign(other.privateKey, 'base64');

    const result = await verifySnsSignature(envelope, { fetchCert });
    expect(result.valid).toBe(false);
  });

  it('rejects a certificate served from a host AWS does not own', async () => {
    // Without this the check is worthless: an attacker signs with their own key
    // and points SigningCertURL at a certificate they control.
    const envelope = signedEnvelope({ SigningCertURL: 'https://evil.example.com/cert.pem' });
    const result = await verifySnsSignature(envelope, { fetchCert });
    expect(result).toMatchObject({ valid: false });
    expect(result.reason).toMatch(/host not trusted/);
    expect(fetchCert).not.toHaveBeenCalled();
  });

  it('rejects a look-alike host that merely contains the AWS domain', async () => {
    const envelope = signedEnvelope({
      SigningCertURL: 'https://sns.us-west-2.amazonaws.com.evil.example/cert.pem',
    });
    expect((await verifySnsSignature(envelope, { fetchCert })).valid).toBe(false);
  });

  it('rejects a non-https certificate URL', async () => {
    const envelope = signedEnvelope({ SigningCertURL: 'http://sns.us-west-2.amazonaws.com/c.pem' });
    const result = await verifySnsSignature(envelope, { fetchCert });
    expect(result.reason).toMatch(/not https/);
  });

  it('rejects a message for a different topic even when validly signed', async () => {
    // A valid signature proves AWS sent it, not that it came from our topic.
    const envelope = signedEnvelope({ TopicArn: 'arn:aws:sns:us-west-2:999:someone-else' });
    const result = await verifySnsSignature(envelope, { topicArn: TOPIC_ARN, fetchCert });
    expect(result.reason).toMatch(/unexpected TopicArn/);
  });

  it('rejects a replayed message beyond the age window', async () => {
    const old = new Date(Date.now() - 2 * 3_600_000).toISOString();
    const envelope = signedEnvelope({ Timestamp: old });
    const result = await verifySnsSignature(envelope, { topicArn: TOPIC_ARN, fetchCert });
    expect(result).toMatchObject({ valid: false, reason: 'message too old' });
  });

  it('rejects an unsigned message', async () => {
    const { Signature: _drop, ...unsigned } = signedEnvelope();
    expect((await verifySnsSignature(unsigned, { fetchCert })).reason).toMatch(/missing Signature/);
  });

  it('rejects a message with no certificate URL', async () => {
    const { SigningCertURL: _drop, ...envelope } = signedEnvelope();
    expect((await verifySnsSignature(envelope, { fetchCert })).reason).toMatch(/missing SigningCertURL/);
  });

  it('rejects an unsupported signature version', async () => {
    const envelope = signedEnvelope({ SignatureVersion: '9' });
    expect((await verifySnsSignature(envelope, { fetchCert })).reason).toMatch(/unsupported SignatureVersion/);
  });

  it('rejects when the certificate cannot be fetched', async () => {
    const failing = vi.fn(async () => { throw new Error('502'); });
    const result = await verifySnsSignature(signedEnvelope(), { fetchCert: failing });
    expect(result.valid).toBe(false);
  });
});
