/**
 * Webhook intake: a gatecast-owned path that accepts third-party POSTs (GitHub,
 * Bitbucket, GitLab, Jira …), answers at once, and hands each one to the app —
 * `onWebhook`, the `webhook` event of `createServer` — and, with `topic`,
 * publishes it to subscribers with the raw body intact, so an installation
 * that cannot be reached (behind NAT) receives it through a subscription, with
 * replay. The Rust twin is `gatecast_core::webhooks` + `gatecast_proxy`; the
 * wire behaviour is held to it by `test/cross-runtime/webhooks.parity.test.ts`.
 *
 * The gateway verifies no signature: the body reaches the app byte for byte
 * (base64 in a published message) for the app to verify with its own secrets.
 */
import type { IncomingMessage, ServerResponse } from 'node:http';
import { matchesAny } from './auth/net.js';
import { recordRefusal } from './telemetry.js';

export interface WebhookOptions {
  /** The path prefix webhooks arrive under, e.g. `/hooks`; what follows it is the webhook's `path`. */
  path: string;
  /**
   * Request headers kept (lowercased), e.g. the provider's signature and event
   * headers. Default: `DEFAULT_WEBHOOK_HEADERS`. ⚠ Kept headers are published
   * to the topic's subscribers — a provider's shared token header included.
   */
  headers?: readonly string[];
  /** Largest body accepted; larger is refused with 413. Default 1 MiB. */
  maxBodyBytes?: number;
  /** Only these peers (CIDRs or addresses, as `internalCidrs`); empty or absent: any. */
  allowCidrs?: readonly string[];
  /**
   * Publish each webhook to this topic: `{1}`, `{2}` … are the path's segments
   * after `path` (`/hooks/ryan/github` with `hooks.{1}` → `hooks.ryan`). A
   * segment must be a plain name (letters, digits, `_`, `-`), or the request is
   * 404 — a dot or a wildcard must never reach another topic.
   */
  topic?: string;
}

/** The common providers' signature and event headers, plus the content type. */
export const DEFAULT_WEBHOOK_HEADERS: readonly string[] = [
  'content-type', 'user-agent',
  'x-hub-signature', 'x-hub-signature-256', 'x-github-event', 'x-github-delivery',
  'x-event-key', 'x-hook-uuid', 'x-request-uuid',
  'x-gitlab-token', 'x-gitlab-event', 'x-gitlab-event-uuid',
  'x-atlassian-webhook-identifier',
];

export const DEFAULT_WEBHOOK_MAX_BODY_BYTES = 1024 * 1024;

/** One webhook, as the app receives it. */
export interface Webhook {
  /** The path after the webhook prefix, e.g. `/ryan/github`. */
  path: string;
  method: string;
  /** The kept headers, lowercased. */
  headers: Record<string, string>;
  /** The body, byte for byte. */
  body: Buffer;
  /** When the gateway received it (ms since the epoch). */
  receivedAt: number;
  /** The topic it was published to, when `topic` is set. */
  topic?: string;
  /** Its replay id, when the topic is recorded. */
  id?: string;
}

/** Resolved options. */
export interface WebhookIntake {
  prefix: string;
  headers: ReadonlySet<string>;
  maxBodyBytes: number;
  allowCidrs: readonly string[];
  topic?: string;
}

const SEGMENT = /^[A-Za-z0-9_-]+$/;

export function webhookIntake(options: WebhookOptions): WebhookIntake {
  const prefix = '/' + options.path.replace(/^\/+|\/+$/g, '');
  if (prefix === '/') throw new Error('webhooks.path must name a path, not "/"');
  const maxBodyBytes = options.maxBodyBytes ?? DEFAULT_WEBHOOK_MAX_BODY_BYTES;
  if (!Number.isInteger(maxBodyBytes) || maxBodyBytes <= 0) throw new Error('webhooks.maxBodyBytes must be a positive integer');
  return {
    prefix,
    headers: new Set((options.headers ?? DEFAULT_WEBHOOK_HEADERS).map((name) => name.toLowerCase())),
    maxBodyBytes,
    allowCidrs: options.allowCidrs ?? [],
    topic: options.topic,
  };
}

/** The path after the prefix (`/ryan/github`), or undefined when `url` is not under it. */
export function webhookPath(intake: WebhookIntake, url: string): string | undefined {
  const path = url.split(/[?#]/)[0];
  if (path === intake.prefix) return '/';
  return path.startsWith(intake.prefix + '/') ? path.slice(intake.prefix.length) : undefined;
}

/** The topic for this webhook path, or undefined when a needed segment is missing or not a plain name. */
export function webhookTopic(template: string, path: string): string | undefined {
  const segments = path.split('/').filter((segment) => segment.length > 0);
  let ok = true;
  const topic = template.replace(/\{(\d+)\}/g, (_match, index: string) => {
    const segment = segments[Number(index) - 1];
    if (segment === undefined || !SEGMENT.test(segment)) ok = false;
    return segment ?? '';
  });
  return ok ? topic : undefined;
}

function reply(res: ServerResponse, status: number, body: Record<string, unknown>): void {
  res.writeHead(status, { 'content-type': 'application/json' });
  res.end(JSON.stringify(body));
}

/** Read the body, refusing (413) past the limit without buffering the rest. */
function readBody(req: IncomingMessage, limit: number): Promise<Buffer | 'too large'> {
  const declared = Number(req.headers['content-length']);
  if (Number.isFinite(declared) && declared > limit) return Promise.resolve('too large');
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let size = 0;
    req.on('data', (chunk: Buffer) => {
      size += chunk.length;
      if (size > limit) {
        req.removeAllListeners('data');
        req.resume();
        resolve('too large');
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

/**
 * Serve one webhook: 405 unless POST, 403 outside `allowCidrs`, 413 over the
 * limit, 404 for a path the topic cannot be made from; otherwise publish (when
 * `topic`), hand it to `deliver`, and answer 202.
 */
export async function serveWebhook(
  intake: WebhookIntake,
  path: string,
  req: IncomingMessage,
  res: ServerResponse,
  publish: (topic: string, message: Record<string, unknown>) => Record<string, unknown>,
  deliver: ((webhook: Webhook) => void) | undefined,
): Promise<number> {
  if (req.method !== 'POST') {
    res.setHeader('allow', 'POST');
    reply(res, 405, { error: 'Method not allowed' });
    return 405;
  }
  if (intake.allowCidrs.length > 0 && !matchesAny(req.socket.remoteAddress, intake.allowCidrs)) {
    recordRefusal('ip_denied');
    reply(res, 403, { error: 'Forbidden' });
    return 403;
  }
  const topic = intake.topic === undefined ? undefined : webhookTopic(intake.topic, path);
  if (intake.topic !== undefined && topic === undefined) {
    reply(res, 404, { error: 'Not found' });
    return 404;
  }
  const body = await readBody(req, intake.maxBodyBytes);
  if (body === 'too large') {
    recordRefusal('body_too_large');
    reply(res, 413, { error: 'Payload too large' });
    return 413;
  }
  const headers: Record<string, string> = {};
  for (const [name, value] of Object.entries(req.headers)) {
    if (intake.headers.has(name) && value !== undefined) headers[name] = Array.isArray(value) ? value.join(', ') : value;
  }
  const webhook: Webhook = { path, method: req.method, headers, body, receivedAt: Date.now() };
  if (topic !== undefined) {
    const published = publish(topic, {
      data: { method: webhook.method, path, headers, body: body.toString('base64'), receivedAt: webhook.receivedAt },
    });
    webhook.topic = topic;
    if (typeof published.id === 'string') webhook.id = published.id;
  }
  deliver?.(webhook);
  reply(res, 202, { ok: true });
  return 202;
}
