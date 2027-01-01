import { addTopicHandler } from '../topic-handlers.js';
import type { TopicHandler } from '../topic-handlers.js';

export interface MessagingOptions {
  /** Base URL of the proxy server (e.g. "https://proxy.example.com"). */
  baseUrl: string;
  /** Control endpoint path prefix (without leading slash). Default: '_'. */
  controlPath?: string;
  /** Headers to include with every request (e.g. authorization). */
  headers?: Record<string, string>;
}

/**
 * Server-side messaging client for the proxy.
 *
 * Works from any Node.js environment — Lambda handlers, the host application route handlers,
 * or other backend services. Uses HTTP (fetch) to communicate with the proxy's
 * control endpoints.
 *
 * @example
 *   import { messaging } from 'gatecast/server';
 *
 *   messaging.init({ baseUrl: 'https://proxy.example.com' });
 *
 *   // Send to a specific connection via its callback URL
 *   await messaging.send(callbackUrl, { hello: 'world' });
 *
 *   // Publish to all subscribers of a topic
 *   await messaging.publish('chat/room1', { text: 'hi' });
 *
 *   // Listen for server-side topic events (in-process only)
 *   const off = messaging.onTopic((topic, msg) => { ... }, 'user.*');
 *   off(); // unsubscribe
 */
export const messaging = {
  _baseUrl: '',
  _controlPath: '_',
  _headers: {} as Record<string, string>,

  /** Configure the proxy's base URL and optional settings. */
  init(options: MessagingOptions): void {
    this._baseUrl = options.baseUrl.replace(/\/$/, '');
    this._controlPath = options.controlPath ?? '_';
    if (options.headers) this._headers = { ...options.headers };
  },

  /**
   * Send a message to a specific connection via its callback URL.
   * The callback URL is provided in the connection's init event and typically
   * stored by a route handler (e.g. in Redis keyed by userId).
   */
  async send(callbackUrl: string, data: unknown): Promise<Response> {
    return fetch(callbackUrl, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', ...this._headers },
      body: typeof data === 'string' ? data : JSON.stringify(data),
    });
  },

  /**
   * Publish a message to all subscribers of a topic.
   * POSTs to `{baseUrl}/{controlPath}/publish/{topic}`: the body is the
   * message itself. `ephemeral`: delivered but never recorded for replay
   * (docs/REPLAY.md) — `ephemeral: true` added to the message, which must
   * then be a JSON object.
   */
  async publish(topic: string, data: unknown, options?: { ephemeral?: boolean }): Promise<Response> {
    const url = `${this._baseUrl}/${this._controlPath}/publish/${encodeURIComponent(topic)}`;
    let body = typeof data === 'string' ? data : JSON.stringify(data);
    if (options?.ephemeral === true) {
      const message: unknown = typeof data === 'string' ? JSON.parse(data) : data;
      if (message === null || typeof message !== 'object' || Array.isArray(message)) {
        throw new TypeError('An ephemeral publish takes a JSON object: the endpoint\'s body is the message itself');
      }
      body = JSON.stringify({ ...message, ephemeral: true });
    }
    return fetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', ...this._headers },
      body,
    });
  },

  /**
   * Register a server-side topic handler, optionally filtered by pattern.
   * Only works in-process (same Node.js process as the proxy server).
   * Returns an unsubscribe function.
   */
  onTopic(handler: TopicHandler, pattern?: string | RegExp): () => void {
    return addTopicHandler(handler, pattern);
  },
};
