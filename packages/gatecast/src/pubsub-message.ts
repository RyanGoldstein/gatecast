/**
 * Pub-sub message protocol.
 * Any JSON object with a string `topic` property is a pub-sub message.
 * Optional fields: action, sender, data, _ref.
 */
export class PubSubMessage {
  topic: string;
  action?: string;
  sender?: string;
  data?: unknown;
  _ref?: string;

  constructor(
    topic: string,
    options?: { action?: string; sender?: string; data?: unknown; _ref?: string },
  ) {
    this.topic = topic;
    if (options?.action !== undefined) this.action = options.action;
    if (options?.sender !== undefined) this.sender = options.sender;
    if (options?.data !== undefined) this.data = options.data;
    if (options?._ref !== undefined) this._ref = options._ref;
  }

  /** Create a subscribe message. */
  static subscribe(topic: string): PubSubMessage {
    return new PubSubMessage(topic, { action: 'subscribe' });
  }

  /** Create an unsubscribe message. */
  static unsubscribe(topic: string): PubSubMessage {
    return new PubSubMessage(topic, { action: 'unsubscribe' });
  }

  /** Create a publish message. */
  static publish(topic: string, data?: unknown): PubSubMessage {
    return new PubSubMessage(topic, { data });
  }

  /** Create a PubSubMessage from a plain object. */
  static from(obj: Record<string, unknown>): PubSubMessage {
    return new PubSubMessage(obj.topic as string, {
      action: obj.action as string | undefined,
      sender: obj.sender as string | undefined,
      data: obj.data,
      _ref: obj._ref as string | undefined,
    });
  }

  isSubscribe(): boolean {
    return this.action === 'subscribe';
  }

  isUnsubscribe(): boolean {
    return this.action === 'unsubscribe';
  }

  toJSON(): Record<string, unknown> {
    const obj: Record<string, unknown> = { topic: this.topic };
    if (this.action !== undefined) obj.action = this.action;
    if (this.sender !== undefined) obj.sender = this.sender;
    if (this.data !== undefined) obj.data = this.data;
    if (this._ref !== undefined) obj._ref = this._ref;
    return obj;
  }
}

/**
 * Type guard: returns true if the value is an object with a string `topic` field.
 */
export function isPubSubMessage(obj: unknown): obj is { topic: string; [key: string]: unknown } {
  return typeof obj === 'object' && obj !== null && typeof (obj as Record<string, unknown>).topic === 'string';
}
