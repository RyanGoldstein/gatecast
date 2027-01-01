import { logError } from './log.js';
import { createMatcher } from './topics.js';
import { addInterest, removeInterest } from './interest.js';

export type TopicHandler = (topic: string, message: Record<string, unknown>) => void | Promise<void>;

interface TopicHandlerEntry {
  handler: TopicHandler;
  match?: (topic: string) => boolean;
  /** What it wants from other instances (docs/PEER-TRANSPORT.md): its pattern, or every topic. */
  pattern?: string | RegExp;
}

const handlers: TopicHandlerEntry[] = [];

/** Register a server-side topic handler, optionally filtered by pattern. Returns an unsubscribe function. */
export function addTopicHandler(handler: TopicHandler, pattern?: string | RegExp): () => void {
  const entry: TopicHandlerEntry = pattern !== undefined
    ? { handler, match: createMatcher(pattern), pattern }
    : { handler };
  handlers.push(entry);
  addInterest(entry.pattern);
  return () => {
    const i = handlers.indexOf(entry);
    if (i >= 0) {
      handlers.splice(i, 1);
      removeInterest(entry.pattern);
    }
  };
}

/** Remove a server-side topic handler by reference. */
export function removeTopicHandler(handler: TopicHandler): void {
  const idx = handlers.findIndex((e) => e.handler === handler);
  if (idx >= 0) {
    const [removed] = handlers.splice(idx, 1);
    removeInterest(removed!.pattern);
  }
}

/** Dispatch a topic message to all matching handlers. Errors are caught and logged per handler. */
export async function dispatchToTopicHandlers(topic: string, message: Record<string, unknown>): Promise<void> {
  for (const entry of handlers) {
    if (!entry.match || entry.match(topic)) {
      try {
        await entry.handler(topic, message);
      } catch (err) {
        logError('topic handler error:', err);
      }
    }
  }
}

/** Remove all topic handlers (for testing). */
export function clearTopicHandlers(): void {
  for (const entry of handlers) removeInterest(entry.pattern);
  handlers.length = 0;
}
