import { logError } from './log.js';
import { recordForReplay } from './replay.js';
import { findSubscribers } from './topics.js';
import { pushLive } from './join-hold.js';
import { deliverSignal, isSignal } from './peer-mesh.js';
import { dispatchToTopicHandlers } from './topic-handlers.js';
import { debug } from './debug.js';
import { getInstruments } from './telemetry.js';
import { CLUSTER_TOPIC } from './cluster-route.js';
import { receiveClusterMessage } from './cluster.js';

/**
 * Publish a message to all locally-connected subscribers matching the topic.
 * Use this when receiving messages from an external pub-sub system.
 * Returns the number of recipients.
 */
export function publishToSubscribers(topic: string, message: Record<string, unknown>): number {
  // Another instance's cluster message (docs/CLUSTER.md): the cluster's, never a subscriber's.
  if (topic === CLUSTER_TOPIC) {
    receiveClusterMessage(message);
    return 0;
  }
  // A peer-mesh signal from another pod: members only, never topic handlers.
  if (isSignal(message)) return deliverSignal({ ...message, topic });

  const subscribers = findSubscribers(topic);
  // Recorded for replay (an id appended, or the one another instance gave it).
  const recorded = recordForReplay(topic, { ...message, topic });
  const payload = JSON.stringify(recorded);

  for (const subscriber of subscribers) {
    pushLive(subscriber, topic, recorded.id, payload);
  }

  getInstruments().pubsubFanout.add(subscribers.length);
  getInstruments().pubsubFanoutRecipients.record(subscribers.length);
  debug('[publish] external fan-out topic=%s recipients=%d', topic, subscribers.length);

  // Dispatch to server-side topic handlers (fire-and-forget)
  dispatchToTopicHandlers(topic, { ...message, topic }).catch((err) => {
    logError('[publish] topic handler error:', err);
  });

  return subscribers.length;
}
