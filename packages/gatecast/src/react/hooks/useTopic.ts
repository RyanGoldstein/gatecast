'use client';

import { useCallback, useEffect, useRef, useState } from 'react';
import { useMessageClient } from './useMessageClient';
import type { IMessage, IMessageClient, ISharedConnection, RpcRequestInit, RpcResult } from '../types';

type Client = ISharedConnection | IMessageClient;

/**
 * Subscriptions per client and topic, counted: two components on one topic
 * share one subscription, and the topic is unsubscribed when the last unmounts.
 */
const holders = new WeakMap<Client, Map<string, number>>();

function hold(client: Client, topic: string): boolean {
  const counts = holders.get(client) ?? new Map<string, number>();
  holders.set(client, counts);
  const count = (counts.get(topic) ?? 0) + 1;
  counts.set(topic, count);
  return count === 1;
}

function release(client: Client, topic: string): boolean {
  const counts = holders.get(client);
  const count = (counts?.get(topic) ?? 1) - 1;
  if (count <= 0) counts?.delete(topic);
  else counts?.set(topic, count);
  return count <= 0;
}

export interface UseTopicResult {
  /** The subscription was accepted (the gateway may refuse a topic). */
  isSubscribed: boolean;
  /** Why subscribing failed, if it did. */
  error: Error | null;
  /** Publish to this topic. */
  publish: (data: unknown) => Promise<unknown>;
}

/**
 * Subscribe to `topic` while mounted and call `onMessage` for each message on
 * it. `onMessage` may be a new function every render; the latest is called.
 * Pass `null` as the topic to hold off (e.g. until an id is known).
 */
export function useTopic(
  topic: string | null,
  onMessage?: (message: IMessage) => void,
  options?: {
    /**
     * After a reconnect the topic resumed with a GAP — more was missed than
     * the gateway keeps (docs/REPLAY.md). Reload this topic's state.
     */
    onGap?: () => void;
  },
): UseTopicResult {
  const { client, isConnected } = useMessageClient();
  const [isSubscribed, setIsSubscribed] = useState(false);
  const [error, setError] = useState<Error | null>(null);
  const handler = useRef(onMessage);
  handler.current = onMessage;
  const gapHandler = useRef(options?.onGap);
  gapHandler.current = options?.onGap;

  useEffect(() => {
    if (!client || !isConnected || !topic) return;
    let live = true;
    const off = client.on('topic', topic, (message: IMessage) => handler.current?.(message));
    const offGap = client.on('gap', (gapTopic: string) => { if (gapTopic === topic) gapHandler.current?.(); });
    if (hold(client, topic)) {
      client.subscribe(topic).then(
        () => { if (live) { setIsSubscribed(true); setError(null); } },
        (err: unknown) => { if (live) { setIsSubscribed(false); setError(err instanceof Error ? err : new Error(String(err))); } },
      );
    } else {
      setIsSubscribed(true);
    }
    return () => {
      live = false;
      off();
      offGap();
      setIsSubscribed(false);
      if (release(client, topic)) void client.unsubscribe(topic).catch(() => {});
    };
  }, [client, isConnected, topic]);

  const publish = useCallback(
    (data: unknown) => (client && topic ? client.publish(topic, data) : Promise.reject(new Error('not connected'))),
    [client, topic],
  );

  return { isSubscribed, error, publish };
}

/** Publish to any topic. Rejects while not connected. */
export function usePublish(): (topic: string, data: unknown) => Promise<unknown> {
  const { client } = useMessageClient();
  return useCallback(
    (topic: string, data: unknown) => (client ? client.publish(topic, data) : Promise.reject(new Error('not connected'))),
    [client],
  );
}

/** Send a request over the connection (RPC); a backend answers it. Rejects while not connected. */
export function useRequest(): (init: RpcRequestInit) => Promise<RpcResult> {
  const { client } = useMessageClient();
  return useCallback(
    (init: RpcRequestInit) => (client ? client.request(init) : Promise.reject(new Error('not connected'))),
    [client],
  );
}
