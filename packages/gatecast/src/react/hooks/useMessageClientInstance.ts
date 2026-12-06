'use client';

import { useContext, useEffect, useRef, useState, useCallback } from 'react';
import { MessageClientContext } from '../context';
import type { IMessageClient, MessageClientOptions, ConnectInfo } from '../types';

export interface UseMessageClientInstanceOptions extends MessageClientOptions {
  /** Automatically connect on mount. Default true. */
  autoConnect?: boolean;
}

export interface UseMessageClientInstanceResult {
  client: IMessageClient | null;
  isConnected: boolean;
  connectionId: string | null;
  error: Error | null;
  connect: () => void;
  disconnect: () => void;
}

const noop = () => {};

/**
 * Connect to the proxy server with a dedicated per-component instance.
 * Unlike useMessageClient(), this does NOT share a connection across tabs via SharedWorker.
 */
export function useMessageClientInstance(options?: UseMessageClientInstanceOptions): UseMessageClientInstanceResult {
  const { MessageClient, isReady, enabled, baseUrl, session } = useContext(MessageClientContext);
  const [isConnected, setIsConnected] = useState(false);
  const [connectionId, setConnectionId] = useState<string | null>(null);
  const [error, setError] = useState<Error | null>(null);
  const clientRef = useRef<IMessageClient | null>(null);
  const autoConnect = options?.autoConnect !== false;

  useEffect(() => {
    if (!isReady || !enabled || !MessageClient) return;

    const { autoConnect: _, ...proxyOptions } = options ?? {};
    // The provider's session, as the shared connection has it, unless the options name one.
    const client = new MessageClient({ ...(session ? { session } : {}), ...proxyOptions, baseUrl });
    clientRef.current = client;

    client.onConnect((info: ConnectInfo) => {
      setIsConnected(true);
      setConnectionId(info.connectionId);
      setError(null);
    });

    client.onDisconnect(() => {
      setIsConnected(false);
      setConnectionId(null);
    });

    client.onError((err: unknown) => {
      setError(err instanceof Error ? err : new Error(String(err)));
    });

    if (autoConnect) {
      client.connect();
    }

    return () => {
      client.disconnect();
      clientRef.current = null;
      setIsConnected(false);
      setConnectionId(null);
    };
  }, [isReady, enabled, MessageClient, options?.path, autoConnect, baseUrl, session]);

  const connect = useCallback(() => {
    clientRef.current?.connect();
  }, []);

  const disconnect = useCallback(() => {
    clientRef.current?.disconnect();
  }, []);

  if (!isReady || !enabled) {
    return { client: null, isConnected: false, connectionId: null, error: null, connect: noop, disconnect: noop };
  }

  return { client: clientRef.current, isConnected, connectionId, error, connect, disconnect };
}
