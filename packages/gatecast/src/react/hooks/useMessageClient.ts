'use client';

import { useContext, useEffect, useRef, useState, useCallback } from 'react';
import { MessageClientContext } from '../context';
import type { IMessageClient, ISharedConnection, MessageClientOptions, ConnectInfo } from '../types';

export interface UseMessageClientOptions extends MessageClientOptions {
  /** Automatically connect on mount. Default true. */
  autoConnect?: boolean;
}

export interface UseMessageClientResult {
  client: (ISharedConnection | IMessageClient) | null;
  isConnected: boolean;
  connectionId: string | null;
  error: Error | null;
  connect: () => void;
  disconnect: () => void;
}

const noop = () => {};

/**
 * Connect to the proxy server using a SharedWorker (so all tabs share one connection).
 * Falls back to a per-tab connection when SharedWorker is unavailable.
 */
export function useMessageClient(options?: UseMessageClientOptions): UseMessageClientResult {
  // `session`: the provider makes the connection again when it changes.
  const { MessageClient, isReady, enabled, baseUrl, session } = useContext(MessageClientContext);
  const [isConnected, setIsConnected] = useState(false);
  const [connectionId, setConnectionId] = useState<string | null>(null);
  const [error, setError] = useState<Error | null>(null);
  const clientRef = useRef<(ISharedConnection | IMessageClient) | null>(null);
  const autoConnect = options?.autoConnect !== false;

  useEffect(() => {
    if (!isReady || !enabled || !MessageClient) return;

    const { autoConnect: _, ...proxyOptions } = options ?? {};
    const client = MessageClient.init({ ...proxyOptions, baseUrl });
    clientRef.current = client;

    const offConnect = client.on('connect', (info: ConnectInfo) => {
      setIsConnected(true);
      setConnectionId(info.connectionId);
      setError(null);
    });

    const offDisconnect = client.on('disconnect', () => {
      setIsConnected(false);
      setConnectionId(null);
    });

    const offError = client.on('error', (err: unknown) => {
      setError(err instanceof Error ? err : new Error(String(err)));
    });

    // Sync state if already connected (singleton may have connected before this hook mounted)
    if (client.isConnected) {
      setIsConnected(true);
      setConnectionId(client.connectionId);
    }

    if (autoConnect) {
      client.connect();
    }

    return () => {
      offConnect();
      offDisconnect();
      offError();
      // Do NOT disconnect — singleton lifecycle is managed by the provider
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
