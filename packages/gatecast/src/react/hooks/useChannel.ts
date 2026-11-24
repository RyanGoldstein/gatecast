'use client';

import { useContext, useEffect, useRef, useState, useCallback } from 'react';
import { MessageClientContext } from '../context';
import type { IChannel, TabInfo } from '../types';

export interface UseChannelResult {
  channel: IChannel | null;
  tabId: string | null;
  tabs: TabInfo[];
  broadcast: (data: unknown) => void;
}

const noop = () => {};

export function useChannel(name: string): UseChannelResult {
  const { MessageClient, isReady } = useContext(MessageClientContext);
  const [tabs, setTabs] = useState<TabInfo[]>([]);
  const [tabId, setTabId] = useState<string | null>(null);
  const channelRef = useRef<IChannel | null>(null);

  useEffect(() => {
    if (!isReady || !MessageClient) return;

    const channel = new MessageClient.Channel(name);
    channelRef.current = channel;
    setTabId(channel.tabId);

    channel.onTabJoin(() => {
      setTabs(channel.getTabs());
    });

    channel.onTabLeave(() => {
      setTabs(channel.getTabs());
    });

    return () => {
      channel.close();
      channelRef.current = null;
      setTabId(null);
      setTabs([]);
    };
  }, [isReady, MessageClient, name]);

  const broadcast = useCallback((data: unknown) => {
    channelRef.current?.broadcast(data);
  }, []);

  if (!isReady) {
    return { channel: null, tabId: null, tabs: [], broadcast: noop };
  }

  return { channel: channelRef.current, tabId, tabs, broadcast };
}
