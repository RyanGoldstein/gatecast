'use client';

import { createContext } from 'react';
import type { IMessageClientConstructor } from './types';

export interface MessageClientContextValue {
  MessageClient: IMessageClientConstructor | null;
  isReady: boolean;
  error: Error | null;
  enabled: boolean;
  baseUrl: string | undefined;
}

export const MessageClientContext = createContext<MessageClientContextValue>({
  MessageClient: null,
  isReady: false,
  error: null,
  enabled: true,
  baseUrl: '',
});
