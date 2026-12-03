'use client';

import { createContext } from 'react';
import type { IMessageClientConstructor, ISession } from './types';

export interface MessageClientContextValue {
  MessageClient: IMessageClientConstructor | null;
  isReady: boolean;
  error: Error | null;
  enabled: boolean;
  baseUrl: string | undefined;
  /** The provider's session (`session` prop), once there is one. */
  session?: ISession | null;
}

export const MessageClientContext = createContext<MessageClientContextValue>({
  MessageClient: null,
  isReady: false,
  error: null,
  enabled: true,
  baseUrl: '',
});
