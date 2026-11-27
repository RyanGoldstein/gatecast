import { MessageClient, SharedConnection } from '../../src/browser/client';
import type { IMessageClient, IMessageClientConstructor } from '../../src/react/types';

// What MessageClientProvider's `client` prop takes (examples/nextjs passes it).
export const asConstructor: IMessageClientConstructor = MessageClient;

// Each instance the shared connection can hand out satisfies the React interface.
export const perTab = (c: MessageClient): IMessageClient => c;
export const shared = (c: SharedConnection): IMessageClient => c;
