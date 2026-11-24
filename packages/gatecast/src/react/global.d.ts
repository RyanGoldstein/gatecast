import type { IMessageClientConstructor } from './types';

declare global {
  interface Window {
    MessageClient: IMessageClientConstructor;
  }
}
