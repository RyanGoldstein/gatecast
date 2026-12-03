import type { IGatecast, IMessageClientConstructor } from './types';

declare global {
  interface Window {
    gatecast?: IGatecast;
    MessageClient: IMessageClientConstructor;
  }
}
