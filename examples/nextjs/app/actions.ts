'use server';

import { attachedGateway } from 'gatecast/attached';

/** Publish from the server: every browser subscribed to `room` receives it. */
export async function announce(text: string): Promise<number> {
  const gateway = attachedGateway();
  if (!gateway) throw new Error('no gateway attached — start the app with `npm run dev` (server.mjs)');
  return gateway.publish('room', { from: 'server', text });
}
