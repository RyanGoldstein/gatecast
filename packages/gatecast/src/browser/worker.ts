/**
 * The SharedWorker a gateway serves at `<prefix>/worker.js`: the hub of the
 * page's shared connection (docs/SHARED-CONNECTION.md). Every tab's port is
 * attached to one hub, which holds the only socket.
 */
import { createHub } from './shared/hub';
import { browserLocks, messagePortLink } from './shared/links';

declare const self: SharedWorkerGlobalScope;

const hub = createHub({ mode: 'worker', locks: browserLocks() });

self.onconnect = (e: MessageEvent) => {
  hub.attach(messagePortLink(e.ports[0]));
};
