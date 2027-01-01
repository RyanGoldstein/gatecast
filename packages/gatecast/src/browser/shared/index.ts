/**
 * The shared connection as an SDK (docs/SHARED-CONNECTION.md, "As an SDK"):
 * every piece, for an app that wants to replace one or assemble its own.
 * Importing it installs `connectShared` as `MessageClient.init`'s way of
 * making the page's client, and as `MessageClient.SharedConnection`.
 */
import { _registerSharedConnection } from '../client';
import { SharedConnection, connectShared } from './strategies';

export { createHub } from './hub';
export type { Hub, HubOptions, HubClient } from './hub';
export { SharedClient, hubOptionsOf } from './shared-client';
export type { SharedClientOptions } from './shared-client';
export { SharedMesh } from './shared-mesh';
export type { SharedMeshHost } from './shared-mesh';
export { messagePortLink, broadcastLink, localLinkPair, deferredLink, browserLocks, tabLiveness } from './links';
export type { HubLink, LockProvider } from './links';
export { connectShared, sharedOverride, workerStrategy, frameStrategy, leaderStrategy, tabStrategy, defaultStrategies, SharedConnection, elect, ownHub, WORKER_START_TIMEOUT_MS } from './strategies';
export type { HubClientOptions, HubMethod, HubEventName, TabToHub, HubToTab, HubMessage, MeshEvent, MeshView } from './protocol';

_registerSharedConnection(connectShared, SharedConnection);
