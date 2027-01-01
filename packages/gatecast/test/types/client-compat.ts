import { MessageClient } from '../../src/browser/client';
import { SharedConnection } from '../../src/browser/index';
import type { IMessageClient, IMessageClientConstructor } from '../../src/react/types';

// What MessageClientProvider's `client` prop takes (examples/nextjs passes it).
export const asConstructor: IMessageClientConstructor = MessageClient;

// Each instance the shared connection can hand out satisfies the React interface.
export const perTab = (c: MessageClient): IMessageClient => c;
export const shared = (c: SharedConnection): IMessageClient => c;

// The session and diagnose the module exports are what the React types (and
// the served client.d.ts) declare: `MessageClientProvider`'s `session` prop
// takes the one `createSession` makes, and `IGatecast` describes them.
import { createSession, diagnose } from '../../src/browser/index';
import type { IGatecast, ISession } from '../../src/react/types';
export const session = (): ISession => createSession();
export const sessionInClient = (s: ISession) => new MessageClient({ session: s });
export const diagnoseAs: IGatecast['diagnose'] = diagnose;
export const createAs: IGatecast['createSession'] = createSession;

// A topic's leadership, from either client, is what the React types declare.
import type { ITopicLeadership } from '../../src/react/types';
export const lead = (c: MessageClient): ITopicLeadership => c.leadership('doc.1');
export const sharedLead = (c: SharedConnection): ITopicLeadership => c.leadership('doc.1');

// Collaborative editing: the client's collab and yjsAdapter are what the React types declare.
import { yjsAdapter } from '../../src/browser/index';
import * as Y from 'yjs';
import type { CollabAdapter, ICollab } from '../../src/react/types';
export const doc = new Y.Doc();
export const adapter: CollabAdapter = yjsAdapter(Y, doc);
export const yjsAs: IGatecast['yjsAdapter'] = yjsAdapter;
export const collab = (c: MessageClient): ICollab => c.collab('doc.1', adapter);
export const sharedCollab = (c: SharedConnection): ICollab => c.collab('doc.1', adapter, { readOnly: true });

// The helpers: whileLeader/whenLeader, whenSynced, whenConnected, presence,
// ephemeral publishes, and the served namespace's coversTracker, isPubSubError
// and base64 are what the React types declare.
import { coversTracker, isPubSubError, toBase64, fromBase64 } from '../../src/browser/index';
import type { ITopicPresence } from '../../src/react/types';
export const presence = (c: MessageClient): ITopicPresence<{ name: string }> => c.presence<{ name: string }>('doc.1');
export const sharedPresence = (c: SharedConnection): ITopicPresence => c.presence('doc.1');
export const whileLed = (c: MessageClient): (() => void) => c.leadership('doc.1').whileLeader(() => () => {});
export const synced = (c: MessageClient) => c.collab('doc.1', adapter, { compress: true }).whenSynced();
export const connected = (c: IMessageClient): Promise<void> => c.whenConnected(1000);
export const ephemeral = (c: IMessageClient) => c.publish('cursor.1', { x: 1 }, { ephemeral: true });
export const coversAs: IGatecast['coversTracker'] = coversTracker;
export const isErrorAs: IGatecast['isPubSubError'] = isPubSubError;
export const toBase64As: IGatecast['toBase64'] = toBase64;
export const fromBase64As: IGatecast['fromBase64'] = fromBase64;

// The fastest route: message ids, the filter, direct publishes, duplicates,
// the tab channel and the embedded Yjs are what the React types declare.
import { createDeduper, createTabChannel, tabChannelName, formatMid, parseMid, loadYjs, setYjsLoader } from '../../src/browser/index';
import type { IMessage } from '../../src/react/types';
export const direct = (c: IMessageClient) => c.publish('doc.1', { x: 1 }, { direct: true });
export const duplicates = (c: IMessageClient) => c.on('duplicate', 'doc.*', (m: IMessage) => [m.mid, m.via, m.id]);
export const embedded = (c: MessageClient): ICollab => c.collab('doc.1', { batchMs: 10 });
export const sharedEmbedded = (c: SharedConnection): ICollab => c.collab('doc.1');
export const tabsOff = new MessageClient({ tabChannel: false });
export const deduperAs: IGatecast['createDeduper'] = createDeduper;
export const tabChannelAs: IGatecast['createTabChannel'] = createTabChannel;
export const tabNameAs: IGatecast['tabChannelName'] = tabChannelName;
export const formatMidAs: IGatecast['formatMid'] = formatMid;
export const parseMidAs: IGatecast['parseMid'] = parseMid;
export const loadYjsAs: IGatecast['loadYjs'] = loadYjs;
export const setYjsLoaderAs: IGatecast['setYjsLoader'] = setYjsLoader;
