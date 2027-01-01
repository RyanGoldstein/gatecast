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
