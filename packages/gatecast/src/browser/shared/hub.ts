/**
 * The hub: the one connection a browser holds, shared by its tabs
 * (docs/SHARED-CONNECTION.md, "The hub").
 *
 * It runs a real `MessageClient` (so replay, gaps, retries and both socket
 * protocols are the client's own) plus a registry of tabs:
 * - subscriptions are counted per topic, so one tab cannot drop another's;
 * - topic messages, `revoked` and `gap` go only to the tabs subscribed;
 * - each call's reply goes to the tab that made it;
 * - after a reconnect the hub resubscribes every counted topic itself;
 * - a tab that leaves (its `bye`, or its Web Lock freed) releases its topics;
 * - a topic's leadership is the connection's, so the browser's: each tab that
 *   opens it gets its `change`, `state` and `stateWanted` events, and any of
 *   them may set the state through it;
 * - a publish reaches the other tabs subscribed (the gateway never sends it
 *   back to this connection), with its replay id;
 * - the tabs that open collab on a topic are kept in order: the first answers
 *   for the browser's leadership, and a tab opening it later gets a sibling's
 *   document (the connection is not sent the state again);
 * - a topic's peer mesh has one member for the browser (the connection's),
 *   run in the first tab that joined it (WebRTC needs a page): the hub
 *   carries its signals, hands its direct copies to every tab subscribed,
 *   sends `direct` publishes through it, and when that tab goes says `bye`
 *   for it and lets the next tab run it (`shared-mesh.ts`).
 *
 * It never holds a credential: before connecting it asks a tab to make the
 * session ready, or for a token, and the tab answers.
 */
import { MessageClient, createTopicMatcher, publishMessage, withBytes, type MeshLike, type MessageClientOptions, type SessionLike, type ConnectInfo } from '../client';
import { parseMid } from '../mid';
import type { LeadershipOptions, TopicLeadership, TopicState } from '../leadership';
import type { HubLink, LockProvider } from './links';
import { tabLiveness } from './links';
import { toWireError, type CollabEvent, type HubClientOptions, type HubEventName, type HubMethod, type HubToTab, type LeadershipEvent, type MeshEvent, type MeshView, type PresenceEvent, type TabToHub, type WireError } from './protocol';
import type { PresenceMember, PresenceWireMember, TopicPresence } from '../presence';

/** What the hub needs of a client: `MessageClient`'s API, or a test double. */
export type HubClient = Pick<MessageClient,
  'connect' | 'disconnect' | 'subscribe' | 'unsubscribe' | 'publish' | 'request' | 'send' | 'sendMessage' | 'refreshToken' | 'on' | 'isConnected' | 'connectionId' | 'callbackUrl' | 'leadership' | 'presence'>
  & Partial<Pick<MessageClient, '_publishOut' | '_signal' | '_attachMesh'>> & { logLevel: string };

export interface HubOptions {
  /** Reported to tabs (`client.sharedMode`): `'worker'`, `'frame'`, `'leader'`, or an app's own name. */
  mode: string;
  /** Makes the connection. Default: `new MessageClient(options)`. */
  createClient?: (options: MessageClientOptions) => HubClient;
  /** Finds tabs that ended without a `bye`. Default: none (a `bye` only). */
  locks?: LockProvider;
  /** How often to look for ended tabs. Default 15 s. */
  livenessIntervalMs?: number;
  /** How long a tab has to answer a session request before the next is asked. Default 15 s. */
  authTimeoutMs?: number;
}

export interface Hub {
  /** Listen on a link: one tab (a MessagePort) or many (a BroadcastChannel). Answers a detach. */
  attach(link: HubLink): () => void;
  /** The tabs it serves now. */
  readonly tabs: string[];
  /** The topics subscribed, with how many tabs hold each. */
  readonly topics: Record<string, number>;
  /** Disconnect, forget every tab, stop. */
  close(): void;
}

interface TabRecord {
  link: HubLink;
  options: HubClientOptions;
  topics: Set<string>;
  connected: boolean;
  since: number;
}

/** A topic's leadership, opened by one or more tabs. */
interface LeadRecord {
  lead: TopicLeadership;
  tabs: Set<string>;
  /** The last state, for a tab that opens it later. */
  state?: TopicState | null;
}

/** A topic's presence, opened by one or more tabs. */
interface PresenceRecord {
  handle: TopicPresence;
  tabs: Set<string>;
}

/** Members as they cross to a tab: without `you` (each tab works it out). */
function wireMembers(handle: TopicPresence): PresenceWireMember[] | null {
  if (!handle.ready) return null;
  return handle.members.map(({ you: _you, ...m }: PresenceMember) => m);
}

/**
 * A topic's peer mesh: the tabs that joined it, in order — the first runs the
 * browser's one member — and what that tab last told of it.
 */
interface MeshRecord {
  tabs: string[];
  view: MeshView;
  /** What the hub's client sees as the topic's mesh: signals, a disconnect, a rejoin and direct copies go to the tab that runs it. */
  stand: MeshLike;
}

const IDLE_VIEW: MeshView = { state: 'idle', writer: false, connectionId: null, peers: [] };

/** A refusal a tab's call gets. */
function refused(message: string, code: string): Error {
  return Object.assign(new Error(message), { code });
}

interface TopicRecord {
  tabs: Set<string>;
  match: (topic: string) => boolean;
  /** The subscribe in flight (first, or after a reconnect); null once acknowledged. */
  pending: Promise<unknown> | null;
  ack: unknown;
}

export function createHub(hubOptions: HubOptions): Hub {
  const createClient = hubOptions.createClient ?? ((o: MessageClientOptions) => new MessageClient(o) as unknown as HubClient);
  const authTimeoutMs = hubOptions.authTimeoutMs ?? 15_000;
  const tabs = new Map<string, TabRecord>();
  const topics = new Map<string, TopicRecord>();
  const leads = new Map<string, LeadRecord>();
  const presences = new Map<string, PresenceRecord>();
  /** The tabs that opened collab on each topic, in order: the first answers for it. */
  const collabs = new Map<string, string[]>();
  /**
   * The tabs that asked to run `whileLeader` work on each topic, in order
   * (once per handle asking): the first runs it.
   */
  const answers = new Map<string, string[]>();
  /** Each topic's peer mesh: the browser's one member, run in a tab. */
  const meshes = new Map<string, MeshRecord>();
  const links = new Map<HubLink, () => void>();
  const auths = new Map<number, { resolve: (value: unknown) => void; reject: (err: Error) => void }>();
  let authSeq = 0;
  /**
   * The topics where a publish of this connection was accepted: there a
   * tab's publish reaches the other tabs at once, before the gateway's ack
   * (the writer rule, docs/SHARED-CONNECTION.md); elsewhere after it.
   */
  const writers = new Set<string>();
  let client: HubClient | null = null;
  let started = false;
  let everConnected = false;
  let closed = false;
  /** Calls made while the socket is still opening wait for it. */
  let waiters: { resolve: () => void; reject: (err: Error) => void }[] = [];
  const settleWaiters = (err?: Error) => {
    const list = waiters;
    waiters = [];
    for (const w of list) if (err) w.reject(err); else w.resolve();
  };
  function whenConnected(): Promise<void> {
    if (client?.isConnected) return Promise.resolve();
    if (!started) return Promise.reject(new Error('Not connected'));
    return new Promise<void>((resolve, reject) => {
      const w = { resolve: () => { clearTimeout(timer); resolve(); }, reject: (e: Error) => { clearTimeout(timer); reject(e); } };
      const timer = setTimeout(() => { waiters = waiters.filter((x) => x !== w); reject(new Error('Not connected')); }, authTimeoutMs * 2);
      waiters.push(w);
    });
  }

  const post = (message: HubToTab) => {
    if (message.tab !== null) { tabs.get(message.tab)?.link.post(message); return; }
    for (const link of links.keys()) link.post(message);
  };
  const event = (tab: string | null, name: HubEventName, payload?: unknown) => post({ t: 'event', tab, name, payload });

  /** Ask the tabs, newest first, until one answers. */
  async function askTab(kind: 'ready' | 'refresh' | 'token'): Promise<unknown> {
    const able = [...tabs.entries()]
      .filter(([, r]) => (kind === 'token' ? r.options.token : r.options.session))
      .sort((a, b) => b[1].since - a[1].since);
    for (const [tab] of able) {
      if (!tabs.has(tab)) continue;
      const id = ++authSeq;
      try {
        return await new Promise<unknown>((resolve, reject) => {
          const timer = setTimeout(() => { auths.delete(id); reject(new Error('no answer')); }, authTimeoutMs);
          auths.set(id, {
            resolve: (v) => { clearTimeout(timer); resolve(v); },
            reject: (e) => { clearTimeout(timer); reject(e); },
          });
          post({ t: 'auth', tab, id, kind });
        });
      } catch { /* the next tab */ }
    }
    return kind === 'token' ? null : undefined;
  }

  function makeClient(options: HubClientOptions): HubClient {
    const { session, token, ...rest } = options;
    // The hub hands a tab's publishes to the other tabs itself: no tab channel of its own.
    const clientOptions: MessageClientOptions = { ...rest, tabChannel: false };
    if (session) {
      const stand: SessionLike = { ready: () => askTab('ready'), refresh: () => askTab('refresh') };
      clientOptions.session = stand;
    }
    if (token) clientOptions.token = () => askTab('token') as Promise<string | null>;
    const c = createClient(clientOptions);

    c.on('connect', (info: ConnectInfo) => {
      writers.clear();
      const reconnect = everConnected;
      everConnected = true;
      settleWaiters();
      post({ t: 'event', tab: null, name: 'connect', payload: info });
      if (reconnect) for (const [topic, record] of topics) resubscribe(topic, record);
    });
    c.on('disconnect', () => { writers.clear(); event(null, 'disconnect'); });
    c.on('error', (err: unknown) => event(null, 'error', toWireError(err)));
    c.on('topic', (msg) => {
      const payload = (msg as { toJSON?: () => unknown }).toJSON ? withExtras(msg as unknown as Record<string, unknown>) : msg;
      const targets = [...tabs.entries()].filter(([, r]) => [...r.topics].some((t) => topics.get(t)?.match(msg.topic)));
      // A message no tab subscribed to was sent to this connection itself: every tab gets it.
      if (targets.length === 0) { event(null, 'topic', payload); return; }
      for (const [tab] of targets) event(tab, 'topic', payload);
    });
    c.on('message', (data: unknown) => event(null, 'direct', data));
    c.on('expired', () => event(null, 'expired'));
    c.on('revoked', (topic: string) => {
      const record = topics.get(topic);
      topics.delete(topic);
      for (const tab of record?.tabs ?? []) { tabs.get(tab)?.topics.delete(topic); event(tab, 'revoked', topic); }
    });
    c.on('gap', (topic: string) => { for (const tab of topics.get(topic)?.tabs ?? []) event(tab, 'gap', topic); });
    return c;
  }

  function resubscribe(topic: string, record: TopicRecord, options?: { fresh?: boolean; since?: string }): void {
    if (!client) return;
    const pending = client.subscribe(topic, options).then((ack) => {
      if (record.pending === pending) { record.ack = ack; record.pending = null; }
      return ack;
    });
    record.pending = pending;
    pending.catch((err) => {
      if (record.pending === pending) record.pending = null;
      for (const tab of record.tabs) event(tab, 'error', toWireError(err));
    });
  }

  async function subscribe(tab: string, topic: string, options: unknown): Promise<unknown> {
    const record = topics.get(topic);
    tabs.get(tab)?.topics.add(topic);
    if (record) {
      record.tabs.add(tab);
      // Joining afresh or resuming from an id (a collab after a dropped byRef frame, or catching up after a
      // pushed state): to the gateway, once at a time, however many tabs ask.
      const o = options as { fresh?: boolean; since?: string } | undefined;
      if ((o?.fresh || o?.since) && !record.pending) {
        // A fresh join's state replaces the one kept: a tab opening the leadership now is given none until it comes.
        if (o.fresh) { const lead = leads.get(topic); if (lead) delete lead.state; }
        resubscribe(topic, record, o.fresh ? { fresh: true } : { since: o.since });
      }
      return record.pending ?? record.ack;
    }
    const fresh: TopicRecord = { tabs: new Set([tab]), match: createTopicMatcher(topic), pending: null, ack: undefined };
    topics.set(topic, fresh);
    const pending = client!.subscribe(topic, options as never);
    fresh.pending = pending;
    try {
      const ack = await pending;
      if (fresh.pending === pending) { fresh.ack = ack; fresh.pending = null; }
      return ack;
    } catch (err) {
      if (topics.get(topic) === fresh) topics.delete(topic);
      for (const t of fresh.tabs) tabs.get(t)?.topics.delete(topic);
      throw err;
    }
  }

  function unsubscribe(tab: string, topic: string): Promise<unknown> {
    tabs.get(tab)?.topics.delete(topic);
    const record = topics.get(topic);
    if (!record || !record.tabs.delete(tab)) return Promise.resolve({ topic, action: 'unsubscribed' });
    if (record.tabs.size > 0) return Promise.resolve({ topic, action: 'unsubscribed' });
    topics.delete(topic);
    // The connection forgets the topic (its position, and the state kept from this subscription).
    const lead = leads.get(topic);
    if (lead) delete lead.state;
    return client ? client.unsubscribe(topic) : Promise.resolve({ topic, action: 'unsubscribed' });
  }

  /**
   * `tab` opens `topic`'s leadership: the hub's own, made with the first. Its
   * events go to every tab that opened it — `stateWanted` too, so it may fire
   * in several tabs (setting the same state twice in a term is harmless).
   */
  function openLeadership(tab: string, topic: string, options?: LeadershipOptions): LeadRecord {
    let record = leads.get(topic);
    if (!record) {
      const lead = client!.leadership(topic, options);
      const fresh: LeadRecord = { lead, tabs: new Set() };
      const tell = (kind: LeadershipEvent['kind'], value?: unknown) => {
        const payload: LeadershipEvent = value === undefined ? { topic, kind } : { topic, kind, value };
        for (const t of fresh.tabs) event(t, 'leadership', payload);
      };
      lead.on('change', (leader) => tell('change', leader));
      lead.on('state', (state) => { fresh.state = state; tell('state', state); });
      lead.on('stateWanted', () => tell('stateWanted'));
      leads.set(topic, fresh);
      record = fresh;
    }
    record.tabs.add(tab);
    return record;
  }

  function closeLeadership(tab: string, topic: string): void {
    const record = leads.get(topic);
    if (!record || !record.tabs.delete(tab) || record.tabs.size > 0) return;
    leads.delete(topic);
    record.lead.close();
  }

  /**
   * `tab` opens `topic`'s presence: the hub's own, made with the first. Every
   * change goes to each tab that opened it as the whole list (each tab works
   * out its own events from it).
   */
  function openPresence(tab: string, topic: string): PresenceRecord {
    let record = presences.get(topic);
    if (!record) {
      const handle = client!.presence(topic);
      const fresh: PresenceRecord = { handle, tabs: new Set() };
      handle.on('change', () => {
        const payload: PresenceEvent = { topic, members: wireMembers(handle) };
        for (const t of fresh.tabs) event(t, 'presence', payload);
      });
      presences.set(topic, fresh);
      record = fresh;
    }
    record.tabs.add(tab);
    return record;
  }

  function closePresence(tab: string, topic: string): void {
    const record = presences.get(topic);
    if (!record || !record.tabs.delete(tab) || record.tabs.size > 0) return;
    presences.delete(topic);
    record.handle.close();
  }

  /** Tell a topic's collab tabs (or one of them) a `CollabEvent`. */
  const collabEvent = (tab: string, payload: CollabEvent) => event(tab, 'collab', payload);

  function openCollab(tab: string, topic: string): boolean {
    const list = collabs.get(topic) ?? [];
    if (!list.includes(tab)) list.push(tab);
    collabs.set(topic, list);
    return list[0] === tab;
  }

  /** `tab` closes collab on `topic`: when it answered, the next tab does. */
  function closeCollab(tab: string, topic: string): void {
    const list = collabs.get(topic);
    const at = list ? list.indexOf(tab) : -1;
    if (!list || at < 0) return;
    list.splice(at, 1);
    if (list.length === 0) { collabs.delete(topic); return; }
    if (at === 0) for (const t of list) collabEvent(t, { topic, kind: 'answerer', answerer: list[0] });
  }

  /** `tab` asks to run `whileLeader` work on `topic`: whether it is the tab that runs it. */
  function openAnswer(tab: string, topic: string): boolean {
    const list = answers.get(topic) ?? [];
    list.push(tab);
    answers.set(topic, list);
    return list[0] === tab;
  }

  /** One of `tab`'s asks on `topic` (all of them with `all`) ends: when the tab that runs it changes, the tabs are told. */
  function closeAnswer(tab: string, topic: string, all = false): void {
    const list = answers.get(topic);
    if (!list) return;
    const before = list[0];
    for (let at = list.indexOf(tab); at >= 0; at = all ? list.indexOf(tab) : -1) list.splice(at, 1);
    if (list.length === 0) { answers.delete(topic); return; }
    if (list[0] !== before) for (const t of new Set(list)) collabEvent(t, { topic, kind: 'answerer', answerer: list[0], work: 'lead' });
  }

  // ── The peer mesh: one member for the browser, run in a tab ───────────

  const meshEvent = (tab: string, payload: MeshEvent) => event(tab, 'mesh', payload);
  /** The tab that runs `topic`'s member. */
  const meshHost = (record: MeshRecord | undefined): string | undefined => record?.tabs[0];

  /** Tell the tabs other than the one that runs it the new view. */
  function meshViewChanged(topic: string, record: MeshRecord): void {
    for (const t of record.tabs.slice(1)) meshEvent(t, { topic, kind: 'view', view: record.view });
  }

  /** `tab` joins `topic`'s mesh: whether it runs the browser's member (the first does), and the view. */
  function meshJoin(tab: string, topic: string): { host: boolean; view: MeshView } {
    let record = meshes.get(topic);
    if (!record) {
      const fresh: MeshRecord = {
        tabs: [],
        view: IDLE_VIEW,
        stand: {
          get state() { return fresh.view.state; },
          get writer() { return fresh.view.writer; },
          // Re-subscribed after a reconnect: the tab that runs it joins again.
          join: async () => { const host = meshHost(fresh); if (host) meshEvent(host, { topic, kind: 'rejoin' }); },
          leave: async () => { /* tabs leave, not the hub's client */ },
          handleSignal: (signal) => { const host = meshHost(fresh); if (host) meshEvent(host, { topic, kind: 'signal', signal }); },
          handleDisconnect: () => {
            fresh.view = { ...fresh.view, state: 'disconnected', peers: [] };
            const host = meshHost(fresh);
            if (host) meshEvent(host, { topic, kind: 'disconnect' });
            meshViewChanged(topic, fresh);
          },
          // Revoked: closed for good, in every tab.
          close: () => meshClose(topic, fresh),
          // `publish(…, { direct: true })` from any tab: out over the member's channels. Only a joined writer sends.
          publish: (message) => {
            const host = meshHost(fresh);
            if (!host || fresh.view.state !== 'joined' || !fresh.view.writer) return [];
            meshEvent(host, { topic, kind: 'publish', message });
            return [];
          },
        },
      };
      meshes.set(topic, fresh);
      client?._attachMesh?.(topic, fresh.stand);
      record = fresh;
    }
    if (!record.tabs.includes(tab)) record.tabs.push(tab);
    return { host: record.tabs[0] === tab, view: record.view };
  }

  /**
   * `meshJoin` once the topic's subscription is through: the gateway takes a
   * `hello` only on a topic the connection has subscribed, and a new hub (a
   * leader handover) has the tabs' calls to connect, to subscribe and to
   * join the mesh together.
   */
  async function meshJoinSubscribed(tab: string, topic: string): Promise<{ host: boolean; view: MeshView }> {
    await whenConnected();
    const pending = topics.get(topic)?.pending;
    if (pending) await pending.catch(() => { /* the join is refused in its turn */ });
    if (!tabs.has(tab)) throw new Error('Disconnected');
    return meshJoin(tab, topic);
  }

  /** `tab` leaves `topic`'s mesh: when it ran the member, the gateway is told (`bye`) and the next tab runs a new one. */
  function meshLeave(tab: string, topic: string): void {
    const record = meshes.get(topic);
    const at = record ? record.tabs.indexOf(tab) : -1;
    if (!record || at < 0) return;
    record.tabs.splice(at, 1);
    if (at !== 0) return;
    meshHandOver(topic, record);
  }

  /**
   * The tab that ran `topic`'s member is gone: the gateway takes the
   * connection out of the mesh and tells the peers (they drop its channels);
   * the next tab, if any, runs a new member, which the peers meet afresh.
   */
  function meshHandOver(topic: string, record: MeshRecord): void {
    const was = record.view.state;
    record.view = IDLE_VIEW;
    if ((was === 'joined' || was === 'joining') && client?._signal && client.isConnected) {
      void client._signal(topic, { data: { type: 'bye' } }).catch(() => { /* the connection is closing */ });
    }
    if (record.tabs.length === 0) {
      meshes.delete(topic);
      client?._attachMesh?.(topic, undefined);
      return;
    }
    meshViewChanged(topic, record);
    meshEvent(record.tabs[0], { topic, kind: 'host' });
  }

  /** `topic`'s mesh is closed for good (revoked, or the member could not join): every tab is told. */
  function meshClose(topic: string, record: MeshRecord, error?: WireError): void {
    if (meshes.get(topic) !== record) return;
    meshes.delete(topic);
    client?._attachMesh?.(topic, undefined);
    for (const t of record.tabs) meshEvent(t, error ? { topic, kind: 'closed', error } : { topic, kind: 'closed' });
  }

  /** The calls only the tab that runs the member may make. */
  function meshHosted(tab: string, topic: string): MeshRecord {
    const record = meshes.get(topic);
    if (!record || meshHost(record) !== tab) throw refused('not the tab that runs this mesh', 'not_host');
    return record;
  }

  function meshCall(tab: string, method: HubMethod, args: unknown[]): Promise<unknown> | unknown {
    const topic = args[0] as string;
    switch (method) {
      case 'meshJoin': return meshJoinSubscribed(tab, topic);
      case 'meshLeave': meshLeave(tab, topic); return undefined;
      case 'meshSend': {
        const record = meshes.get(topic);
        const host = meshHost(record);
        if (!record || !host || record.view.state !== 'joined') throw refused(`mesh is ${record?.view.state ?? 'idle'}`, 'not_joined');
        if (!record.view.writer) throw refused('read-only mesh member: not allowed to send', 'forbidden');
        meshEvent(host, { topic, kind: 'send', data: args[1] });
        return undefined;
      }
      case 'meshMeasure': {
        const host = meshHost(meshes.get(topic));
        if (host) meshEvent(host, { topic, kind: 'measure', timeoutMs: args[1] as number | undefined });
        return undefined;
      }
      case 'meshSignal': {
        // ⚠ One member for the browser: only the tab that runs it signals.
        meshHosted(tab, topic);
        // Down (or still connecting): the member waits for the topic's re-subscribe.
        if (!client?._signal || !client.isConnected) throw refused('Not connected', 'not_connected');
        return client._signal(topic, args[1] as { to?: string; data: Record<string, unknown> });
      }
      case 'meshView': {
        const record = meshHosted(tab, topic);
        record.view = args[1] as MeshView;
        meshViewChanged(topic, record);
        return undefined;
      }
      case 'meshDeliver': {
        meshHosted(tab, topic);
        // Checked by the member's PeerMesh (a writer's own mid, this topic); checked again, and
        // stripped of what only the gateway may say, before every tab subscribed gets it.
        const message = args[1] as Record<string, unknown> | undefined;
        if (!message || typeof message !== 'object' || message.topic !== topic || parseMid(message.mid) === undefined) return undefined;
        const { id: _id, _ref, action: _action, $gatecast: _own, via: _via, ...rest } = message;
        deliverLocally('', { ...withBytes(rest), via: 'direct' });
        return undefined;
      }
      case 'meshEvent': {
        const record = meshHosted(tab, topic);
        const [, kind, value] = args as [string, 'message' | 'peer', unknown];
        for (const t of record.tabs.slice(1)) {
          meshEvent(t, kind === 'message' ? { topic, kind, message: value as never } : { topic, kind: 'peer', peer: value as never });
        }
        return undefined;
      }
      case 'meshFailed': {
        const record = meshHosted(tab, topic);
        meshClose(topic, record, args[1] as WireError);
        return undefined;
      }
    }
    return undefined;
  }

  async function call(tab: string, method: HubMethod, args: unknown[]): Promise<unknown> {
    if (!client) throw new Error('Not connected');
    if (method.startsWith('mesh')) return meshCall(tab, method, args);
    // Collab's coordination needs no socket.
    switch (method) {
      case 'collab': return openCollab(tab, args[0] as string);
      case 'collabClose': closeCollab(tab, args[0] as string); return undefined;
      case 'answer': return openAnswer(tab, args[0] as string);
      case 'answerClose': closeAnswer(tab, args[0] as string); return undefined;
      case 'collabSync': {
        const topic = args[0] as string;
        const others = (collabs.get(topic) ?? []).filter((t) => t !== tab);
        for (const t of others) collabEvent(t, { topic, kind: 'snapshotWanted', for: tab });
        return others.length;
      }
      case 'collabSnapshot': {
        const [topic, forTab, data, state] = args as [string, string, Uint8Array, 'applied' | 'none'];
        if (collabs.get(topic)?.includes(forTab)) collabEvent(forTab, { topic, kind: 'snapshot', data, state });
        return undefined;
      }
    }
    // Opening a leadership needs no socket: it is told once there is one.
    if (method === 'leadership') {
      const record = openLeadership(tab, args[0] as string, args[1] as LeadershipOptions | undefined);
      return { leader: record.lead.leader, state: record.state };
    }
    if (method === 'leadershipClose') { closeLeadership(tab, args[0] as string); return undefined; }
    // Presence: the members the connection knows, at once.
    if (method === 'presence') return wireMembers(openPresence(tab, args[0] as string).handle);
    if (method === 'presenceClose') { closePresence(tab, args[0] as string); return undefined; }
    if (method !== 'logLevel') await whenConnected();
    if (!client) throw new Error('Not connected');
    switch (method) {
      case 'subscribe': return subscribe(tab, args[0] as string, args[1]);
      case 'unsubscribe': return unsubscribe(tab, args[0] as string);
      case 'publish': {
        const [topic, data, options] = args as [string, unknown, Record<string, unknown> | undefined];
        // The gateway never sends a publish back to the connection it came
        // from — and every tab shares this one, so the hub delivers it to the
        // other tabs subscribed (`via: 'tab'`). On a topic where this
        // connection's publishes are accepted, at once, as it goes; then again
        // with the replay id the ack carries, which the tabs drop as a copy
        // (`mid`) but count for `covers` (`on('duplicate')`). Elsewhere only
        // after the ack, so no tab sees what the gateway refuses.
        let sent: Record<string, unknown> | undefined;
        const early = writers.has(topic);
        const publishing = client._publishOut
          ? client._publishOut(topic, data, options as never, (message) => {
            sent = message;
            if (early) deliverLocally(tab, { ...message, via: 'tab' });
          })
          : client.publish(topic, data, options as never);
        let ack: unknown;
        try {
          ack = await publishing;
        } catch (err) {
          const code = (err as { code?: unknown })?.code;
          if (code === 'forbidden' || code === 'unauthorized') writers.delete(topic);
          throw err;
        }
        writers.add(topic);
        const id = (ack as { data?: { id?: unknown } } | undefined)?.data?.id;
        deliverLocally(tab, { ...(sent ?? publishMessage(topic, data, options as never)), ...(typeof id === 'string' ? { id } : {}), via: 'tab' });
        return ack;
      }
      case 'request': return client.request(args[0] as never);
      case 'send': return client.send(args[0]);
      case 'sendMessage': return client.sendMessage(args[0]);
      case 'refreshToken': return client.refreshToken(args[0] as string);
      case 'logLevel': client.logLevel = String(args[0]); return undefined;
      case 'setState': {
        // Under the term the connection was last told, as `setState` always is.
        const [topic, data, covers] = args as [string, Uint8Array, string];
        return openLeadership(tab, topic).lead.setState(data, covers);
      }
      // The connection's data: one member for the browser, so the last tab to set it wins.
      case 'presenceSet': return openPresence(tab, args[0] as string).handle.set(args[1]);
    }
  }

  /** A publish from `from`, to every other tab subscribed to a matching topic. */
  function deliverLocally(from: string, message: Record<string, unknown>): void {
    const topic = message.topic as string;
    for (const [tab, record] of tabs) {
      if (tab === from) continue;
      if ([...record.topics].some((t) => topics.get(t)?.match(topic))) event(tab, 'topic', message);
    }
  }

  /** A tab is gone: its topics are released, and the connection with the last tab. */
  function release(tab: string): void {
    const record = tabs.get(tab);
    if (!record) return;
    for (const topic of [...record.topics]) void unsubscribe(tab, topic).catch(() => { /* the connection may be closing */ });
    for (const [topic, lead] of [...leads]) if (lead.tabs.has(tab)) closeLeadership(tab, topic);
    for (const [topic, open] of [...presences]) if (open.tabs.has(tab)) closePresence(tab, topic);
    for (const topic of [...collabs.keys()]) closeCollab(tab, topic);
    for (const topic of [...answers.keys()]) closeAnswer(tab, topic, true);
    for (const topic of [...meshes.keys()]) meshLeave(tab, topic);
    tabs.delete(tab);
    if (![...tabs.values()].some((r) => r.connected) && client && started) {
      started = false;
      everConnected = false;
      topics.clear();
      settleWaiters(new Error('Disconnected'));
      client.disconnect();
    }
  }

  function handle(link: HubLink, message: TabToHub): void {
    if (closed) return;
    switch (message.t) {
      case 'hello': {
        tabs.set(message.tab, { link, options: message.options, topics: new Set(), connected: false, since: Date.now() });
        if (!client) client = makeClient(message.options);
        post({ t: 'state', tab: message.tab, connected: client.isConnected, connectionId: client.connectionId, callbackUrl: client.callbackUrl, mode: hubOptions.mode });
        return;
      }
      case 'connect': {
        const record = tabs.get(message.tab);
        if (!record || !client) return;
        record.connected = true;
        if (!started) { started = true; client.connect(); }
        return;
      }
      case 'call': {
        const { tab, id } = message;
        call(tab, message.method, message.args).then(
          (value) => post({ t: 'result', tab, id, ok: true, value: clonable(value) }),
          (err) => post({ t: 'result', tab, id, ok: false, error: toWireError(err) }),
        );
        return;
      }
      case 'auth-result': {
        const pending = auths.get(message.id);
        if (!pending) return;
        auths.delete(message.id);
        if (message.ok) pending.resolve(message.value); else pending.reject(new Error(message.error?.message ?? 'refused'));
        return;
      }
      case 'bye': release(message.tab); return;
    }
  }

  const tabMessages = new Set(['hello', 'connect', 'call', 'auth-result', 'bye']);
  let sweep: ReturnType<typeof setInterval> | null = null;
  if (hubOptions.locks) {
    const locks = hubOptions.locks;
    sweep = setInterval(() => {
      void tabLiveness.alive(locks).then((alive) => {
        // A tab's lock may not be granted yet in its first seconds.
        for (const [tab, r] of tabs) if (!alive.has(tab) && Date.now() - r.since > 5_000) release(tab);
      }).catch(() => { /* query refused: try again next time */ });
    }, hubOptions.livenessIntervalMs ?? 15_000);
    (sweep as { unref?: () => void }).unref?.();
  }

  return {
    attach(link) {
      const off = link.onMessage((m) => { if (m && tabMessages.has((m as { t: string }).t)) handle(link, m as TabToHub); });
      links.set(link, off);
      return () => {
        off();
        links.delete(link);
        for (const [tab, r] of [...tabs]) if (r.link === link) release(tab);
      };
    },
    get tabs() { return [...tabs.keys()]; },
    get topics() { return Object.fromEntries([...topics].map(([t, r]) => [t, r.tabs.size])); },
    close() {
      closed = true;
      if (sweep) clearInterval(sweep);
      // The tabs learn the connection is gone before the links are dropped.
      if (client?.isConnected) event(null, 'disconnect');
      settleWaiters(new Error('Disconnected'));
      for (const off of links.values()) off();
      links.clear();
      tabs.clear();
      topics.clear();
      for (const record of leads.values()) record.lead.close();
      leads.clear();
      for (const record of presences.values()) record.handle.close();
      presences.clear();
      collabs.clear();
      answers.clear();
      for (const topic of meshes.keys()) client?._attachMesh?.(topic, undefined);
      meshes.clear();
      if (client && started) client.disconnect();
      started = false;
    },
  };
}

/** A Message as a plain object, keeping the fields `toJSON` leaves out (`id`, `bytes`, `via`). */
function withExtras(msg: Record<string, unknown>): Record<string, unknown> {
  const plain = (msg as { toJSON: () => Record<string, unknown> }).toJSON();
  if (msg.id !== undefined) plain.id = msg.id;
  if (msg.bytes !== undefined) plain.bytes = msg.bytes;
  if (msg.via !== undefined) plain.via = msg.via;
  return plain;
}

/** What a call answers, made safe to post: a value with functions or class instances becomes plain JSON. */
function clonable(value: unknown): unknown {
  if (value === undefined || value === null || typeof value !== 'object') return value;
  try { return structuredClone(value); } catch { return JSON.parse(JSON.stringify(value)); }
}
