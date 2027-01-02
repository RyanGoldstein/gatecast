/**
 * The built-in messaging modules (docs/MODULES.md "Messaging modules"), in
 * their contract order: `frames · mesh · leadership · state · presence ·
 * byReference`. Each is a value compiled from configuration; a frame, join or
 * leave reaches it through its context, the host through the context's
 * handle. The pipeline that runs them is `messaging-pipeline.ts`.
 * ⇄ Rust `gatecast_proxy::control::messaging`.
 */
import type { TopicAuthDecision } from './hooks.js';
import type { PubSubResponse } from './pubsub-handler.js';
import type { ConnectContext, MessagingContext, MessagingModule } from './messaging-pipeline.js';
import { getLeadership, type Leadership } from './leadership.js';
import type { Presence } from './presence.js';
import type { ByReferenceRule } from './by-reference-rules.js';
import { refusalData } from './messaging-rules.js';
import { getConnection } from './connections.js';
import { debug } from './debug.js';
import { replayAfterCoversOf } from './replay.js';
import { byReferencePush } from './by-reference.js';
import { joinWaits, joinWithState, wireLeader, type ReplayRead } from './leadership-rules.js';
import {
  emitSignal, joinMesh, joinOutcome, leaveMesh, maySend, meshWriter, peerMeshConfig, signalWithinCandidates, subscribedTo, validateSignal,
  type SignalMessage,
} from './peer-mesh.js';

/** The client-facing refusal for a decision that was not `allowed`. */
function refusal(topic: string, _ref: string | undefined, decision: TopicAuthDecision): PubSubResponse {
  return { topic, action: 'error', _ref, ...refusalData(decision.reason === 'unavailable', decision.retryAfterMs) };
}

/**
 * `frames`: the gateway's own actions and frames. A `signal` on a gateway
 * without the peer mesh is answered `Unsupported` here, never published: a
 * signal treated as a publish would fan its SDP (addresses) out to every
 * subscriber. Its `$gatecast` marking (`gatecastFrame`) is the host call every
 * module's frames go through; the rule that nobody else's message carries the
 * field (`contentMessage`, `contentPush`) stays in the core, on every route.
 */
export function framesModule(mesh: boolean): MessagingModule {
  return {
    name: 'frames',
    engine: 'js',
    host: 'portable',
    claims: mesh ? [] : ['signal'],
    action: (ctx) => ({ topic: ctx.topic, action: 'error', _ref: ctx.ref, data: 'Unsupported' }),
  };
}

/**
 * `mesh`: peer-mesh signalling (docs/PEER-MESH.md), `{ action: 'signal', topic, to?, data: { type, ... } }`.
 *
 * Gates, in order: the caller holds a live connection; the signal is
 * well-formed and within size; the connection is SUBSCRIBED to the topic. A
 * `hello` joins the mesh: its publish decision makes the member a writer
 * (allowed) or a reader (denied); only `unavailable` refuses the join, so the
 * client retries rather than settling for read-only. Every other signal needs
 * membership, and `relay` needs a writer. The proxy stamps `from`, `sender`
 * and `writer` — whatever the client wrote there is discarded.
 */
export function meshModule(): MessagingModule {
  return {
    name: 'mesh',
    engine: 'js',
    host: 'portable',
    claims: ['signal'],
    action: async (ctx) => {
      const { topic, ref: _ref } = ctx;
      const parsed = ctx.frame!;
      const config = peerMeshConfig();
      if (!config) return { topic, action: 'error', _ref, data: 'Unsupported' };
      const entry = getConnection(ctx.connectionId);
      if (!entry) return { topic, action: 'error', _ref, data: 'Connection not found' };

      const data = parsed.data;
      const to = parsed.to;
      const type = data && typeof data === 'object' ? (data as Record<string, unknown>).type : undefined;
      const dataBytes = data === undefined ? 0 : Buffer.byteLength(JSON.stringify(data));
      if (data === undefined || !validateSignal(topic, type, to === undefined || typeof to === 'string', dataBytes, config.maxSignalBytes)) {
        return { topic, action: 'error', _ref, data: 'Invalid signal' };
      }
      if (!subscribedTo(entry, topic)) return { topic, action: 'error', _ref, data: 'Forbidden' };

      if (type === 'bye') {
        leaveMesh(entry, topic, 'left');
        return { topic, action: 'signaled', _ref };
      }

      if (type === 'hello') {
        const decision = await ctx.handle.decidePublish(parsed);
        const outcome = joinOutcome(decision.allowed, decision.reason === 'unavailable');
        if (outcome === 'refused') return refusal(topic, _ref, decision);
        debug('[peer] join as %s connectionId=%s topic=%s', outcome, entry.connectionId, topic);
        joinMesh(entry, topic, outcome === 'writer');
      } else {
        const writer = meshWriter(entry, topic);
        if (writer === undefined) return { topic, action: 'error', _ref, data: 'Forbidden' };
        // A reader may set up channels (to receive) but not send through the proxy.
        if (!maySend(type as string, writer)) return { topic, action: 'error', _ref, data: 'Forbidden' };
        // The candidate policy, enforced here too: a client that ignores it
        // cannot hand its peers an address the policy keeps back.
        if (!signalWithinCandidates(config.candidates, type, data)) return { topic, action: 'error', _ref, data: 'Forbidden' };
      }
      const writer = meshWriter(entry, topic) === true;

      const recipients = emitSignal({
        topic,
        action: 'signal',
        from: entry.connectionId,
        ...(entry.principal ? { sender: entry.principal.id } : {}),
        writer,
        ...(typeof to === 'string' ? { to } : {}),
        data: data as SignalMessage['data'],
      });

      // The join answer carries what the client needs to dial: its own address in
      // the mesh, the ICE servers and the candidate policy.
      return type === 'hello'
        ? {
            topic, action: 'signaled', _ref,
            data: { connectionId: entry.connectionId, writer, iceServers: config.iceServers, candidates: config.candidates, recipients },
          }
        : { topic, action: 'signaled', _ref, data: { recipients } };
    },
  };
}

/**
 * `leadership`: topic leadership (docs/LEADERSHIP.md). An exact topic a rule
 * leads: a joiner is a candidate (eligible by its publish decision, unless the
 * rule says `eligible: 'all'`) and its reply says who leads; a subscriber that
 * leaves gives up its place.
 */
export function leadershipModule(leadership: Leadership): MessagingModule {
  return {
    name: 'leadership',
    engine: 'js',
    host: 'portable',
    subscribe: async (ctx) => {
      const rule = leadership.ruleFor(ctx.topic);
      if (!rule) return;
      const eligible = rule.eligible === 'all' || (await ctx.handle.decidePublish()).allowed;
      ctx.join!.leader = await leadership.join(ctx.handle.entry, ctx.topic, eligible);
    },
    unsubscribe: (ctx) => leadership.leave(ctx.connectionId, ctx.topic, false),
  };
}

const BASE64 = /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/;

/**
 * `state`: the leader-held topic state (docs/LEADERSHIP.md), on a topic whose
 * rule keeps one. A joiner with no resume, or whose resume is a gap, is sent
 * the state, then the replay after what it covers (an empty `covers`:
 * everything still held), or `state: null`; one whose state is incomplete
 * waits for the next. `action: 'state'` sets it; elsewhere that action stays
 * an ordinary publish.
 */
export function stateModule(leadership: Leadership): MessagingModule {
  const keeps = (topic: string) => leadership.ruleFor(topic)?.state !== undefined;
  return {
    name: 'state',
    engine: 'js',
    host: 'portable',
    claims: ['state'],
    holds: keeps,
    action: async (ctx) => {
      if (!keeps(ctx.topic)) return undefined;
      const { topic, ref: _ref } = ctx;
      const entry = getConnection(ctx.connectionId);
      if (!entry) return { topic, action: 'error', _ref, data: 'Connection not found' };
      const { dataBase64, covers, term } = ctx.frame!;
      if (typeof dataBase64 !== 'string' || !BASE64.test(dataBase64) || typeof covers !== 'string'
        || typeof term !== 'number' || !Number.isSafeInteger(term) || term < 0) {
        return { topic, action: 'error', _ref, error: 'invalid' };
      }
      const bytes = (dataBase64.length / 4) * 3 - (dataBase64.endsWith('==') ? 2 : dataBase64.endsWith('=') ? 1 : 0);
      return setStateReply(ctx.connectionId, topic, _ref, term, covers, dataBase64, bytes);
    },
    subscribe: async (ctx) => {
      const join = ctx.join!;
      if (!keeps(ctx.topic) || (join.resumeGiven && !join.resumed?.gap)) return;
      const state = await leadership.stateFor(ctx.topic, ctx.connectionId);
      const afterCovers: ReplayRead | undefined = !state ? undefined
        : ctx.handle.route.replay ? await replayAfterCoversOf(ctx.topic, state.covers) : { gap: true };
      const joined = joinWithState(ctx.topic, state, join.resumeGiven, afterCovers);
      join.frames = joined.frames;
      join.resumed = joined.resumed;
      if (state) join.covered.push(state.covers);
      join.stateSent = state;
    },
    // Sent `state: null`, or any reply that says `gap: true` (`covers` trimmed
    // from replay, the hold overflowed, an exact resume's hold among them):
    // what it has is incomplete, so it waits for the next state the leader
    // sets, and the leader is asked.
    subscribed: (ctx) => {
      const join = ctx.join!;
      if (joinWaits(keeps(ctx.topic), join.stateSent, join.resumed?.gap === true)) leadership.awaitState(ctx.connectionId, ctx.topic);
    },
  };
}

/**
 * Set the state and answer as the socket action does (the binary upload
 * answers the same). ⇄ Rust `ControlPlane::state_action`.
 */
export async function setStateReply(
  id: string, topic: string, _ref: string | undefined, term: number, covers: string, data: string, bytes: number,
): Promise<PubSubResponse> {
  const leadership = getLeadership();
  if (!leadership) return { topic, action: 'error', _ref, error: 'invalid' };
  const answer = await leadership.setState(id, topic, term, covers, data, bytes);
  if (answer.ok) return { topic, action: 'state', _ref, ok: true };
  if ('error' in answer) return { topic, action: 'error', _ref, error: answer.error };
  return { topic, action: 'error', _ref, error: 'not_leader', leader: wireLeader(answer.leader, answer.term, id) };
}

/**
 * `presence` (docs/PRESENCE.md): an exact subscriber of a topic with presence
 * is a member, sent the list now and the changes after it; it leaves when it
 * unsubscribes. `{ action: 'presence', topic, data }` sets its data (`null`
 * clears it): members only, and under the rule's `data: 'writers'` (the
 * default) only those whose publish is allowed now. Elsewhere that action
 * stays an ordinary publish.
 */
export function presenceModule(presence: Presence): MessagingModule {
  return {
    name: 'presence',
    engine: 'js',
    host: 'portable',
    claims: ['presence'],
    action: async (ctx) => {
      const rule = presence.ruleFor(ctx.topic);
      if (!rule) return undefined;
      const { topic, ref: _ref } = ctx;
      const entry = getConnection(ctx.connectionId);
      if (!entry) return { topic, action: 'error', _ref, data: 'Connection not found' };
      if (!entry.subscriptions.some((s) => s.pattern === topic)) return { topic, action: 'error', _ref, error: 'not_member' };
      if (rule.data === 'writers') {
        const decision = await ctx.handle.decidePublish(ctx.frame);
        if (!decision.allowed) return refusal(topic, _ref, decision);
      }
      const result = presence.set(ctx.connectionId, topic, ctx.frame!.data);
      return 'ok' in result ? { topic, action: 'presence', _ref, ok: true } : { topic, action: 'error', _ref, error: result.error };
    },
    subscribed: (ctx) => {
      if (presence.ruleFor(ctx.topic)) presence.join(ctx.handle.entry, ctx.topic);
    },
    unsubscribe: (ctx) => presence.leave(ctx.connectionId, ctx.topic),
  };
}

/**
 * `byReference` (docs/BY-REFERENCE.md): on a route with
 * `messaging.byReference`, every frame after the greeting larger than
 * `minBytes` is kept and a `byRef` frame sent in its place.
 */
export function byReferenceModule(rule: ByReferenceRule): MessagingModule {
  return {
    name: 'byReference',
    engine: 'js',
    host: 'portable',
    connect: (ctx: ConnectContext) => {
      ctx.push = byReferencePush(ctx.entry, ctx.push, rule, ctx.messageUrl);
    },
  };
}
