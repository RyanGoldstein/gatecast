import { isTopicPattern, patternSince, recordForReplay, replayMaxMessages, replayPatternSince, replayResume } from './replay.js';
import type { ConnectionInfo, TopicAuthContext, TopicAuthDecision } from './hooks.js';
import { TopicDecisionCache, decisionKey, refusalData, stampPublish, reauthAllowed } from './messaging-rules.js';
import { pruneMeshes } from './peer-mesh.js';
import type { HttpHeaders } from './http.js';
import { armPrincipalExpiry } from './connections.js';
import type { ConnectionMetadata, Principal } from './auth/types.js';
import type { ResolvedRoute } from './proxy.js';
import { getConnection } from './connections.js';
import type { ConnectionEntry } from './connections.js';
import { addSubscription, removeSubscription, findSubscribers } from './topics.js';
import { PubSubMessage, isPubSubMessage } from './pubsub-message.js';
import { dispatchToTopicHandlers } from './topic-handlers.js';
import { logPrefix, logError } from './log.js';
import { debug } from './debug.js';
import { getInstruments, getTracer, recordRefusal, SpanStatusCode } from './telemetry.js';
import { limitedAction } from './limits.js';
import { isReservedTopic } from './cluster-route.js';
import { echoCopy, stampMid } from './frames.js';
import { DEFAULT_HOLD_MAX, frameIds, type WireLeader } from './leadership-rules.js';
import { dropHold, holdLive, pushLive, releaseLive } from './join-hold.js';
import { messagingPipelines, type MessagingContext, type MessagingHandle, type MessagingJoin } from './messaging-pipeline.js';

// The topic state's set, shared with the binary upload (server.ts).
export { setStateReply } from './messaging-modules.js';

// ── Types ────────────────────────────────────────────────────────────

export interface PubSubServerHooks {
  /**
   * Re-verify a token a live connection re-presented (`{ action: 'auth', token }`).
   * Returns the principal, or `null` when the token is not accepted. Supplied
   * by the server from its auth runtime; absent means the action is unsupported.
   */
  reauthenticate?: (token: string, entry: ConnectionEntry) => Promise<Principal | null>;
  /** Called after a client successfully subscribes to a topic. */
  onClientSubscribe?: (topic: string, info: ConnectionInfo) => void | Promise<void>;
  /** Called after a client successfully unsubscribes from a topic. */
  onClientUnsubscribe?: (topic: string, info: ConnectionInfo) => void | Promise<void>;
  /** Called when a client publishes a message. Use to forward to external pub-sub. */
  onClientPublish?: (message: PubSubMessage, info: ConnectionInfo) => void | Promise<void>;
  /**
   * Called when a client publishes a message via pub-sub.
   * Use this to forward the message to an external pub-sub system
   * (Redis, SNS, NATS, etc.) for cross-instance delivery.
   * Local fan-out has already occurred by the time this is called.
   */
  onPublish?: (topic: string, message: Record<string, unknown>) => void | Promise<void>;
}

/**
 * Who is driving a pub-sub action, and from where.
 *
 * Passed in by the caller rather than derived here, because the two entry points
 * differ: a WebSocket frame is implicitly the connection that sent it, while a
 * POST to the message endpoint only claims to be.
 */
export interface PubSubCaller {
  /** Where the request arrived, for provenance decisions. */
  origin?: ConnectionMetadata;
  /**
   * The principal established for the request itself (not the connection).
   * A caller marked `internal` may publish without holding a connection.
   */
  principal?: Principal;
}

export interface PubSubResponse {
  topic: string;
  action: string;
  _ref?: string;
  data?: unknown;
  /** With `data: 'Unavailable'`: when the client may retry, in ms. */
  retryAfterMs?: number;
  /** A subscribe to a led topic (docs/LEADERSHIP.md): who leads it, or null. */
  leader?: WireLeader | null;
  /** A topic state set (`action: 'state'`), or presence data (`action: 'presence'`). */
  ok?: true;
  /** Why a topic state was refused: `not_leader` (with `leader`), `too_large`, `invalid`; presence data, also `not_member`. */
  error?: 'not_leader' | 'too_large' | 'invalid' | 'not_member';
}

// ── Decision cache ─────────────────────────────────────────────────────
//
// ⚠ In the library, ONCE. The first consumer to authorize topics against an
// external service wrote its own cache with single-flight; the next would
// have copied it. A hook says how long its answer holds (`ttlMs`) and this
// does the remembering, keyed by (principal, action, topic).

const decisions = new TopicDecisionCache<TopicAuthDecision>();
const inFlight = new Map<string, Promise<TopicAuthDecision>>();

function keyFor(ctx: TopicAuthContext): string {
  return decisionKey(ctx.principal?.id, ctx.action, ctx.topic);
}

/**
 * Drop cached decisions — all of them, or one principal's.
 *
 * The other half of `ttlMs`: a revocation event calls this so the next
 * subscribe re-asks, rather than waiting out the TTL. Returns how many were
 * dropped.
 */
export function forgetTopicDecisions(principalId?: string): number {
  return decisions.forget(principalId);
}

function normalize(outcome: boolean | TopicAuthDecision): TopicAuthDecision {
  return typeof outcome === 'boolean' ? { allowed: outcome } : outcome;
}

type DecisionOutcome = 'allow' | 'deny' | 'unavailable' | 'cached';

/**
 * Ask the route — or the cache — whether an action is allowed.
 *
 * Single-flight: concurrent asks for the same key (a reconnect re-subscribing
 * many topics) share one hook call.
 */
async function decide(
  route: ResolvedRoute,
  ctx: TopicAuthContext,
): Promise<{ decision: TopicAuthDecision; outcome: DecisionOutcome }> {
  // gatecast's own topics (docs/CLUSTER.md): refused before any hook, never cached.
  if (isReservedTopic(ctx.topic)) return { decision: { allowed: false }, outcome: 'deny' };
  if (!route.onTopicAuth) return { decision: { allowed: true }, outcome: 'allow' };
  const key = keyFor(ctx);
  const cached = decisions.get(key, Date.now());
  if (cached !== undefined) {
    getInstruments().topicAuthDecisions.add(1, { action: ctx.action, outcome: 'cached' });
    return { decision: cached, outcome: 'cached' };
  }

  let pending = inFlight.get(key);
  if (pending === undefined) {
    const started = performance.now();
    pending = Promise.resolve(route.onTopicAuth(ctx)).then(normalize).finally(() => {
      inFlight.delete(key);
      getInstruments().topicAuthDuration.record(performance.now() - started, { action: ctx.action });
    });
    inFlight.set(key, pending);
  }
  const decision = await pending;
  const outcome: DecisionOutcome = decision.allowed ? 'allow' : decision.reason === 'unavailable' ? 'unavailable' : 'deny';
  getInstruments().topicAuthDecisions.add(1, { action: ctx.action, outcome });

  // ⚠ Never cache "unavailable": it says nothing about the caller's rights,
  // only about the authorizer's health, and the next ask may succeed.
  decisions.store(key, decision, decision.ttlMs, outcome === 'unavailable', Date.now());
  return { decision, outcome };
}

/** The client-facing refusal for a decision that was not `allowed`. */
function refusal(topic: string, _ref: string | undefined, decision: TopicAuthDecision): PubSubResponse {
  return { topic, action: 'error', _ref, ...refusalData(decision.reason === 'unavailable', decision.retryAfterMs) };
}

// ── Connection metadata allowlist ──────────────────────────────────────

let connectionHeaderAllowlist: readonly string[] = [];

/** Which handshake headers `ConnectionInfo.headers` carries — see `ServerOptions.connectionMetadata`. */
export function configureConnectionInfo(options: { headers?: readonly string[] }): void {
  connectionHeaderAllowlist = (options.headers ?? []).map((name) => name.toLowerCase());
}

// ── Handler ──────────────────────────────────────────────────────────

/**
 * Try to handle a client message as a pub-sub message.
 * Returns a PubSubResponse if the message was handled, or null if it is not
 * a pub-sub message (no `topic` field) and should pass to the normal pipeline.
 *
 * For publish: no connection lookup is needed — fans out to topic subscribers.
 * For subscribe/unsubscribe: looks up the connection by `id` internally.
 */
export async function tryHandlePubSub(
  route: ResolvedRoute,
  id: string,
  body: Buffer,
  serverHooks: PubSubServerHooks,
  caller: PubSubCaller = {},
): Promise<PubSubResponse | null> {
  let parsed: Record<string, unknown>;
  try {
    parsed = JSON.parse(body.toString());
  } catch {
    return null; // Not JSON — pass to normal pipeline
  }

  // ⚠ Before the topic check: a credential refresh has no topic. It is a
  // pub-sub concern all the same — it exists so a connection that outlives its
  // token can keep subscribing.
  if (parsed.action === 'auth') {
    return handleReauthenticate(id, parsed, serverHooks);
  }

  if (!isPubSubMessage(parsed)) {
    return null; // No topic field — pass to normal pipeline
  }

  const { topic } = parsed;
  const action = parsed.action as string | undefined;
  const _ref = parsed._ref as string | undefined;

  if (action === 'subscribe') {
    return handleSubscribe(route, id, topic, _ref, serverHooks, caller, parsed.since);
  }

  if (action === 'unsubscribe') {
    return handleUnsubscribe(route, id, topic, _ref, serverHooks, caller);
  }

  // The route's messaging modules (docs/MODULES.md "Messaging modules"): a
  // `signal` (the mesh, or `frames`' refusal without one — never a publish,
  // which would fan its SDP out to every subscriber), a topic state's set, a
  // member's presence data. A module that passes (the topic has no state, no
  // presence) leaves the frame an ordinary publish, as before.
  const pipeline = messagingPipelines.for(route);
  if (action !== undefined && pipeline.claimed(action)) {
    const answer = await pipeline.action({
      topic, connectionId: id, action, ref: _ref, frame: parsed,
      handle: messagingHandle(route, id, topic, caller),
    });
    if (answer !== undefined) return answer;
  }

  // Any other action or no action → publish
  return handlePublish(route, id, parsed, topic, _ref, serverHooks, caller);
}

// ── Subscribe ────────────────────────────────────────────────────────

async function handleSubscribe(
  route: ResolvedRoute,
  id: string,
  topic: string,
  _ref: string | undefined,
  serverHooks: PubSubServerHooks,
  caller: PubSubCaller,
  since?: unknown,
): Promise<PubSubResponse> {
  // Subscribe requires a real connection for subscription tracking
  const entry = getConnection(id);
  if (!entry) {
    return { topic, action: 'error', _ref, data: 'Connection not found' };
  }
  // `limits.subscriptionsPerConnection` (docs/LIMITS.md §3): a topic already
  // held does not count again. ⇄ Rust `subscribe_action_since`.
  const cap = entry.limits?.subscriptionsPerConnection;
  if (cap !== undefined && entry.subscriptions.length >= cap && !entry.subscriptions.some((s) => s.pattern === topic)) {
    recordRefusal('subscription_cap');
    return { topic, action: 'error', _ref, data: 'TooManySubscriptions' };
  }
  const subscribeLimited = await limitedAction(entry, 'subscribes', topic, _ref);
  if (subscribeLimited) return subscribeLimited;

  const info = buildConnectionInfo(entry);

  return getTracer().startActiveSpan('proxy.pubsub.subscribe', async (span) => {
    try {
      span.setAttribute('pubsub.topic', topic);
      span.setAttribute('connection.id', entry.connectionId);

      // Authorize
      const { decision } = await decide(route, topicAuthContext('subscribe', topic, entry, info, caller));
      if (!decision.allowed) {
        debug('[pubsub] subscribe %s connectionId=%s topic=%s', decision.reason ?? 'denied', entry.connectionId, topic);
        span.setAttribute('pubsub.authorized', false);
        span.end();
        return refusal(topic, _ref, decision);
      }

      // A pattern on a replaying route: the reply carries `at`, this server's
      // clock as live delivery begins — where the client's next resume of the
      // pattern starts new topics from (docs/REPLAY.md).
      const at = route.replay && isTopicPattern(topic) ? Date.now() : undefined;
      // A resume: an id (one topic), or `{ topics, at }` (a pattern). One that
      // cannot be read — or a shape for the other kind of topic — is a gap.
      const resumeGiven = (typeof since === 'string' && since !== '') || (since !== null && typeof since === 'object');
      const pipeline = messagingPipelines.for(route);
      // Live messages wait while what goes before them is prepared (an exact
      // topic's resume, or its state and the replay after it): queued from the
      // moment of subscribing, sent after it, without what it already carries.
      const held = !isTopicPattern(topic) && (resumeGiven || pipeline.holds(topic))
        && holdLive(entry.connectionId, topic, replayMaxMessages(topic) ?? DEFAULT_HOLD_MAX);
      let released = false;
      try {
        addSubscription(entry.connectionId, topic);
        getInstruments().pubsubActions.add(1, { action: 'subscribe' });

        // Resuming: what was published since the client's last message, sent
        // before the reply — or a gap (see replay.ts, docs/REPLAY.md).
        // What the joiner has, by replay id: what it resumes after, what the state covers, what is replayed.
        const join: MessagingJoin = { resumeGiven, frames: [], covered: typeof since === 'string' && since !== '' ? [since] : [] };
        if (resumeGiven) {
          const pattern = isTopicPattern(topic) ? patternSince(since) : undefined;
          const answer = !route.replay ? { gap: true as const }
            : pattern ? await replayPatternSince(topic, pattern)
            : typeof since === 'string' ? await replayResume(topic, since)
            : { gap: true as const };
          if ('frames' in answer) {
            join.frames = answer.frames;
            join.resumed = { replayed: answer.frames.length };
          } else {
            join.resumed = { replayed: 0, gap: true };
          }
        }

        // The messaging modules' part of the join, before anything is sent:
        // `leadership` (a candidate, and who leads, for the reply) and `state`
        // (the state and the replay after what it covers, in place of the
        // resume's frames) — docs/LEADERSHIP.md.
        const ctx: MessagingContext = { topic, connectionId: entry.connectionId, ref: _ref, join, handle: messagingHandle(route, id, topic, caller, entry) };
        await pipeline.subscribe(ctx);
        for (const frame of join.frames) entry.push(frame);
        if (held) {
          // Then the live messages that waited, without what was just sent; too
          // many to keep, and the joiner is told of a gap.
          released = true;
          if (releaseLive(entry, topic, [...join.covered, ...frameIds(join.frames)]).overflowed) join.resumed = { replayed: join.resumed?.replayed ?? 0, gap: true };
        }
        // After what was sent, before the reply: `state` (a joiner whose state
        // is incomplete waits for the next), `presence` (a member, sent the list).
        await pipeline.subscribed(ctx);
        let resumed = join.resumed;
        const leader: WireLeader | null | undefined = join.leader;
        if (at !== undefined) resumed = { ...resumed, at };
        getInstruments().subscriptionsActive.add(1);
        debug('[pubsub] subscribe connectionId=%s topic=%s', entry.connectionId, topic);

        // Notify server hook (fire-and-forget)
        if (serverHooks.onClientSubscribe) {
          Promise.resolve(serverHooks.onClientSubscribe(topic, info)).catch((err) => {
            logError(`${logPrefix()}: onClientSubscribe error:`, err);
          });
        }

        span.end();
        const reply: PubSubResponse = resumed ? { topic, action: 'subscribed', _ref, data: resumed } : { topic, action: 'subscribed', _ref };
        if (leader !== undefined) reply.leader = leader;
        return reply;
      } finally {
        // Failed part-way: nothing is held back for good.
        if (held && !released) releaseLive(entry, topic, []);
      }
    } catch (err) {
      span.setStatus({ code: SpanStatusCode.ERROR, message: err instanceof Error ? err.message : 'Unknown error' });
      span.end();
      throw err;
    }
  });
}

// ── Unsubscribe ──────────────────────────────────────────────────────

async function handleUnsubscribe(
  route: ResolvedRoute,
  id: string,
  topic: string,
  _ref: string | undefined,
  serverHooks: PubSubServerHooks,
  caller: PubSubCaller,
): Promise<PubSubResponse> {
  // Unsubscribe requires a real connection for subscription tracking
  const entry = getConnection(id);
  if (!entry) {
    return { topic, action: 'error', _ref, data: 'Connection not found' };
  }

  const info = buildConnectionInfo(entry);

  return getTracer().startActiveSpan('proxy.pubsub.unsubscribe', async (span) => {
    try {
      span.setAttribute('pubsub.topic', topic);
      span.setAttribute('connection.id', entry.connectionId);

      // Authorize
      const { decision } = await decide(route, topicAuthContext('unsubscribe', topic, entry, info, caller));
      if (!decision.allowed) {
        debug('[pubsub] unsubscribe %s connectionId=%s topic=%s', decision.reason ?? 'denied', entry.connectionId, topic);
        span.setAttribute('pubsub.authorized', false);
        span.end();
        return refusal(topic, _ref, decision);
      }

      removeSubscription(entry.connectionId, topic);
      dropHold(entry.connectionId, topic);
      // A member that stops reading a topic leaves its mesh, and its peers are told.
      pruneMeshes(entry, 'unsubscribed');
      // …and, through the route's modules, gives up its place in the topic's
      // leadership, and its presence.
      await messagingPipelines.for(route).unsubscribe({ topic, connectionId: entry.connectionId, ref: _ref, handle: messagingHandle(route, id, topic, caller, entry) });
      getInstruments().pubsubActions.add(1, { action: 'unsubscribe' });
      getInstruments().subscriptionsActive.add(-1);
      debug('[pubsub] unsubscribe connectionId=%s topic=%s', entry.connectionId, topic);

      // Notify server hook (fire-and-forget)
      if (serverHooks.onClientUnsubscribe) {
        Promise.resolve(serverHooks.onClientUnsubscribe(topic, info)).catch((err) => {
          logError(`${logPrefix()}: onClientUnsubscribe error:`, err);
        });
      }

      span.end();
      return { topic, action: 'unsubscribed', _ref };
    } catch (err) {
      span.setStatus({ code: SpanStatusCode.ERROR, message: err instanceof Error ? err.message : 'Unknown error' });
      span.end();
      throw err;
    }
  });
}

// ── Publish ──────────────────────────────────────────────────────────

async function handlePublish(
  route: ResolvedRoute,
  id: string,
  parsed: Record<string, unknown>,
  topic: string,
  _ref: string | undefined,
  serverHooks: PubSubServerHooks,
  caller: PubSubCaller,
): Promise<PubSubResponse> {
  // A publish must be attributable to somebody. Either the caller holds a live
  // connection (the id names one), or the request itself was authenticated as
  // internal — a backend inside the VPC has no connection and needs none.
  //
  // This used to build a ConnectionInfo out of the supplied id without looking it
  // up, on the reasoning that publish needs no subscription state. It doesn't —
  // but it does need an author. Skipping the lookup meant an unauthenticated POST
  // to /_/message/<any-invented-uuid> fanned a message out to every
  // subscriber of any topic, with `onTopicAuth` unable to tell, because the
  // principal it was handed was always empty.
  const entry = getConnection(id);

  if (!entry && !caller.principal?.internal) {
    debug('[pubsub] publish rejected — unknown connection id=%s topic=%s', id, topic);
    return { topic, action: 'error', _ref, data: 'Connection not found' };
  }
  const publishLimited = await limitedAction(entry, 'publishes', topic, _ref);
  if (publishLimited) return publishLimited;

  const noop = () => {};
  const info: ConnectionInfo = entry
    ? buildConnectionInfo(entry)
    : {
        // Internal publisher: no connection, so the principal is the request's.
        connectionId: id,
        callbackUrl: '',
        subscribe: noop,
        unsubscribe: noop,
        principal: caller.principal,
      };

  return getTracer().startActiveSpan('proxy.pubsub.publish', async (span) => {
    try {
      span.setAttribute('pubsub.topic', topic);
      span.setAttribute('connection.id', id);

      // Authorize
      const principal = entry?.principal ?? caller.principal;
      const { decision } = await decide(route, {
        action: 'publish',
        topic,
        connection: info,
        principal,
        transport: entry?.type ?? 'sse',
        origin: caller.origin,
        message: parsed,
      });
      if (!decision.allowed) {
        debug('[pubsub] publish %s id=%s topic=%s', decision.reason ?? 'denied', id, topic);
        span.setAttribute('pubsub.authorized', false);
        span.end();
        return refusal(topic, _ref, decision);
      }

      // Fan out to matching subscribers, excluding the sender — unless it
      // asked for its own copy (`echo: true`): a connection several tabs share
      // (the SharedWorker) delivers it to the publishing tab's siblings, and
      // the publishing tab drops its own by `_ref`. Stripped from what
      // subscribers receive. (⇄ Rust `ControlPlane::deliver`.)
      const echo = parsed.echo === true;
      const subscribers = findSubscribers(topic).filter(
        (s) => echo || s.connectionId !== id,
      );
      // A client cannot choose a message's replay id (see replay.ts).
      const { echo: _echo, id: _id, ...published } = parsed;

      // ⚠ The sender is the VERIFIED principal, never what the client wrote.
      // A subscriber reading `sender` to decide whose change this was must be
      // reading something the proxy vouched for; a client-supplied value is a
      // claim. Without a principal the field is left as sent — an unauthenticated
      // route has nobody to vouch — and a backend's own publishes name
      // themselves.
      // Recorded and delivered without the publisher's `_ref` (`contentMessage`):
      // only its own echo carries it, for the publishing tab to know its own.
      // Its message id (`mid`) is kept only when it names this connection
      // (`stampMid`): nobody publishes under another connection's ids.
      const message = recordForReplay(topic, stampMid(stampPublish(published, topic, principal?.id), id));
      const messageStr = JSON.stringify(message);
      const echoStr = echo ? JSON.stringify(echoCopy(message, _ref)) : messageStr;

      for (const subscriber of subscribers) {
        pushLive(subscriber, topic, message.id, subscriber.connectionId === id ? echoStr : messageStr);
      }

      getInstruments().pubsubActions.add(1, { action: 'publish' });
      getInstruments().pubsubFanout.add(subscribers.length);
      getInstruments().pubsubFanoutRecipients.record(subscribers.length);
      span.setAttribute('pubsub.recipients', subscribers.length);
      debug('[pubsub] publish id=%s topic=%s recipients=%d', id, topic, subscribers.length);

      // Notify server hook (fire-and-forget)
      if (serverHooks.onClientPublish) {
        const pubsubMsg = PubSubMessage.from(parsed);
        Promise.resolve(serverHooks.onClientPublish(pubsubMsg, info)).catch((err) => {
          logError(`${logPrefix()}: onClientPublish error:`, err);
        });
      }

      // Forward to external pub-sub system (fire-and-forget)
      if (serverHooks.onPublish) {
        Promise.resolve(serverHooks.onPublish(topic, message)).catch((err) => {
          logError(`${logPrefix()}: onPublish error:`, err);
        });
      }

      // Dispatch to server-side topic handlers (fire-and-forget)
      dispatchToTopicHandlers(topic, message).catch((err) => {
        logError(`${logPrefix()}: topic handler error:`, err);
      });

      span.end();
      // The replay id, when replay recorded one: a leader can name its own
      // last publish as its state's `covers` (docs/LEADERSHIP.md).
      const recorded = typeof message.id === 'string' ? { id: message.id } : {};
      return { topic, action: 'published', _ref, data: { recipients: subscribers.length, ...recorded } };
    } catch (err) {
      span.setStatus({ code: SpanStatusCode.ERROR, message: err instanceof Error ? err.message : 'Unknown error' });
      span.end();
      throw err;
    }
  });
}

// ── Helpers ──────────────────────────────────────────────────────────

/**
 * Assemble the context an `onTopicAuth` implementation rules on.
 * The principal comes from the CONNECTION, not the request: subscribe and
 * unsubscribe act on a connection established earlier, and it is that
 * connection's verified identity that matters.
 */
function topicAuthContext(
  action: 'subscribe' | 'unsubscribe',
  topic: string,
  entry: ConnectionEntry,
  info: ConnectionInfo,
  caller: PubSubCaller,
): TopicAuthContext {
  return {
    action,
    topic,
    connection: info,
    principal: entry.principal,
    transport: entry.type,
    origin: caller.origin,
  };
}

/**
 * The host, as a messaging module reaches it for a frame or join of `topic` on
 * connection `id`: the connection (looked up when asked for), the route, and
 * the route's publish decision for the connection.
 */
function messagingHandle(route: ResolvedRoute, id: string, topic: string, caller: PubSubCaller, known?: ConnectionEntry): MessagingHandle {
  return {
    route,
    get entry(): ConnectionEntry {
      return known ?? getConnection(id)!;
    },
    decidePublish: async (message) => {
      const entry = known ?? getConnection(id)!;
      const { decision } = await decide(route, {
        action: 'publish',
        topic,
        connection: buildConnectionInfo(entry),
        principal: entry.principal,
        transport: entry.type,
        origin: caller.origin,
        ...(message !== undefined ? { message } : {}),
      });
      return decision;
    },
  };
}

function buildConnectionInfo(entry: ConnectionEntry): ConnectionInfo {
  let headers: HttpHeaders | undefined;
  if (connectionHeaderAllowlist.length > 0) {
    headers = {};
    for (const name of connectionHeaderAllowlist) {
      const value = entry.requestContext.headers[name];
      if (value !== undefined) headers[name] = value;
    }
  }
  return {
    connectionId: entry.connectionId,
    callbackUrl: entry.callbackUrl,
    subscribe: (pattern) => addSubscription(entry.connectionId, pattern),
    unsubscribe: (pattern) => removeSubscription(entry.connectionId, pattern),
    principal: entry.principal,
    ...(headers !== undefined ? { headers } : {}),
  };
}

/**
 * `{ action: 'auth', token }` — a live connection re-presents a credential.
 *
 * ⚠ The identity may not CHANGE. A token for a different subject is refused:
 * the connection's subscriptions were authorized for the first principal, and
 * letting a second one inherit them would be a privilege transfer nobody
 * decided. A connection whose credential EXPIRED has no principal and may
 * re-authenticate as anyone the token names — which, if the client is honest,
 * is the same person with a fresh token.
 */
async function handleReauthenticate(
  id: string,
  parsed: Record<string, unknown>,
  serverHooks: PubSubServerHooks,
): Promise<PubSubResponse> {
  const _ref = parsed._ref as string | undefined;
  const entry = getConnection(id);
  if (!entry) return { topic: '', action: 'error', _ref, data: 'Connection not found' };
  if (!serverHooks.reauthenticate) return { topic: '', action: 'error', _ref, data: 'Unsupported' };
  const token = parsed.token;
  if (typeof token !== 'string' || token.length === 0) return { topic: '', action: 'error', _ref, data: 'Forbidden' };

  const principal = await serverHooks.reauthenticate(token, entry);
  if (principal === null) {
    debug('[pubsub] re-authentication refused connectionId=%s', entry.connectionId);
    return { topic: '', action: 'error', _ref, data: 'Forbidden' };
  }
  if (!reauthAllowed(entry.principal?.id, principal.id)) {
    debug('[pubsub] re-authentication as a DIFFERENT principal refused connectionId=%s', entry.connectionId);
    return { topic: '', action: 'error', _ref, data: 'Forbidden' };
  }
  entry.principal = principal;
  armPrincipalExpiry(entry);
  debug('[pubsub] re-authenticated connectionId=%s', entry.connectionId);
  return {
    topic: '', action: 'authenticated', _ref,
    data: { id: principal.id, ...(entry.principalExpiresAt !== undefined ? { expiresAt: entry.principalExpiresAt } : {}) },
  };
}
