/**
 * Replay across instances without Redis (docs/REPLAY.md): a resume this
 * instance cannot answer asks the others (`replay.request` on the cluster),
 * and an instance whose memory holds the client's last id — whole since it was
 * recorded — answers, POSTing the frames to the asker's own cluster callback
 * URL. No answer within `REPLAY_REQUEST_WAIT_MS` is a gap.
 *
 * Any transport that is not directed carries it: the request is a cluster
 * message, the answer plain HTTP. With Redis, nothing here runs — Redis is
 * whole already. ⇄ Rust `ControlPlane::replay_since` /
 * `answer_replay_request` and `Replay::ask_others` / `accept_answer`.
 */
import { newRefId } from './by-reference.js';
import type { Cluster } from './cluster.js';
import type { ClusterMessage } from './cluster-route.js';
import { debug } from './debug.js';
import { replyUrlAllowed } from './leadership-rules.js';
import {
  REPLAY_ANSWER_MAX_BYTES, REPLAY_ANSWER_TYPE, REPLAY_REQUEST_HEADER, REPLAY_REQUEST_WAIT_MS,
  ReplayAskBook, decodeReplayRequest, replayAnswerBody, replayRequestMessage,
} from './peer-rules.js';
import { replayMemorySince } from './replay.js';
import { getInstruments } from './telemetry.js';

export class ReplayRemote {
  private readonly book = new ReplayAskBook();
  private readonly waiters = new Map<string, { resolve: (frames: string[] | undefined) => void; timer: NodeJS.Timeout }>();
  private readonly off: () => void;

  constructor(private readonly cluster: Cluster, private readonly directed: () => boolean) {
    this.off = cluster.onMessage((message) => {
      if (message.op === 'replay.request') this.answerRequest(message);
    });
  }

  /**
   * Ask the others for what followed `since` on `topic`. Undefined — a gap —
   * when nobody can be asked (the cluster off, no reply URL, no other
   * instance known) or none answers in time.
   */
  async ask(topic: string, since: string): Promise<string[] | undefined> {
    const { cluster } = this;
    const replyUrl = cluster.replyUrl;
    if (!cluster.active || !replyUrl || cluster.registry.others(Date.now()).length === 0) return undefined;
    const id = newRefId();
    this.book.ask(id, topic, since, Date.now());
    getInstruments().replayRemoteRequests.add(1);
    debug('[replay] topic=%s replay.request %s', topic, id);
    const answered = new Promise<string[] | undefined>((resolve) => {
      const timer = setTimeout(() => {
        this.waiters.delete(id);
        this.book.timeout(id);
        debug('[replay] topic=%s replay.request %s: no answer', topic, id);
        getInstruments().replayRemoteGaps.add(1);
        resolve(undefined);
      }, REPLAY_REQUEST_WAIT_MS);
      timer.unref?.();
      this.waiters.set(id, { resolve, timer });
    });
    await cluster.send(replayRequestMessage(cluster.tag, topic, since, id, replyUrl) as ClusterMessage);
    return answered;
  }

  /** Whether `requestId` is one of this instance's, still waited on. */
  waiting(requestId: string): boolean {
    return this.book.waiting(requestId, Date.now());
  }

  /** An answer to this instance's `replay.request`: accepted once, in time. False: unknown, already answered or too late. */
  accept(requestId: string, frames: string[]): boolean {
    const asked = this.book.answer(requestId, Date.now());
    const waiter = this.waiters.get(requestId);
    this.waiters.delete(requestId);
    if (!asked || !waiter) return false;
    clearTimeout(waiter.timer);
    getInstruments().replayRemoteAnswers.add(1, { direction: 'received' });
    debug('[replay] replay.request %s: %d frames', requestId, frames.length);
    waiter.resolve(frames);
    return true;
  }

  /**
   * Another instance asks what followed `since` on a topic: answered only by
   * an instance whose memory holds it whole, to the asker's own address,
   * never through a directed transport.
   */
  private answerRequest(message: ClusterMessage): void {
    if (this.directed()) return;
    const request = decodeReplayRequest(message);
    if (!request) return;
    if (!replyUrlAllowed(request.replyUrl, this.cluster.registry.baseOf(message.from, Date.now()))) {
      debug('[replay] replay.request from %s: reply URL not under its base, ignored', message.from);
      return;
    }
    const frames = replayMemorySince(request.subject, request.since);
    if (!frames) return;
    const body = replayAnswerBody(frames, REPLAY_ANSWER_MAX_BYTES);
    if (body === undefined) {
      debug('[replay] replay.request %s: answer too large, not sent', request.requestId);
      return;
    }
    void fetch(request.replyUrl, {
      method: 'POST',
      headers: { 'content-type': REPLAY_ANSWER_TYPE, [REPLAY_REQUEST_HEADER]: request.requestId },
      body,
      signal: AbortSignal.timeout(REPLAY_REQUEST_WAIT_MS),
    }).then(async (answer) => {
      await answer.arrayBuffer().catch(() => undefined);
      if (answer.status === 200) getInstruments().replayRemoteAnswers.add(1, { direction: 'sent' });
      debug('[replay] topic=%s answered replay.request %s: %d', request.subject, request.requestId, answer.status);
    }, (err: Error) => debug('[replay] replay.request %s: answer failed: %s', request.requestId, err.message));
  }

  /** Stop answering, and end every wait as a gap. */
  stop(): void {
    this.off();
    for (const [id, waiter] of this.waiters) {
      clearTimeout(waiter.timer);
      this.book.timeout(id);
      waiter.resolve(undefined);
    }
    this.waiters.clear();
  }
}

// ── The process's ───────────────────────────────────────────────────────

let current: ReplayRemote | undefined;

/** Install (or clear) the process's replay across instances. */
export function setReplayRemoteInstance(remote: ReplayRemote | undefined): void {
  current = remote;
}

/** The process's replay across instances, when the cluster runs. */
export function getReplayRemote(): ReplayRemote | undefined {
  return current;
}
