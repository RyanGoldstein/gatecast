/**
 * A topic's peer mesh on the shared connection (docs/SHARED-CONNECTION.md,
 * "The peer mesh"): `client.mesh(topic)` in a tab, with `PeerMesh`'s API.
 *
 * The gateway sees one connection, so the browser is ONE member of the mesh.
 * WebRTC is not available in a SharedWorker, so the member runs in a page:
 * the first tab that joined the topic's mesh (the hub keeps them in order)
 * runs a real `PeerMesh`, its signals crossing the hub's socket. The other
 * tabs' `SharedMesh` is a view of it: they are told its state, members and
 * messages, and what they send goes through it. When that tab leaves or
 * closes, the hub says `bye` for it (the gateway tells the peers, which drop
 * its channels) and the next tab runs a new one: the peers meet it afresh.
 *
 * Direct copies of publishes it receives go, through the hub, to every tab
 * subscribed to the topic (`via: 'direct'`), where each is delivered once by
 * its `mid`; `publish(…, { direct: true })` from any tab goes out over its
 * channels.
 */
import { PeerMesh, type MeshMessage, type MeshOptions, type MeshPeer, type MeshPeerRoute } from '../peer-mesh';
import { fromWireError, toWireError, type MeshEvent, type MeshView } from './protocol';

type PeerEvent = MeshPeer & { state: 'joined' | 'direct' | 'relayed' | 'left' };
type Listener<T> = (value: T) => void;

/** What a tab's mesh needs of its client: a call on the hub. */
export interface SharedMeshHost {
  call(method: 'meshJoin' | 'meshLeave' | 'meshSend' | 'meshMeasure' | 'meshSignal' | 'meshView' | 'meshDeliver' | 'meshEvent' | 'meshFailed', args: unknown[]): Promise<unknown>;
  /** The shared connection's id, for the view. */
  readonly connectionId: string | null;
}

const IDLE: MeshView = { state: 'idle', writer: false, connectionId: null, peers: [] };

/**
 * `client.mesh(topic)` on the shared connection. Its options (`direct`,
 * `iceServers`, `RTCPeerConnection`) are this tab's: they apply while this
 * tab runs the browser's member.
 */
export class SharedMesh {
  readonly topic: string;
  /** The `PeerMesh` this tab runs for the browser; undefined in the other tabs. */
  private _mesh: PeerMesh | undefined;
  private _view: MeshView = IDLE;
  /** `join()` was called, and not `leave()`: the tab takes the mesh over when its turn comes. */
  private _wanted = false;
  private _closed = false;
  /** A `meshJoin` call is out: a new hub answers it (`rejoin` leaves it be). */
  private _joining = false;
  private _waiters: { resolve: () => void; reject: (err: Error) => void }[] = [];
  private _measures: (() => void)[] = [];
  private readonly _listeners = { message: [] as Listener<MeshMessage>[], peer: [] as Listener<PeerEvent>[], peers: [] as Listener<MeshPeerRoute[]>[] };

  constructor(topic: string, private readonly _host: SharedMeshHost, private readonly _options: MeshOptions = {}) {
    this.topic = topic;
  }

  /** The browser's member: `'joined'` once the tab that runs it joined. */
  get state(): MeshView['state'] {
    if (this._closed) return 'closed';
    return this._mesh ? this._mesh.state : this._view.state;
  }

  /** Whether the browser's member may send (the gateway's publish decision at its join). */
  get writer(): boolean {
    return this._mesh ? this._mesh.writer : this._view.writer;
  }

  /** This tab runs the browser's member. */
  get runsMesh(): boolean {
    return this._mesh !== undefined;
  }

  /**
   * Join the topic's mesh, as the browser's member: the first tab to join
   * runs it, the others share it. Resolves once it is joined.
   */
  async join(): Promise<void> {
    if (this._closed) throw new Error('mesh is closed');
    this._wanted = true;
    let answer: { host?: boolean; view?: MeshView };
    this._joining = true;
    try {
      answer = await this._host.call('meshJoin', [this.topic]) as typeof answer;
    } finally {
      this._joining = false;
    }
    if (this._closed) throw new Error('mesh is closed');
    if (answer.view) this._view = answer.view;
    if (answer.host) { await this._run(); return; }
    if (this._view.state === 'joined') return;
    await new Promise<void>((resolve, reject) => this._waiters.push({ resolve, reject }));
  }

  /** Leave: when this tab runs the browser's member, the next tab takes it over (the gateway tells the peers). */
  async leave(): Promise<void> {
    if (this._closed) return;
    this._wanted = false;
    this._closed = true;
    this._stopRunning();
    this._settle(new Error('mesh is closed'));
    await this._host.call('meshLeave', [this.topic]).catch(() => { /* the hub is gone */ });
  }

  /** Send to every member (through the tab that runs the browser's member). Throws as `PeerMesh.send` does. */
  send(data: unknown): void {
    if (this._mesh) { this._mesh.send(data); return; }
    if (this.state !== 'joined') throw new Error(`mesh is ${this.state}`);
    if (!this.writer) throw new Error('read-only mesh member: not allowed to send');
    void this._host.call('meshSend', [this.topic, data]).catch(() => { /* the mesh is being handed over */ });
  }

  /** A publish's direct copy: the client's `publish(…, { direct: true })` sends it through the hub, not this. */
  publish(message: Record<string, unknown>): string[] {
    return this._mesh ? this._mesh.publish(message) : [];
  }

  /** Members currently known, and whether each is reached directly. */
  members(): MeshPeer[] {
    if (this._mesh) return this._mesh.members();
    return this._view.peers.map(({ key, connectionId, sender, writer, direct }) => ({ key, connectionId, sender, writer, direct }));
  }

  /** Each member's route and last round trip (`PeerMesh.peers`). */
  get peers(): MeshPeerRoute[] {
    return this._mesh ? this._mesh.peers : this._view.peers.map((p) => ({ ...p }));
  }

  /** Ping every member with an open channel (in the tab that runs the member); resolves with `peers`. */
  async measure(timeoutMs = 2000): Promise<MeshPeerRoute[]> {
    if (this._mesh) {
      const peers = await this._mesh.measure(timeoutMs);
      this._pushView();
      return peers;
    }
    if (this.state !== 'joined') return this.peers;
    await new Promise<void>((resolve) => {
      const timer = setTimeout(done, timeoutMs + 500);
      const measures = this._measures;
      function done(): void { clearTimeout(timer); const i = measures.indexOf(done); if (i >= 0) measures.splice(i, 1); resolve(); }
      measures.push(done);
      this._host.call('meshMeasure', [this.topic, timeoutMs]).catch(done);
    });
    return this.peers;
  }

  on(event: 'message', listener: Listener<MeshMessage>): () => void;
  on(event: 'peer', listener: Listener<PeerEvent>): () => void;
  on(event: 'peers', listener: Listener<MeshPeerRoute[]>): () => void;
  on(event: 'message' | 'peer' | 'peers', listener: Listener<never>): () => void {
    const list = this._listeners[event] as Listener<never>[];
    list.push(listener);
    return () => { const i = list.indexOf(listener); if (i >= 0) list.splice(i, 1); };
  }

  // ── From the hub ──────────────────────────────────────────────────────

  /** A `MeshEvent` for this tab. @internal */
  handleEvent(e: MeshEvent): void {
    switch (e.kind) {
      case 'host':
        // The tab that ran it left: this one runs it now, if it still wants it.
        if (this._wanted && !this._closed && !this._mesh) void this._run().catch(() => { /* reported by _run */ });
        return;
      case 'signal': this._mesh?.handleSignal(e.signal as Parameters<PeerMesh['handleSignal']>[0]); return;
      case 'publish': this._mesh?.publish(e.message); return;
      case 'send':
        try { this._mesh?.send(e.data); } catch { /* read-only or not joined: nothing to send */ }
        return;
      case 'measure':
        if (this._mesh) void this._mesh.measure(e.timeoutMs).then(() => this._pushView());
        return;
      case 'disconnect':
        if (this._mesh) { this._mesh.handleDisconnect(); this._pushView(); }
        return;
      case 'rejoin': {
        const mesh = this._mesh;
        if (mesh) void mesh.join().then(() => this._pushView(), (err) => this._joinFailed(mesh, err));
        return;
      }
      case 'view': {
        this._view = e.view;
        if (e.view.state === 'joined') this._settle();
        for (const done of this._measures.splice(0)) done();
        this._emit('peers', this.peers);
        return;
      }
      case 'message': this._emit('message', e.message); return;
      case 'peer': this._emit('peer', e.peer); return;
      case 'closed':
        this._closed = true;
        this._stopRunning();
        this._view = { ...IDLE, state: 'closed' };
        this._settle(e.error ? fromWireError(e.error) : new Error('mesh is closed'));
        return;
    }
  }

  /** A new hub (a leader handover): the old connection's member is gone; join again if wanted. @internal */
  rejoin(): void {
    this._stopRunning();
    this._view = IDLE;
    // A join still out is answered by the new hub (the client sends it again).
    if (this._wanted && !this._closed && !this._joining) void this.join().catch(() => { /* reported by _run */ });
  }

  /** This tab's client is closing: stop what it runs (the hub hands it over when the tab's `bye` arrives). @internal */
  stop(): void {
    this._closed = true;
    this._stopRunning();
    this._settle(new Error('mesh is closed'));
  }

  // ── Running the browser's member ──────────────────────────────────────

  private async _run(): Promise<void> {
    const topic = this.topic;
    const mesh = new PeerMesh(topic, {
      signal: (t, body) => this._host.call('meshSignal', [t, body]),
      // Checked by the mesh (a writer's own mid, this topic); every tab subscribed gets it through the hub.
      deliver: (message) => { void this._host.call('meshDeliver', [topic, message]).catch(() => { /* handed over */ }); },
    }, this._options);
    this._mesh = mesh;
    mesh.on('message', (m) => {
      this._emit('message', m);
      void this._host.call('meshEvent', [topic, 'message', m]).catch(() => { /* handed over */ });
    });
    mesh.on('peer', (p) => {
      this._emit('peer', p);
      void this._host.call('meshEvent', [topic, 'peer', p]).catch(() => { /* handed over */ });
    });
    mesh.on('peers', (peers) => { this._emit('peers', peers); this._pushView(); });
    this._pushView();
    try {
      await mesh.join();
    } catch (err) {
      this._joinFailed(mesh, err);
      throw err;
    }
    if (this._mesh !== mesh) return;
    this._pushView();
    this._settle();
  }

  /**
   * The member's `hello` failed. The connection was down (or went down):
   * the member waits, disconnected, and joins again when the hub's client
   * has the topic again (`rejoin`). Refused: the mesh is closed in every tab.
   * Nothing, when this tab no longer runs `mesh` (a new hub, a handover).
   */
  private _joinFailed(mesh: PeerMesh, err: unknown): void {
    if (this._mesh !== mesh) return;
    const code = (err as { code?: unknown } | null)?.code;
    if (code === 'not_connected' || code === 'timeout') {
      mesh.handleDisconnect();
      this._pushView();
      this._settle(err instanceof Error ? err : new Error(String(err)));
      return;
    }
    this._failed(err);
  }

  private _failed(err: unknown): void {
    this._stopRunning();
    this._settle(err instanceof Error ? err : new Error(String(err)));
    void this._host.call('meshFailed', [this.topic, toWireError(err)]).catch(() => { /* the hub is gone */ });
  }

  private _stopRunning(): void {
    const mesh = this._mesh;
    this._mesh = undefined;
    // Closed here, without a bye of its own: the hub says it for the browser's member.
    mesh?.close();
  }

  private _pushView(): void {
    const mesh = this._mesh;
    if (!mesh) return;
    const view: MeshView = { state: mesh.state, writer: mesh.writer, connectionId: this._host.connectionId, peers: mesh.peers };
    void this._host.call('meshView', [this.topic, view]).catch(() => { /* handed over */ });
  }

  private _settle(err?: Error): void {
    for (const w of this._waiters.splice(0)) { if (err) w.reject(err); else w.resolve(); }
  }

  private _emit(event: 'message' | 'peer' | 'peers', value: unknown): void {
    for (const listener of [...this._listeners[event]] as Listener<unknown>[]) {
      try { listener(value); } catch (err) { console.error('[PeerMesh] listener', err); }
    }
  }
}
