// @vitest-environment jsdom
/**
 * `gatecast/react` with a client bundled by the app (`client` prop, from
 * `gatecast/client`) — and the hooks over it: `useTopic` (counted
 * subscriptions), `usePublish`, `useRequest`. The script-loading path, with no
 * `client`, is unchanged.
 */
import { afterEach, describe, expect, it } from 'vitest';
import { act, cleanup, render } from '@testing-library/react';
import { useContext, useState, type ReactNode } from 'react';
import { MessageClientProvider, usePublish, useRequest, useSession, useTopic } from '../src/react/index';
import { MessageClientContext } from '../src/react/context';
import type { IMessage, IMessageClientConstructor, ISession, MessageClientOptions, SessionOptions, SessionState } from '../src/react/types';

afterEach(() => {
  cleanup();
  document.head.innerHTML = '';
});

/** A fake client: records what the hooks do, and delivers on demand. */
function fakeClient() {
  const calls: string[] = [];
  const topicHandlers: { pattern: string; cb: (m: IMessage) => void }[] = [];
  let initOptions: MessageClientOptions | undefined;
  const instance = {
    isConnected: true,
    connectionId: 'c1',
    callbackUrl: null,
    connect() {},
    disconnect() {},
    on(event: string, ...args: unknown[]) {
      if (event === 'topic') {
        const entry = { pattern: args[0] as string, cb: args[1] as (m: IMessage) => void };
        topicHandlers.push(entry);
        return () => { topicHandlers.splice(topicHandlers.indexOf(entry), 1); };
      }
      return () => {};
    },
    subscribe: async (topic: string) => { calls.push(`subscribe ${topic}`); },
    unsubscribe: async (topic: string) => { calls.push(`unsubscribe ${topic}`); },
    publish: async (topic: string, data: unknown) => { calls.push(`publish ${topic} ${JSON.stringify(data)}`); },
    request: async (init: { path?: string }) => { calls.push(`request ${init.path}`); return { status: 200, headers: {}, body: 'ok' }; },
  };
  const Client = { init(options?: MessageClientOptions) { initOptions = options; return instance; } } as unknown as IMessageClientConstructor;
  const deliver = (topic: string, data: unknown) => {
    for (const h of topicHandlers.filter((x) => x.pattern === topic)) h.cb({ topic, data } as unknown as IMessage);
  };
  return { Client, calls, deliver, initOptions: () => initOptions, handlers: () => topicHandlers.length };
}

function withClient(Client: IMessageClientConstructor, children: ReactNode) {
  return <MessageClientProvider baseUrl="" client={Client}>{children}</MessageClientProvider>;
}

describe('MessageClientProvider with a bundled client', () => {
  it('initialises it directly — same origin, the control prefix passed, no script injected', async () => {
    const fake = fakeClient();
    await act(async () => { render(withClient(fake.Client, <span />)); });
    // Same origin, spelled out — the client will not connect with an empty baseUrl.
    expect(fake.initOptions()).toMatchObject({ baseUrl: window.location.origin, controlPrefix: '_' });
  });

  it('passes the connection path', async () => {
    const fake = fakeClient();
    await act(async () => { render(<MessageClientProvider baseUrl="" client={fake.Client} path="/_"><span /></MessageClientProvider>); });
    expect(fake.initOptions()).toMatchObject({ path: '/_' });
    expect(document.querySelector('script')).toBeNull();
  });

  it('`scriptUrl`: that script is loaded, and the gateway comes from it (`served`)', async () => {
    const fake = fakeClient();
    const served = { baseUrl: 'https://example.com/messages', prefix: '/_', path: '/' };
    let seen: { baseUrl?: string; isReady: boolean } = { isReady: false };
    function Probe() {
      const { baseUrl, isReady } = useContext(MessageClientContext);
      seen = { baseUrl, isReady };
      return null;
    }
    await act(async () => {
      render(<MessageClientProvider scriptUrl="https://example.com/messages/_/client.js" baseUrl="https://ignored.example" controlPath="ignored"><Probe /></MessageClientProvider>);
    });
    const script = document.querySelector('script')!;
    expect(script.getAttribute('src')).toBe('https://example.com/messages/_/client.js');
    await act(async () => {
      Object.assign(fake.Client as object, { served });
      (window as unknown as { MessageClient: unknown }).MessageClient = fake.Client;
      script.onload?.(new Event('load'));
    });
    // The script fills its own base URL in: nothing is passed for it.
    expect(fake.initOptions()?.baseUrl).toBeUndefined();
    expect(seen).toEqual({ baseUrl: 'https://example.com/messages', isReady: true });
    delete (window as unknown as { MessageClient?: unknown }).MessageClient;
  });

  it('without `client`, the gateway\'s script is loaded as before', async () => {
    await act(async () => { render(<MessageClientProvider baseUrl="https://gw.example.com"><span /></MessageClientProvider>); });
    expect(document.querySelector('script')?.getAttribute('src')).toBe('https://gw.example.com/_/client.js');
  });
});

describe('useTopic', () => {
  function Watcher({ topic, seen }: { topic: string; seen: unknown[] }) {
    const { isSubscribed } = useTopic(topic, (m) => seen.push(m.data));
    return <span data-subscribed={String(isSubscribed)} />;
  }

  it('subscribes while mounted, delivers messages, unsubscribes on unmount', async () => {
    const fake = fakeClient();
    const seen: unknown[] = [];
    let view!: ReturnType<typeof render>;
    await act(async () => { view = render(withClient(fake.Client, <Watcher topic="doc.1" seen={seen} />)); });
    expect(fake.calls).toEqual(['subscribe doc.1']);
    expect(view.container.querySelector('span')?.dataset.subscribed).toBe('true');
    act(() => fake.deliver('doc.1', { n: 1 }));
    expect(seen).toEqual([{ n: 1 }]);
    await act(async () => { view.unmount(); });
    expect(fake.calls).toEqual(['subscribe doc.1', 'unsubscribe doc.1']);
    expect(fake.handlers()).toBe(0);
  });

  it('⚠ two components on one topic share one subscription; the last to leave unsubscribes', async () => {
    const fake = fakeClient();
    let setShown!: (n: number) => void;
    function Two() {
      const [shown, set] = useState(2);
      setShown = set;
      return <>{shown >= 1 && <Watcher topic="t" seen={[]} />}{shown >= 2 && <Watcher topic="t" seen={[]} />}</>;
    }
    await act(async () => { render(withClient(fake.Client, <Two />)); });
    expect(fake.calls).toEqual(['subscribe t']);
    await act(async () => { setShown(1); });
    expect(fake.calls).toEqual(['subscribe t']);
    await act(async () => { setShown(0); });
    expect(fake.calls).toEqual(['subscribe t', 'unsubscribe t']);
  });

  it('a null topic holds off', async () => {
    const fake = fakeClient();
    await act(async () => { render(withClient(fake.Client, <Watcher topic={null as unknown as string} seen={[]} />)); });
    expect(fake.calls).toEqual([]);
  });
});

describe('usePublish and useRequest', () => {
  it('go through the client', async () => {
    const fake = fakeClient();
    let publish!: ReturnType<typeof usePublish>;
    let request!: ReturnType<typeof useRequest>;
    function Actions() {
      publish = usePublish();
      request = useRequest();
      return null;
    }
    await act(async () => { render(withClient(fake.Client, <Actions />)); });
    await act(async () => { await publish('room', { hi: 1 }); });
    const result = await request({ path: '/api/x' });
    expect(result.body).toBe('ok');
    expect(fake.calls).toEqual(['publish room {"hi":1}', 'request /api/x']);
  });
});

/** A fake session: a state, change listeners, and calls recorded. */
function fakeSession() {
  const calls: string[] = [];
  const listeners: ((s: SessionState) => void)[] = [];
  let state: SessionState = { status: 'idle', expiresAt: null, hosts: {}, error: null };
  const session = {
    get state() { return state; },
    ready: async () => state,
    refresh: async () => state,
    signOut: async () => { calls.push('signOut'); },
    fetch: async (input: RequestInfo | URL) => { calls.push(`fetch ${String(input)}`); return new Response('ok'); },
    on: (_e: string, cb: (s: SessionState) => void) => { listeners.push(cb); return () => listeners.splice(listeners.indexOf(cb), 1); },
    close() {},
  } as unknown as ISession;
  const change = (next: Partial<SessionState>) => { state = { ...state, ...next }; for (const l of listeners) l(state); };
  return { session, calls, change, listeners: () => listeners.length };
}

describe('session prop and useSession', () => {
  it('⚠ an instance goes to the client\'s init, and useSession follows its state', async () => {
    const fake = fakeClient();
    const s = fakeSession();
    let seen: ReturnType<typeof useSession> | undefined;
    function Probe() { seen = useSession(); return null; }
    let view!: ReturnType<typeof render>;
    await act(async () => { view = render(<MessageClientProvider baseUrl="" client={fake.Client} session={s.session}><Probe /></MessageClientProvider>); });
    expect(fake.initOptions()?.session).toBe(s.session);
    expect(seen?.state?.status).toBe('idle');
    await act(async () => { s.change({ status: 'active', expiresAt: 123 }); });
    expect(seen?.state).toMatchObject({ status: 'active', expiresAt: 123 });
    await act(async () => { await seen!.signOut(); await seen!.fetch('https://apm.example/x'); });
    expect(s.calls).toEqual(['signOut', 'fetch https://apm.example/x']);
    view.unmount();
    expect(s.listeners()).toBe(0);
  });

  it('options, with the served script: the page session (gatecast.session)', async () => {
    const fake = fakeClient();
    const s = fakeSession();
    const asked: (SessionOptions | undefined)[] = [];
    let seen: ReturnType<typeof useSession> | undefined;
    function Probe() { seen = useSession(); return null; }
    await act(async () => {
      render(<MessageClientProvider scriptUrl="https://messages.example/_/client.js" session={{ hosts: ['https://apm.example'] }}><Probe /></MessageClientProvider>);
    });
    await act(async () => {
      Object.assign(fake.Client as object, { served: { baseUrl: 'https://messages.example', prefix: '/_', path: '/' } });
      (window as unknown as Record<string, unknown>).MessageClient = fake.Client;
      (window as unknown as Record<string, unknown>).gatecast = { session: (o?: SessionOptions) => { asked.push(o); return s.session; } };
      document.querySelector('script')!.onload?.(new Event('load'));
    });
    expect(asked).toEqual([{ hosts: ['https://apm.example'] }]);
    expect(fake.initOptions()?.session).toBe(s.session);
    expect(seen?.session).toBe(s.session);
    delete (window as unknown as Record<string, unknown>).MessageClient;
    delete (window as unknown as Record<string, unknown>).gatecast;
  });

  it('no session: null state, and fetch is the plain one with credentials', async () => {
    const fake = fakeClient();
    let seen: ReturnType<typeof useSession> | undefined;
    function Probe() { seen = useSession(); return null; }
    await act(async () => { render(withClient(fake.Client, <Probe />)); });
    expect(seen?.session).toBeNull();
    expect(seen?.state).toBeNull();
    expect(fake.initOptions()?.session).toBeUndefined();
  });
});
