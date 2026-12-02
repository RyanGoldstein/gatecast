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
import { MessageClientProvider, usePublish, useRequest, useTopic } from '../src/react/index';
import { MessageClientContext } from '../src/react/context';
import type { IMessage, IMessageClientConstructor, MessageClientOptions } from '../src/react/types';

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
