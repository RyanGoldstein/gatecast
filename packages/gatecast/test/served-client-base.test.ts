/**
 * The served script (`/_proxy/client.js` → `window.MessageClient`) connects to
 * the gateway that served it when the page gives no `baseUrl`; an explicit
 * `''` still means "not known yet".
 */
import { describe, expect, it } from 'vitest';
import { createContext, runInContext } from 'node:vm';
import { getClientJS } from '../src/browser-bundle.js';

type Client = { baseUrl: string };
type ClientClass = { new (options?: Record<string, unknown>): Client; init(...args: unknown[]): Client; destroy(): void };

function loadServed(scriptSrc: string | null, pageHref = 'https://app.example.com/page'): ClientClass {
  const page = new URL(pageHref);
  const context = createContext({
    document: { currentScript: scriptSrc ? { src: scriptSrc } : null },
    location: { href: page.href, origin: page.origin, protocol: page.protocol },
    URL,
    console,
    setTimeout,
    clearTimeout,
  });
  runInContext(getClientJS().toString(), context);
  return (context as unknown as { MessageClient: ClientClass }).MessageClient;
}

describe('the served client defaults baseUrl to where it was served from', () => {
  it('a gateway on another origin', () => {
    const MessageClient = loadServed('https://gw.example.com/_proxy/client.js');
    expect(new MessageClient({ path: '/_gatecast' }).baseUrl).toBe('https://gw.example.com');
    expect(new MessageClient().baseUrl).toBe('https://gw.example.com');
  });

  it('the page\'s own origin, for a same-origin gateway', () => {
    const MessageClient = loadServed('/_proxy/client.js');
    expect(new MessageClient().baseUrl).toBe('https://app.example.com');
  });

  it('init() too, with or without a path', () => {
    const MessageClient = loadServed('https://gw.example.com/_proxy/client.js');
    expect(MessageClient.init({}).baseUrl).toBe('https://gw.example.com');
    MessageClient.destroy();
    expect(MessageClient.init('/_gatecast').baseUrl).toBe('https://gw.example.com');
    MessageClient.destroy();
  });

  it('an explicit baseUrl wins, and an explicit empty one still waits', () => {
    const MessageClient = loadServed('https://gw.example.com/_proxy/client.js');
    expect(new MessageClient({ baseUrl: 'https://other.example.com/' }).baseUrl).toBe('https://other.example.com');
    expect(new MessageClient({ baseUrl: '' }).baseUrl).toBe('');
  });
});
