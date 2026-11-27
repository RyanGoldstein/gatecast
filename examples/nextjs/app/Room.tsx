'use client';

import { useState } from 'react';
import { MessageClient } from 'gatecast/client';
import { MessageClientProvider, useMessageClient, usePublish, useTopic } from 'gatecast/react';
import { announce } from './actions';

type Line = { from: string; text: string };

function Messages() {
  const { isConnected } = useMessageClient();
  const [lines, setLines] = useState<Line[]>([]);
  const [text, setText] = useState('');
  const { isSubscribed } = useTopic('room', (message) => setLines((prior) => [...prior, message.data as Line]));
  const publish = usePublish();

  return (
    <section>
      <p data-testid="status">{isConnected ? (isSubscribed ? 'connected, subscribed to room' : 'connected') : 'connecting…'}</p>
      <form
        onSubmit={(event) => {
          event.preventDefault();
          // A publisher never receives its own message (on any connection), so
          // show it here.
          void publish('room', { from: 'browser', text }).then(() => setLines((prior) => [...prior, { from: 'me', text }]));
          setText('');
        }}
      >
        <input value={text} onChange={(event) => setText(event.target.value)} placeholder="Say something" aria-label="message" />
        <button type="submit" disabled={!isSubscribed}>Publish from the browser</button>{' '}
        <button type="button" disabled={!isSubscribed} onClick={() => void announce(`server time ${new Date().toISOString()}`)}>
          Publish from the server
        </button>
      </form>
      <ul data-testid="messages">
        {lines.map((line, i) => <li key={i}><b>{line.from}:</b> {line.text}</li>)}
      </ul>
    </section>
  );
}

/** Bundled client, same origin, the attached gateway's connection path. */
export function Room() {
  return (
    <MessageClientProvider baseUrl="" client={MessageClient} path="/_gatecast">
      <Messages />
    </MessageClientProvider>
  );
}
