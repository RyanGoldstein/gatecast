'use client';

import { useContext, useEffect, useState } from 'react';
import { MessageClientContext } from '../context';
import type { ISession, SessionState } from '../types';

export interface UseSessionResult {
  /** The provider's session; null until the client has loaded, or without a `session` prop. */
  session: ISession | null;
  /** Its current state, kept up to date. */
  state: SessionState | null;
  /** `session.signOut()`; a no-op without a session. */
  signOut: () => Promise<void>;
  /** `session.fetch`, or the plain `fetch` with credentials without a session. */
  fetch: (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>;
}

/**
 * The session token of the nearest `MessageClientProvider` (its `session`
 * prop): its state as it changes, sign-out, and a `fetch` for the hosts that
 * take it.
 */
export function useSession(): UseSessionResult {
  const { session } = useContext(MessageClientContext);
  const [state, setState] = useState<SessionState | null>(session ? session.state : null);

  useEffect(() => {
    if (!session) {
      setState(null);
      return;
    }
    setState(session.state);
    return session.on('change', setState);
  }, [session]);

  return {
    session: session ?? null,
    state,
    signOut: () => (session ? session.signOut() : Promise.resolve()),
    fetch: (input, init) => (session ? session.fetch(input, init) : fetch(input, { ...init, credentials: 'include' })),
  };
}
