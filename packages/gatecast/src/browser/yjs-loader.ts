/**
 * The embedded Yjs (docs/LEADERSHIP.md, "Collaborative editing"):
 * `client.collab(topic)` with no adapter loads Yjs on demand and makes a
 * `Y.Doc`. Nothing of Yjs is in the client itself:
 * - the script a gateway serves loads `<prefix>/yjs.js` (a separate asset,
 *   built with the package) with a `<script>` element the first time;
 * - `gatecast/client` imports `gatecast/yjs`, which the app's bundler
 *   resolves to the `yjs` dependency and splits out.
 * An app that imports Yjs itself passes `yjsAdapter(Y, doc)` instead, so the
 * page has one copy.
 */
import type * as YjsTypes from 'yjs';

/** The Yjs module, as `import * as Y from 'yjs'` gives it. */
export type YjsNamespace = typeof YjsTypes;
/** A Yjs document (`Y.Doc`). */
export type YjsDoc = YjsTypes.Doc;

type Loader = () => Promise<YjsNamespace>;

let loader: Loader | undefined;
let loading: Promise<YjsNamespace> | undefined;

/**
 * Set how `loadYjs()` gets Yjs: `gatecast/client` sets `() =>
 * import('gatecast/yjs')`, the served script a loader of its `yjs.js`. An app
 * may set its own (its own copy: `() => import('yjs')`). Forgets a module
 * already loaded.
 */
export function setYjsLoader(next: Loader | undefined): void {
  loader = next;
  loading = undefined;
}

/** Yjs, loaded once (the first call loads it; later calls share it). Rejects when there is no loader, or it fails (a later call tries again). */
export function loadYjs(): Promise<YjsNamespace> {
  if (loading) return loading;
  if (!loader) return Promise.reject(new Error('collab(): no Yjs to load — pass an adapter (yjsAdapter(Y, doc)), or use gatecast/client or the served client.js'));
  const attempt = loader().then((Y) => {
    if (!Y || typeof (Y as { Doc?: unknown }).Doc !== 'function') throw new Error('collab(): the Yjs loader did not give the Yjs module');
    return Y;
  });
  loading = attempt;
  attempt.catch(() => { if (loading === attempt) loading = undefined; });
  return attempt;
}

/** The global the served `yjs.js` sets. */
const GLOBAL = '__gatecastYjs';

/**
 * A loader of a served `yjs.js` at `url`: a `<script>` element (no CORS
 * needed, as for `client.js` itself), in a worker `importScripts`. A page
 * that already has it (another client loaded it) is not asked again.
 */
export function scriptYjsLoader(url: string): Loader {
  return () => {
    const g = globalThis as unknown as Record<string, YjsNamespace | undefined>;
    const present = g[GLOBAL];
    if (present) return Promise.resolve(present);
    if (typeof document === 'undefined') {
      const importScripts = (globalThis as { importScripts?: (u: string) => void }).importScripts;
      if (!importScripts) return Promise.reject(new Error(`collab(): cannot load ${url} here`));
      importScripts(url);
      const loaded = g[GLOBAL];
      return loaded ? Promise.resolve(loaded) : Promise.reject(new Error(`collab(): ${url} did not define Yjs`));
    }
    return new Promise<YjsNamespace>((resolve, reject) => {
      const script = document.createElement('script');
      script.src = url;
      script.async = true;
      script.onload = () => {
        const loaded = g[GLOBAL];
        if (loaded) resolve(loaded); else reject(new Error(`collab(): ${url} did not define Yjs`));
      };
      script.onerror = () => reject(new Error(`collab(): could not load ${url}`));
      (document.head ?? document.documentElement).appendChild(script);
    });
  };
}
