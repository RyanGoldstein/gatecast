/**
 * The embedded Yjs a gateway serves at `<prefix>/yjs.js` (built with the
 * package from the `yjs` dependency, MIT; its license notice heads the built
 * file): the module as `globalThis.__gatecastYjs`, for the served client's
 * loader (`yjs-loader.ts`). Never part of `client.js`.
 */
import * as Y from 'yjs';

(globalThis as unknown as { __gatecastYjs?: typeof Y }).__gatecastYjs = Y;
