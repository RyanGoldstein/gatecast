/**
 * The served script's view of the gateway that served it (`global.ts`).
 */

/**
 * The gateway that served this script — so a page needs no `baseUrl` for the
 * gateway it loaded the client from. The script's URL up to `<prefix>/client`:
 * its origin, plus any path in front (a gateway reached through an ingress
 * path). Without a script URL, the page's own origin. Only a baseUrl never
 * given is defaulted: an explicit `''` still means "not known yet", for a page
 * that sets it later.
 */
export function servedBase(scriptSrc: string | undefined, pageHref: string | undefined, prefix: string): string | undefined {
  try {
    if (scriptSrc) {
      const url = new URL(scriptSrc, pageHref);
      const at = url.pathname.lastIndexOf(`${prefix}/client`);
      const before = at >= 0 ? url.pathname.slice(0, at) : '';
      return url.origin + before.replace(/\/+$/, '');
    }
    if (pageHref) {
      const page = new URL(pageHref);
      return /^https?:$/.test(page.protocol) ? page.origin : undefined;
    }
  } catch {
    // An unparseable URL: no default.
  }
  return undefined;
}
