/**
 * The example plugin, in TypeScript — the same behaviour as the Rust-authored
 * `crates/gatecast-components/tests/guest` (its `example_on_request`,
 * `on_response` and `authenticate`), so the two components, and this file
 * run as JavaScript under Node, answer `plugin-cases.json` identically.
 *
 * Compiled by the tests with `gatecast compile`; uses no Node APIs.
 */
import { definePlugin, next, reject, respond } from 'gatecast/plugin';

const first = (value: string | string[] | undefined): string | undefined => (Array.isArray(value) ? value[0] : value);

export default definePlugin({
  name: 'example',
  host: 'portable',

  authenticate(ctx) {
    switch (first(ctx.headers.authorization)) {
      case 'Bearer good': return { id: 'u1', claims: { role: 'admin' } };
      case 'Bearer bad': return null;
      case 'Bearer banned': return reject(403, 'banned token');
      default: return undefined;
    }
  },

  onRequest(ctx, request) {
    const deny = first(ctx.headers['x-deny']);
    if (deny !== undefined) return reject(403, deny);
    if (ctx.path.startsWith('/reply')) {
      const who = ctx.principal?.id ?? 'anonymous';
      return respond(200, `{"replied":true,"method":"${ctx.method}","who":"${who}"}`, {
        'content-type': 'application/json',
        'x-plugin': 'example',
      });
    }
    if (ctx.headers['x-upper'] !== undefined) request.setBody(request.bodyText().toUpperCase());
    const backend = first(ctx.headers['x-backend']);
    if (backend !== undefined) ctx.backend = backend;
    delete ctx.headers['x-remove-me'];
    ctx.headers['x-plugin'] = 'example';
    if (ctx.principal !== undefined) ctx.headers['x-plugin-user'] = ctx.principal.id;
    ctx.local = ctx.method;
    return next;
  },

  onResponse(ctx, request) {
    if (ctx.respondedBy !== 'forward' || ctx.response === undefined) return next;
    ctx.response.headers['x-plugin-response'] = ctx.local ?? '';
    if (ctx.headers['x-append'] !== undefined) {
      request.setResponseBody(new TextDecoder().decode(request.responseBody()) + '+plugin');
    }
    return next;
  },
});
