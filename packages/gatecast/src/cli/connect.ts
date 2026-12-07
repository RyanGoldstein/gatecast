/**
 * `gatecast connect`: a gatecast connection from a terminal or a script —
 * subscribe, publish, request — printing every frame it receives as one JSON
 * line (a binary frame printed as its JSON-socket twin). Credentials come from
 * environment variables only (`--token-env`, `--cookie-env`): a value on the
 * command line would show in `ps` and the shell's history.
 */
import { WebSocket } from 'ws';
import { createInterface } from 'node:readline';
import { decodeBinaryFrame, encodeBinaryFrame, GATECAST_BINARY, GATECAST_JSON } from '../browser/protocols.js';
import { all, checkFlags, has, one, parseArgs, UsageError } from './args.js';

export const CONNECT_USAGE = `gatecast connect <url> [--protocol json|binary] [--token-env <VAR>] [--cookie-env <VAR>]
                [--subscribe <topic>]... [--publish <topic> <json>]...
                [--request <METHOD> <path> [--body <json>] [--backend <name>]]
                [--stdin] [--wait <ms>] [--timeout <ms>]`;

const VALUE = new Set(['protocol', 'token-env', 'cookie-env', 'subscribe', 'publish', 'request', 'body', 'backend', 'wait', 'timeout']);

/** `http(s)://` becomes `ws(s)://`; a bare host is `wss://`. */
export function socketUrl(raw: string): string {
  const url = new URL(/^[a-z]+:\/\//i.test(raw) ? raw : `wss://${raw}`);
  if (url.protocol === 'http:') url.protocol = 'ws:';
  else if (url.protocol === 'https:') url.protocol = 'wss:';
  if (url.protocol !== 'ws:' && url.protocol !== 'wss:') throw new UsageError(`${raw}: not an http(s) or ws(s) URL`);
  return url.toString();
}

/**
 * A binary frame, printed as its JSON-socket twin: an RPC answer's payload as
 * `response.body`, a message's as `data` — JSON parsed, text as a string,
 * anything else as `dataBase64` / `response.bodyBase64`.
 */
function readable(header: Record<string, unknown>, payload: Uint8Array): Record<string, unknown> {
  const response = header.response as Record<string, unknown> | undefined;
  const type = String(response?.contentType ?? header.contentType ?? '').split(';')[0].trim().toLowerCase();
  const text = Buffer.from(payload).toString('utf8');
  let value: Record<string, unknown> = response ? { bodyBase64: Buffer.from(payload).toString('base64') } : { dataBase64: Buffer.from(payload).toString('base64') };
  if (type === 'application/json' || type.endsWith('+json')) {
    try { value = { [response ? 'body' : 'data']: JSON.parse(text) as unknown }; } catch { /* not JSON after all */ }
  } else if (type.startsWith('text/')) value = { [response ? 'body' : 'data']: text };
  return response ? { ...header, response: { ...response, ...value } } : { ...header, ...value };
}

function secretFrom(name: string | undefined, what: string): string | undefined {
  if (!name) return undefined;
  const value = process.env[name];
  if (!value) throw new UsageError(`--${what} ${name}: that variable is not set`);
  return value;
}

/**
 * Exit status: 0 done; 1 the connection failed, was refused or closed early,
 * or a request was answered with an error frame (the gateway's refusal).
 */
export async function connect(argv: readonly string[], out = process.stdout, err = process.stderr): Promise<number> {
  // `--publish` and `--request` take two values: re-read them from argv.
  const pairs: { publish: [string, string][]; request?: [string, string] } = { publish: [] };
  const rest: string[] = [];
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === '--publish' || argv[i] === '--request') {
      const [a, b] = [argv[i + 1], argv[i + 2]];
      if (a === undefined || b === undefined) throw new UsageError(`${argv[i]} needs two values`);
      if (argv[i] === '--publish') pairs.publish.push([a, b]);
      else pairs.request = [a, b];
      i += 2;
      continue;
    }
    rest.push(argv[i]);
  }
  const p = parseArgs(rest, VALUE);
  checkFlags(p, new Set([...VALUE, 'stdin']));
  const [target, extra] = p.positional;
  if (!target || extra) throw new UsageError('give one gateway URL');
  const protocol = one(p, 'protocol') ?? 'json';
  if (protocol !== 'json' && protocol !== 'binary') throw new UsageError('--protocol is json or binary');
  const typed = protocol === 'binary' ? GATECAST_BINARY : GATECAST_JSON;
  const token = secretFrom(one(p, 'token-env'), 'token-env');
  const cookie = secretFrom(one(p, 'cookie-env'), 'cookie-env');
  const parseJson = (text: string, what: string): unknown => {
    try { return JSON.parse(text) as unknown; } catch { throw new UsageError(`${what} is not JSON: ${text}`); }
  };
  const publishes = pairs.publish.map(([topic, data]) => ({ topic, data: parseJson(data, `--publish ${topic}`) }));
  const body = one(p, 'body') === undefined ? undefined : parseJson(one(p, 'body')!, '--body');
  const timeoutMs = Number(one(p, 'timeout') ?? 30_000);
  const waitMs = one(p, 'wait') === undefined ? undefined : Number(one(p, 'wait'));
  const subscribes = all(p, 'subscribe');
  const stdin = has(p, 'stdin');

  const url = socketUrl(target);
  const ws = new WebSocket(url, [typed, ...(token ? [`bearer.${token}`] : [])], { headers: cookie ? { cookie } : {} });
  const line = (value: unknown) => out.write(JSON.stringify(value) + '\n');
  const send = (message: Record<string, unknown>) => {
    if (protocol === 'binary') {
      const { bytes, ...header } = message as { bytes?: Uint8Array };
      ws.send(Buffer.from(encodeBinaryFrame(header, bytes)));
    } else ws.send(JSON.stringify(message));
  };

  return new Promise<number>((resolve) => {
    let status = 0;
    let finished = false;
    const pending = new Set<string>();
    let timer: NodeJS.Timeout | undefined;
    const finish = (code: number) => {
      if (finished) return;
      finished = true;
      clearTimeout(timer);
      ws.close();
      resolve(code);
    };
    // Done when every reply arrived and nothing keeps it open (a subscription, stdin, --wait).
    const maybeDone = () => {
      if (pending.size === 0 && subscribes.length === 0 && !stdin && waitMs === undefined) finish(status);
    };
    ws.on('unexpected-response', (_req, res) => {
      const chunks: Buffer[] = [];
      res.on('data', (c: Buffer) => chunks.push(c));
      res.on('end', () => {
        err.write(`✖ refused at the handshake: HTTP ${res.statusCode}${chunks.length ? ` ${Buffer.concat(chunks).toString('utf8').slice(0, 500)}` : ''}\n`);
        finish(1);
      });
    });
    ws.on('error', (e) => { err.write(`✖ ${e.message}\n`); finish(1); });
    ws.on('close', (code, reason) => {
      if (!finished) { err.write(`✖ closed by the gateway: ${code}${reason.length ? ` ${reason.toString()}` : ''}\n`); finish(1); }
    });
    let greeted = false;
    ws.on('message', (data: Buffer, isBinary: boolean) => {
      let frame: Record<string, unknown>;
      if (isBinary) {
        const { header, payload } = decodeBinaryFrame(new Uint8Array(data)) as { header: Record<string, unknown>; payload: Uint8Array };
        frame = payload.length > 0 ? readable(header, payload) : header;
      } else {
        try { frame = JSON.parse(data.toString('utf8')) as Record<string, unknown>; } catch { frame = { text: data.toString('utf8') }; }
      }
      line(frame);
      if (!greeted) {
        greeted = true;
        err.write(`connected: ${url} (${ws.protocol}), connection ${String(frame.connectionId ?? '?')}\n`);
        for (const topic of subscribes) { pending.add(`s:${topic}`); send({ topic, action: 'subscribe', _ref: `s:${topic}` }); }
        for (const [i, pub] of publishes.entries()) { pending.add(`p${i}`); send({ ...pub, _ref: `p${i}` }); }
        if (pairs.request) {
          const [method, path] = pairs.request;
          pending.add('r');
          send({ _ref: 'r', request: { method: method.toUpperCase(), path, ...(body !== undefined ? { body } : {}), ...(one(p, 'backend') ? { backend: one(p, 'backend') } : {}) } });
        }
        if (stdin) {
          createInterface({ input: process.stdin }).on('line', (text) => {
            if (!text.trim()) return;
            try { send(JSON.parse(text) as Record<string, unknown>); } catch { err.write(`▲ not JSON, not sent: ${text}\n`); }
          }).on('close', () => finish(status));
        }
        if (waitMs !== undefined) timer = setTimeout(() => finish(status), waitMs);
        else timer = setTimeout(() => { if (pending.size > 0) { err.write(`✖ no answer within ${timeoutMs} ms: ${[...pending].join(', ')}\n`); finish(1); } }, timeoutMs);
        maybeDone();
        return;
      }
      const ref = typeof frame._ref === 'string' ? frame._ref : undefined;
      if (ref && pending.has(ref)) {
        pending.delete(ref);
        if ('error' in frame) status = 1;
        maybeDone();
      }
    });
  });
}
