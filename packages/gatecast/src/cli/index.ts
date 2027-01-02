/**
 * The `gatecast` command (docs/CLI.md). Each command is its own module, so
 * this file only dispatches and prints usage; `bin.ts` runs it.
 */
import { compile, COMPILE_USAGE } from './compile.js';
import { connect, CONNECT_USAGE } from './connect.js';
import { diagnose, DIAGNOSE_USAGE } from './diagnose.js';
import { proto, PROTO_USAGE } from './proto.js';
import { UsageError } from './args.js';
import { version } from './version.js';

export const HELP = `gatecast — a gateway for HTTP, WebSockets, SSE, GraphQL and gRPC

USAGE
  gatecast <command> [options]

COMMANDS
  proto <openapi.json>   An OpenAPI document's gRPC service: the .proto source (stdout, or --out <dir>)
                           and the binary descriptor set (--descriptor <file.binpb>), as transcode and
                           grpcBackend compile it [--package <name>] [--service <name>] [--strict]
  connect <url>          A connection from the terminal: --subscribe <topic>, --publish <topic> <json>,
                           --request <METHOD> <path> [--body <json>] [--backend <name>], --stdin (one JSON
                           message per line); prints every frame as a JSON line [--protocol json|binary]
                           [--wait <ms>] [--timeout <ms>]
  diagnose <url>         What works between here and a gateway: reach, HTTP/3 advertised, /ready, the
                           client script, a socket on each protocol [--prefix /_] [--timeout <ms>]
  compile <plugin.ts>    A plugin written with gatecast/plugin as a WebAssembly component both runtimes
                           load from their plugins folder: -o <plugin.wasm>. A plugin that uses Node APIs
                           is not compiled (a warning; exit 1 with --strict). Needs esbuild and
                           @bytecodealliance/componentize-js
  version                This package's version and what the native side can do here: the addon, each
                           pub-sub transport, HTTP/3
  help [<command>]       This help, or one command's usage

CREDENTIALS
  connect and diagnose read a credential from an environment variable only, never from the command line
  (where ps and the shell history would show it): --token-env <VAR> (a bearer token, offered as the
  bearer.<token> subprotocol) or --cookie-env <VAR> (a Cookie header).

EXIT STATUS
  0 done; 1 the command ran and something failed (a check, a refusal, a spec that does not compile);
  2 the command was called wrongly.
`;

const USAGE: Record<string, string> = { compile: COMPILE_USAGE, proto: PROTO_USAGE, connect: CONNECT_USAGE, diagnose: DIAGNOSE_USAGE, version: 'gatecast version' };

export async function main(argv: readonly string[]): Promise<number> {
  const [command, ...rest] = argv;
  try {
    switch (command) {
      case 'compile': return await compile(rest);
      case 'proto': return proto(rest);
      case 'connect': return await connect(rest);
      case 'diagnose': return await diagnose(rest);
      case 'version': case '--version': case '-v': return version();
      case undefined: case 'help': case '--help': case '-h': {
        const topic = rest[0];
        process.stdout.write(topic && USAGE[topic] ? `${USAGE[topic]}\n` : HELP);
        return 0;
      }
      default:
        process.stderr.write(`gatecast: unknown command "${command}"\n\n${HELP}`);
        return 2;
    }
  } catch (err) {
    if (err instanceof UsageError) {
      process.stderr.write(`gatecast ${command}: ${err.message}\nusage: ${USAGE[command!] ?? 'gatecast help'}\n`);
      return 2;
    }
    throw err;
  }
}
