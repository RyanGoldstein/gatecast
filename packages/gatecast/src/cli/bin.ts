#!/usr/bin/env node
/** The `gatecast` executable (package.json `bin`): runs the command, sets the exit status. */
import { main } from './index.js';

main(process.argv.slice(2)).then(
  (code) => { process.exitCode = code; },
  (err: unknown) => {
    process.stderr.write(`gatecast: ${err instanceof Error ? err.stack ?? err.message : String(err)}\n`);
    process.exitCode = 1;
  },
);
