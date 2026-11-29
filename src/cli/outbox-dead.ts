#!/usr/bin/env node
import { Pool } from 'pg';

import { pgExecutor } from '../adapters/pg/pg-executor';
import { outboxErrorText } from '../errors/outbox-error-text';
import { runOutboxDeadCli } from './run-outbox-dead-cli';

void runOutboxDeadCli(process.argv.slice(2), {
  env: process.env,
  stdout: (line) => process.stdout.write(`${line}\n`),
  stderr: (line) => process.stderr.write(`${line}\n`),
  connect: async (url) => {
    const pool = new Pool({ connectionString: url, max: 1 });
    return { executor: pgExecutor(pool), close: () => pool.end() };
  },
}).then(
  (code) => {
    process.exitCode = code;
  },
  (error: unknown) => {
    // Safety net: a failure that did not become a code gives code 1 and the reason, not an unhandled rejection.
    process.stderr.write(`outbox-dead: ${outboxErrorText(error)}\n`);
    process.exitCode = 1;
  },
);
