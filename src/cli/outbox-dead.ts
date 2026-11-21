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
    // Страховка: отказ, не ставший кодом, — код 1 и причина, а не необработанный отказ.
    process.stderr.write(`outbox-dead: ${outboxErrorText(error)}\n`);
    process.exitCode = 1;
  },
);
