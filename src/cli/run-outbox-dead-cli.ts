import { parseArgs } from 'node:util';

import { identifier } from '../config/config-identifier';
import { POSTGRES_LIMIT } from '../constants/postgres-limit.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';
import { outboxErrorText } from '../errors/outbox-error-text';
import { outboxValueText } from '../errors/outbox-value-text';
import { outboxDeadCondition } from '../store/outbox-dead-condition';
import { OutboxStore } from '../store/outbox-store';
import type { OutboxDeadFilter } from '../types/outbox-dead-filter.type';
import type { OutboxDeadCliIo } from './outbox-dead-cli-io.type';

/**
 * DEAD triage CLI: `outbox-dead <list|requeue|delete> --table <name> [filter]`.
 *
 * Filter: `--type` and `--id` (repeatable), `--from`/`--before` (ISO time on
 * `created_at`), `--error <substring of the reason>`, `--all` for all DEAD explicitly. An empty
 * filter is refused. `requeue` and `delete` without `--yes` change nothing: they print
 * how many and which events they would touch (at most `--limit`). The database URL comes from
 * `OUTBOX_DATABASE_URL` or `DATABASE_URL`, not from an argument: arguments are visible in the
 * process list.
 *
 * Returns the exit code: 0 done, 1 database failure, 2 invalid invocation.
 */
export const runOutboxDeadCli = async (argv: readonly string[], io: OutboxDeadCliIo): Promise<number> => {
  let parsed: ReturnType<typeof parseArgs>;
  try {
    parsed = parseArgs({
      args: [...argv],
      allowPositionals: true,
      strict: true,
      options: {
        table: { type: 'string' },
        schema: { type: 'string' },
        type: { type: 'string', multiple: true },
        id: { type: 'string', multiple: true },
        from: { type: 'string' },
        before: { type: 'string' },
        error: { type: 'string' },
        all: { type: 'boolean' },
        limit: { type: 'string' },
        yes: { type: 'boolean' },
      },
    });
  } catch (error) {
    // The parse error comes from node:util; `outboxErrorText` recognises an error by shape:
    // from another context (vm, a test loader) `instanceof Error` is false.
    io.stderr(`outbox-dead: ${outboxErrorText(error)}`);
    return 2;
  }
  const { values, positionals } = parsed;
  const [command] = positionals;
  if (positionals.length !== 1 || !['list', 'requeue', 'delete'].includes(command ?? '')) {
    io.stderr('outbox-dead: the command must be one of list, requeue, delete');
    return 2;
  }
  if (typeof values.table !== 'string') {
    io.stderr('outbox-dead: --table is required');
    return 2;
  }
  const table = values.table;
  const schema = typeof values.schema === 'string' ? values.schema : undefined;
  const url = io.env.OUTBOX_DATABASE_URL ?? io.env.DATABASE_URL;
  if (url === undefined || url.length === 0) {
    io.stderr('outbox-dead: the database URL goes in OUTBOX_DATABASE_URL or DATABASE_URL');
    return 2;
  }
  // ISO 8601 only (a date, then optional time and zone): `new Date('12')`
  // parses to noon of 2001, and a filter by such a "time" would quietly hit
  // the wrong events.
  const ISO = /^\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d{1,9})?)?(?:Z|[+-]\d{2}(?::?\d{2})?)?)?$/;
  const moment = (field: string, value: unknown): Date | undefined => {
    if (value === undefined) {
      return undefined;
    }
    const date = typeof value === 'string' && ISO.test(value) ? new Date(value) : new Date(Number.NaN);
    if (Number.isNaN(date.getTime())) {
      throw new OutboxConfigError(field, `not an ISO 8601 time: ${outboxValueText(value)}`);
    }
    return date;
  };
  let filter: OutboxDeadFilter;
  let limit: number;
  // Everything that can be checked without the database is checked before connecting: an invalid invocation is code 2,
  // not an open connection and a failure from inside a query.
  try {
    identifier('table', table);
    if (schema !== undefined) {
      identifier('schema', schema);
    }
    const createdFrom = moment('from', values.from);
    const createdBefore = moment('before', values.before);
    if (createdFrom !== undefined && createdBefore !== undefined && createdFrom >= createdBefore) {
      throw new OutboxConfigError('before', '--before must be later than --from: the interval is empty');
    }
    filter = {
      ...(values.type === undefined ? {} : { eventTypes: values.type as string[] }),
      ...(values.id === undefined ? {} : { ids: values.id as string[] }),
      ...(createdFrom === undefined ? {} : { createdFrom }),
      ...(createdBefore === undefined ? {} : { createdBefore }),
      ...(values.error === undefined ? {} : { errorContains: String(values.error) }),
      ...(values.all === true ? { all: true as const } : {}),
    };
    limit = values.limit === undefined ? 1_000 : Number(values.limit);
    if (!Number.isInteger(limit) || limit < 1 || limit > POSTGRES_LIMIT.int4Max) {
      throw new OutboxConfigError(
        'limit',
        `an integer from 1 to ${POSTGRES_LIMIT.int4Max}, got ${outboxValueText(values.limit)}`,
      );
    }
    outboxDeadCondition(filter);
  } catch (error) {
    io.stderr(`outbox-dead: ${outboxErrorText(error)}`);
    return 2;
  }

  let connection: Awaited<ReturnType<OutboxDeadCliIo['connect']>> | undefined;
  const code = await (async (): Promise<number> => {
    try {
      connection = await io.connect(url);
      const store = new OutboxStore(connection.executor, {
        table,
        ...(schema === undefined ? {} : { schema }),
      });
      if (command === 'list' || values.yes !== true) {
        const found = await store.deadLetters(filter, limit);
        for (const message of found) {
          io.stdout(
            JSON.stringify({
              id: message.id,
              eventType: message.eventType,
              aggregateType: message.aggregateType,
              aggregateId: message.aggregateId,
              attempts: message.attempts,
              createdAt: message.createdAt.toISOString(),
              lastError: message.lastError,
            }),
          );
        }
        if (command !== 'list') {
          io.stderr(
            `outbox-dead: ${command} would touch ${found.length} (up to --limit ${limit}); nothing changed without --yes`,
          );
        }
        return 0;
      }
      const changed =
        command === 'requeue'
          ? await store.requeueDead(filter, new Date(), limit)
          : await store.deleteDead(filter, limit);
      io.stdout(JSON.stringify({ command, changed }));
      return 0;
    } catch (error) {
      io.stderr(`outbox-dead: ${outboxErrorText(error)}`);
      return error instanceof OutboxConfigError ? 2 : 1;
    }
  })();
  // A close failure (socket in error) does not replace the exit code: the operation is already
  // done or failed for its own reason; the close goes to stderr only.
  await (connection as Awaited<ReturnType<OutboxDeadCliIo['connect']>> | undefined)
    ?.close()
    .catch((error: unknown) => {
      io.stderr(`outbox-dead: the connection closed with an error: ${outboxErrorText(error)}`);
    });
  return code;
};
