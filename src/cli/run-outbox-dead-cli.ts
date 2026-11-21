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
 * CLI разбора DEAD: `outbox-dead <list|requeue|delete> --table <имя> [фильтр]`.
 *
 * Фильтр: `--type` и `--id` (повторяемые), `--from`/`--before` (ISO-время по
 * `created_at`), `--error <подстрока причины>`, `--all` — все DEAD явно. Пустой
 * фильтр — отказ. `requeue` и `delete` без `--yes` ничего не меняют: печатают,
 * сколько и какие события затронет (не больше `--limit`). Адрес базы — из
 * `OUTBOX_DATABASE_URL` или `DATABASE_URL`, не аргументом: аргументы видны в
 * списке процессов.
 *
 * Возвращает код выхода: 0 — сделано, 1 — отказ базы, 2 — неверный вызов.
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
    // Ошибка разбора — из node:util; `outboxErrorText` узнаёт ошибку по форме:
    // из другого контекста (vm, загрузчик тестов) `instanceof Error` ложно.
    io.stderr(`outbox-dead: ${outboxErrorText(error)}`);
    return 2;
  }
  const { values, positionals } = parsed;
  const [command] = positionals;
  if (positionals.length !== 1 || !['list', 'requeue', 'delete'].includes(command ?? '')) {
    io.stderr('outbox-dead: команда — одна из list, requeue, delete');
    return 2;
  }
  if (typeof values.table !== 'string') {
    io.stderr('outbox-dead: нужен --table');
    return 2;
  }
  const table = values.table;
  const schema = typeof values.schema === 'string' ? values.schema : undefined;
  const url = io.env.OUTBOX_DATABASE_URL ?? io.env.DATABASE_URL;
  if (url === undefined || url.length === 0) {
    io.stderr('outbox-dead: адрес базы — в OUTBOX_DATABASE_URL или DATABASE_URL');
    return 2;
  }
  // Только ISO 8601 (дата, затем необязательные время и зона): `new Date('12')`
  // разбирается в полдень 2001 года — фильтр по такому «времени» тихо задел бы
  // не те события.
  const ISO = /^\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d{1,9})?)?(?:Z|[+-]\d{2}(?::?\d{2})?)?)?$/;
  const moment = (field: string, value: unknown): Date | undefined => {
    if (value === undefined) {
      return undefined;
    }
    const date = typeof value === 'string' && ISO.test(value) ? new Date(value) : new Date(Number.NaN);
    if (Number.isNaN(date.getTime())) {
      throw new OutboxConfigError(field, `не время ISO 8601: ${outboxValueText(value)}`);
    }
    return date;
  };
  let filter: OutboxDeadFilter;
  let limit: number;
  // Всё, что проверяется без базы, — до подключения: неверный вызов — код 2,
  // а не открытое соединение и отказ изнутри запроса.
  try {
    identifier('table', table);
    if (schema !== undefined) {
      identifier('schema', schema);
    }
    const createdFrom = moment('from', values.from);
    const createdBefore = moment('before', values.before);
    if (createdFrom !== undefined && createdBefore !== undefined && createdFrom >= createdBefore) {
      throw new OutboxConfigError('before', '--before обязан быть позже --from: интервал пуст');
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
        `целое от 1 до ${POSTGRES_LIMIT.int4Max}, получено ${outboxValueText(values.limit)}`,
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
            `outbox-dead: ${command} затронет ${found.length} (до --limit ${limit}); без --yes ничего не изменено`,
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
  // Отказ закрытия (сокет в ошибке) не подменяет код выхода: операция уже
  // сделана или отказала по своей причине — закрытие только в stderr.
  await (connection as Awaited<ReturnType<OutboxDeadCliIo['connect']>> | undefined)
    ?.close()
    .catch((error: unknown) => {
      io.stderr(`outbox-dead: подключение закрылось с ошибкой: ${outboxErrorText(error)}`);
    });
  return code;
};
