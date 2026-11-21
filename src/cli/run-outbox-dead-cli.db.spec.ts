import { Pool } from 'pg';

import { pgExecutor } from '../adapters/pg/pg-executor';
import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import {
  createOutboxTable,
  createTestDatabase,
  describeDb,
  seed,
  type TestDatabase,
} from '../testing/outbox-test-database';
import { runOutboxDeadCli } from './run-outbox-dead-cli';

const TABLE = 'ob_cli';

/** CLI DEAD против настоящей базы: адрес — из окружения, изменения — только с --yes. */
describeDb('outbox-dead', () => {
  let database: TestDatabase;

  beforeAll(async () => {
    database = await createTestDatabase();
    await createOutboxTable(database.pool, TABLE);
  });

  afterAll(async () => {
    await database?.drop();
  });

  beforeEach(async () => {
    await database.pool.query(`TRUNCATE ${TABLE}`);
    await seed(
      database.pool,
      TABLE,
      {
        label: 'd1',
        status: OUTBOX_STATUS.dead,
        eventType: 'pay',
        lastError: 'timeout',
        createdAt: new Date('2026-11-01T10:00:00Z'),
      },
      {
        label: 'd2',
        status: OUTBOX_STATUS.dead,
        eventType: 'mail',
        createdAt: new Date('2026-11-01T11:00:00Z'),
      },
      {
        label: 'p',
        status: OUTBOX_STATUS.pending,
        eventType: 'pay',
        createdAt: new Date('2026-11-01T09:00:00Z'),
      },
    );
  });

  const cli = async (argv: string[], env: Record<string, string> = { OUTBOX_DATABASE_URL: database.url }) => {
    const out: string[] = [];
    const err: string[] = [];
    const code = await runOutboxDeadCli(argv, {
      env,
      stdout: (line) => out.push(line),
      stderr: (line) => err.push(line),
      connect: async (url) => {
        const pool = new Pool({ connectionString: url, max: 1 });
        return { executor: pgExecutor(pool), close: () => pool.end() };
      },
    });
    return { code, out, err };
  };
  const statuses = async () =>
    Object.fromEntries(
      (
        await database.pool.query<{ id: string; status: string }>(
          `SELECT aggregate_id AS id, status FROM ${TABLE}`,
        )
      ).rows.map((row) => [row.id, row.status]),
    );

  it('list по типу — JSON-строки DEAD этого типа', async () => {
    const { code, out } = await cli(['list', '--table', TABLE, '--type', 'pay']);

    expect(code).toBe(0);
    expect(out.map((line) => JSON.parse(line) as { aggregateId: string; lastError: string })).toEqual([
      expect.objectContaining({ aggregateId: 'd1', lastError: 'timeout' }),
    ]);
  });

  it('requeue без --yes — только показ и ничего не изменено; с --yes — вернул', async () => {
    const dry = await cli(['requeue', '--table', TABLE, '--error', 'timeout']);
    const before = await statuses();
    const real = await cli(['requeue', '--table', TABLE, '--error', 'timeout', '--yes']);

    expect({ code: dry.code, shown: dry.out.length, note: dry.err[0] }).toEqual({
      code: 0,
      shown: 1,
      note: expect.stringContaining('без --yes ничего не изменено'),
    });
    expect(before).toEqual({ d1: OUTBOX_STATUS.dead, d2: OUTBOX_STATUS.dead, p: OUTBOX_STATUS.pending });
    expect(real).toMatchObject({ code: 0, out: [JSON.stringify({ command: 'requeue', changed: 1 })] });
    expect(await statuses()).toEqual({
      d1: OUTBOX_STATUS.pending,
      d2: OUTBOX_STATUS.dead,
      p: OUTBOX_STATUS.pending,
    });
  });

  it('delete --all --yes — удаляет все DEAD, прочее не трогает', async () => {
    const { code } = await cli(['delete', '--table', TABLE, '--all', '--yes']);

    expect(code).toBe(0);
    expect(await statuses()).toEqual({ p: OUTBOX_STATUS.pending });
  });

  it.each([
    [['requeue', '--table', TABLE, '--yes'], 'пустой фильтр'],
    [['wipe', '--table', TABLE], 'команда'],
    [['list'], '--table'],
    [['list', '--table', TABLE, '--from', 'вчера'], 'не время'],
    [['list', '--table', TABLE, '--limit', '0'], 'limit'],
    [['list', '--table', TABLE, '--unknown'], 'unknown'],
  ])('неверный вызов %j — код 2 и причина, база не тронута', async (argv, reason) => {
    const { code, err } = await cli(argv);

    expect({ code, reason: err.join(' ').includes(reason) }).toEqual({ code: 2, reason: true });
    expect(await statuses()).toEqual({
      d1: OUTBOX_STATUS.dead,
      d2: OUTBOX_STATUS.dead,
      p: OUTBOX_STATUS.pending,
    });
  });

  it.each([
    [['requeue', '--table', TABLE, '--all', '--yes'], 0],
    [['list', '--table', 'ob_absent', '--all'], 1],
  ])(
    'отказ закрытия подключения после %j — код выхода остаётся %i, причина закрытия в stderr',
    async (argv, expected) => {
      const err: string[] = [];
      const code = await runOutboxDeadCli(argv, {
        env: { OUTBOX_DATABASE_URL: database.url },
        stdout: () => undefined,
        stderr: (line) => err.push(line),
        connect: async (url) => {
          const pool = new Pool({ connectionString: url, max: 1 });
          return {
            executor: pgExecutor(pool),
            close: async () => {
              await pool.end();
              throw new Error('сокет закрылся с ошибкой');
            },
          };
        },
      }).then(
        (value) => value,
        (failure: unknown) => `отказ: ${String(failure)}`,
      );

      expect({ code, closeReported: err.some((line) => line.includes('сокет закрылся с ошибкой')) }).toEqual({
        code: expected,
        closeReported: true,
      });
    },
  );

  it.each([
    [['list', '--table', '', '--all'], 'table'],
    [['list', '--table', 'нет такой', '--all'], 'table'],
    [['list', '--table', TABLE, '--schema', 'bad"s', '--all'], 'schema'],
    [['list', '--table', TABLE, '--all', '--limit', '3000000000'], 'limit'],
    [['list', '--table', TABLE, '--from', '12'], 'from'],
    [
      ['list', '--table', TABLE, '--from', '2026-11-02T00:00:00Z', '--before', '2026-11-01T00:00:00Z'],
      'before',
    ],
    [['list', '--table', TABLE, '--id', 'не-uuid'], 'ids'],
    [['requeue', '--table', TABLE, '--yes'], 'filter'],
  ])('проверка до подключения %j — код 2, причина «%s», соединение не открывалось', async (argv, field) => {
    const err: string[] = [];
    let connects = 0;
    const code = await runOutboxDeadCli(argv, {
      env: { OUTBOX_DATABASE_URL: database.url },
      stdout: () => undefined,
      stderr: (line) => err.push(line),
      connect: async (url) => {
        connects += 1;
        const pool = new Pool({ connectionString: url, max: 1 });
        return { executor: pgExecutor(pool), close: () => pool.end() };
      },
    });

    expect({ code, connects, reason: err.join(' ').includes(field) }).toEqual({
      code: 2,
      connects: 0,
      reason: true,
    });
  });

  it('без адреса в окружении — код 2', async () => {
    await expect(cli(['list', '--table', TABLE], {})).resolves.toMatchObject({ code: 2 });
  });
});
