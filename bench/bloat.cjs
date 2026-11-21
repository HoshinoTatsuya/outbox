'use strict';
/**
 * Распухание головы индекса захвата при длинной транзакции любого клиента:
 * N событий через enqueue → claim → markPublished, затем VACUUM; цена пустого
 * захвата и что видит `store.horizon()`. Запуск:
 * `pnpm build && scripts/with-postgres.sh node bench/bloat.cjs`.
 */
const { performance } = require('node:perf_hooks');
const { drizzle } = require('drizzle-orm/node-postgres');
const { Client, Pool } = require('pg');
const { OutboxStore, outboxTableSql, OUTBOX_TIMESTAMP } = require('../dist/index.js');

const TABLE = 'bench_bloat';
const EVENTS = Number(process.env.BENCH_BLOAT_EVENTS ?? 80_000);

async function run(url, hold) {
  const pool = new Pool({ connectionString: url, max: 4 });
  await pool.query(`DROP TABLE IF EXISTS ${TABLE}`);
  await pool.query(
    outboxTableSql({ name: TABLE, timestamps: OUTBOX_TIMESTAMP.naiveLocal }).replaceAll('--> statement-breakpoint', ''),
  );
  let holder;
  if (hold) {
    holder = new Client({ connectionString: url });
    await holder.connect();
    await holder.query('BEGIN ISOLATION LEVEL REPEATABLE READ');
    await holder.query('SELECT count(*) FROM pg_class');
  }
  const db = drizzle(pool);
  const store = new OutboxStore(db, { table: TABLE });
  const claims = [];
  for (let done = 0; done < EVENTS; done += 200) {
    const now = new Date();
    await db.transaction((tx) =>
      store.enqueue(
        tx,
        Array.from({ length: 200 }, (_, i) => ({ aggregateType: 'a', aggregateId: `x${done + i}`, eventType: 't', payload: {} })),
        now,
      ),
    );
    const started = performance.now();
    const batch = await store.claimBatch(200, new Date(now.getTime() + 1));
    claims.push(performance.now() - started);
    await store.markPublished(batch, new Date(now.getTime() + 1));
  }
  await pool.query(`VACUUM ${TABLE}`);
  const horizon = await store.horizon();
  const probe = await pool.query(
    `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT id FROM ${TABLE} WHERE status IN ('pending','dispatching') ORDER BY created_at, id LIMIT 200`,
  );
  const plan = probe.rows[0]['QUERY PLAN'][0];
  if (holder) {
    await holder.query('ROLLBACK');
    await holder.end();
  }
  await pool.end();
  const sorted = [...claims].sort((a, b) => a - b);
  return {
    hold,
    events: EVENTS,
    claimP50Ms: +sorted[Math.floor(sorted.length / 2)].toFixed(2),
    emptyClaimMs: plan['Execution Time'],
    emptyClaimBuffers: plan.Plan['Shared Hit Blocks'] + plan.Plan['Shared Read Blocks'],
    horizon: { ...horizon, holder: horizon.holder && { source: horizon.holder.source, state: horizon.holder.state } },
  };
}

(async () => {
  const url = process.env.PG_TEST_URL;
  if (!url) {
    throw new Error('PG_TEST_URL не задан: запуск через scripts/with-postgres.sh');
  }
  console.log(JSON.stringify(await run(url, false)));
  console.log(JSON.stringify(await run(url, true)));
})().catch((error) => {
  console.error(error);
  process.exit(1);
});
