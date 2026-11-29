'use strict';
/**
 * Throughput measured THROUGH the consumer API: `OutboxRelay.start`, as
 * in an application, not a store loop. Run:
 * `pnpm build && scripts/with-postgres.sh node bench/relay.cjs`.
 * Delivery is empty: the outbox is measured, not the receiver. Each case is
 * a fresh table with a ready backlog; the result is events per second until the backlog is
 * fully drained (or until the `BENCH_RELAY_MAX_MS` wait ceiling).
 */
const { performance } = require('node:perf_hooks');
const { drizzle } = require('drizzle-orm/node-postgres');
const { Pool } = require('pg');
const { OutboxStore, OutboxRelay, outboxTableSql, OUTBOX_TIMESTAMP } = require('../dist/index.js');

const TABLE = 'bench_relay';
const MAX_MS = Number(process.env.BENCH_RELAY_MAX_MS ?? 30_000);
const QUIET = { log() {}, warn() {}, error() {} };

async function prepare(pool, rows) {
  await pool.query(`DROP TABLE IF EXISTS ${TABLE}`);
  await pool.query(
    outboxTableSql({ name: TABLE, timestamps: OUTBOX_TIMESTAMP.naiveLocal }).replaceAll('--> statement-breakpoint', ''),
  );
  await pool.query(
    `INSERT INTO ${TABLE} (aggregate_type, aggregate_id, event_type, payload, status, next_attempt_at, created_at)
     SELECT 'agg', 'a' || g, 't' || (g % 5), '{"n":1}', 'pending', now() - interval '1 minute', now() - (g || ' ms')::interval
       FROM generate_series(1, $1) AS g`,
    [rows],
  );
  await pool.query(`VACUUM ANALYZE ${TABLE}`);
}

async function run(url, { rows, replicas, pollMs, batchSize }) {
  const pool = new Pool({ connectionString: url, max: replicas * 3 });
  await prepare(pool, rows);
  const db = drizzle(pool);
  let delivered = 0;
  let first = 0;
  const relays = Array.from(
    { length: replicas },
    () =>
      new OutboxRelay({
        store: new OutboxStore(db, { table: TABLE, batchSize }),
        deliver: async () => {
          if (delivered === 0) {
            first = performance.now();
          }
          delivered += 1;
        },
        logger: QUIET,
      }),
  );
  const started = performance.now();
  for (const relay of relays) {
    relay.start(pollMs);
  }
  while (delivered < rows && performance.now() - started < MAX_MS) {
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  const finished = performance.now();
  const seconds = (finished - started) / 1000;
  // The net rate counts from the first delivery: the first tick comes pollMs after start.
  const net = delivered > 0 ? delivered / ((finished - first) / 1000) : 0;
  await Promise.all(relays.map((relay) => relay.stop({ deadlineMs: 5_000 })));
  await pool.end();
  return { rows, replicas, pollMs, batchSize, delivered, seconds: +seconds.toFixed(2), perSecond: Math.round(delivered / seconds), netPerSecond: Math.round(net) };
}

(async () => {
  const url = process.env.PG_TEST_URL;
  if (!url) {
    throw new Error('PG_TEST_URL is not set: run through scripts/with-postgres.sh');
  }
  const cases = (process.env.BENCH_RELAY_CASES ?? '20000x1,20000x4,100000x1,100000x4').split(',').map((spec) => {
    const [rows, replicas] = spec.split('x').map(Number);
    return { rows, replicas, pollMs: 2_000, batchSize: 200 };
  });
  for (const options of cases) {
    console.log(JSON.stringify(await run(url, options)));
  }
})().catch((error) => {
  console.error(error);
  process.exit(1);
});
