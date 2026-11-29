'use strict';
/**
 * Measuring the limit: claim on a large backlog and relay throughput.
 * Run: `pnpm build && scripts/with-postgres.sh node bench/capacity.cjs`.
 * Delivery is empty (the outbox itself is measured, not the receiver).
 */
const { performance } = require('node:perf_hooks');
const { drizzle } = require('drizzle-orm/node-postgres');
const { Pool } = require('pg');
const { OutboxStore, outboxTableSql, OUTBOX_TIMESTAMP } = require('../dist/index.js');

const TABLE = 'bench_outbox';
const pct = (values, p) => {
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))];
};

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
  // A tail of messages delivered within retention, as in production: it lies next to PENDING.
  await pool.query(
    `INSERT INTO ${TABLE} (aggregate_type, aggregate_id, event_type, payload, status, next_attempt_at, published_at, created_at)
     SELECT 'agg', 'p' || g, 't1', '{}', 'published', now(), now(), now() - interval '1 day'
       FROM generate_series(1, $1) AS g`,
    [rows],
  );
  // For comparison "as before 0.4.0": without the claim order index.
  if (process.env.BENCH_NO_CLAIM_INDEX === '1') {
    await pool.query(`DROP INDEX ${TABLE}_claim_order_idx`);
  }
  await pool.query(`VACUUM ANALYZE ${TABLE}`);
}

async function claimLatency(store, samples) {
  const times = [];
  for (let i = 0; i < samples; i += 1) {
    const started = performance.now();
    const batch = await store.claimBatch(200, new Date());
    times.push(performance.now() - started);
    await store.markPublished(batch, new Date());
  }
  return { p50: pct(times, 50), p99: pct(times, 99), max: Math.max(...times) };
}

async function throughput(url, rows, replicas) {
  const pool = new Pool({ connectionString: url, max: replicas * 2 });
  await prepare(pool, rows);
  const db = drizzle(pool);
  const stores = Array.from({ length: replicas }, () => new OutboxStore(db, { table: TABLE }));
  const started = performance.now();
  let delivered = 0;
  await Promise.all(
    stores.map(async (store) => {
      for (;;) {
        const batch = await store.claimBatch(200, new Date());
        if (batch.length === 0) {
          return;
        }
        // First await, then add: `x += await y` reads x BEFORE the wait and loses
        // the additions of parallel loops.
        const marked = await store.markPublished(batch, new Date());
        delivered += marked;
      }
    }),
  );
  const seconds = (performance.now() - started) / 1000;
  await pool.end();
  return { delivered, perSecond: Math.round(delivered / seconds) };
}

(async () => {
  const url = process.env.PG_TEST_URL;
  for (const rows of [10_000, 1_000_000]) {
    const pool = new Pool({ connectionString: url, max: 4 });
    await prepare(pool, rows);
    const store = new OutboxStore(drizzle(pool), { table: TABLE });
    const latency = await claimLatency(store, 50);
    const plan = await pool.query(
      `EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
       SELECT id FROM ${TABLE}
        WHERE ((status = 'pending' AND next_attempt_at <= now()) OR (status = 'dispatching' AND claimed_at <= now() - interval '3 minutes'))
          AND event_type <> ALL('{}'::varchar[])
        ORDER BY created_at, id LIMIT 200 FOR UPDATE SKIP LOCKED`,
    );
    console.log(JSON.stringify({ rows, claimMs: latency }));
    console.log(plan.rows.map((r) => r['QUERY PLAN']).join('\n'));
    await pool.end();
  }
  for (const replicas of [1, 2, 4, 8]) {
    console.log(JSON.stringify({ rows: 100_000, replicas, ...(await throughput(url, 100_000, replicas)) }));
  }
})().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
