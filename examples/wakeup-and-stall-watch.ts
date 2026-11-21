import {
  type OutboxDeliveryPort,
  OutboxMaintenance,
  OutboxRelay,
  OutboxStallWatch,
  OutboxStore,
  OutboxWakeup,
} from '@hoshinotatsuya/outbox';
import type { NodePgDatabase } from 'drizzle-orm/node-postgres';
import { Client } from 'pg';

export function createLowLatencyOutbox(
  db: NodePgDatabase,
  directUrl: string, // LISTEN needs a direct connection to Postgres, not PgBouncer in transaction mode
  deliver: OutboxDeliveryPort,
  page: (text: string) => Promise<void>,
) {
  const store = new OutboxStore(db, { table: 'app_outbox_events', notifyChannel: 'app_outbox_wake' });
  const wakeup = new OutboxWakeup({
    channel: 'app_outbox_wake',
    connect: async () => {
      const client = new Client({ connectionString: directUrl });
      await client.connect();
      return client;
    },
  });
  const relay = new OutboxRelay({ store, deliver, wakeup });

  const stallWatch = new OutboxStallWatch({
    groups: {
      payments: { eventTypes: ['payment.failed'], lagMs: 30 * 60_000 },
      reports: { eventTypes: ['report.requested'], lagMs: 15 * 60_000 },
    },
    repeatMs: 60 * 60_000,
    sendTimeoutMs: 10_000,
    notify: (notice) => page(`outbox: ${notice.kind}`),
  });
  const maintenance = new OutboxMaintenance({ store, stallWatch });

  relay.start(30_000); // polling is only a safety net now: notifications do not survive a disconnect
  maintenance.start({ backlogIntervalMs: 15_000, pruneIntervalMs: 6 * 60 * 60_000 });
  return { relay, maintenance, wakeup };
}
