import { OutboxRelay, type OutboxStore } from '@hoshinotatsuya/outbox';
import { type OutboxBullmqQueue, outboxBullmqPort } from '@hoshinotatsuya/outbox/bullmq';
import { outboxWebhookPort } from '@hoshinotatsuya/outbox/webhook';

// BullMQ: any object with add(name, data, opts) — e.g. `new Queue('events', { connection })` from bullmq.
// jobId = event id, so a redelivery does not create a second job.
export const toQueue = (store: OutboxStore, queue: OutboxBullmqQueue) =>
  new OutboxRelay({ store, deliver: outboxBullmqPort({ queue, jobOptions: () => ({ attempts: 5 }) }) });

// Webhook: POST JSON with Idempotency-Key. 2xx delivered; 429/503 deferred; 408, 425, other 5xx and network
// errors retried; other 4xx rejected. Pass your own fetch (agent, SSRF protection) — global fetch works too.
export const toWebhook = (store: OutboxStore) =>
  new OutboxRelay({
    store,
    deliver: outboxWebhookPort({
      fetch,
      url: 'https://partner.example/hooks/orders',
      conflictIsDelivered: true,
    }),
  });
