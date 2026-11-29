import { OUTBOX_COLUMN_LENGTH } from '../constants/outbox-column-length.constant';
import { POSTGRES_LIMIT } from '../constants/postgres-limit.constant';
import { outboxValueText } from '../errors/outbox-value-text';
import type { NewOutboxMessage } from '../types/new-outbox-message.type';
import type { OutboxConfig } from '../types/outbox-config.type';
import { outboxHeadersJson } from './outbox-headers';
import { outboxPayloadJson } from './outbox-payload-json';
import type { OutboxPrepared } from './outbox-prepared.type';
import { outboxTextField } from './outbox-text-field';

/**
 * Checking an event before the write: a refusal here comes before the first query and with a clear
 * reason, not from inside the INSERT that rolls back the caller's transaction.
 * The payload is serialised once; the result goes into the INSERT.
 */
export const prepareOutboxMessage = (
  config: OutboxConfig,
  message: NewOutboxMessage,
  now: Date,
  ambient: Readonly<Record<string, unknown>> | undefined,
): OutboxPrepared => {
  // Key fields before the payload: their failure from the INSERT (varchar overflow, NULL in
  // NOT NULL, NUL) would roll back the caller's transaction without naming the field.
  outboxTextField(
    'outbox.enqueue',
    'aggregateType',
    message.aggregateType,
    OUTBOX_COLUMN_LENGTH.aggregateType,
  );
  outboxTextField('outbox.enqueue', 'aggregateId', message.aggregateId, OUTBOX_COLUMN_LENGTH.aggregateId);
  outboxTextField('outbox.enqueue', 'eventType', message.eventType, OUTBOX_COLUMN_LENGTH.eventType);
  const payload = outboxPayloadJson(message.payload, config.maxPayloadBytes);
  if (
    message.maxAttempts !== undefined &&
    (!Number.isInteger(message.maxAttempts) ||
      message.maxAttempts < 1 ||
      message.maxAttempts > POSTGRES_LIMIT.int4Max)
  ) {
    throw new RangeError(
      `outbox.enqueue: maxAttempts — expected an integer ≥ 1, got ${outboxValueText(message.maxAttempts)}`,
    );
  }
  if (message.id !== undefined) {
    if (
      typeof message.id !== 'string' ||
      !/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i.test(message.id)
    ) {
      throw new RangeError(`outbox.enqueue: id — expected a uuid, got ${outboxValueText(message.id)}`);
    }
    if (config.coalescing?.rules[message.eventType] !== undefined) {
      throw new RangeError(
        `outbox.enqueue: id on a coalescing type (${message.eventType}) — the event dissolves in the window, there is nothing to hold the id`,
      );
    }
  }
  const deliverAt = message.deliverAt;
  if (deliverAt !== undefined && !(deliverAt instanceof Date && !Number.isNaN(deliverAt.getTime()))) {
    throw new RangeError(`outbox.enqueue: deliverAt — expected a Date, got ${outboxValueText(deliverAt)}`);
  }
  if (message.headers !== undefined && !config.headers) {
    throw new RangeError(
      'outbox.enqueue: event headers without the headers option: there is no column for them',
    );
  }
  return {
    message,
    payload,
    headers: config.headers ? outboxHeadersJson(message.headers, ambient) : null,
    notBefore: deliverAt !== undefined && deliverAt.getTime() > now.getTime() ? deliverAt : now,
  };
};
