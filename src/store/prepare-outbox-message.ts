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
 * Проверка события до записи: отказ здесь — до первого запроса и с понятной
 * причиной, а не изнутри INSERT, откатывающего транзакцию вызывающего.
 * Payload сериализуется один раз — результат идёт в INSERT.
 */
export const prepareOutboxMessage = (
  config: OutboxConfig,
  message: NewOutboxMessage,
  now: Date,
  ambient: Readonly<Record<string, unknown>> | undefined,
): OutboxPrepared => {
  // Ключевые поля — до payload: их отказ из INSERT (varchar переполнен, NULL в
  // NOT NULL, NUL) откатывал бы транзакцию вызывающего, не называя поле.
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
      `outbox.enqueue: maxAttempts — целое ≥ 1, получено ${outboxValueText(message.maxAttempts)}`,
    );
  }
  if (message.id !== undefined) {
    if (
      typeof message.id !== 'string' ||
      !/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i.test(message.id)
    ) {
      throw new RangeError(`outbox.enqueue: id — uuid, получено ${outboxValueText(message.id)}`);
    }
    if (config.coalescing?.rules[message.eventType] !== undefined) {
      throw new RangeError(
        `outbox.enqueue: id у типа со слиянием (${message.eventType}) — событие растворится в окне, держать id нечему`,
      );
    }
  }
  const deliverAt = message.deliverAt;
  if (deliverAt !== undefined && !(deliverAt instanceof Date && !Number.isNaN(deliverAt.getTime()))) {
    throw new RangeError(`outbox.enqueue: deliverAt — Date, получено ${outboxValueText(deliverAt)}`);
  }
  if (message.headers !== undefined && !config.headers) {
    throw new RangeError('outbox.enqueue: заголовки события без опции headers — колонки для них нет');
  }
  return {
    message,
    payload,
    headers: config.headers ? outboxHeadersJson(message.headers, ambient) : null,
    notBefore: deliverAt !== undefined && deliverAt.getTime() > now.getTime() ? deliverAt : now,
  };
};
