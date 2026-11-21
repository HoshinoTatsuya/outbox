import { OUTBOX_STATUS } from '../../constants/outbox-status.constant';
import type { OutboxDelivery } from '../../types/outbox-delivery.type';
import type { OutboxMessage } from '../../types/outbox-message.type';
import { outboxDeliveryKey } from '../delivery-key';
import { outboxBullmqPort } from './outbox-bullmq-port';

const event = (id: string): OutboxMessage => ({
  id,
  aggregateType: 'order',
  aggregateId: '42',
  eventType: 'order.created',
  payload: { n: 1 },
  status: OUTBOX_STATUS.dispatching,
  attempts: 0,
  maxAttempts: 10,
  nextAttemptAt: new Date(0),
  claimedAt: new Date(0),
  claimedBy: 't',
  publishedAt: null,
  lastError: null,
  createdAt: new Date(0),
  headers: null,
});
const deliveryOf = (...messages: OutboxMessage[]): OutboxDelivery => ({
  eventType: 'order.created',
  aggregateType: 'order',
  aggregateId: '42',
  payload: { merged: true },
  messages,
  headers: { traceparent: 'tp' },
  traceparent: 'tp',
});
const context = { signal: new AbortController().signal };

/** Порт BullMQ против очереди-шпиона: задача, её id и данные. */
describe('outboxBullmqPort', () => {
  it('задача: имя — тип, jobId — id события, данные — событие с заголовками; jobOptions сохраняются, jobId — порта', async () => {
    const add = jest.fn(async () => ({}));
    const port = outboxBullmqPort({ queue: { add }, jobOptions: () => ({ attempts: 3, jobId: 'чужой' }) });

    await port(deliveryOf(event('e-1')), context);

    expect(add.mock.calls).toEqual([
      [
        'order.created',
        {
          id: 'e-1',
          eventType: 'order.created',
          aggregateType: 'order',
          aggregateId: '42',
          payload: { merged: true },
          headers: { traceparent: 'tp' },
        },
        { attempts: 3, jobId: 'e-1' },
      ],
    ]);
  });

  it('слитый запрос — один ключ на набор событий, тот же при повторе; другой набор — другой ключ', () => {
    const a = outboxDeliveryKey(deliveryOf(event('e-1'), event('e-2')));
    const again = outboxDeliveryKey(deliveryOf(event('e-1'), event('e-2')));
    const other = outboxDeliveryKey(deliveryOf(event('e-1'), event('e-3')));

    expect({
      stable: a === again,
      distinct: a !== other,
      prefixed: a.startsWith('outbox-'),
      noColon: !a.includes(':'),
    }).toEqual({
      stable: true,
      distinct: true,
      prefixed: true,
      noColon: true,
    });
  });

  it('очередь по типу и свои данные; отказ add — отказ доставки (повтор outbox)', async () => {
    const failing = { add: jest.fn(async () => Promise.reject(new Error('redis недоступен'))) };
    const port = outboxBullmqPort({
      queue: () => failing,
      jobName: () => 'custom',
      data: (delivery) => delivery.payload,
    });

    await expect(port(deliveryOf(event('e-9')), context)).rejects.toThrow('redis недоступен');
    expect(failing.add.mock.calls).toEqual([['custom', { merged: true }, { jobId: 'e-9' }]]);
  });
});
