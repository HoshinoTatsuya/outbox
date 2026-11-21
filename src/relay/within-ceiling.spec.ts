import { getEventListeners } from 'node:events';

import { OutboxDeliveryTimeoutError } from '../errors/outbox-delivery-timeout.error';
import type { OutboxDelivery } from '../types/outbox-delivery.type';
import { withinCeiling } from './within-ceiling';

const delivery: OutboxDelivery = {
  eventType: 't',
  aggregateType: 'a',
  aggregateId: '1',
  payload: {},
  messages: [],
  headers: {},
  traceparent: null,
};

/**
 * Сигнал остановки релея живёт столько же, сколько релей, — каждый проход
 * подписывается на него заново. Подписка, не снятая по исходу доставки,
 * копилась бы на каждом запросе: утечка памяти и MaxListenersExceeded.
 */
describe('withinCeiling: подписка на сигнал остановки', () => {
  it('после каждого исхода — успех, бросок, потолок — слушателей на долгоживущем сигнале ноль', async () => {
    const stopping = new AbortController();

    await withinCeiling(async () => undefined, delivery, 1_000, stopping.signal);
    await withinCeiling(
      async () => {
        throw new Error('отказ');
      },
      delivery,
      1_000,
      stopping.signal,
    ).catch(() => undefined);
    const timedOut = await withinCeiling(
      () => new Promise(() => undefined),
      delivery,
      5,
      stopping.signal,
    ).then(
      () => null,
      (error: unknown) => error,
    );

    expect(timedOut).toBeInstanceOf(OutboxDeliveryTimeoutError);
    expect(getEventListeners(stopping.signal, 'abort')).toHaveLength(0);
  });

  it('уже прерванный сигнал: доставка получает прерванный сигнал и отказ — причину остановки', async () => {
    const stopping = new AbortController();
    const reason = new Error('остановка');
    stopping.abort(reason);
    let aborted: boolean | null = null;

    const error = await withinCeiling(
      async (_delivery, { signal }) => {
        aborted = signal.aborted;
      },
      delivery,
      1_000,
      stopping.signal,
    ).then(
      () => null,
      (failure: unknown) => failure,
    );

    expect(error).toBe(reason);
    expect(aborted).toBe(true);
  });
});
