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
 * The relay stop signal lives as long as the relay, and every pass
 * subscribes to it again. A subscription not removed on the delivery outcome
 * would pile up on every request: a memory leak and MaxListenersExceeded.
 */
describe('withinCeiling: subscription to the stop signal', () => {
  it('after each outcome (success, throw, ceiling) there are zero listeners on the long-lived signal', async () => {
    const stopping = new AbortController();

    await withinCeiling(async () => undefined, delivery, 1_000, stopping.signal);
    await withinCeiling(
      async () => {
        throw new Error('failure');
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

  it('an already aborted signal: the delivery gets the aborted signal, and the failure is the stop reason', async () => {
    const stopping = new AbortController();
    const reason = new Error('stopping');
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
