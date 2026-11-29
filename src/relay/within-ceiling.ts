import { OutboxDeliveryTimeoutError } from '../errors/outbox-delivery-timeout.error';
import type { OutboxDelivery } from '../types/outbox-delivery.type';
import type { OutboxDeliveryPort } from '../types/outbox-delivery-port.type';

/**
 * Delivery or a failure at the ceiling, whichever comes first. At the ceiling the delivery
 * signal is aborted and the pass NO LONGER waits for it: an answer that never comes
 * does not hold the pass (and single-flight, all delivery of the process). A synchronous throw
 * of the delivery is an ordinary failure. The timer is cleared on any outcome.
 */
export const withinCeiling = async (
  deliver: OutboxDeliveryPort,
  delivery: OutboxDelivery,
  timeoutMs: number,
  stopping?: AbortSignal,
): Promise<void> => {
  const controller = new AbortController();
  let timer: NodeJS.Timeout | undefined;
  let onStop: (() => void) | undefined;
  // Relay stop at the deadline: the delivery signal is aborted, and the pass does not
  // wait for it, as at the ceiling.
  const stopped = new Promise<never>((_resolve, reject) => {
    if (stopping === undefined) {
      return;
    }
    onStop = () => {
      controller.abort(stopping.reason);
      reject(stopping.reason);
    };
    if (stopping.aborted) {
      onStop();
      return;
    }
    stopping.addEventListener('abort', onStop, { once: true });
  });
  stopped.catch(() => undefined);
  const ceiling = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => {
      const error = new OutboxDeliveryTimeoutError(delivery.eventType, timeoutMs);
      controller.abort(error);
      reject(error);
    }, timeoutMs);
    timer.unref();
  });
  try {
    await Promise.race([
      Promise.resolve().then(() => deliver(delivery, { signal: controller.signal })),
      ceiling,
      stopped,
    ]);
  } finally {
    clearTimeout(timer);
    if (onStop !== undefined) {
      stopping?.removeEventListener('abort', onStop);
    }
  }
};
