import { OutboxDeliveryTimeoutError } from '../errors/outbox-delivery-timeout.error';
import type { OutboxDelivery } from '../types/outbox-delivery.type';
import type { OutboxDeliveryPort } from '../types/outbox-delivery-port.type';

/**
 * Доставка или отказ по потолку — что наступит раньше. По потолку сигнал
 * доставки прерывается, а проход её больше НЕ ждёт: ответ, который не придёт,
 * не держит проход (а single-flight — всю доставку процесса). Синхронный бросок
 * доставки — обычный отказ. Таймер снимается при любом исходе.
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
  // Остановка релея по дедлайну: сигнал доставки прерывается, и проход её не
  // ждёт — как по потолку.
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
