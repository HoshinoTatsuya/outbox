import type { OutboxLogger } from '../types/outbox-logger.type';

/**
 * Журнал потребителя, который не бросает. Бросок журнала внутри прохода
 * оборвал бы его после доставки, но до отметок: пачка осталась бы DISPATCHING
 * и через окно перехвата ушла бы получателю повторно — и так по кругу.
 */
export function nonThrowingOutboxLogger(logger: OutboxLogger): OutboxLogger {
  return {
    log: (message) => {
      try {
        logger.log(message);
      } catch {
        // Сообщить некуда: журнал и есть канал сообщений.
      }
    },
    warn: (message) => {
      try {
        logger.warn(message);
      } catch {
        // Сообщить некуда: журнал и есть канал сообщений.
      }
    },
    error: (message, error) => {
      try {
        logger.error(message, error);
      } catch {
        // Сообщить некуда: журнал и есть канал сообщений.
      }
    },
  };
}
