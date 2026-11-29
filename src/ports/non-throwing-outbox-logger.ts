import type { OutboxLogger } from '../types/outbox-logger.type';

/**
 * The consumer's logger that does not throw. A logger throw inside a pass
 * would cut it off after delivery but before the marks: the batch would stay DISPATCHING
 * and after the reclaim window would go to the receiver again, and so on in a loop.
 */
export function nonThrowingOutboxLogger(logger: OutboxLogger): OutboxLogger {
  return {
    log: (message) => {
      try {
        logger.log(message);
      } catch {
        // Nowhere to report: the logger is the reporting channel.
      }
    },
    warn: (message) => {
      try {
        logger.warn(message);
      } catch {
        // Nowhere to report: the logger is the reporting channel.
      }
    },
    error: (message, error) => {
      try {
        logger.error(message, error);
      } catch {
        // Nowhere to report: the logger is the reporting channel.
      }
    },
  };
}
