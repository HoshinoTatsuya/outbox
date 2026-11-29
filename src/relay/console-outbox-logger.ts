import type { OutboxLogger } from '../types/outbox-logger.type';

/** The default logger: `console`. */
export const consoleOutboxLogger: OutboxLogger = {
  log: (message) => console.log(message),
  warn: (message) => console.warn(message),
  error: (message, error) => (error === undefined ? console.error(message) : console.error(message, error)),
};
