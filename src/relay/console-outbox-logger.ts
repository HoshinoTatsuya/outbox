import type { OutboxLogger } from '../types/outbox-logger.type';

/** Журнал по умолчанию — `console`. */
export const consoleOutboxLogger: OutboxLogger = {
  log: (message) => console.log(message),
  warn: (message) => console.warn(message),
  error: (message, error) => (error === undefined ? console.error(message) : console.error(message, error)),
};
