/** The logger: `console` by default. */
export interface OutboxLogger {
  log(message: string): void;
  warn(message: string): void;
  error(message: string, error?: unknown): void;
}
