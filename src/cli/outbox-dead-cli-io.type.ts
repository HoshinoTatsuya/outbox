import type { OutboxExecutor } from '../types/outbox-executor.type';

/** The DEAD CLI environment: variables, output and the database connection (replaced in tests). */
export interface OutboxDeadCliIo {
  readonly env: Readonly<Record<string, string | undefined>>;
  readonly stdout: (line: string) => void;
  readonly stderr: (line: string) => void;
  /** An executor for a database URL and a function that closes the connection. */
  readonly connect: (url: string) => Promise<{ executor: OutboxExecutor; close(): Promise<void> }>;
}
