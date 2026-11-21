import type { OutboxExecutor } from '../types/outbox-executor.type';

/** Окружение CLI DEAD: переменные, вывод и подключение к базе (подменяются в проверках). */
export interface OutboxDeadCliIo {
  readonly env: Readonly<Record<string, string | undefined>>;
  readonly stdout: (line: string) => void;
  readonly stderr: (line: string) => void;
  /** Исполнитель по адресу базы и функция закрытия подключения. */
  readonly connect: (url: string) => Promise<{ executor: OutboxExecutor; close(): Promise<void> }>;
}
