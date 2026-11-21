import type { OutboxStatus } from './outbox-status.type';

/**
 * Строка таблицы outbox, как её отдаёт хранилище: даты — Date (naive-время —
 * как МЕСТНОЕ время процесса, тем же разбором, что у драйвера pg), payload —
 * значение, разобранное драйвером ОДИН раз (jsonb со строкой внутри остаётся
 * строкой: доставка обязана его проверить, а не получить объект, которого не
 * писали).
 */
export interface OutboxMessage {
  readonly id: string;
  readonly aggregateType: string;
  readonly aggregateId: string;
  readonly eventType: string;
  readonly payload: unknown;
  readonly status: OutboxStatus;
  readonly attempts: number;
  readonly maxAttempts: number;
  readonly nextAttemptAt: Date;
  readonly claimedAt: Date | null;
  /** Токен захвата: отметки прохода применяются только к строкам с ним. */
  readonly claimedBy: string | null;
  readonly publishedAt: Date | null;
  readonly lastError: string | null;
  readonly createdAt: Date;
  /** Заголовки события (опция `headers`); без опции или без заголовков — `null`. */
  readonly headers: Readonly<Record<string, string>> | null;
}
