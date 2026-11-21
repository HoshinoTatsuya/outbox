import type { OutboxTimestampMode } from '../types/outbox-timestamp-mode.type';

/** Форма таблицы inbox (`defineInboxTable`, `inboxTableSql`). */
export interface InboxTableOptions {
  readonly name: string;
  /** Схема Postgres таблицы; не задана — по `search_path`. Inbox — та же опция `schema`. */
  readonly schema?: string;
  readonly timestamps: OutboxTimestampMode;
}
