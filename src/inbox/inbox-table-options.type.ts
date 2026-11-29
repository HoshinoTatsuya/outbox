import type { OutboxTimestampMode } from '../types/outbox-timestamp-mode.type';

/** The inbox table shape (`defineInboxTable`, `inboxTableSql`). */
export interface InboxTableOptions {
  readonly name: string;
  /** Postgres schema of the table; not set means by `search_path`. Inbox uses the same `schema` option. */
  readonly schema?: string;
  readonly timestamps: OutboxTimestampMode;
}
