/** Настройки `OutboxInbox`. */
export interface OutboxInboxOptions {
  /** Имя таблицы inbox (`[a-z_][a-z0-9_]*`). */
  readonly table: string;
  /** Схема; не задана — `search_path` соединения. */
  readonly schema?: string;
}
