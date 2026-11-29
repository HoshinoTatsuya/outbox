/** `OutboxInbox` settings. */
export interface OutboxInboxOptions {
  /** Inbox table name (`[a-z_][a-z0-9_]*`). */
  readonly table: string;
  /** Schema; not set means the connection's `search_path`. */
  readonly schema?: string;
}
