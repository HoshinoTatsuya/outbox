import type { varchar } from 'drizzle-orm/pg-core';

import type { DefaultedColumn } from '../schema/defaulted-column.type';
import type { NotNullColumn } from '../schema/not-null-column.type';
import type { OutboxTimestampColumn } from '../schema/outbox-timestamp-column.type';

/** The columns of the inbox table as the consumer's drizzle-orm types them (see `OutboxColumns`). */
export type InboxColumns = {
  consumer: NotNullColumn<ReturnType<typeof varchar>>;
  messageId: NotNullColumn<ReturnType<typeof varchar>>;
  processedAt: DefaultedColumn<NotNullColumn<ReturnType<OutboxTimestampColumn>>>;
};
