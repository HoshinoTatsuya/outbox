import type { OutboxColumns } from './outbox-columns.type';
import type { OutboxHeadersColumn } from './outbox-headers-column.type';

/** The columns of a table with `headers: true` (see `OutboxColumns`). */
export type OutboxColumnsWithHeaders = OutboxColumns & { headers: OutboxHeadersColumn };
