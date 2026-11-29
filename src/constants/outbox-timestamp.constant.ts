import { deepFreeze } from '../deep-freeze';

/** How time is stored in the table columns (`defineOutboxTable`, `outboxTableSql`). */
export const OUTBOX_TIMESTAMP = {
  /** `timestamp with time zone`: for new tables. */
  zoned: 'zoned',
  /**
   * `timestamp WITHOUT time zone` with the WALL time of the process zone: the form of
   * tables migrated from TypeORM; reads and writes as the pg driver does.
   */
  naiveLocal: 'naive-local',
} as const;

deepFreeze(OUTBOX_TIMESTAMP);
