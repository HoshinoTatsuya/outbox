import { type SQL, sql } from 'drizzle-orm';

import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';
import { outboxValueText } from '../errors/outbox-value-text';
import type { OutboxDeadFilter } from '../types/outbox-dead-filter.type';

/**
 * A DEAD condition from a filter (alias `c`). No condition at all and no
 * `all: true` is refused before the query; an empty type or id list is refused too
 * (otherwise "nothing selected" and "select by an empty list" would read
 * the same), an id not in uuid form is refused. A pure function: the CLI checks the
 * filter with it before connecting.
 */
export const outboxDeadCondition = (filter: OutboxDeadFilter): SQL => {
  const parts: SQL[] = [sql`c.status = ${OUTBOX_STATUS.dead}`];
  if (filter.eventTypes !== undefined) {
    if (filter.eventTypes.length === 0) {
      throw new OutboxConfigError('eventTypes', 'empty type list: leave it unset or list the types');
    }
    parts.push(sql`c.event_type = ANY(${sql.param([...filter.eventTypes])}::varchar[])`);
  }
  if (filter.ids !== undefined) {
    if (filter.ids.length === 0) {
      throw new OutboxConfigError('ids', 'empty id list');
    }
    // An invalid uuid would otherwise fail from inside the query (22P02), and the CLI would exit with code 1
    // ("database failure") instead of 2 ("invalid invocation").
    const invalid = filter.ids.find(
      (id) => typeof id !== 'string' || !/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i.test(id),
    );
    if (invalid !== undefined) {
      throw new OutboxConfigError('ids', `not a uuid: ${outboxValueText(invalid)}`);
    }
    parts.push(sql`c.id = ANY(${sql.param([...filter.ids])}::uuid[])`);
  }
  if (filter.createdFrom !== undefined) {
    parts.push(sql`c.created_at >= ${filter.createdFrom}`);
  }
  if (filter.createdBefore !== undefined) {
    parts.push(sql`c.created_at < ${filter.createdBefore}`);
  }
  if (filter.errorContains !== undefined) {
    if (filter.errorContains.length === 0) {
      throw new OutboxConfigError('errorContains', 'an empty string would match any reason');
    }
    parts.push(sql`strpos(c.last_error, ${filter.errorContains}) > 0`);
  }
  if (parts.length === 1 && filter.all !== true) {
    throw new OutboxConfigError(
      'filter',
      'empty DEAD filter: set types, ids, an interval or a reason, and all of them only with an explicit all: true',
    );
  }
  return sql.join(parts, sql` AND `);
};
