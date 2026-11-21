import { type SQL, sql } from 'drizzle-orm';

import { OUTBOX_STATUS } from '../constants/outbox-status.constant';
import { OutboxConfigError } from '../errors/outbox-config.error';
import { outboxValueText } from '../errors/outbox-value-text';
import type { OutboxDeadFilter } from '../types/outbox-dead-filter.type';

/**
 * Условие на DEAD по фильтру (псевдоним `c`). Ни одного условия и нет
 * `all: true` — отказ до запроса; пустой список типов или id — тоже отказ
 * (иначе «ничего не выбрано» и «выбрать по пустому списку» читались бы
 * одинаково), id не в форме uuid — отказ. Чистая функция: CLI проверяет ею
 * фильтр до подключения.
 */
export const outboxDeadCondition = (filter: OutboxDeadFilter): SQL => {
  const parts: SQL[] = [sql`c.status = ${OUTBOX_STATUS.dead}`];
  if (filter.eventTypes !== undefined) {
    if (filter.eventTypes.length === 0) {
      throw new OutboxConfigError('eventTypes', 'пустой список типов: не задавайте его или перечислите типы');
    }
    parts.push(sql`c.event_type = ANY(${sql.param([...filter.eventTypes])}::varchar[])`);
  }
  if (filter.ids !== undefined) {
    if (filter.ids.length === 0) {
      throw new OutboxConfigError('ids', 'пустой список id');
    }
    // Негодный uuid иначе отказал бы изнутри запроса (22P02), а у CLI — кодом 1
    // («отказ базы») вместо 2 («неверный вызов»).
    const invalid = filter.ids.find(
      (id) => typeof id !== 'string' || !/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i.test(id),
    );
    if (invalid !== undefined) {
      throw new OutboxConfigError('ids', `не uuid: ${outboxValueText(invalid)}`);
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
      throw new OutboxConfigError('errorContains', 'пустая строка совпала бы с любой причиной');
    }
    parts.push(sql`strpos(c.last_error, ${filter.errorContains}) > 0`);
  }
  if (parts.length === 1 && filter.all !== true) {
    throw new OutboxConfigError(
      'filter',
      'пустой фильтр DEAD: задайте типы, id, интервал или причину, а все — только явным all: true',
    );
  }
  return sql.join(parts, sql` AND `);
};
