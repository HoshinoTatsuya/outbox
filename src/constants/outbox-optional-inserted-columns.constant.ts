/**
 * Колонки, которые `enqueue` пишет не всегда: `headers` — с опцией `headers`,
 * `id` — у событий с заданным id (идемпотентная запись). Потолок
 * `insertBatchSize` считается с ними: 15 колонок × пачка ≤ 65 535 параметров.
 */
export const OUTBOX_OPTIONAL_INSERTED_COLUMNS = ['headers', 'id'] as const;
