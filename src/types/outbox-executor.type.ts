/**
 * Результат запроса — форма `QueryResult` драйвера pg (её отдаёт `execute`
 * базы и транзакции drizzle над node-postgres).
 */
export interface OutboxQueryResult {
  readonly rows: readonly unknown[];
  readonly rowCount: number | null;
  readonly fields?: readonly { readonly name: string; readonly dataTypeID: number }[];
}

/**
 * Кто выполняет запросы: база drizzle над пулом (`drizzle(pool)`) для релея и
 * обслуживания, транзакция вызывающего — для `enqueue`.
 *
 * Описан СТРУКТУРНО и с параметром шире `SQL`: класс `SQL` drizzle несёт
 * private-поля, и TypeScript сравнивает такие классы по идентичности файла —
 * при двух копиях drizzle-orm (монорепозиторий, ts-jest через симлинки pnpm)
 * база проекта перестала бы подходить к параметру пакета. Метод, а не поле, —
 * ради бивариантности параметра.
 */
export interface OutboxExecutor {
  execute(query: string | { getSQL(): unknown }): PromiseLike<OutboxQueryResult>;
}
