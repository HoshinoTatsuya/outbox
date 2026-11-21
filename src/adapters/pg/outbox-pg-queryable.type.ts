/** То, что адаптеру нужно от pg: `query(text, values)` с ответом формы `QueryResult` (Pool, Client, PoolClient). */
export interface OutboxPgQueryable {
  query(
    text: string,
    values?: unknown[],
  ): Promise<{
    readonly rows: unknown[];
    readonly rowCount: number | null;
    readonly fields?: ReadonlyArray<{ readonly name: string; readonly dataTypeID: number }>;
  }>;
}
