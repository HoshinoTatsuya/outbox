/** What the adapter needs from pg: `query(text, values)` answering in the `QueryResult` shape (Pool, Client, PoolClient). */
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
