/**
 * A query result in the `QueryResult` shape of the pg driver (returned by `execute`
 * of drizzle databases and transactions over node-postgres).
 */
export interface OutboxQueryResult {
  readonly rows: readonly unknown[];
  readonly rowCount: number | null;
  readonly fields?: readonly { readonly name: string; readonly dataTypeID: number }[];
}

/**
 * Who runs the queries: a drizzle database over a pool (`drizzle(pool)`) for the relay and
 * maintenance, the caller's transaction for `enqueue`.
 *
 * Described STRUCTURALLY and with a parameter wider than `SQL`: the drizzle `SQL` class carries
 * private fields, and TypeScript compares such classes by file identity:
 * with two copies of drizzle-orm (a monorepo, ts-jest through pnpm symlinks)
 * the project's database would stop fitting the package parameter. A method, not a field,
 * for the sake of parameter bivariance.
 */
export interface OutboxExecutor {
  execute(query: string | { getSQL(): unknown }): PromiseLike<OutboxQueryResult>;
}
