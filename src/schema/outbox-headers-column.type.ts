import type { jsonb } from 'drizzle-orm/pg-core';

/**
 * A jsonb builder, only for the type below: `$type<T>()` is a generic method, and a type argument reaches it
 * only through an instantiation expression on a value. `declare`, so nothing exists at runtime.
 */
declare const jsonbBuilder: ReturnType<typeof jsonb>;

/** The `headers` column (`headers: true`): jsonb typed as `Record<string, string>` by the consumer's drizzle-orm. */
export type OutboxHeadersColumn = ReturnType<typeof jsonbBuilder.$type<Record<string, string>>>;
