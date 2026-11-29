import type { customType } from 'drizzle-orm/pg-core';

/**
 * The type of `naiveLocalTimestamp` and `zonedTimestamp`: the column function `customType` gives for a Date in the
 * program and text, a Date or a number from the driver. Written as the consumer's `customType` result, not inferred:
 * an inferred type would be printed into the declarations with the internals of the drizzle-orm line the package
 * was built with (`ConvertCustomConfig<'', …>` of 0.45 does not exist in 1.0).
 */
export type OutboxTimestampColumn = ReturnType<
  typeof customType<{ data: Date; driverData: string | Date | number }>
>;
