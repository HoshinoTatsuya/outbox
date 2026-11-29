/** Postgres limits the settings must fit in. */
export const POSTGRES_LIMIT = {
  /** Parameters in one statement (protocol: unsigned int16). */
  maxBindParameters: 65_535,
  /** int4 range: the advisory lock key, LIMIT. */
  int4Min: -2_147_483_648,
  int4Max: 2_147_483_647,
  /** Identifier length (NAMEDATALEN − 1). */
  maxIdentifierLength: 63,
  /** jsonb value ceiling (255 MB): Postgres will not accept more. */
  maxJsonbBytes: 255 * 1024 * 1024,
} as const;
