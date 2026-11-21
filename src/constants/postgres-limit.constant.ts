/** Пределы Postgres, в которые обязаны укладываться настройки. */
export const POSTGRES_LIMIT = {
  /** Параметров в одной инструкции (протокол: int16 без знака). */
  maxBindParameters: 65_535,
  /** Диапазон int4: ключ advisory-блокировки, LIMIT. */
  int4Min: -2_147_483_648,
  int4Max: 2_147_483_647,
  /** Длина идентификатора (NAMEDATALEN − 1). */
  maxIdentifierLength: 63,
  /** Потолок значения jsonb (255 МБ): больше Postgres не примет. */
  maxJsonbBytes: 255 * 1024 * 1024,
} as const;
