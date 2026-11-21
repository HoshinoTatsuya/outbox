import { deepFreeze } from '../deep-freeze';

/** DEFAULT колонки `id`: встроенная функция PG13+ или функция расширения uuid-ossp. */
export const OUTBOX_ID_DEFAULT = {
  /** Встроенная, без расширения — для новых таблиц. */
  genRandomUuid: 'gen_random_uuid()',
  /** Расширение uuid-ossp — форма таблиц, созданных до перехода на встроенную. */
  uuidGenerateV4: 'uuid_generate_v4()',
} as const;

deepFreeze(OUTBOX_ID_DEFAULT);
