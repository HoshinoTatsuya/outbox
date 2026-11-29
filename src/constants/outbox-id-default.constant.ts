import { deepFreeze } from '../deep-freeze';

/** DEFAULT of the `id` column: the PG13+ built-in function or the uuid-ossp extension function. */
export const OUTBOX_ID_DEFAULT = {
  /** Built in, without an extension: for new tables. */
  genRandomUuid: 'gen_random_uuid()',
  /** The uuid-ossp extension: the form of tables created before the switch to the built-in one. */
  uuidGenerateV4: 'uuid_generate_v4()',
} as const;

deepFreeze(OUTBOX_ID_DEFAULT);
