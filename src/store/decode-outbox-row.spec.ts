import { types } from 'pg';

import { decodeTimestamp } from './decode-outbox-row';

/**
 * Время разбирается парсером драйвера. Потребитель, переопределивший его
 * глобально (`setTypeParser(1114, s => s)`), прежде получал Invalid Date
 * молча, и сравнения сроков (DEAD, перехват) становились ложными.
 */
describe('decodeTimestamp', () => {
  const TIMESTAMP = types.builtins.TIMESTAMP;

  it('парсер драйвера по умолчанию — Date', () => {
    expect(decodeTimestamp('2026-11-01 12:00:00', TIMESTAMP)).toBeInstanceOf(Date);
  });

  it('парсер переопределён и отдаёт строку — отказ с причиной, а не Invalid Date', () => {
    const original = types.getTypeParser(TIMESTAMP);
    types.setTypeParser(TIMESTAMP, (value: string) => value);
    try {
      expect(() => decodeTimestamp('2026-11-01 12:00:00', TIMESTAMP)).toThrow('парсер типа');
    } finally {
      types.setTypeParser(TIMESTAMP, original);
    }
    // Контроль: парсер восстановлен.
    expect(decodeTimestamp('2026-11-01 12:00:00', TIMESTAMP)).toBeInstanceOf(Date);
  });

  it('±infinity (число от парсера) — Date (Invalid), а не исключение', () => {
    expect(decodeTimestamp('-infinity', TIMESTAMP)?.getTime()).toBeNaN();
  });
});
