import { types } from 'pg';

import { decodeTimestamp } from './decode-outbox-row';

/**
 * Time is parsed by the driver parser. A consumer that overrode it
 * globally (`setTypeParser(1114, s => s)`) used to get Invalid Date
 * silently, and deadline comparisons (DEAD, reclaim) became false.
 */
describe('decodeTimestamp', () => {
  const TIMESTAMP = types.builtins.TIMESTAMP;

  it('the default driver parser gives a Date', () => {
    expect(decodeTimestamp('2026-11-01 12:00:00', TIMESTAMP)).toBeInstanceOf(Date);
  });

  it('the parser is overridden and returns a string: a refusal with a reason, not Invalid Date', () => {
    const original = types.getTypeParser(TIMESTAMP);
    types.setTypeParser(TIMESTAMP, (value: string) => value);
    try {
      expect(() => decodeTimestamp('2026-11-01 12:00:00', TIMESTAMP)).toThrow('parser of type');
    } finally {
      types.setTypeParser(TIMESTAMP, original);
    }
    // Control: the parser is restored.
    expect(decodeTimestamp('2026-11-01 12:00:00', TIMESTAMP)).toBeInstanceOf(Date);
  });

  it('±infinity (a number from the parser) gives a Date (Invalid), not an exception', () => {
    expect(decodeTimestamp('-infinity', TIMESTAMP)?.getTime()).toBeNaN();
  });
});
