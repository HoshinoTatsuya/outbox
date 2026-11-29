/**
 * The full suite runs ONLY through `pnpm test` (jest-groups: groups of
 * ≤300 tests, ≤2 workers, sequentially). Plain `jest` is for one or two
 * files, and also with --maxWorkers=2.
 *
 * The process time zone is NOT UTC, while the server zone in docker is UTC: the
 * `timestamp WITHOUT time zone` columns store the wall time of the process, and only with
 * different zones is it visible that the library does not take time from the server (`now()`) and
 * reads a naive value as local. Under UTC both mistakes would be invisible;
 * that the fixture did not degenerate is asserted by the schema spec.
 */
process.env.TZ = 'Europe/Moscow';

/** @type {import('jest').Config} */
module.exports = {
  testEnvironment: 'node',
  roots: ['<rootDir>/src'],
  testMatch: ['**/*.spec.ts'],
  transform: { '^.+\\.ts$': ['ts-jest', { tsconfig: 'tsconfig.json' }] },
  // README examples import the package by name, as a consumer does (src/examples.db.spec.ts).
  moduleNameMapper: {
    '^@hoshinotatsuya/outbox$': '<rootDir>/src/index.ts',
    '^@hoshinotatsuya/outbox/(bullmq|webhook|pg)$': '<rootDir>/src/$1.ts',
  },
  maxWorkers: 2,
  // The drizzle-orm line of this run; jest.drizzle-1.config.js sets '1' (src/drizzle-line.spec.ts).
  globals: { OUTBOX_DRIZZLE_LINE: '0.45' },
  // An explicit ceiling for every test and hook: specs that wait (LISTEN, relay
  // stop, HTTP) fail as a test when they hang, instead of holding the shared run queue.
  testTimeout: 10_000,
  clearMocks: true,
  restoreMocks: true,
};
