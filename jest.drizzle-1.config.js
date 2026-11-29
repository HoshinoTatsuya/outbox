/**
 * The same suite against drizzle-orm 1.0 (test-deps/drizzle-1): `pnpm test` runs jest.config.js
 * (drizzle-orm 0.45, the root devDependency) and then this config, each through jest-groups.
 * drizzle-orm 1.0 is ESM-only; jest 30 loads it with require(esm) on Node 24.9+.
 */
const base = require('./jest.config.js');

/** @type {import('jest').Config} */
module.exports = {
  ...base,
  resolver: '<rootDir>/test-deps/drizzle-1/jest-resolver.cjs',
  // Read by src/drizzle-line.spec.ts: the run proves which drizzle-orm it really loads.
  globals: { ...base.globals, OUTBOX_DRIZZLE_LINE: '1' },
};
