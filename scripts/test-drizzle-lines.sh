#!/usr/bin/env bash
# The suite twice, one run after the other, each through jest-groups and each checked for skipped tests:
# against drizzle-orm 0.45 (jest.config.js, the root devDependency) and against 1.0 (jest.drizzle-1.config.js,
# test-deps/drizzle-1). Runs inside scripts/with-pgbouncer.sh, so both use the same Postgres and pooler.
#
# drizzle-orm 1.0 is ESM-only; jest 30 loads it from CommonJS (require(esm), as Node 24 does for a consumer) only
# with vm modules enabled. The experimental warning would be printed by every worker, so it is silenced.
set -euo pipefail
jest-groups --out .jest-report.json -- node_modules/.bin/jest
jest-assert-no-skipped .jest-report.json
NODE_OPTIONS="${NODE_OPTIONS:+${NODE_OPTIONS} }--experimental-vm-modules --disable-warning=ExperimentalWarning" \
  jest-groups --out .jest-report.drizzle-1.json -- node_modules/.bin/jest --config jest.drizzle-1.config.js
jest-assert-no-skipped .jest-report.drizzle-1.json
