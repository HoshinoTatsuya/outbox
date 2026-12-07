#!/usr/bin/env bash
# Consumer matrix: the built package (npm pack) is installed into throwaway
# projects with different module settings, and in each one the table from
# `defineOutboxTable` is passed to the consumer's OWN drizzle functions
# (`getTableName`, `db.insert`). tsc and ts-jest are checked: in real use a project on
# `module: commonjs` + TypeScript 6 + ts-jest 29 failed under ts-jest with TS2345
# ("Property 'config' is protected…": drizzle types from .d.ts and .d.cts of one
# installation), while tsc on the same tree was green.
#
# The `*-drizzle1` cases install drizzle-orm 1.0 (an RC, ES modules only) instead of 0.45: the consumer's own
# drizzle 1.0 types and its `drizzle({ client })` handle (the only form 1.0 reads) must be accepted by the
# package, a CommonJS project loads drizzle through Node 24 `require(esm)`, and the consumer's ts-jest needs
# drizzle's files transpiled to CommonJS (jest's CommonJS runtime cannot load ES modules).
#
# Run: scripts/consumer-matrix.sh. Directories come from mkdtemp and are removed at the end.
# Tool versions are those of the consumer where the defect showed up.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/outbox-consumers-XXXXXX")"
cleanup() {
  case "${WORK}" in
    "${TMPDIR:-/tmp}"/outbox-consumers-*) rm -rf "${WORK}" ;;
  esac
}
trap cleanup EXIT

(cd "${ROOT}" && pnpm build >/dev/null && npm pack --silent --pack-destination "${WORK}" >/dev/null)
TARBALL="$(ls "${WORK}"/hoshinotatsuya-outbox-*.tgz)"

CONSUMER_TS="import { getTableName } from 'drizzle-orm';
import { drizzle, type NodePgDatabase } from 'drizzle-orm/node-postgres';
import type { Pool } from 'pg';
import { defineOutboxTable, OUTBOX_TIMESTAMP, OutboxStore, OutboxInbox, OutboxWakeup } from '@hoshinotatsuya/outbox';
import { outboxBullmqPort } from '@hoshinotatsuya/outbox/bullmq';
import { outboxWebhookPort } from '@hoshinotatsuya/outbox/webhook';
import { pgExecutor, withPgTransaction } from '@hoshinotatsuya/outbox/pg';

// skipLibCheck hides errors in the package declarations, and an unresolved import in them
// silently becomes any: then the table is "accepted" by anything. The assertion
// below does not compile if even one export became any.
type IsAny<T> = 0 extends 1 & T ? true : false;
type NotAny<T> = IsAny<T> extends true ? never : true;
export const typed: [
  NotAny<typeof OutboxStore>, NotAny<typeof OutboxInbox>, NotAny<typeof OutboxWakeup>,
  NotAny<typeof outboxBullmqPort>, NotAny<typeof outboxWebhookPort>, NotAny<typeof pgExecutor>,
  NotAny<typeof withPgTransaction>, NotAny<ReturnType<typeof defineOutboxTable>>,
] = [true, true, true, true, true, true, true, true];

export const outbox = defineOutboxTable({ name: 'app_outbox', timestamps: OUTBOX_TIMESTAMP.zoned });
export const tableName: string = getTableName(outbox);
// The headers column is in the TYPE of a table with headers: true (before 0.7.0 it existed only at runtime).
export const traced = defineOutboxTable({ name: 'app_traced', timestamps: OUTBOX_TIMESTAMP.zoned, headers: true });
export const selectHeaders = (db: NodePgDatabase) => db.select({ headers: traced.headers }).from(traced);
export const insertRaw = (db: NodePgDatabase) =>
  db.insert(outbox).values({ aggregateType: 'a', aggregateId: '1', eventType: 't', payload: {}, nextAttemptAt: new Date() });
// The consumer's own database handle (drizzle 1.0 reads only the config form: drizzle({ client })).
export const storeOf = (pool: Pool) => new OutboxStore(drizzle({ client: pool }), { table: tableName });
export const enqueueInTransaction = (db: NodePgDatabase) =>
  db.transaction((tx) =>
    new OutboxStore(db, { table: tableName }).enqueue(tx, [{ aggregateType: 'a', aggregateId: '1', eventType: 't', payload: {} }]),
  );
"

SPEC_TS="import { tableName } from './consumer';

it('the library table is accepted by the consumer drizzle functions', () => {
  expect(tableName).toBe('app_outbox');
});
"

failures=0
run_case() {
  local label="$1" module="$2" resolution="$3" type="$4" jest="$5"
  # Consumer versions: by default those where the defect showed up; latest means the newest.
  local drizzle="${6:-0.45.2}" pg="${7:-8.21.0}" typescript="${8:-6.0.3}"
  local dir="${WORK}/${label}"
  mkdir -p "${dir}/src"
  cat >"${dir}/package.json" <<JSON
{
  "name": "consumer-${label}",
  "private": true,
  "type": "${type}",
  "dependencies": {
    "@hoshinotatsuya/outbox": "file:${TARBALL}",
    "drizzle-orm": "${drizzle}",
    "pg": "${pg}"
  },
  "devDependencies": {
    "@types/jest": "30.0.0",
    "@types/node": "24.0.15",
    "@types/pg": "8.23.1",
    "jest": "30.4.2",
    "ts-jest": "29.4.11",
    "typescript": "${typescript}"
  }
}
JSON
  local resolution_line=""
  if [[ -n "${resolution}" ]]; then
    resolution_line="\"moduleResolution\": \"${resolution}\","
  fi
  cat >"${dir}/tsconfig.json" <<JSON
{
  "compilerOptions": {
    "module": "${module}",
    ${resolution_line}
    "target": "ES2024",
    "strict": true,
    "esModuleInterop": true,
    "skipLibCheck": true,
    "types": ["jest", "node"],
    "noEmit": true
  },
  "include": ["src"]
}
JSON
  printf '%s' "${CONSUMER_TS}" >"${dir}/src/consumer.ts"
  # ESM with nodenext requires an extension in a relative import; the CJS jest runner works without it.
  if [[ "${type}" == "module" && "${resolution}" == "nodenext" ]]; then
    printf '%s' "${SPEC_TS}" | sed "s#'./consumer'#'./consumer.js'#" >"${dir}/src/consumer.spec.ts"
  else
    printf '%s' "${SPEC_TS}" >"${dir}/src/consumer.spec.ts"
  fi
  if [[ "${drizzle}" == 1.* ]]; then
    cat >"${dir}/jest.config.js" <<'JS'
// drizzle-orm 1.x ships only ES modules: its files (by their real path in the pnpm store) are
// transpiled to CommonJS without a type check; the rest of node_modules is not transformed.
const DRIZZLE_1_FILES = '/drizzle-orm@1\\.[^/]*/node_modules/drizzle-orm/';
module.exports = {
  testEnvironment: 'node',
  roots: ['<rootDir>/src'],
  transform: {
    '^.+\\.ts$': ['ts-jest', { tsconfig: 'tsconfig.json' }],
    [`${DRIZZLE_1_FILES}.+\\.js$`]: [
      'ts-jest',
      { tsconfig: { allowJs: true, isolatedModules: true, module: 'commonjs', target: 'es2023', esModuleInterop: true } },
    ],
  },
  transformIgnorePatterns: [`^(?!.*${DRIZZLE_1_FILES}).*/node_modules/`],
  maxWorkers: 2,
};
JS
  else
    cat >"${dir}/jest.config.js" <<'JS'
module.exports = {
  testEnvironment: 'node',
  roots: ['<rootDir>/src'],
  transform: { '^.+\\.ts$': ['ts-jest', { tsconfig: 'tsconfig.json' }] },
  maxWorkers: 2,
};
JS
  fi
  (cd "${dir}" && pnpm install --prefer-offline --silent >"${dir}/install.log" 2>&1) || {
    echo "${label}: install failed"; tail -5 "${dir}/install.log"; failures=$((failures + 1)); return
  }
  # The case checks the drizzle line it names: a case that silently got another version proves nothing.
  local installed
  installed="$(cd "${dir}" && node -p 'require("./node_modules/drizzle-orm/package.json").version')"
  if [[ "${installed}" != "${drizzle}" ]]; then
    echo "${label}: drizzle-orm ${installed} is installed, ${drizzle} expected"; failures=$((failures + 1)); return
  fi
  if (cd "${dir}" && node_modules/.bin/tsc -p tsconfig.json >"${dir}/tsc.log" 2>&1); then
    echo "${label}: tsc green"
  else
    echo "${label}: tsc RED"; head -5 "${dir}/tsc.log"; failures=$((failures + 1))
  fi
  # Runtime of the same condition the declarations choose: import for an ESM project, require for CJS.
  local runtime='const o = require("@hoshinotatsuya/outbox"); require("@hoshinotatsuya/outbox/bullmq"); require("@hoshinotatsuya/outbox/webhook"); require("@hoshinotatsuya/outbox/pg"); if (typeof o.OutboxStore !== "function") process.exit(1);'
  if [[ "${type}" == "module" ]]; then
    runtime='const o = await import("@hoshinotatsuya/outbox"); await import("@hoshinotatsuya/outbox/bullmq"); await import("@hoshinotatsuya/outbox/webhook"); await import("@hoshinotatsuya/outbox/pg"); if (typeof o.OutboxStore !== "function") process.exit(1);'
  fi
  if (cd "${dir}" && node --input-type="$([[ "${type}" == "module" ]] && echo module || echo commonjs)" -e "${runtime}" >"${dir}/runtime.log" 2>&1); then
    echo "${label}: entry point runtime green"
  else
    echo "${label}: entry point runtime RED"; head -5 "${dir}/runtime.log"; failures=$((failures + 1))
  fi
  if [[ "${jest}" == "jest" ]]; then
    if (cd "${dir}" && node_modules/.bin/jest --maxWorkers=2 >"${dir}/jest.log" 2>&1); then
      echo "${label}: ts-jest green ($(grep -E '^Tests:' "${dir}/jest.log"))"
    else
      echo "${label}: ts-jest RED"; grep -E 'TS[0-9]+|Tests:' "${dir}/jest.log" | head -5; failures=$((failures + 1))
    fi
  fi
}

run_case commonjs commonjs "" commonjs jest
run_case node16 node16 node16 commonjs jest
run_case nodenext nodenext nodenext commonjs jest
run_case bundler-esm esnext bundler module tsc-only
run_case nodenext-esm nodenext nodenext module tsc-only
# Newest versions: drizzle-orm and pg latest, TypeScript 7 (the Go compiler; ts-jest does not support it, tsc only).
run_case latest-commonjs-ts7 commonjs "" commonjs tsc-only 0.45.4 8.23.1 7.0.2
run_case latest-nodenext-esm-ts7 nodenext nodenext module tsc-only 0.45.4 8.23.1 7.0.2
run_case latest-node16-ts6 node16 node16 commonjs jest 0.45.4 8.23.1 6.0.3
# drizzle-orm 1.0 (RC).
run_case commonjs-drizzle1 commonjs "" commonjs jest 1.0.0-rc.6
run_case nodenext-drizzle1 nodenext nodenext commonjs jest 1.0.0-rc.6
run_case nodenext-esm-drizzle1 nodenext nodenext module tsc-only 1.0.0-rc.6

if [[ "${failures}" -gt 0 ]]; then
  echo "consumer matrix: ${failures} red"
  exit 1
fi
echo "consumer matrix: all green"
