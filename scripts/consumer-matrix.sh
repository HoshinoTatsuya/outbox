#!/usr/bin/env bash
# Матрица потребителей: собранный пакет (npm pack) ставится в одноразовые
# проекты с разными настройками модулей, и в каждом таблица из
# `defineOutboxTable` передаётся СОБСТВЕННЫМ функциям drizzle потребителя
# (`getTableName`, `db.insert`). Проверяются tsc и ts-jest: в реальной эксплуатации проект на
# `module: commonjs` + TypeScript 6 + ts-jest 29 падал под ts-jest TS2345
# («Property 'config' is protected…»: типы drizzle из .d.ts и .d.cts одной
# установки), а tsc на том же дереве был зелёным.
#
# Запуск: scripts/consumer-matrix.sh. Каталоги — из mkdtemp, удаляются в конце.
# Версии инструментов — как у потребителя, на котором дефект проявился.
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
import type { NodePgDatabase } from 'drizzle-orm/node-postgres';
import { defineOutboxTable, OUTBOX_TIMESTAMP, OutboxStore, OutboxInbox, OutboxWakeup } from '@hoshinotatsuya/outbox';
import { outboxBullmqPort } from '@hoshinotatsuya/outbox/bullmq';
import { outboxWebhookPort } from '@hoshinotatsuya/outbox/webhook';
import { pgExecutor, withPgTransaction } from '@hoshinotatsuya/outbox/pg';

// skipLibCheck прячет ошибки в декларациях пакета, а нерезолвящийся импорт в них
// молча становится any: тогда таблица «принимается» чем угодно. Утверждение
// ниже не компилируется, если хоть один экспорт стал any.
type IsAny<T> = 0 extends 1 & T ? true : false;
type NotAny<T> = IsAny<T> extends true ? never : true;
export const typed: [
  NotAny<typeof OutboxStore>, NotAny<typeof OutboxInbox>, NotAny<typeof OutboxWakeup>,
  NotAny<typeof outboxBullmqPort>, NotAny<typeof outboxWebhookPort>, NotAny<typeof pgExecutor>,
  NotAny<typeof withPgTransaction>, NotAny<ReturnType<typeof defineOutboxTable>>,
] = [true, true, true, true, true, true, true, true];

export const outbox = defineOutboxTable({ name: 'app_outbox', timestamps: OUTBOX_TIMESTAMP.zoned });
export const tableName: string = getTableName(outbox);
// Колонка headers — в ТИПЕ таблицы с headers: true (до 0.7.0 была только в рантайме).
export const traced = defineOutboxTable({ name: 'app_traced', timestamps: OUTBOX_TIMESTAMP.zoned, headers: true });
export const selectHeaders = (db: NodePgDatabase) => db.select({ headers: traced.headers }).from(traced);
export const insertRaw = (db: NodePgDatabase) =>
  db.insert(outbox).values({ aggregateType: 'a', aggregateId: '1', eventType: 't', payload: {}, nextAttemptAt: new Date() });
export const enqueueInTransaction = (db: NodePgDatabase) =>
  db.transaction((tx) =>
    new OutboxStore(db, { table: tableName }).enqueue(tx, [{ aggregateType: 'a', aggregateId: '1', eventType: 't', payload: {} }]),
  );
"

SPEC_TS="import { tableName } from './consumer';

it('таблица библиотеки принимается функциями drizzle потребителя', () => {
  expect(tableName).toBe('app_outbox');
});
"

failures=0
run_case() {
  local label="$1" module="$2" resolution="$3" type="$4" jest="$5"
  # Версии потребителя: по умолчанию — на которых дефект проявился; latest — последние.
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
  # ESM с nodenext требует расширение в относительном импорте; CJS-раннер jest — без него.
  if [[ "${type}" == "module" && "${resolution}" == "nodenext" ]]; then
    printf '%s' "${SPEC_TS}" | sed "s#'./consumer'#'./consumer.js'#" >"${dir}/src/consumer.spec.ts"
  else
    printf '%s' "${SPEC_TS}" >"${dir}/src/consumer.spec.ts"
  fi
  cat >"${dir}/jest.config.js" <<'JS'
module.exports = {
  testEnvironment: 'node',
  roots: ['<rootDir>/src'],
  transform: { '^.+\\.ts$': ['ts-jest', { tsconfig: 'tsconfig.json' }] },
  maxWorkers: 2,
};
JS
  (cd "${dir}" && pnpm install --prefer-offline --silent >"${dir}/install.log" 2>&1) || {
    echo "${label}: установка не прошла"; tail -5 "${dir}/install.log"; failures=$((failures + 1)); return
  }
  if (cd "${dir}" && node_modules/.bin/tsc -p tsconfig.json >"${dir}/tsc.log" 2>&1); then
    echo "${label}: tsc — зелёный"
  else
    echo "${label}: tsc — КРАСНЫЙ"; head -5 "${dir}/tsc.log"; failures=$((failures + 1))
  fi
  # Рантайм того же условия, которое выбирают декларации: import для ESM-проекта, require — для CJS.
  local runtime='const o = require("@hoshinotatsuya/outbox"); require("@hoshinotatsuya/outbox/bullmq"); require("@hoshinotatsuya/outbox/webhook"); require("@hoshinotatsuya/outbox/pg"); if (typeof o.OutboxStore !== "function") process.exit(1);'
  if [[ "${type}" == "module" ]]; then
    runtime='const o = await import("@hoshinotatsuya/outbox"); await import("@hoshinotatsuya/outbox/bullmq"); await import("@hoshinotatsuya/outbox/webhook"); await import("@hoshinotatsuya/outbox/pg"); if (typeof o.OutboxStore !== "function") process.exit(1);'
  fi
  if (cd "${dir}" && node --input-type="$([[ "${type}" == "module" ]] && echo module || echo commonjs)" -e "${runtime}" >"${dir}/runtime.log" 2>&1); then
    echo "${label}: рантайм входов — зелёный"
  else
    echo "${label}: рантайм входов — КРАСНЫЙ"; head -5 "${dir}/runtime.log"; failures=$((failures + 1))
  fi
  if [[ "${jest}" == "jest" ]]; then
    if (cd "${dir}" && node_modules/.bin/jest --maxWorkers=2 >"${dir}/jest.log" 2>&1); then
      echo "${label}: ts-jest — зелёный ($(grep -E '^Tests:' "${dir}/jest.log"))"
    else
      echo "${label}: ts-jest — КРАСНЫЙ"; grep -E 'TS[0-9]+|Tests:' "${dir}/jest.log" | head -5; failures=$((failures + 1))
    fi
  fi
}

run_case commonjs commonjs "" commonjs jest
run_case node16 node16 node16 commonjs jest
run_case nodenext nodenext nodenext commonjs jest
run_case bundler-esm esnext bundler module tsc-only
run_case nodenext-esm nodenext nodenext module tsc-only
# Последние версии: drizzle-orm и pg — latest, TypeScript 7 (компилятор на Go; ts-jest его не поддерживает — только tsc).
run_case latest-commonjs-ts7 commonjs "" commonjs tsc-only 0.45.4 8.23.1 7.0.2
run_case latest-nodenext-esm-ts7 nodenext nodenext module tsc-only 0.45.4 8.23.1 7.0.2
run_case latest-node16-ts6 node16 node16 commonjs jest 0.45.4 8.23.1 6.0.3

if [[ "${failures}" -gt 0 ]]; then
  echo "матрица потребителей: красных ${failures}"
  exit 1
fi
echo "матрица потребителей: все зелёные"
