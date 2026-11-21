/**
 * Полный набор запускается ТОЛЬКО через `pnpm test` (jest-groups: группы
 * ≤300 тестов, ≤2 воркера, последовательно). Прямой `jest` — для одного-двух
 * файлов и тоже с --maxWorkers=2.
 *
 * Зона процесса — НЕ UTC, а зона сервера в docker — UTC: колонки
 * `timestamp WITHOUT time zone` хранят стенное время процесса, и только при
 * разных зонах видно, что библиотека не берёт время у сервера (`now()`) и
 * читает naive-значение как местное. Под UTC обе ошибки были бы невидимы;
 * что фикстура не выродилась, утверждает спека схемы.
 */
process.env.TZ = 'Europe/Moscow';

/** @type {import('jest').Config} */
module.exports = {
  testEnvironment: 'node',
  roots: ['<rootDir>/src'],
  testMatch: ['**/*.spec.ts'],
  transform: { '^.+\\.ts$': ['ts-jest', { tsconfig: 'tsconfig.json' }] },
  // Примеры README импортируют пакет по имени, как потребитель (src/examples.db.spec.ts).
  moduleNameMapper: {
    '^@hoshinotatsuya/outbox$': '<rootDir>/src/index.ts',
    '^@hoshinotatsuya/outbox/(bullmq|webhook|pg)$': '<rootDir>/src/$1.ts',
  },
  maxWorkers: 2,
  // Потолок каждого теста и хука явно: спеки с ожиданием (LISTEN, остановка
  // релея, HTTP) при зависании падают тестом, а не держат общую очередь прогонов.
  testTimeout: 10_000,
  clearMocks: true,
  restoreMocks: true,
};
