import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    include: ['test/**/*.test.ts'],
    // Tests share one Postgres database and truncate it between tests,
    // so test files must not run in parallel.
    fileParallelism: false,
    testTimeout: 60_000,
    hookTimeout: 60_000,
    env: {
      DATABASE_URL: 'postgres://oneward:oneward@localhost:5433/oneward_test',
    },
  },
});
