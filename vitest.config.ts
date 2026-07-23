import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    // A cold run pulls the Postgres image and boots a container per file.
    testTimeout: 60_000,
    hookTimeout: 120_000,
    // Each test file gets its own throwaway database; running them in
    // parallel would multiply container startup without buying isolation we
    // do not already have.
    fileParallelism: false,
    include: ['test/**/*.test.ts'],
  },
});
