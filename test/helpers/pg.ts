import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { PostgreSqlContainer, type StartedPostgreSqlContainer } from '@testcontainers/postgresql';

const here = path.dirname(fileURLToPath(import.meta.url));
const dbDir = path.resolve(here, '..', '..', 'db');

/**
 * Boots a real, throwaway Postgres and applies the project's own migrations
 * into it. The tests therefore exercise the actual trigger and outbox SQL, not
 * a mock of them -- the trigger is the load-bearing part of the system, so
 * testing against anything less would test the wrong thing. Requires only
 * Docker; `npm test` needs no other setup on any machine.
 */
export async function startTestDatabase(): Promise<StartedPostgreSqlContainer> {
  const container = await new PostgreSqlContainer('postgres:16-alpine')
    .withDatabase('orders')
    .start();

  const { Client } = await import('pg');
  const client = new Client({ connectionString: container.getConnectionUri() });
  await client.connect();
  for (const file of ['001_schema.sql', '002_outbox.sql', '003_triggers.sql']) {
    await client.query(await readFile(path.join(dbDir, file), 'utf8'));
  }
  await client.end();

  return container;
}

/** Wait for a condition, polling. Real async events need a real, bounded wait. */
export async function waitFor(
  predicate: () => boolean,
  { timeoutMs = 5_000, intervalMs = 20 } = {},
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}
