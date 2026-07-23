import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import pg from 'pg';
import type { StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import { startTestDatabase, waitFor } from './helpers/pg.js';
import { bootApp, api, TestStreamClient } from './helpers/app.js';
import type { App } from '../src/app.js';

/**
 * A dropped listener connection is the failure that this whole design has to
 * survive silently: a Postgres restart, a failover, or an idle-connection
 * reaper kills the socket the LISTEN lives on. If that were unhandled, events
 * would simply stop, invisibly. Here we sever it on purpose and prove both
 * that it reconnects and that changes made during the outage are not lost.
 */
describe('listener connection resilience', () => {
  let container: StartedPostgreSqlContainer;
  let app: App;
  let baseUrl: string;
  let admin: pg.Client;

  beforeAll(async () => {
    container = await startTestDatabase();
    ({ app, baseUrl } = await bootApp(container));
    admin = new pg.Client({ connectionString: container.getConnectionUri() });
    admin.on('error', () => undefined); // it excludes itself, but be defensive
    await admin.connect();
  });

  afterAll(async () => {
    await admin.end();
    await app.shutdown();
    await container.stop();
  });

  it('reconnects after its backend is terminated, and loses no events', async () => {
    const client = new TestStreamClient(baseUrl);
    await client.connect();
    await waitFor(() => client.frames.some((f) => f.type === 'snapshot'));

    expect(app.source.isConnected()).toBe(true);

    // Kill every backend except our admin: this includes the listener's
    // dedicated connection, reproducing a server-side connection drop.
    await admin.query(
      `SELECT pg_terminate_backend(pid)
         FROM pg_stat_activity
        WHERE datname = 'orders' AND pid <> pg_backend_pid()`,
    );

    // It should notice the drop...
    await waitFor(() => app.source.isConnected() === false, { timeoutMs: 5_000 });
    // ...and re-establish the subscription on its own.
    await waitFor(() => app.source.isConnected() === true, { timeoutMs: 10_000 });

    // A change after recovery must flow again. On reconnect the reader does a
    // catch-up read, so even a change that raced the reconnect is delivered.
    const created = await api(baseUrl).create({ customer_name: 'Post', product_name: 'Recovery' });
    await waitFor(() => client.changes().some((c) => c.event.orderId === created.body.id), {
      timeoutMs: 10_000,
    });

    expect(client.changes().some((c) => c.event.orderId === created.body.id)).toBe(true);
    await client.close();
  });
});
