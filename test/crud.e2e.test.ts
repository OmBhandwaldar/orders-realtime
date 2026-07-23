import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import { startTestDatabase, waitFor } from './helpers/pg.js';
import { bootApp, api, TestStreamClient } from './helpers/app.js';
import type { App } from '../src/app.js';

/**
 * The core promise of the system: a change to the table reaches a connected
 * client, for every kind of change. DELETE is called out on its own because it
 * is exactly the case that `updated_at`-polling designs cannot see -- a deleted
 * row has no timestamp left to poll.
 */
describe('change propagation', () => {
  let container: StartedPostgreSqlContainer;
  let app: App;
  let baseUrl: string;

  beforeAll(async () => {
    container = await startTestDatabase();
    ({ app, baseUrl } = await bootApp(container));
  });

  afterAll(async () => {
    await app.shutdown();
    await container.stop();
  });

  it('sends a snapshot on connect, then live inserts', async () => {
    const client = new TestStreamClient(baseUrl);
    await client.connect();
    await waitFor(() => client.frames.some((f) => f.type === 'snapshot'));

    const { status, body } = await api(baseUrl).create({
      customer_name: 'Ada',
      product_name: 'Engine',
    });
    expect(status).toBe(201);

    await waitFor(() => client.changes().some((c) => c.event.orderId === body.id));
    const change = client.changes().find((c) => c.event.orderId === body.id);
    expect(change?.event.op).toBe('INSERT');
    expect(change?.event.order.customer_name).toBe('Ada');
    await client.close();
  });

  it('propagates an update with the new values', async () => {
    const created = await api(baseUrl).create({ customer_name: 'Grace', product_name: 'Compiler' });

    const client = new TestStreamClient(baseUrl);
    await client.connect();
    await waitFor(() => client.frames.some((f) => f.type === 'snapshot'));

    await api(baseUrl).patch(created.body.id, { status: 'shipped' });

    await waitFor(() =>
      client.changes().some((c) => c.event.orderId === created.body.id && c.event.op === 'UPDATE'),
    );
    const change = client
      .changes()
      .find((c) => c.event.op === 'UPDATE' && c.event.orderId === created.body.id);
    expect(change?.event.order.status).toBe('shipped');
    await client.close();
  });

  it('propagates a delete, carrying the removed row', async () => {
    const created = await api(baseUrl).create({ customer_name: 'Alan', product_name: 'Bombe' });

    const client = new TestStreamClient(baseUrl);
    await client.connect();
    await waitFor(() => client.frames.some((f) => f.type === 'snapshot'));

    await api(baseUrl).remove(created.body.id);

    await waitFor(() =>
      client.changes().some((c) => c.event.orderId === created.body.id && c.event.op === 'DELETE'),
    );
    const change = client
      .changes()
      .find((c) => c.event.op === 'DELETE' && c.event.orderId === created.body.id);
    // The payload is the pre-delete row image, so a client can reconcile even
    // an order it never saw created.
    expect(change?.event.order.customer_name).toBe('Alan');
    await client.close();
  });
});
