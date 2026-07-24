import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import { startTestDatabase, waitFor } from './helpers/pg.js';
import { bootApp, api, TestStreamClient } from './helpers/app.js';
import type { App } from '../src/app.js';

/**
 * The headline guarantee: a client that was disconnected misses nothing.
 *
 * This is the difference between this design and a plain NOTIFY -> WebSocket
 * broadcast. Without the outbox, everything emitted while a client was away is
 * gone with no trace. With it, the client reconnects with the last seq it saw
 * and is caught up exactly.
 */
describe('gap recovery on reconnect', () => {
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

  it('replays every event missed while disconnected, in order, with no gaps', async () => {
    // Observe the live stream, capture the last seq, then disconnect.
    const first = new TestStreamClient(baseUrl);
    await first.connect();
    await waitFor(() => first.frames.some((f) => f.type === 'snapshot'));

    const seed = await api(baseUrl).create({ customer_name: 'Seed', product_name: 'Marker' });
    await waitFor(() => first.changes().some((c) => c.event.orderId === seed.body.id));
    const lastSeq = Math.max(...first.changes().map((c) => c.event.seq));
    await first.close();

    // While nobody is listening, make five changes of mixed kinds.
    const a = await api(baseUrl).create({ customer_name: 'A', product_name: 'One' });
    const b = await api(baseUrl).create({ customer_name: 'B', product_name: 'Two' });
    await api(baseUrl).patch(a.body.id, { status: 'shipped' });
    await api(baseUrl).remove(b.body.id);
    const c = await api(baseUrl).create({ customer_name: 'C', product_name: 'Three' });

    // Reconnect from the last seq seen. All five must arrive, ordered, once.
    const resumed = new TestStreamClient(baseUrl);
    await resumed.connect({ lastEventId: lastSeq });
    await waitFor(() => resumed.changes().length >= 5);

    const seqs = resumed.changes().map((c) => c.event.seq);
    expect(seqs).toHaveLength(5);
    expect(seqs).toEqual([...seqs].sort((x, y) => x - y)); // strictly ordered
    expect(new Set(seqs).size).toBe(5); // no duplicates

    const ops = resumed.changes().map((c) => `${c.event.op}:${c.event.orderId}`);
    expect(ops).toEqual([
      `INSERT:${a.body.id}`,
      `INSERT:${b.body.id}`,
      `UPDATE:${a.body.id}`,
      `DELETE:${b.body.id}`,
      `INSERT:${c.body.id}`,
    ]);
    await resumed.close();
  });

  it('does not replay history to a first-time client', async () => {
    // Generate history first.
    await api(baseUrl).create({ customer_name: 'Old', product_name: 'News' });

    const fresh = new TestStreamClient(baseUrl);
    await fresh.connect(); // no lastEventId
    await waitFor(() => fresh.frames.some((f) => f.type === 'snapshot'));
    await new Promise((r) => setTimeout(r, 300));

    // A cold client gets current state as a snapshot, not a replay of the log.
    const snapshot = fresh.frames.find((f) => f.type === 'snapshot');
    expect(snapshot).toBeDefined();
    expect(fresh.frames.some((f) => f.type === 'resumed')).toBe(false);

    // The real invariant is a seq boundary, not "zero events". Asserting an
    // empty stream would be wrong: a write committing moments before the
    // subscription attaches can still be delivered just after it, because
    // propagation is asynchronous. What must never happen is delivery of
    // anything at or below the snapshot's seq -- that would be replayed
    // history, which is exactly what a cold client must not receive.
    const snapshotSeq = (snapshot as Extract<typeof snapshot, { type: 'snapshot' }>).seq;
    const history = fresh.changes().filter((c) => c.event.seq <= snapshotSeq);
    expect(history).toHaveLength(0);
    await fresh.close();
  });
});
