import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import { startTestDatabase, waitFor } from './helpers/pg.js';
import { bootApp, api, TestStreamClient } from './helpers/app.js';
import type { App } from '../src/app.js';

describe('ordering and completeness under bursts', () => {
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

  it('delivers a rapid concurrent burst without losing any event', async () => {
    const client = new TestStreamClient(baseUrl);
    await client.connect();
    await waitFor(() => client.frames.some((f) => f.type === 'snapshot'));

    // Fire 100 concurrent inserts. Concurrency is deliberate: it is exactly
    // the condition under which a naive "seq > cursor" reader loses events,
    // because seq is assigned at INSERT but rows become visible at COMMIT, and
    // those two orders diverge. Completeness here is the whole point.
    const created = await Promise.all(
      Array.from({ length: 100 }, (_, i) =>
        api(baseUrl).create({ customer_name: `Burst ${i}`, product_name: 'Widget' }),
      ),
    );
    const ids = new Set(created.map((c) => c.body.id));

    await waitFor(() => new Set(client.changes().map((c) => c.event.orderId)).size >= ids.size, {
      timeoutMs: 10_000,
    });

    const received = client.changes().filter((c) => ids.has(c.event.orderId));
    const receivedIds = new Set(received.map((c) => c.event.orderId));
    expect(receivedIds.size).toBe(ids.size); // none lost
    expect(new Set(received.map((c) => c.event.seq)).size).toBe(received.length); // no dup
    await client.close();
  });

  it('preserves per-row order even when the fast path reorders across rows', async () => {
    // The live fast path optimises for latency and may momentarily deliver seq
    // 11 before seq 10 across *different* rows. It must never reorder two
    // events of the *same* row: a row lock serialises them, so their commit
    // order -- and thus their delivery order -- is fixed. That is the ordering
    // guarantee the client actually depends on, so it is the one under test.
    const seed = await api(baseUrl).create({ customer_name: 'Row', product_name: 'Order' });
    const id = seed.body.id;

    const client = new TestStreamClient(baseUrl);
    await client.connect();
    await waitFor(() => client.frames.some((f) => f.type === 'snapshot'));

    // Sequential transitions on one row, back to back.
    for (const status of ['shipped', 'delivered', 'pending', 'shipped'] as const) {
      await api(baseUrl).patch(id, { status });
    }

    // Scoped to UPDATEs: the seed INSERT committed just before this client
    // connected, and delivery is asynchronous, so its event may legitimately
    // land just after the subscription attaches. That race is a property of a
    // push system, not a defect -- the invariant under test is the relative
    // order of the four transitions, so the INSERT is simply not part of it.
    const updatesForRow = () =>
      client.changes().filter((c) => c.event.orderId === id && c.event.op === 'UPDATE');

    await waitFor(() => updatesForRow().length >= 4);
    const forRow = updatesForRow();
    const seqs = forRow.map((c) => c.event.seq);
    expect(seqs).toEqual([...seqs].sort((a, b) => a - b)); // strictly ordered per row
    expect(forRow.map((c) => c.event.order.status)).toEqual([
      'shipped',
      'delivered',
      'pending',
      'shipped',
    ]);
    await client.close();
  });

  it('a late joiner can replay the whole burst from seq 0', async () => {
    const late = new TestStreamClient(baseUrl);
    await late.connect({ lastEventId: 0 });
    await waitFor(() => late.changes().length >= 100, { timeoutMs: 10_000 });

    const seqs = late.changes().map((c) => c.event.seq);
    expect(seqs.length).toBeGreaterThanOrEqual(100);
    expect(new Set(seqs).size).toBe(seqs.length); // no duplicates
    expect(seqs).toEqual([...seqs].sort((a, b) => a - b));
    await late.close();
  });
});
