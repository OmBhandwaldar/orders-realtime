/**
 * Generates realistic churn against the orders table so the stream has
 * something to show.
 *
 *   npm run simulate                       # 20 changes, 400ms apart
 *   npm run simulate -- --count 5 --delay 0
 *
 * Writes go through the REST API, but nothing about the propagation path
 * depends on that -- the same events would be produced by psql or any other
 * client of the database.
 */
export {}; // mark as a module so top-level names are file-scoped

const args = process.argv.slice(2);
const flag = (name: string, fallback: number): number => {
  const i = args.indexOf(`--${name}`);
  const value = i >= 0 ? Number(args[i + 1]) : NaN;
  return Number.isFinite(value) ? value : fallback;
};

const baseUrl = process.env['BASE_URL'] ?? 'http://localhost:3000';
const count = flag('count', 20);
const delayMs = flag('delay', 400);

const customers = [
  'Ada Lovelace',
  'Grace Hopper',
  'Radia Perlman',
  'Barbara Liskov',
  'Karen Spärck Jones',
  'Frances Allen',
];
const products = [
  'Mechanical Keyboard',
  'Standing Desk',
  'Noise-Cancelling Headphones',
  'Ultrawide Monitor',
  'Ergonomic Chair',
];
const statuses = ['pending', 'shipped', 'delivered'] as const;

const pick = <T>(items: readonly T[]): T => items[Math.floor(Math.random() * items.length)] as T;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function api<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${baseUrl}${path}`, {
    ...init,
    headers: { 'Content-Type': 'application/json', ...(init?.headers ?? {}) },
  });
  if (!res.ok) throw new Error(`${init?.method ?? 'GET'} ${path} -> HTTP ${res.status}`);
  return res.status === 204 ? (undefined as T) : ((await res.json()) as T);
}

async function main(): Promise<void> {
  console.log(`simulating ${count} change(s) against ${baseUrl}, ${delayMs}ms apart`);

  for (let i = 0; i < count; i += 1) {
    const { orders } = await api<{ orders: Array<{ id: number }> }>('/api/orders');
    // Weighted toward inserts/updates: deleting everything makes for a dull
    // demo, and an empty table has nothing left to update.
    const roll = Math.random();
    const action = orders.length < 3 || roll < 0.4 ? 'insert' : roll < 0.85 ? 'update' : 'delete';

    if (action === 'insert') {
      const order = await api<{ id: number }>('/api/orders', {
        method: 'POST',
        body: JSON.stringify({ customer_name: pick(customers), product_name: pick(products) }),
      });
      console.log(`  INSERT order ${order.id}`);
    } else {
      const target = pick(orders);
      if (action === 'update') {
        await api(`/api/orders/${target.id}`, {
          method: 'PATCH',
          body: JSON.stringify({ status: pick(statuses) }),
        });
        console.log(`  UPDATE order ${target.id}`);
      } else {
        await api(`/api/orders/${target.id}`, { method: 'DELETE' });
        console.log(`  DELETE order ${target.id}`);
      }
    }

    if (delayMs > 0 && i < count - 1) await sleep(delayMs);
  }
  console.log('done');
}

main().catch((err: Error) => {
  console.error(`simulate failed: ${err.message}`);
  process.exit(1);
});
