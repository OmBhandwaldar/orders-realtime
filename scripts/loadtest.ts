/**
 * Measures propagation latency under concurrent subscribers.
 *
 *   npm run loadtest -- --clients 500 --changes 50
 *
 * The number reported is commit-to-client: the outbox records
 * `clock_timestamp()` inside the writing transaction, and each subscriber
 * stamps arrival on receipt. Both clocks are the same machine in a local run,
 * so the delta is the honest end-to-end cost of trigger -> NOTIFY -> read ->
 * fan-out -> socket, and not merely the time spent inside the Node process.
 */
export {}; // mark as a module so top-level names are file-scoped

const args = process.argv.slice(2);
const flag = (name: string, fallback: number): number => {
  const i = args.indexOf(`--${name}`);
  const value = i >= 0 ? Number(args[i + 1]) : NaN;
  return Number.isFinite(value) ? value : fallback;
};

const baseUrl = process.env['BASE_URL'] ?? 'http://localhost:3000';
const clients = flag('clients', 200);
const changes = flag('changes', 50);
const delayMs = flag('delay', 50);

const samples: number[] = [];
const controllers: AbortController[] = [];
let connected = 0;
let received = 0;

async function subscribe(): Promise<void> {
  const controller = new AbortController();
  controllers.push(controller);

  const res = await fetch(`${baseUrl}/stream`, {
    headers: { Accept: 'text/event-stream' },
    signal: controller.signal,
  });
  if (!res.ok || !res.body) throw new Error(`HTTP ${res.status}`);
  connected += 1;

  void (async () => {
    let buffer = '';
    try {
      for await (const chunk of res.body!) {
        const arrivedAt = Date.now();
        buffer += Buffer.from(chunk).toString('utf8');

        let boundary: number;
        while ((boundary = buffer.indexOf('\n\n')) !== -1) {
          const raw = buffer.slice(0, boundary);
          buffer = buffer.slice(boundary + 2);

          const line = raw.split('\n').find((l) => l.startsWith('data:'));
          if (!line) continue;

          const frame = JSON.parse(line.slice(5).trim());
          if (frame.type !== 'change') continue;

          received += 1;
          samples.push(arrivedAt - new Date(frame.event.occurredAt).getTime());
        }
      }
    } catch {
      // Aborted at teardown; not a measurement error.
    }
  })();
}

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return NaN;
  const index = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return sorted[index] as number;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function main(): Promise<void> {
  console.log(`opening ${clients} SSE subscribers against ${baseUrl}…`);
  // Connect in batches: opening hundreds of sockets in one tick just queues
  // them in the kernel and distorts the connect timing.
  for (let i = 0; i < clients; i += 50) {
    await Promise.all(
      Array.from({ length: Math.min(50, clients - i) }, () =>
        subscribe().catch((err: Error) => console.error(`  subscriber failed: ${err.message}`)),
      ),
    );
    await sleep(50);
  }
  console.log(`${connected} subscribers connected; issuing ${changes} change(s)…`);
  await sleep(500);

  const startedAt = Date.now();
  for (let i = 0; i < changes; i += 1) {
    await fetch(`${baseUrl}/api/orders`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ customer_name: `Load Test ${i}`, product_name: 'Benchmark Widget' }),
    });
    if (delayMs > 0) await sleep(delayMs);
  }

  // Let the tail drain before measuring.
  await sleep(2000);
  const elapsedSec = (Date.now() - startedAt) / 1000;

  const sorted = [...samples].sort((a, b) => a - b);
  const expected = connected * changes;

  console.log('\n--- results ---');
  console.log(`subscribers          ${connected}`);
  console.log(`changes issued       ${changes}`);
  console.log(`frames expected      ${expected}`);
  console.log(`frames received      ${received}  (${((received / expected) * 100).toFixed(2)}%)`);
  console.log(`fan-out throughput   ${Math.round(received / elapsedSec)} frames/sec`);
  console.log(`\npropagation latency, commit -> client (ms)`);
  console.log(`  p50   ${percentile(sorted, 50)}`);
  console.log(`  p95   ${percentile(sorted, 95)}`);
  console.log(`  p99   ${percentile(sorted, 99)}`);
  console.log(`  max   ${sorted.at(-1)}`);

  for (const c of controllers) c.abort();
  process.exit(0);
}

main().catch((err: Error) => {
  console.error(`loadtest failed: ${err.message}`);
  process.exit(1);
});
