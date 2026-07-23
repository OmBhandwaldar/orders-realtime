import type { StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import { createApp, type App } from '../../src/app.js';
import { loadConfig } from '../../src/config.js';
import { createLogger } from '../../src/logger.js';
import type { ServerFrame } from '../../src/types.js';

/** Boot the full app against a container, on an ephemeral port. */
export async function bootApp(
  container: StartedPostgreSqlContainer,
): Promise<{ app: App; baseUrl: string }> {
  const config = loadConfig({
    DATABASE_URL: container.getConnectionUri(),
    PORT: '0',
    NODE_ENV: 'test',
    LOG_LEVEL: 'silent',
    // Tighten the sweep so completeness assertions do not wait a full second.
    SWEEP_LAG_MS: '150',
    SWEEP_INTERVAL_MS: '100',
  });
  const app = await createApp(config, createLogger('silent', false));
  const port = await app.listen(0);
  return { app, baseUrl: `http://localhost:${port}` };
}

/**
 * An SSE client that records every frame it receives, so tests can assert on
 * the exact sequence a real browser would see. Supports resuming from a given
 * seq, which is the whole point of several tests.
 */
export class TestStreamClient {
  readonly frames: ServerFrame[] = [];
  private controller = new AbortController();
  private done: Promise<void> = Promise.resolve();

  constructor(private readonly baseUrl: string) {}

  async connect(opts: { lastEventId?: number } = {}): Promise<void> {
    const url = new URL('/stream', this.baseUrl);
    if (opts.lastEventId !== undefined)
      url.searchParams.set('lastEventId', String(opts.lastEventId));

    const res = await fetch(url, {
      headers: { Accept: 'text/event-stream' },
      signal: this.controller.signal,
    });
    if (!res.ok || !res.body) throw new Error(`stream failed: HTTP ${res.status}`);

    this.done = (async () => {
      let buffer = '';
      try {
        for await (const chunk of res.body!) {
          buffer += Buffer.from(chunk).toString('utf8');
          let boundary: number;
          while ((boundary = buffer.indexOf('\n\n')) !== -1) {
            const raw = buffer.slice(0, boundary);
            buffer = buffer.slice(boundary + 2);
            const data = raw
              .split('\n')
              .filter((l) => l.startsWith('data:'))
              .map((l) => l.slice(5).trim())
              .join('');
            if (data) this.frames.push(JSON.parse(data) as ServerFrame);
          }
        }
      } catch {
        // Aborted by the test on teardown.
      }
    })();
  }

  changes() {
    return this.frames.filter(
      (f): f is Extract<ServerFrame, { type: 'change' }> => f.type === 'change',
    );
  }

  async close(): Promise<void> {
    this.controller.abort();
    await this.done;
  }
}

/** Thin REST helpers so tests read as intent, not as fetch boilerplate. */
export function api(baseUrl: string) {
  return {
    async create(body: { customer_name: string; product_name: string; status?: string }) {
      const res = await fetch(`${baseUrl}/api/orders`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
      });
      return { status: res.status, body: (await res.json()) as { id: number } };
    },
    async patch(id: number, body: Record<string, unknown>) {
      const res = await fetch(`${baseUrl}/api/orders/${id}`, {
        method: 'PATCH',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
      });
      return { status: res.status };
    },
    async remove(id: number) {
      const res = await fetch(`${baseUrl}/api/orders/${id}`, { method: 'DELETE' });
      return { status: res.status };
    },
  };
}
