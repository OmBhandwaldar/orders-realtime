import { randomUUID } from 'node:crypto';
import http from 'node:http';
import express from 'express';
import { WebSocketServer } from 'ws';
import type { Config } from './config.js';
import { createPool } from './db/pool.js';
import { OrdersRepository } from './db/orders.repo.js';
import { OutboxReader } from './events/outboxReader.js';
import { OutboxPruner } from './events/pruner.js';
import { PgListenSource } from './events/pgListenSource.js';
import type { EventSource } from './events/source.js';
import { Hub } from './hub.js';
import { createHealthRouter } from './http/health.routes.js';
import { createOrdersRouter } from './http/orders.routes.js';
import { createStreamRouter } from './http/stream.routes.js';
import type { Logger } from './logger.js';
import { WsSubscriber } from './transports/ws.js';

export interface App {
  server: http.Server;
  hub: Hub;
  reader: OutboxReader;
  source: EventSource;
  repo: OrdersRepository;
  listen(port: number): Promise<number>;
  shutdown(): Promise<void>;
}

/**
 * Composition root. Every dependency is constructed here and injected, so no
 * module reaches for a global -- which is what lets the tests build a whole
 * app against a throwaway database in three lines.
 */
export async function createApp(config: Config, logger: Logger, webRoot?: string): Promise<App> {
  const pool = createPool(config.DATABASE_URL, (err) =>
    logger.warn({ component: 'pool', err: err.message }, 'idle pool client error (will reconnect)'),
  );
  const repo = new OrdersRepository(pool);
  const hub = new Hub({ logger, maxQueue: config.MAX_SUBSCRIBER_QUEUE });

  const reader = new OutboxReader({
    pool,
    logger,
    sweepLagMs: config.SWEEP_LAG_MS,
    sweepIntervalMs: config.SWEEP_INTERVAL_MS,
    maxReplayEvents: config.MAX_REPLAY_EVENTS,
    onEvent: (event) => hub.broadcast(event),
  });

  const source: EventSource = new PgListenSource({
    connectionString: config.DATABASE_URL,
    channel: config.CHANNEL,
    logger,
  });

  // A notification says only "something changed at seq N"; the reader decides
  // what to actually read. On reconnect we re-read unconditionally, because
  // notifications sent while the socket was down were never queued anywhere.
  source.onSignal(() => reader.notify());
  source.onReconnect(() => reader.notify());

  await reader.start();
  await source.start();

  const pruner = new OutboxPruner({
    pool,
    logger,
    retentionMinutes: config.RETENTION_MINUTES,
    intervalMs: config.PRUNE_INTERVAL_MS,
  });
  pruner.start();

  const app = express();
  app.use(express.json({ limit: '64kb' }));
  app.use('/api/orders', createOrdersRouter(repo));
  app.use(
    '/stream',
    createStreamRouter({ hub, reader, repo, logger, heartbeatMs: config.HEARTBEAT_MS }),
  );
  app.use(createHealthRouter({ pool, hub, reader, source, startedAt: Date.now() }));
  if (webRoot) app.use(express.static(webRoot));

  app.use(
    (err: Error, _req: express.Request, res: express.Response, _next: express.NextFunction) => {
      logger.error({ component: 'http', err: err.message }, 'unhandled request error');
      res.status(500).json({ error: 'internal server error' });
    },
  );

  const server = http.createServer(app);
  const wss = new WebSocketServer({ server, path: '/ws' });

  wss.on('connection', (socket, req) => {
    const id = randomUUID();
    const subscriber = new WsSubscriber(id, socket);
    hub.add(subscriber);

    socket.on('close', () => hub.remove(id));
    socket.on('error', () => hub.remove(id));

    void primeWsClient();

    async function primeWsClient(): Promise<void> {
      try {
        const url = new URL(req.url ?? '/ws', 'http://localhost');
        const raw = url.searchParams.get('lastEventId');
        const since = raw === null ? null : Number.parseInt(raw, 10);

        if (since === null || !Number.isFinite(since)) {
          subscriber.send({
            type: 'snapshot',
            orders: await repo.list(),
            seq: reader.stats().emitCursor,
          });
          return;
        }
        for (const event of await reader.replay(since)) {
          subscriber.send({ type: 'change', event });
        }
      } catch (err) {
        logger.error(
          { component: 'ws', subscriber: id, err: (err as Error).message },
          'failed to prime ws client',
        );
        subscriber.send({ type: 'resync', reason: 'prime-failed' });
      }
    }
  });

  return {
    server,
    hub,
    reader,
    source,
    repo,

    listen(port: number): Promise<number> {
      return new Promise((resolve, reject) => {
        server.once('error', reject);
        server.listen(port, () => {
          const address = server.address();
          resolve(typeof address === 'object' && address !== null ? address.port : port);
        });
      });
    },

    /**
     * Shutdown order is deliberate: stop taking in changes, tell every client
     * to reconnect elsewhere, then release the database. Reversing it would
     * emit events to sockets that are already gone.
     */
    async shutdown(): Promise<void> {
      pruner.stop();
      reader.stop();
      await source.stop();
      hub.closeAll('server-shutdown');
      wss.close();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      await pool.end();
    },
  };
}
