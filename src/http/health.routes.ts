import { Router } from 'express';
import type { Pool } from 'pg';
import type { EventSource } from '../events/source.js';
import type { OutboxReader } from '../events/outboxReader.js';
import type { Hub } from '../hub.js';

export interface HealthDeps {
  pool: Pool;
  hub: Hub;
  reader: OutboxReader;
  source: EventSource;
  startedAt: number;
}

export function createHealthRouter(deps: HealthDeps): Router {
  const router = Router();

  /**
   * Liveness AND subscription health. Reporting "up" while the listener is
   * disconnected would be the worst possible lie for this service: the process
   * answers requests perfectly while silently serving frozen data to every
   * client. An orchestrator must be able to see that.
   */
  router.get('/healthz', async (_req, res) => {
    let dbReachable = true;
    try {
      await deps.pool.query('SELECT 1');
    } catch {
      dbReachable = false;
    }

    const listening = deps.source.isConnected();
    const healthy = dbReachable && listening;

    res.status(healthy ? 200 : 503).json({
      status: healthy ? 'ok' : 'degraded',
      db: dbReachable ? 'reachable' : 'unreachable',
      listener: listening ? 'subscribed' : 'disconnected',
      uptimeSeconds: Math.round((Date.now() - deps.startedAt) / 1000),
    });
  });

  router.get('/metrics', (_req, res) => {
    const reader = deps.reader.stats();
    res.json({
      hub: deps.hub.stats(),
      outbox: reader,
      listener: { connected: deps.source.isConnected() },
      uptimeSeconds: Math.round((Date.now() - deps.startedAt) / 1000),
      memoryMb: Math.round(process.memoryUsage().heapUsed / 1024 / 1024),
    });
  });

  return router;
}
