import type { Pool } from 'pg';
import type { Logger } from '../logger.js';

export interface PrunerOptions {
  pool: Pool;
  logger: Logger;
  retentionMinutes: number;
  intervalMs: number;
}

/**
 * Retention for the outbox.
 *
 * The outbox is an append-only log of every row change, so without pruning it
 * grows without bound -- the standard way this pattern turns into an incident
 * six months after it ships.
 *
 * The retention window is a product decision, not a cleanup detail: it is
 * exactly the longest a client may be disconnected and still be able to catch
 * up. Past it, the server tells the client to resync from a snapshot instead.
 */
export class OutboxPruner {
  private timer: NodeJS.Timeout | null = null;

  constructor(private readonly opts: PrunerOptions) {}

  start(): void {
    this.timer = setInterval(() => void this.prune(), this.opts.intervalMs);
    this.timer.unref();
  }

  stop(): void {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
  }

  async prune(): Promise<number> {
    try {
      const result = await this.opts.pool.query(
        `DELETE FROM order_events
          WHERE created_at < now() - ($1 || ' minutes')::interval`,
        [String(this.opts.retentionMinutes)],
      );
      const removed = result.rowCount ?? 0;
      if (removed > 0) {
        this.opts.logger.info({ component: 'pruner', removed }, 'pruned expired outbox events');
      }
      return removed;
    } catch (err) {
      // Retention failing is not worth taking traffic down for; it retries.
      this.opts.logger.error({ component: 'pruner', err: (err as Error).message }, 'prune failed');
      return 0;
    }
  }
}
