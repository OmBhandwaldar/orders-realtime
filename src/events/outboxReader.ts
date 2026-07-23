import type { Pool } from 'pg';
import type { Logger } from '../logger.js';
import type { ChangeOp, Order, OrderEvent } from '../types.js';

interface OutboxRow {
  seq: number;
  op: ChangeOp;
  order_id: number;
  payload: Order;
  created_at: Date;
}

export interface OutboxReaderOptions {
  pool: Pool;
  logger: Logger;
  /** How stale an unfilled sequence hole must be before it is written off. */
  sweepLagMs: number;
  sweepIntervalMs: number;
  maxReplayEvents: number;
  onEvent: (event: OrderEvent) => void;
}

/**
 * Turns sequence-number signals into ordered, gap-free `OrderEvent`s.
 *
 * ## Why this is not just `SELECT ... WHERE seq > cursor`
 *
 * BIGSERIAL assigns `seq` when a row is INSERTed, but the row only becomes
 * visible when its transaction COMMITs -- and those two orders are not the
 * same. Two concurrent writers can take seq 10 and 11; if 11 commits first, a
 * naive reader broadcasts 11, advances its cursor to 11, and event 10 is never
 * delivered to anyone. It is a silent, load-dependent data-loss bug: invisible
 * in development, routine under concurrency.
 *
 * ## The two-tier read
 *
 * - **Fast path** (on every NOTIFY) optimises for latency: read everything
 *   above the emit cursor and push it out immediately. It may momentarily
 *   deliver 11 before 10.
 * - **Sweep** (every `sweepIntervalMs`) optimises for completeness: walk the
 *   outbox in strict `seq` order and advance a `watermark` only across a
 *   *contiguous* run. A hole stops the walk, so a straggler still gets
 *   delivered once its transaction commits and fills it.
 *
 * A hole can also be permanent: a rolled-back transaction consumes its
 * sequence number and never inserts the row. The sweep therefore steps over a
 * hole once the surrounding events are older than `sweepLagMs`, which is the
 * only thing that lag is for.
 *
 * Anything the sweep recovers has by definition already missed the fast path,
 * so events are deduplicated by `seq` before emission and clients are told to
 * apply them idempotently. The contract is at-least-once, never at-most-once:
 * a duplicate is harmless (last-write-wins on `order.id`), a lost event is not.
 */
export class OutboxReader {
  /** Highest seq handed to the hub. Not necessarily gap-free. */
  private emitCursor = 0;
  /** Highest seq below which delivery is provably complete. */
  private watermark = 0;
  /** Seqs emitted above the watermark, to suppress duplicate delivery. */
  private readonly emitted = new Set<number>();

  private sweepTimer: NodeJS.Timeout | null = null;
  private reading: Promise<void> = Promise.resolve();
  private eventsSeen = 0;

  constructor(private readonly opts: OutboxReaderOptions) {}

  /**
   * Begin from the current head of the outbox rather than from zero: on a cold
   * start, history is what `replay()` is for, not something to flood every
   * connected client with.
   */
  async start(): Promise<void> {
    const { rows } = await this.opts.pool.query<{ max: number | null }>(
      'SELECT MAX(seq) AS max FROM order_events',
    );
    const head = rows[0]?.max ?? 0;
    this.emitCursor = head;
    this.watermark = head;

    this.sweepTimer = setInterval(() => void this.sweep(), this.opts.sweepIntervalMs);
    this.sweepTimer.unref();

    this.opts.logger.info({ component: 'outbox', startingSeq: head }, 'outbox reader started');
  }

  stop(): void {
    if (this.sweepTimer) {
      clearInterval(this.sweepTimer);
      this.sweepTimer = null;
    }
  }

  /** Fast path. Called for each NOTIFY, and after a listener reconnect. */
  notify(): void {
    this.enqueue(() => this.readAhead());
  }

  /**
   * Serialise all reads. Concurrent reads would race on the cursor and produce
   * exactly the duplicate-or-skip behaviour the design exists to prevent.
   * Under a burst of notifications this also coalesces naturally: many signals
   * collapse into few queries, each returning more rows.
   */
  private enqueue(task: () => Promise<void>): void {
    this.reading = this.reading.then(task).catch((err: Error) => {
      this.opts.logger.error({ component: 'outbox', err: err.message }, 'outbox read failed');
    });
  }

  private async readAhead(): Promise<void> {
    const rows = await this.fetch(
      'SELECT * FROM order_events WHERE seq > $1 ORDER BY seq LIMIT $2',
      [this.emitCursor, this.opts.maxReplayEvents],
    );
    for (const row of rows) this.emit(row);
  }

  /** Completeness pass. See the class comment. */
  private async sweep(): Promise<void> {
    this.enqueue(async () => {
      const rows = await this.fetch(
        'SELECT * FROM order_events WHERE seq > $1 ORDER BY seq LIMIT $2',
        [this.watermark, this.opts.maxReplayEvents],
      );
      if (rows.length === 0) return;

      const staleBefore = Date.now() - this.opts.sweepLagMs;

      for (const row of rows) {
        const expected = this.watermark + 1;

        if (row.seq > expected) {
          // A hole. Either an in-flight transaction that will fill it, or an
          // aborted one that never will. Wait unless this row has sat here
          // long enough that a still-open writer is implausible.
          if (row.created_at.getTime() > staleBefore) return;
          this.opts.logger.debug(
            { component: 'outbox', from: expected, to: row.seq - 1 },
            'skipping abandoned sequence numbers (rolled-back transaction)',
          );
        }

        this.emit(row);
        this.watermark = row.seq;
      }

      // Everything at or below the watermark is settled; the dedup set only
      // needs to cover the unsettled window above it.
      for (const seq of this.emitted) {
        if (seq <= this.watermark) this.emitted.delete(seq);
      }
    });
  }

  /** Catch-up for a client that reports the last seq it processed. */
  async replay(sinceSeq: number): Promise<OrderEvent[]> {
    const rows = await this.fetch(
      'SELECT * FROM order_events WHERE seq > $1 ORDER BY seq LIMIT $2',
      [sinceSeq, this.opts.maxReplayEvents],
    );
    return rows.map(toEvent);
  }

  /** Oldest seq still replayable, so a client can be told when it is too stale. */
  async oldestAvailableSeq(): Promise<number> {
    const { rows } = await this.opts.pool.query<{ min: number | null }>(
      'SELECT MIN(seq) AS min FROM order_events',
    );
    return rows[0]?.min ?? 0;
  }

  stats() {
    return {
      emitCursor: this.emitCursor,
      watermark: this.watermark,
      /** Events delivered but not yet proven gap-free. Should hover near zero. */
      unsettled: this.emitCursor - this.watermark,
      eventsSeen: this.eventsSeen,
    };
  }

  private async fetch(sql: string, params: unknown[]): Promise<OutboxRow[]> {
    const { rows } = await this.opts.pool.query<OutboxRow>(sql, params);
    return rows;
  }

  private emit(row: OutboxRow): void {
    if (row.seq <= this.watermark || this.emitted.has(row.seq)) return;

    this.emitted.add(row.seq);
    if (row.seq > this.emitCursor) this.emitCursor = row.seq;
    this.eventsSeen += 1;

    this.opts.onEvent(toEvent(row));
  }
}

function toEvent(row: OutboxRow): OrderEvent {
  return {
    seq: row.seq,
    op: row.op,
    orderId: row.order_id,
    order: row.payload,
    occurredAt: row.created_at.toISOString(),
  };
}
