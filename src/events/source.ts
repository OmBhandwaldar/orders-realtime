import type { Pool } from 'pg';

/**
 * How the service learns that the database changed.
 *
 * This interface is the seam the whole design turns on. `PgListenSource` is
 * the LISTEN/NOTIFY implementation, appropriate at this scale. Swapping to
 * logical replication (wal2json, Debezium) at high write volume means writing
 * one more class behind this interface -- the hub, the transports, the replay
 * logic and the clients are all untouched. See ARCHITECTURE.md.
 *
 * A source deliberately reports only *that* something changed, and at which
 * sequence number. Reading the change is the OutboxReader's job. Keeping the
 * notification payload down to an integer is what makes Postgres's 8000-byte
 * NOTIFY limit irrelevant to us.
 */
export interface EventSource {
  /** Connect and begin signalling. Resolves once subscribed. */
  start(): Promise<void>;

  /** Stop signalling and release resources. Must not throw. */
  stop(): Promise<void>;

  /** Fired per change, with the outbox sequence number of that change. */
  onSignal(handler: (seq: number) => void): void;

  /**
   * Fired after the source recovers from a connection loss. Signals emitted
   * while it was down are gone, so the consumer must catch up from the outbox
   * -- this is the hook that makes a dropped connection a non-event.
   */
  onReconnect(handler: () => void): void;

  /** For /metrics and health reporting. */
  isConnected(): boolean;
}

/** Everything a source needs that is not its own concern to construct. */
export interface SourceContext {
  pool: Pool;
  channel: string;
}
