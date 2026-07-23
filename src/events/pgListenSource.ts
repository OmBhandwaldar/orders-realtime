import pg from 'pg';
import type { EventSource } from './source.js';
import type { Logger } from '../logger.js';

const { Client } = pg;

export interface PgListenSourceOptions {
  connectionString: string;
  channel: string;
  logger: Logger;
  /** Backoff bounds for reconnection. Exposed for tests. */
  minBackoffMs?: number;
  maxBackoffMs?: number;
}

/**
 * Postgres LISTEN/NOTIFY as an EventSource.
 *
 * The connection here is a dedicated `Client`, never one borrowed from the
 * pool. A pooled connection can be reclaimed and reset between queries, which
 * silently discards the LISTEN registration: the process keeps running, the
 * health check keeps passing, and events simply stop arriving. That failure is
 * invisible until someone notices stale data, so it is worth the extra socket.
 */
export class PgListenSource implements EventSource {
  private client: pg.Client | null = null;
  private signalHandlers: Array<(seq: number) => void> = [];
  private reconnectHandlers: Array<() => void> = [];
  private connected = false;
  private stopping = false;
  private attempt = 0;
  private reconnectTimer: NodeJS.Timeout | null = null;

  private readonly minBackoffMs: number;
  private readonly maxBackoffMs: number;

  constructor(private readonly opts: PgListenSourceOptions) {
    this.minBackoffMs = opts.minBackoffMs ?? 250;
    this.maxBackoffMs = opts.maxBackoffMs ?? 10_000;
  }

  onSignal(handler: (seq: number) => void): void {
    this.signalHandlers.push(handler);
  }

  onReconnect(handler: () => void): void {
    this.reconnectHandlers.push(handler);
  }

  isConnected(): boolean {
    return this.connected;
  }

  async start(): Promise<void> {
    this.stopping = false;
    await this.connect();
  }

  async stop(): Promise<void> {
    this.stopping = true;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    this.connected = false;
    const client = this.client;
    this.client = null;
    if (client) {
      // A socket torn down during shutdown is expected, not an incident.
      await client.end().catch(() => undefined);
    }
  }

  private async connect(): Promise<void> {
    const client = new Client({ connectionString: this.opts.connectionString });

    // 'error' on an idle listening connection is how a Postgres restart, a
    // failover or an idle-connection reaper reaches us. Without this handler
    // the event would be an unhandled 'error' and take the process down.
    //
    // Handlers are bound to *this* client instance. A dying socket often emits
    // both 'error' and 'end', and can emit again after we have already moved
    // on to a fresh connection; the identity check makes loss handling
    // idempotent and stops a stale event from tearing down a healthy reconnect.
    // The handlers are never removed, so a late error is always swallowed here
    // rather than surfacing as an unhandled exception.
    client.on('error', (err) => this.handleConnectionLoss(client, err));
    client.on('end', () => this.handleConnectionLoss(client, new Error('connection ended')));

    client.on('notification', (msg) => {
      if (msg.channel !== this.opts.channel) return;
      const seq = Number.parseInt(msg.payload ?? '', 10);
      if (!Number.isFinite(seq)) {
        this.opts.logger.warn(
          { component: 'listener', payload: msg.payload },
          'unparseable notification payload',
        );
        return;
      }
      for (const handler of this.signalHandlers) handler(seq);
    });

    await client.connect();
    // Identifier is from validated config, not user input, but quote it anyway
    // -- parameters are not allowed in LISTEN, so this is the only safe form.
    await client.query(`LISTEN ${quoteIdent(this.opts.channel)}`);

    this.client = client;
    this.connected = true;
    const reconnected = this.attempt > 0;
    this.attempt = 0;

    this.opts.logger.info(
      { component: 'listener', channel: this.opts.channel, reconnected },
      reconnected ? 'listener reconnected' : 'listening for database changes',
    );

    // Any notification sent while we were disconnected is gone. Tell the
    // consumer so it can re-read the outbox and close the hole.
    if (reconnected) {
      for (const handler of this.reconnectHandlers) handler();
    }
  }

  private handleConnectionLoss(client: pg.Client, err: Error): void {
    // Ignore events from a client we have already replaced or shut down; only
    // the live connection's failure should trigger a reconnect.
    if (this.stopping || this.client !== client) return;

    this.connected = false;
    this.client = null;

    this.opts.logger.error({ component: 'listener', err: err.message }, 'listener connection lost');
    this.scheduleReconnect();
  }

  private scheduleReconnect(): void {
    if (this.stopping || this.reconnectTimer) return;

    // Exponential backoff with full jitter. The jitter matters: without it a
    // fleet of instances that lost the database together would reconnect in
    // lockstep and hammer it at the exact moment it is least able to cope.
    const ceiling = Math.min(this.maxBackoffMs, this.minBackoffMs * 2 ** this.attempt);
    const delay = Math.random() * ceiling;
    this.attempt += 1;

    this.opts.logger.warn(
      { component: 'listener', attempt: this.attempt, delayMs: Math.round(delay) },
      'scheduling listener reconnect',
    );

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      void this.connect().catch((err: Error) => {
        this.opts.logger.error(
          { component: 'listener', err: err.message },
          'listener reconnect failed',
        );
        this.scheduleReconnect();
      });
    }, delay);
    this.reconnectTimer.unref();
  }
}

function quoteIdent(ident: string): string {
  return `"${ident.replace(/"/g, '""')}"`;
}
