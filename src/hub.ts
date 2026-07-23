import type { Logger } from './logger.js';
import type { OrderEvent, ServerFrame } from './types.js';

/**
 * A connected client, as the hub sees it. Both SSE and WebSocket adapt
 * themselves to this, which is why adding a transport touches no other file.
 */
export interface Subscriber {
  readonly id: string;
  readonly transport: 'sse' | 'ws';
  /** Deliver a frame. Return false if the peer's buffer is backing up. */
  send(frame: ServerFrame): boolean;
  /** Terminate the connection. Must be safe to call more than once. */
  close(reason: string): void;
}

export interface HubOptions {
  logger: Logger;
  maxQueue: number;
}

/**
 * Fan-out registry.
 *
 * The hub deliberately knows nothing about Postgres and nothing about HTTP; it
 * is the pivot between the two halves of the system. One event in, N frames
 * out, with the slow-consumer problem handled explicitly.
 */
export class Hub {
  private readonly subscribers = new Map<string, Subscriber>();
  private readonly pressure = new Map<string, number>();
  private delivered = 0;
  private dropped = 0;

  constructor(private readonly opts: HubOptions) {}

  add(subscriber: Subscriber): void {
    this.subscribers.set(subscriber.id, subscriber);
    this.pressure.set(subscriber.id, 0);
    this.opts.logger.debug(
      {
        component: 'hub',
        subscriber: subscriber.id,
        transport: subscriber.transport,
        total: this.subscribers.size,
      },
      'subscriber connected',
    );
  }

  remove(id: string): void {
    if (!this.subscribers.delete(id)) return;
    this.pressure.delete(id);
    this.opts.logger.debug(
      { component: 'hub', subscriber: id, total: this.subscribers.size },
      'subscriber disconnected',
    );
  }

  /**
   * Broadcast one change to everyone.
   *
   * A subscriber whose socket will not drain is disconnected rather than
   * buffered indefinitely. Unbounded buffering turns one slow client into an
   * out-of-memory kill for every client -- and the disconnect is not lossy,
   * because the client reconnects with its last seq and replays the gap from
   * the outbox. That safety net is what makes dropping the correct choice.
   */
  broadcast(event: OrderEvent): void {
    const frame: ServerFrame = { type: 'change', event };

    for (const subscriber of this.subscribers.values()) {
      const drained = subscriber.send(frame);
      const backlog = drained ? 0 : (this.pressure.get(subscriber.id) ?? 0) + 1;
      this.pressure.set(subscriber.id, backlog);

      if (backlog > this.opts.maxQueue) {
        this.dropped += 1;
        this.opts.logger.warn(
          { component: 'hub', subscriber: subscriber.id, backlog },
          'dropping slow subscriber; it will replay on reconnect',
        );
        subscriber.send({ type: 'resync', reason: 'slow-consumer' });
        subscriber.close('slow-consumer');
        this.remove(subscriber.id);
        continue;
      }

      this.delivered += 1;
    }
  }

  /** Used by graceful shutdown to close every stream before the socket dies. */
  closeAll(reason: string): void {
    for (const subscriber of this.subscribers.values()) {
      subscriber.send({ type: 'resync', reason });
      subscriber.close(reason);
    }
    this.subscribers.clear();
    this.pressure.clear();
  }

  stats() {
    let sse = 0;
    let ws = 0;
    for (const s of this.subscribers.values()) {
      if (s.transport === 'sse') sse += 1;
      else ws += 1;
    }
    return {
      subscribers: this.subscribers.size,
      sse,
      ws,
      delivered: this.delivered,
      dropped: this.dropped,
    };
  }
}
