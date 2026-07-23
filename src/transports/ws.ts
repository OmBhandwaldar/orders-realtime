import type { WebSocket } from 'ws';
import type { Subscriber } from '../hub.js';
import type { ServerFrame } from '../types.js';

/**
 * WebSocket transport.
 *
 * Functionally equivalent to SSE here, and included to demonstrate that the
 * hub's `Subscriber` interface is a real abstraction rather than a claim: this
 * file is the entire cost of a second transport.
 *
 * It is the secondary option because the assignment needs no client-to-server
 * channel, and because reconnect-and-resume -- free with EventSource -- has to
 * be built by hand on top of WebSocket. Here the client passes its resume
 * point as a `?lastEventId=` query parameter at connect time.
 */
export class WsSubscriber implements Subscriber {
  readonly transport = 'ws' as const;
  private closed = false;

  constructor(
    readonly id: string,
    private readonly socket: WebSocket,
    private readonly maxBufferedBytes = 1024 * 1024,
  ) {}

  send(frame: ServerFrame): boolean {
    if (this.closed || this.socket.readyState !== this.socket.OPEN) return false;

    this.socket.send(JSON.stringify(frame));

    // `ws` always accepts the write and queues it, so unlike SSE there is no
    // false return to read backpressure from. bufferedAmount is the honest
    // signal: a client that is not draining accumulates bytes here.
    return this.socket.bufferedAmount < this.maxBufferedBytes;
  }

  close(reason: string): void {
    if (this.closed) return;
    this.closed = true;
    // 1001 "going away" -- the peer should reconnect, not treat this as fatal.
    this.socket.close(1001, reason.slice(0, 120));
  }
}
