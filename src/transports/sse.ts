import type { Request, Response } from 'express';
import type { Subscriber } from '../hub.js';
import type { ServerFrame } from '../types.js';

/**
 * Server-Sent Events.
 *
 * Chosen as the primary transport because the problem is strictly one-way --
 * the server pushes, the client never speaks -- and because EventSource gives
 * two things for free that would otherwise be hand-written and subtly wrong:
 *
 *   1. Automatic reconnection with backoff.
 *   2. `Last-Event-ID`: the browser records the `id:` of the last frame it
 *      received and replays it as a request header on reconnect, unprompted.
 *
 * That second point is the whole gap-recovery mechanism. The outbox supplies
 * durable history; SSE supplies the resume token to index into it. The two
 * were designed for each other, and using them together costs almost nothing.
 */
export class SseSubscriber implements Subscriber {
  readonly transport = 'sse' as const;
  private heartbeat: NodeJS.Timeout | null = null;
  private closed = false;

  constructor(
    readonly id: string,
    private readonly res: Response,
    heartbeatMs: number,
  ) {
    this.heartbeat = setInterval(() => {
      // An SSE comment. Invisible to EventSource, but it keeps proxies and
      // load balancers from reaping a stream that is merely idle. A quiet
      // system must not look like a dead one.
      if (!this.closed) this.res.write(': keepalive\n\n');
    }, heartbeatMs);
    this.heartbeat.unref();
  }

  static writeHeaders(res: Response): void {
    res.writeHead(200, {
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'no-cache, no-transform',
      Connection: 'keep-alive',
      // Defeats proxy buffering, which otherwise holds frames back until some
      // block size is reached and destroys the "real-time" property entirely.
      'X-Accel-Buffering': 'no',
    });
    res.flushHeaders();
  }

  send(frame: ServerFrame): boolean {
    if (this.closed) return false;

    const lines: string[] = [];
    // `id:` is what the browser echoes back as Last-Event-ID. Only change
    // frames carry one: a resync or snapshot is not a position in the log.
    if (frame.type === 'change') lines.push(`id: ${frame.event.seq}`);
    lines.push(`event: ${frame.type}`);
    lines.push(`data: ${JSON.stringify(frame)}`);

    // res.write returns false when the kernel/stream buffer is full: the
    // client is not keeping up. The hub counts these and eventually drops it.
    return this.res.write(`${lines.join('\n')}\n\n`);
  }

  close(_reason: string): void {
    if (this.closed) return;
    this.closed = true;
    if (this.heartbeat) {
      clearInterval(this.heartbeat);
      this.heartbeat = null;
    }
    this.res.end();
  }
}

/**
 * Resolve where a reconnecting client wants to resume from.
 *
 * The header is set automatically by EventSource; the query parameter is the
 * manual equivalent for curl, the CLI client and the tests.
 */
export function resolveResumePoint(req: Request): number | null {
  const header = req.headers['last-event-id'];
  const raw = (Array.isArray(header) ? header[0] : header) ?? req.query['lastEventId'];
  if (typeof raw !== 'string' || raw.length === 0) return null;

  const seq = Number.parseInt(raw, 10);
  return Number.isFinite(seq) && seq >= 0 ? seq : null;
}
