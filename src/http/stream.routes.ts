import { randomUUID } from 'node:crypto';
import { Router } from 'express';
import type { OrdersRepository } from '../db/orders.repo.js';
import type { OutboxReader } from '../events/outboxReader.js';
import type { Hub } from '../hub.js';
import type { Logger } from '../logger.js';
import { SseSubscriber, resolveResumePoint } from '../transports/sse.js';

export interface StreamDeps {
  hub: Hub;
  reader: OutboxReader;
  repo: OrdersRepository;
  logger: Logger;
  heartbeatMs: number;
}

/**
 * `GET /stream` -- the live subscription endpoint.
 *
 * The ordering below is the part that makes the guarantee hold. A client is
 * registered with the hub *before* its backlog is read, so a change committing
 * mid-catch-up is queued rather than lost. Duplicates are possible in that
 * window; the client deduplicates by `seq`, which is the cheap side of the
 * trade. Registering after the read would instead open a silent hole, and no
 * client can detect an event it never received.
 */
export function createStreamRouter(deps: StreamDeps): Router {
  const router = Router();

  router.get('/', async (req, res) => {
    const id = randomUUID();
    const resumeFrom = resolveResumePoint(req);

    SseSubscriber.writeHeaders(res);
    const subscriber = new SseSubscriber(id, res, deps.heartbeatMs);
    deps.hub.add(subscriber);

    const cleanup = () => {
      deps.hub.remove(id);
      subscriber.close('client-closed');
    };
    req.on('close', cleanup);
    res.on('error', cleanup);

    try {
      if (resumeFrom === null) {
        // A first-time client needs current state, not the history of how it
        // got there. The snapshot's `seq` anchors every later event to it.
        await sendSnapshot();
      } else {
        await replayOrResync(resumeFrom);
      }
    } catch (err) {
      deps.logger.error(
        { component: 'stream', subscriber: id, err: (err as Error).message },
        'failed to prime stream',
      );
      subscriber.send({ type: 'resync', reason: 'prime-failed' });
      cleanup();
    }

    async function sendSnapshot(): Promise<void> {
      const [orders, stats] = [await deps.repo.list(), deps.reader.stats()];
      subscriber.send({ type: 'snapshot', orders, seq: stats.emitCursor });
    }

    async function replayOrResync(since: number): Promise<void> {
      // If the client was away longer than the retention window, the events it
      // needs are gone. Say so and re-snapshot rather than quietly delivering
      // an incomplete history -- a client that believes it is caught up when
      // it is not is worse than one that knows it must start over.
      const oldest = await deps.reader.oldestAvailableSeq();
      if (oldest > 0 && since < oldest - 1) {
        deps.logger.warn(
          { component: 'stream', subscriber: id, since, oldest },
          'resume point older than retention window; sending snapshot',
        );
        subscriber.send({ type: 'resync', reason: 'resume-point-expired' });
        await sendSnapshot();
        return;
      }

      const missed = await deps.reader.replay(since);
      subscriber.send({ type: 'resumed', from: since, count: missed.length });
      for (const event of missed) subscriber.send({ type: 'change', event });

      deps.logger.info(
        { component: 'stream', subscriber: id, since, replayed: missed.length },
        'client resumed from outbox',
      );
    }
  });

  return router;
}
