import { Router } from 'express';
import { z } from 'zod';
import type { OrdersRepository } from '../db/orders.repo.js';
import { ORDER_STATUSES } from '../types.js';

const createSchema = z.object({
  customer_name: z.string().min(1).max(200),
  product_name: z.string().min(1).max(200),
  status: z.enum(ORDER_STATUSES).optional(),
});

const updateSchema = createSchema.partial().refine((v) => Object.keys(v).length > 0, {
  message: 'at least one field must be provided',
});

const idSchema = z.coerce.number().int().positive();

/**
 * Ordinary CRUD over `orders`.
 *
 * Worth being clear about what this is for: it is a convenience for generating
 * changes, not part of the real-time path. These handlers never touch the hub
 * and never push anything to a client. They write to Postgres and return; the
 * trigger is what notices, and every connected client is updated by the same
 * code path whether the write came from here, from psql, or from a completely
 * separate service. That independence is the property being demonstrated.
 */
export function createOrdersRouter(repo: OrdersRepository): Router {
  const router = Router();

  router.get('/', async (_req, res, next) => {
    try {
      res.json({ orders: await repo.list() });
    } catch (err) {
      next(err);
    }
  });

  router.get('/:id', async (req, res, next) => {
    try {
      const id = idSchema.safeParse(req.params.id);
      if (!id.success) return res.status(400).json({ error: 'invalid id' });

      const order = await repo.getById(id.data);
      if (!order) return res.status(404).json({ error: 'order not found' });
      return res.json(order);
    } catch (err) {
      return next(err);
    }
  });

  router.post('/', async (req, res, next) => {
    try {
      const parsed = createSchema.safeParse(req.body);
      if (!parsed.success) {
        return res.status(400).json({ error: 'invalid body', issues: parsed.error.issues });
      }
      return res.status(201).json(await repo.create(parsed.data));
    } catch (err) {
      return next(err);
    }
  });

  router.patch('/:id', async (req, res, next) => {
    try {
      const id = idSchema.safeParse(req.params.id);
      if (!id.success) return res.status(400).json({ error: 'invalid id' });

      const parsed = updateSchema.safeParse(req.body);
      if (!parsed.success) {
        return res.status(400).json({ error: 'invalid body', issues: parsed.error.issues });
      }

      const order = await repo.update(id.data, parsed.data);
      if (!order) return res.status(404).json({ error: 'order not found' });
      return res.json(order);
    } catch (err) {
      return next(err);
    }
  });

  router.delete('/:id', async (req, res, next) => {
    try {
      const id = idSchema.safeParse(req.params.id);
      if (!id.success) return res.status(400).json({ error: 'invalid id' });

      const removed = await repo.remove(id.data);
      if (!removed) return res.status(404).json({ error: 'order not found' });
      return res.status(204).end();
    } catch (err) {
      return next(err);
    }
  });

  return router;
}
