import type { Pool } from 'pg';
import type { Order, OrderStatus } from '../types.js';

/**
 * All SQL touching `orders` lives here, so route handlers stay free of it and
 * the query surface is auditable in one place.
 *
 * Every value is bound as a parameter ($1, $2, ...). Not using an ORM removes
 * a layer that would otherwise do this for us, so it is done deliberately and
 * without exception -- no query in this file interpolates a caller's value
 * into the SQL string.
 */
export class OrdersRepository {
  constructor(private readonly pool: Pool) {}

  async list(limit = 100): Promise<Order[]> {
    const { rows } = await this.pool.query<Order>(
      'SELECT id, customer_name, product_name, status, updated_at FROM orders ORDER BY id LIMIT $1',
      [limit],
    );
    return rows;
  }

  async getById(id: number): Promise<Order | null> {
    const { rows } = await this.pool.query<Order>(
      'SELECT id, customer_name, product_name, status, updated_at FROM orders WHERE id = $1',
      [id],
    );
    return rows[0] ?? null;
  }

  async create(input: {
    customer_name: string;
    product_name: string;
    status?: OrderStatus | undefined;
  }): Promise<Order> {
    const { rows } = await this.pool.query<Order>(
      `INSERT INTO orders (customer_name, product_name, status)
       VALUES ($1, $2, COALESCE($3, 'pending'))
       RETURNING id, customer_name, product_name, status, updated_at`,
      [input.customer_name, input.product_name, input.status ?? null],
    );
    // RETURNING on a successful INSERT always yields a row.
    return rows[0] as Order;
  }

  /**
   * Partial update. COALESCE leaves an omitted field untouched, which keeps
   * this to a single statement instead of a dynamically assembled SET clause
   * -- the usual place string-built SQL creeps into a repository.
   */
  async update(
    id: number,
    patch: {
      customer_name?: string | undefined;
      product_name?: string | undefined;
      status?: OrderStatus | undefined;
    },
  ): Promise<Order | null> {
    const { rows } = await this.pool.query<Order>(
      `UPDATE orders
          SET customer_name = COALESCE($2, customer_name),
              product_name  = COALESCE($3, product_name),
              status        = COALESCE($4, status)
        WHERE id = $1
        RETURNING id, customer_name, product_name, status, updated_at`,
      [id, patch.customer_name ?? null, patch.product_name ?? null, patch.status ?? null],
    );
    return rows[0] ?? null;
  }

  async remove(id: number): Promise<boolean> {
    const result = await this.pool.query('DELETE FROM orders WHERE id = $1', [id]);
    return (result.rowCount ?? 0) > 0;
  }
}
