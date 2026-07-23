/**
 * The wire contract. Shared by the event pipeline, both transports, the
 * browser client and the tests, so a change to the shape of an event is a
 * compile error rather than a runtime surprise in one consumer.
 */

export const ORDER_STATUSES = ['pending', 'shipped', 'delivered'] as const;
export type OrderStatus = (typeof ORDER_STATUSES)[number];

export interface Order {
  id: number;
  customer_name: string;
  product_name: string;
  status: OrderStatus;
  /** ISO-8601. Serialised from TIMESTAMPTZ. */
  updated_at: string;
}

export type ChangeOp = 'INSERT' | 'UPDATE' | 'DELETE';

/**
 * One row change, as recorded in the `order_events` outbox.
 *
 * `seq` is the resume token: a client that reports the highest `seq` it has
 * processed can be caught up exactly from the outbox. For DELETE, `order`
 * holds the row as it was immediately before removal.
 */
export interface OrderEvent {
  seq: number;
  op: ChangeOp;
  orderId: number;
  order: Order;
  /** When the change was recorded, ISO-8601. Used for propagation timing. */
  occurredAt: string;
}

/** Frames the server can push. `event:` field of an SSE frame / `type` over WS. */
export type ServerFrame =
  | { type: 'snapshot'; orders: Order[]; seq: number }
  | { type: 'change'; event: OrderEvent }
  /** Sent before a catch-up burst, so a client can tell replay from live. */
  | { type: 'resumed'; from: number; count: number }
  | { type: 'resync'; reason: string };
