-- Transactional outbox.
--
-- Every change to `orders` appends a durable, ordered row here in the SAME
-- transaction as the change itself. Two consequences, both load-bearing:
--
--   1. NOTIFY carries only `seq` (a number), never the row. Postgres caps
--      notification payloads at 8000 bytes; by keeping the payload tiny that
--      ceiling stops being a design constraint at all.
--
--   2. Events outlive the moment they were emitted. A client that was
--      disconnected can ask "give me everything after seq N" and catch up.
--      Without this table, NOTIFY is fire-and-forget: anything sent while a
--      client was away is gone forever, silently.

CREATE TABLE IF NOT EXISTS order_events (
    seq        BIGSERIAL   PRIMARY KEY,
    op         TEXT        NOT NULL CHECK (op IN ('INSERT', 'UPDATE', 'DELETE')),
    order_id   INTEGER     NOT NULL,
    -- Full row image. For DELETE this is the OLD row, so a client that has
    -- never seen the order still learns enough to reconcile its local state.
    payload    JSONB       NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- Replay path: WHERE seq > $1 ORDER BY seq. Served by the primary key.

-- Reconciliation sweep and the retention pruner both filter on created_at.
--
-- clock_timestamp() (not now()) is deliberate: now() is the transaction start
-- time, so a long transaction would stamp its events in the past and the
-- lagged sweep could skip them. clock_timestamp() is the actual wall clock at
-- INSERT, which is what the sweep's "older than 1 second" test needs.
CREATE INDEX IF NOT EXISTS order_events_created_at_idx
    ON order_events (created_at);
