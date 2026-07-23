-- The bridge: a change inside the database announces itself to the outside.
--
-- This is the whole point of the project. Nothing polls. The write itself is
-- what causes the notification, so propagation starts the instant the
-- transaction commits rather than whenever a timer next happens to fire.

CREATE OR REPLACE FUNCTION notify_order_change()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    v_seq      BIGINT;
    v_order_id INTEGER;
    v_payload  JSONB;
BEGIN
    -- plpgsql cannot COALESCE(NEW, OLD): they are record pseudo-types, not
    -- values, and only one of them is populated per operation. Branch instead.
    IF TG_OP = 'DELETE' THEN
        v_order_id := OLD.id;
        v_payload  := to_jsonb(OLD);
    ELSE
        v_order_id := NEW.id;
        v_payload  := to_jsonb(NEW);
    END IF;

    INSERT INTO order_events (op, order_id, payload)
    VALUES (TG_OP, v_order_id, v_payload)
    RETURNING seq INTO v_seq;

    -- Queued now, delivered by Postgres only if this transaction commits.
    -- A rolled-back write therefore never reaches a client -- clients cannot
    -- observe a state the database itself does not hold.
    PERFORM pg_notify('order_events', v_seq::text);

    -- AFTER triggers ignore the return value; returning the row keeps the
    -- function reusable should it ever be attached as a BEFORE trigger.
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS orders_notify_change ON orders;
CREATE TRIGGER orders_notify_change
    AFTER INSERT OR UPDATE OR DELETE ON orders
    FOR EACH ROW
    EXECUTE FUNCTION notify_order_change();
