-- The business table from the assignment brief.
--
-- `status` is TEXT + CHECK rather than an ENUM: the brief specifies a string,
-- and a CHECK constraint gives the same integrity guarantee without ENUM's
-- awkward ALTER TYPE migration path when a new status is added later.

CREATE TABLE IF NOT EXISTS orders (
    id            SERIAL PRIMARY KEY,
    customer_name TEXT        NOT NULL,
    product_name  TEXT        NOT NULL,
    status        TEXT        NOT NULL DEFAULT 'pending'
                              CHECK (status IN ('pending', 'shipped', 'delivered')),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Keep `updated_at` honest even for writes that bypass the API (psql, admin
-- tools, another service). The application must never be the only thing that
-- maintains it -- that is precisely the assumption this whole project rejects.
CREATE OR REPLACE FUNCTION touch_orders_updated_at()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS orders_touch_updated_at ON orders;
CREATE TRIGGER orders_touch_updated_at
    BEFORE UPDATE ON orders
    FOR EACH ROW
    EXECUTE FUNCTION touch_orders_updated_at();

-- A little seed data so the UI has something to show on first load.
INSERT INTO orders (customer_name, product_name, status) VALUES
    ('Ada Lovelace',    'Analytical Engine', 'pending'),
    ('Grace Hopper',    'COBOL Compiler',    'shipped'),
    ('Alan Turing',     'Bombe Machine',     'delivered'),
    ('Katherine Johnson', 'Orbital Calculator', 'pending')
ON CONFLICT DO NOTHING;
