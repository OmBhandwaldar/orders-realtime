import pg from 'pg';

const { Pool, types } = pg;

/**
 * BIGSERIAL (`seq`) arrives from the driver as a string, because a Postgres
 * bigint can exceed IEEE-754 integer precision. Our sequence would need ~9
 * quadrillion events to reach that ceiling, so parsing to number is safe and
 * spares every call site a string/number dance.
 */
types.setTypeParser(types.builtins.INT8, (value: string) => Number.parseInt(value, 10));

export function createPool(connectionString: string, onError?: (err: Error) => void): pg.Pool {
  const pool = new Pool({
    connectionString,
    max: 10,
    idleTimeoutMillis: 30_000,
    connectionTimeoutMillis: 5_000,
  });

  // An idle pooled client can emit 'error' on its own -- a Postgres restart or
  // a server-side termination reaches it with no query in flight. Without a
  // listener that becomes an unhandled 'error' and takes the process down. The
  // pool discards the broken client and reconnects on next use, so logging is
  // all that is needed here.
  pool.on('error', (err) => onError?.(err));
  return pool;
}

export type { Pool } from 'pg';
