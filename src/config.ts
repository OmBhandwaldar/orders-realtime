import { z } from 'zod';

/**
 * Environment is parsed once, at boot, and the process refuses to start if it
 * is wrong. A misconfigured retention window should fail loudly on line one --
 * not silently at 3am when the first client tries to replay.
 */
const schema = z.object({
  NODE_ENV: z.enum(['development', 'production', 'test']).default('development'),
  // 0 is valid: it asks the OS for an ephemeral port, which the tests rely on.
  PORT: z.coerce.number().int().nonnegative().default(3000),
  DATABASE_URL: z.string().url(),
  LOG_LEVEL: z.enum(['fatal', 'error', 'warn', 'info', 'debug', 'trace', 'silent']).default('info'),

  /** Postgres NOTIFY channel the trigger publishes to. */
  CHANNEL: z.string().default('order_events'),

  /**
   * How far behind the sweep reads. Must exceed the longest transaction that
   * writes to `orders`, otherwise a slow writer's event can be passed over.
   * See ARCHITECTURE.md, "sequence gaps".
   */
  SWEEP_LAG_MS: z.coerce.number().int().nonnegative().default(1_000),
  SWEEP_INTERVAL_MS: z.coerce.number().int().positive().default(1_000),

  /** Retention window. Bounds how long a client may be away and still replay. */
  RETENTION_MINUTES: z.coerce.number().int().positive().default(60),
  PRUNE_INTERVAL_MS: z.coerce.number().int().positive().default(300_000),

  /** Per-subscriber queue depth before it is dropped and told to resync. */
  MAX_SUBSCRIBER_QUEUE: z.coerce.number().int().positive().default(1_000),

  /** SSE keepalive, to survive idle-connection timeouts in proxies. */
  HEARTBEAT_MS: z.coerce.number().int().positive().default(15_000),

  /** Cap on how many events a single replay request will return. */
  MAX_REPLAY_EVENTS: z.coerce.number().int().positive().default(5_000),
});

export type Config = z.infer<typeof schema>;

export function loadConfig(env: NodeJS.ProcessEnv = process.env): Config {
  const parsed = schema.safeParse(env);
  if (!parsed.success) {
    const issues = parsed.error.issues
      .map((i) => `  ${i.path.join('.') || '(root)'}: ${i.message}`)
      .join('\n');
    throw new Error(`Invalid environment configuration:\n${issues}`);
  }
  return parsed.data;
}
