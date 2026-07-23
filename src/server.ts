import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { createApp } from './app.js';
import { loadConfig } from './config.js';
import { createLogger } from './logger.js';

const here = path.dirname(fileURLToPath(import.meta.url));

async function main(): Promise<void> {
  const config = loadConfig();
  const logger = createLogger(config.LOG_LEVEL, config.NODE_ENV === 'development');

  const app = await createApp(config, logger, path.resolve(here, '..', 'web'));
  const port = await app.listen(config.PORT);

  logger.info(
    { component: 'server', port, url: `http://localhost:${port}` },
    'orders-realtime is up',
  );

  // SIGTERM is what Docker and Kubernetes send. Handling it means in-flight
  // clients are told to reconnect instead of having the socket yanked, so a
  // rolling deploy costs a reconnect rather than a gap in anyone's data.
  let shuttingDown = false;
  for (const signal of ['SIGTERM', 'SIGINT'] as const) {
    process.on(signal, () => {
      if (shuttingDown) return;
      shuttingDown = true;
      logger.info({ component: 'server', signal }, 'shutting down');

      void app
        .shutdown()
        .then(() => process.exit(0))
        .catch((err: Error) => {
          logger.error({ component: 'server', err: err.message }, 'error during shutdown');
          process.exit(1);
        });
    });
  }
}

main().catch((err: Error) => {
  // Config and boot failures happen before a logger may exist; stderr is the
  // only thing guaranteed to work, and a silent exit here would be baffling.
  process.stderr.write(`fatal: ${err.message}\n`);
  process.exit(1);
});
