import pino from 'pino';

/**
 * Structured logging throughout -- no console.log. Every line carries the
 * component that emitted it, so the event pipeline can be traced end to end
 * (listener -> reader -> hub -> transport) by filtering one field.
 */
export function createLogger(level: string, pretty: boolean) {
  return pino({
    level,
    ...(pretty
      ? {
          transport: {
            target: 'pino-pretty',
            options: { colorize: true, translateTime: 'HH:MM:ss.l' },
          },
        }
      : {}),
  });
}

export type Logger = pino.Logger;
