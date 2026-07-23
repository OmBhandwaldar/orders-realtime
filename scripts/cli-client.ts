/**
 * Terminal client. Consumes the same /stream endpoint as the browser.
 *
 *   npm run client                     # snapshot, then live
 *   npm run client -- --last-event-id 12   # resume, replaying anything missed
 *   npm run client -- --transport ws
 *
 * Exists to make gap recovery demonstrable without a browser: kill it, change
 * some rows, restart it with the last seq it printed, and watch the events it
 * missed arrive before the live stream resumes.
 */
import { WebSocket } from 'ws';
import type { ServerFrame } from '../src/types.js';

const args = process.argv.slice(2);
const flag = (name: string): string | undefined => {
  const i = args.indexOf(`--${name}`);
  return i >= 0 ? args[i + 1] : undefined;
};

const baseUrl = flag('url') ?? 'http://localhost:3000';
const transport = flag('transport') ?? 'sse';
const lastEventId = flag('last-event-id');

const colors = {
  INSERT: '\x1b[32m',
  UPDATE: '\x1b[34m',
  DELETE: '\x1b[31m',
  reset: '\x1b[0m',
  dim: '\x1b[2m',
  bold: '\x1b[1m',
};

function renderFrame(frame: ServerFrame): void {
  switch (frame.type) {
    case 'snapshot':
      console.log(
        `${colors.bold}snapshot${colors.reset} ${colors.dim}at seq ${frame.seq}${colors.reset}`,
      );
      for (const o of frame.orders) {
        console.log(
          `  ${String(o.id).padStart(3)}  ${o.customer_name.padEnd(20)} ${o.product_name.padEnd(22)} ${o.status}`,
        );
      }
      console.log(`${colors.dim}--- live ---${colors.reset}`);
      break;

    case 'resumed':
      console.log(
        `${colors.bold}resumed${colors.reset} from seq ${frame.from} ${colors.dim}(${frame.count} event(s) missed while disconnected)${colors.reset}`,
      );
      break;

    case 'change': {
      const { seq, op, orderId, order } = frame.event;
      const color = colors[op];
      console.log(
        `${colors.dim}seq ${String(seq).padStart(4)}${colors.reset}  ${color}${op.padEnd(6)}${colors.reset}  ` +
          `order ${String(orderId).padStart(3)}  ${order.customer_name.padEnd(20)} ${order.product_name.padEnd(22)} ${order.status}`,
      );
      break;
    }

    case 'resync':
      console.log(`${colors.dim}server requested resync: ${frame.reason}${colors.reset}`);
      break;
  }
}

async function runSse(): Promise<void> {
  const url = new URL('/stream', baseUrl);
  if (lastEventId) url.searchParams.set('lastEventId', lastEventId);

  console.log(`${colors.dim}connecting to ${url} (sse)${colors.reset}`);
  const res = await fetch(url, { headers: { Accept: 'text/event-stream' } });
  if (!res.ok || !res.body) throw new Error(`stream failed: HTTP ${res.status}`);

  // Minimal SSE parser: frames are separated by a blank line, and we only
  // need the `data:` field since the payload repeats the frame type.
  let buffer = '';
  for await (const chunk of res.body) {
    buffer += Buffer.from(chunk).toString('utf8');

    let boundary: number;
    while ((boundary = buffer.indexOf('\n\n')) !== -1) {
      const raw = buffer.slice(0, boundary);
      buffer = buffer.slice(boundary + 2);

      const data = raw
        .split('\n')
        .filter((line) => line.startsWith('data:'))
        .map((line) => line.slice(5).trim())
        .join('');
      if (data) renderFrame(JSON.parse(data) as ServerFrame);
    }
  }
  console.log(`${colors.dim}stream closed${colors.reset}`);
}

function runWs(): Promise<void> {
  return new Promise((resolve, reject) => {
    const url = new URL('/ws', baseUrl.replace(/^http/, 'ws'));
    if (lastEventId) url.searchParams.set('lastEventId', lastEventId);

    console.log(`${colors.dim}connecting to ${url} (ws)${colors.reset}`);
    const socket = new WebSocket(url);
    socket.on('message', (raw) => renderFrame(JSON.parse(raw.toString()) as ServerFrame));
    socket.on('close', () => {
      console.log(`${colors.dim}socket closed${colors.reset}`);
      resolve();
    });
    socket.on('error', reject);
  });
}

(transport === 'ws' ? runWs() : runSse()).catch((err: Error) => {
  console.error(`error: ${err.message}`);
  process.exit(1);
});
