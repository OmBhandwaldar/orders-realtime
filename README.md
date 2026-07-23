# orders-realtime

Real-time propagation of database changes to connected clients — **without polling anywhere in the path**.

Any `INSERT`, `UPDATE`, or `DELETE` on the `orders` table is pushed to every connected client in single-digit milliseconds. The change is detected by the database itself (a trigger), not by anything asking it "what's new?" on a timer.

> Built for the Apt real-time-systems assignment. The design brief and the reasoning behind every choice are in **[ARCHITECTURE.md](ARCHITECTURE.md)** — start there if you're evaluating *how* this was thought through rather than just running it.

---

## 60-second quickstart

Requires only **Docker**. No Node, no Postgres, no `psql` on your machine.

```bash
cd orders-realtime
docker compose up --build
```

Then open **http://localhost:3000**. You'll see a live orders table.

Postgres is published on host port **5433** (not 5432, to avoid colliding with an existing local Postgres); the API is on **3000**.

### The demo that proves the point

Change a row **directly in the database** — bypassing the API entirely — and watch the browser update with no interaction:

```bash
docker compose exec db psql -U postgres -d orders \
  -c "UPDATE orders SET status = 'delivered' WHERE id = 1;"
```

The row in the browser flips to `delivered` instantly. This is the whole thesis: the application server was never asked, never polled, and did not make the change — yet every client is updated. The database announced its own change. A separate service, an admin tool, a manual `psql` edit — all propagate identically, because the trigger is the source of truth, not the API.

---

## Try the other pieces

**Generate a stream of changes** (drives the REST API):

```bash
npm install                        # local toolchain, one-time
npm run simulate -- --count 20 --delay 400
```

No local Node? Drive it with `curl` instead — the effect on the browser is identical:

```bash
curl -X POST http://localhost:3000/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"customer_name":"Curl User","product_name":"Widget"}'
```

**Watch from the terminal** instead of a browser:

```bash
npm install            # local toolchain, one-time
npm run client                          # snapshot, then live changes
npm run client -- --transport ws        # same, over WebSocket
```

**See gap recovery** — the headline feature. Missed events are replayed on reconnect, nothing is lost:

```bash
npm run client                     # note the last "seq" it prints, then Ctrl-C
# while it's disconnected, change some rows:
docker compose exec db psql -U postgres -d orders -c "INSERT INTO orders (customer_name, product_name) VALUES ('Offline','Change');"
npm run client -- --last-event-id <last seq you saw>
#  -> "resumed from seq N (1 event(s) missed while disconnected)"
```

The browser does this automatically: kill the API (`docker compose stop api`), change rows, bring it back (`docker compose start api`) — the page reconnects and replays the gap on its own.

---

## What's where

| Path | What it is |
|---|---|
| `db/001_schema.sql` | the `orders` table |
| `db/002_outbox.sql` | the `order_events` outbox — durable, ordered change log |
| `db/003_triggers.sql` | **the bridge**: the trigger that turns a row change into a notification |
| `src/events/` | the event pipeline: listener → outbox reader → hub |
| `src/transports/` | SSE (primary) and WebSocket (secondary), behind one interface |
| `src/http/` | REST CRUD, the `/stream` endpoint, health & metrics |
| `web/index.html` | the browser client |
| `scripts/` | CLI client, change simulator, load test |
| `test/` | integration tests against a real Postgres (Testcontainers) |

---

## HTTP surface

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/stream` | **SSE subscription.** Sends a snapshot, then live changes. Honours `Last-Event-ID` for replay. |
| `GET` | `/ws` | WebSocket subscription. `?lastEventId=N` to resume. |
| `GET` | `/api/orders` | list orders |
| `POST` | `/api/orders` | create — `{ customer_name, product_name, status? }` |
| `PATCH` | `/api/orders/:id` | update any subset of fields |
| `DELETE` | `/api/orders/:id` | delete |
| `GET` | `/healthz` | liveness **and** listener-subscription health (503 if the listener is down) |
| `GET` | `/metrics` | subscriber counts, throughput, outbox watermark lag |

The REST routes are a convenience for *generating* changes. They never touch the streaming path — a change from `psql` is delivered by the exact same code as a change from `POST /api/orders`.

---

## Running it locally (without Docker for the app)

Postgres still runs in Docker; the app runs on your machine for a fast edit loop.

```bash
docker compose up -d db          # Postgres only, on :5433
npm install
cp .env.example .env             # already points at localhost:5433
npm run dev                      # tsx watch, restarts on change
```

## Quality gates

```bash
npm run typecheck    # tsc --strict, zero errors
npm run lint         # eslint, zero warnings
npm test             # integration suite against a throwaway Postgres
```

`npm test` boots its **own** Postgres via Testcontainers and applies the real `db/*.sql` — so it exercises the actual trigger and outbox, not a mock, and runs on any machine with Docker and no other setup.

---

## Measured performance

From `npm run loadtest -- --clients 500 --changes 100` against the Docker stack on a developer laptop:

| Metric | Value |
|---|---|
| Concurrent SSE subscribers | 500 |
| Frames delivered | 50,000 / 50,000 (**100%**) |
| Fan-out throughput | ~11,700 frames/sec |
| Propagation p50 (commit → client) | **7 ms** |
| Propagation p95 | 10 ms |
| Propagation p99 | 15 ms |

Latency is measured end to end: the outbox stamps `clock_timestamp()` inside the writing transaction, each subscriber stamps arrival, and the difference is the full cost of trigger → `NOTIFY` → read → fan-out → socket. Reproduce with `npm run loadtest`.

---

## Why this design (the short version)

The naive solution — `trigger → NOTIFY(whole row) → WebSocket.broadcast()` — has two defects that surface in production, not in a demo:

1. **`NOTIFY` payloads are capped at 8000 bytes.** A wide row, or a batch, silently breaks it.
2. **`NOTIFY` is fire-and-forget.** A client disconnected for even a second loses those events *permanently and silently* — the worst kind of bug, because nothing errors.

Both are solved by a **transactional outbox**: the trigger writes a durable, ordered event row and notifies only its sequence number. Payload size stops mattering, and any client can catch up from the log with "give me everything after seq N". That turns best-effort delivery into **at-least-once with gap recovery**.

The full reasoning — including why raw `pg` over an ORM, why SSE over WebSocket, the subtle sequence-gap-under-concurrency bug and how it's handled, and the staged path to scale — is in **[ARCHITECTURE.md](ARCHITECTURE.md)**.
