# Architecture & Design Notes

This document is the *thinking* behind the code. The assignment says the goal is "not just coding but also showing how you think about building real-time systems," so this is where the trade-offs, the failure analysis, and the scaling path live.

---

## 1. The problem, stated precisely

Clients must learn about `orders` changes in real time, and **polling is off the table**. That single constraint is the whole design driver. It splits the problem into two hops:

1. **Database → backend.** How does a change *inside* Postgres escape it without anything asking on a timer? This is the interesting hop, and the one most solutions get wrong.
2. **Backend → client.** How does the backend push to N clients? This is well-trodden.

Most of the design effort goes into hop 1. Hop 2 is deliberately conventional.

---

## 2. The pipeline

```mermaid
sequenceDiagram
    autonumber
    participant W as Writer<br/>(API, psql, any service)
    participant O as orders table
    participant X as order_events<br/>(outbox)
    participant L as Listener<br/>(dedicated conn)
    participant R as OutboxReader
    participant H as Hub
    participant C as Client<br/>(SSE / WS)

    W->>O: INSERT / UPDATE / DELETE
    Note over O,X: same transaction
    O->>X: trigger writes durable event (seq N)
    O-->>L: pg_notify('order_events', 'N')
    Note over O,L: fires only on COMMIT
    L->>R: signal: "something at seq N"
    R->>X: SELECT * WHERE seq > cursor
    X-->>R: the event rows
    R->>H: OrderEvent
    H->>C: fan-out (one frame per subscriber)
```

The notification carries **only the sequence number**. The reader fetches the actual change from the outbox. Everything below follows from that one decision.

---

## 3. The decisions that matter

### 3.1 How the change escapes the database — `LISTEN/NOTIFY`

| Approach | Verdict |
|---|---|
| Client polls every N seconds | **Rejected** — disallowed by the brief; wasteful and laggy by construction. |
| Backend polls `updated_at > last_seen` | **Rejected** — cannot see `DELETE` (the row and its timestamp are gone); misses multiple updates between polls; still polling, just moved. |
| **Postgres `LISTEN/NOTIFY` + trigger** | **Chosen** — push-based, built in, no extra infrastructure, fires the instant the transaction commits. |
| Logical replication / CDC (Debezium, wal2json) | The correct answer *at scale* — see §6. Overkill here, and named as the deliberate next step rather than built. |

`NOTIFY` has two real limits, and pretending they don't exist would be the mistake:

- **8000-byte payload cap.** Solved by sending only the seq (§3.2).
- **Fire-and-forget.** A disconnected client loses events with no error. Solved by the outbox (§3.2).

### 3.2 The transactional outbox — the core of the submission

The trigger does two things in the **same transaction** as the write:

```sql
INSERT INTO order_events (op, order_id, payload) VALUES (...) RETURNING seq;
PERFORM pg_notify('order_events', seq::text);
```

Because it's one transaction, the event and the row change commit atomically — a client can never be told about a state the database doesn't hold, and a committed change can never fail to produce an event. This buys three properties at once:

1. **Payload size is irrelevant** — the notification is an integer.
2. **Delivery is durable and replayable** — the event outlives the moment it was sent. A client reconnects with the last seq it saw and asks for everything after it.
3. **Delivery becomes at-least-once with gap recovery** instead of best-effort. This is the single biggest correctness jump over a naive `NOTIFY → broadcast`.

### 3.3 The subtle bug: sequence gaps under concurrency

This is the detail that separates a design that works in a demo from one that works under load.

`BIGSERIAL` assigns `seq` at **INSERT** time, but rows become visible at **COMMIT** time — and those orders diverge. Two concurrent writers take seq 10 and 11; if 11 commits first, a naive reader doing `WHERE seq > cursor ORDER BY seq` reads 11, advances its cursor to 11, and **event 10 is never delivered to anyone.** It is silent, load-dependent data loss — invisible in development, routine in production.

The [`OutboxReader`](src/events/outboxReader.ts) handles it with a **two-tier read**:

- **Fast path** (on every `NOTIFY`): read everything above the emit cursor and push immediately. Optimises latency. May momentarily deliver 11 before 10 *across different rows*.
- **Reconciliation sweep** (once a second): walk the outbox in strict `seq` order and advance a durable **watermark** only across a *contiguous* run. A hole stops the walk until the missing transaction commits and fills it — or, if the seq was consumed by a rolled-back transaction and will never appear, until the surrounding rows are older than `SWEEP_LAG_MS`, at which point the hole is written off.

Everything the sweep recovers has already missed the fast path, so events are **deduplicated by seq** before emission and clients apply them **idempotently** (keyed by `order.id`, last-write-wins). The contract is deliberately at-least-once: a duplicate is harmless, a lost event is not.

**Ordering guarantee.** The fast path may reorder *across* rows, never *within* a row: two events for the same `order.id` are separate transactions that a row lock serialises, so their commit order — and delivery order — is fixed. Cross-row ordering doesn't affect correctness because each row is reconciled independently. This is exactly what the `ordering.e2e.test.ts` suite asserts.

> This gap-under-concurrency problem is *the* reason production CDC reads the write-ahead log instead of a table: the WAL is in commit order by construction, so the whole class of bug disappears. That is the honest technical justification for the "swap to logical replication at scale" path in §6 — not fashion, but the elimination of this exact issue.

### 3.4 Data layer: raw `pg`, not an ORM

An ORM models *"the application changes the database."* This problem is the **opposite direction** — *"the database tells the application it changed"* — and that seam is precisely what ORMs don't cover. Triggers, `LISTEN/NOTIFY`, and a long-lived dedicated listening connection are all outside Prisma's model; using it would mean importing `pg` anyway for the listener and running two connection strategies side by side. The result type safety an ORM sells is recovered for free here with a five-column hand-written type and `pool.query<Order>(...)`. Every query is parameterised (`$1, $2, …`); no caller value is ever interpolated into SQL.

### 3.5 Transport: SSE primary, WebSocket secondary

The problem is strictly **server → client**; the client never speaks. That makes Server-Sent Events the better-fitting primitive:

- The browser's `EventSource` **reconnects automatically** with backoff.
- On reconnect it **replays `Last-Event-ID`** — the `id:` of the last frame it saw — as a request header, unprompted. This *is* the resume token the outbox needs; the two were made for each other.
- It's plain HTTP: trivial to `curl`, no upgrade handshake, proxy-friendly.

WebSocket buys bidirectionality we don't need and forces us to hand-build reconnect-and-resume. It ships anyway, as a second implementation of the same [`Subscriber`](src/hub.ts) interface — one small file ([`ws.ts`](src/transports/ws.ts)) — to demonstrate the abstraction is real, not aspirational.

---

## 4. Component map

```mermaid
flowchart LR
    subgraph db[Postgres]
        O[orders] -->|trigger| X[(order_events)]
        O -.NOTIFY.-> N((channel))
    end
    N --> L[PgListenSource<br/>dedicated conn, auto-reconnect]
    X --> R[OutboxReader<br/>fast path + sweep + replay]
    L -->|signal| R
    R -->|OrderEvent| H[Hub<br/>fan-out + backpressure]
    H --> S[SSE]
    H --> WS[WebSocket]
    S --> B[Browser]
    WS --> CLI[CLI / other]
    P[OutboxPruner<br/>retention] --> X
```

Each edge is an interface, not a hard dependency. The [`EventSource`](src/events/source.ts) interface in particular is the seam that makes §6 a matter of adding a class rather than a rewrite.

---

## 5. Failure modes — and what happens

| Failure | Without handling | What this system does |
|---|---|---|
| Client disconnects briefly | Events lost silently forever | Reconnects with last seq; missed events replayed from the outbox |
| Listener connection dies (PG restart, failover, idle reaper) | Events stop, invisibly, forever | Detected via `error`/`end`; reconnect with jittered backoff; re-`LISTEN`; catch-up read closes the gap. Handlers bound to the client instance so a stale socket can't tear down a healthy reconnect. |
| Idle query-pool connection killed server-side | Unhandled `error` → process crash | Pool-level `error` handler; broken client discarded, pool reconnects on next use |
| Concurrent commits reorder seq | Silent event loss | Two-tier read: watermark only advances across contiguous, settled runs (§3.3) |
| Rolled-back transaction leaves a seq hole | Reader waits forever | Sweep steps over holes older than `SWEEP_LAG_MS` |
| One slow client | Unbounded buffering → OOM for everyone | Bounded per-subscriber queue; slow client is dropped with a `resync` and recovers via replay |
| Client offline past retention window | Incomplete history delivered as if complete | Server detects resume point is older than the oldest retained event, sends `resync` + fresh snapshot |
| Outbox grows forever | Disk exhaustion months later | `OutboxPruner` deletes events past `RETENTION_MINUTES` |
| Rolling deploy / SIGTERM | Sockets yanked, clients see errors | Graceful shutdown: stop ingest → tell clients to resync → drain → close DB |

`/healthz` returns **503 when the listener is disconnected**, even though the process is answering requests — because a server happily serving frozen data is the failure an orchestrator most needs to see.

---

## 6. Scaling — a staged path, not a leap

The design scales horizontally **as built**, then has a clear, triggered upgrade path. No stage is speculative; each has a symptom that tells you it's time.

**Stage 0 — today (one or many app instances).**
Run N instances behind a load balancer. Each holds its own listener connection and its own outbox reader; every instance receives every `NOTIFY` and fans out to its own subscribers. Replay works identically on any instance because the outbox is shared state in Postgres. This already survives instance failure and rolling deploys. *No extra infrastructure.*

**Stage 1 — connection pressure (symptom: Postgres `max_connections` under strain from listener + query connections across many instances).**
Put **Redis pub/sub** (or NATS) between the single listener and the fan-out tier: one process `LISTEN`s and republishes; fan-out nodes scale independently and hold zero Postgres connections. The outbox stays as the durable replay store. Deliberately **not built** — with the outbox already giving multi-instance operation, adding this now would be infrastructure that buys nothing at the current scale, and unnecessary complexity is itself a design smell.

**Stage 2 — write throughput (symptom: `NOTIFY` volume or trigger overhead becomes measurable on the write path).**
Replace `PgListenSource` with a **logical-replication** source (Debezium / wal2json) behind the same [`EventSource`](src/events/source.ts) interface. This reads the WAL — already in commit order — which removes the §3.3 sequence-gap problem entirely, decouples change capture from the write transaction, and integrates with Kafka for durable, partitioned, replayable delivery. The hub, transports, replay logic, and clients are untouched.

That the last, biggest change is *one class behind an existing interface* is the payoff of building against `EventSource` from the start.

---

## 7. Known limitations (honest)

- **No authentication or authorization.** Every subscriber sees every order. Real multi-tenancy would attach a predicate to each subscriber and evaluate it at fan-out (`hub.broadcast` already iterates per subscriber, so this is a filter, not a redesign). Named, not built — it's a day of work orthogonal to the real-time problem this assignment is about.
- **Snapshot is the full table.** Fine for this scale; a large table would need a paginated/cursored snapshot before the live stream attaches.
- **Retention window bounds recovery.** A client offline longer than `RETENTION_MINUTES` gets a fresh snapshot instead of a replay. The window is the tunable trade-off between recoverability and outbox size.
- **Single Postgres.** Availability is bounded by the database. Stages 1–2 address the app tier; the database itself would move to a primary/replica or managed HA setup.
- **`clock_timestamp()` for latency.** Load-test latency assumes writer and subscriber share a clock (true locally). Across hosts you'd measure with a common time source.

---

## 8. Test strategy

Integration over unit, because the value and the risk both live in the *interaction* — trigger, outbox, listener, reader, fan-out — not in any one function. [`test/`](test) boots a real Postgres with Testcontainers and applies the project's own `db/*.sql`, so the actual trigger is under test.

| Test | Proves |
|---|---|
| `crud.e2e` | insert / update / **delete** each reach a client; delete carries the removed row |
| `replay.e2e` | every event missed while disconnected is replayed, ordered, no gaps, no dupes; cold clients get a snapshot, not history |
| `ordering.e2e` | 100 concurrent commits lose nothing; per-row order is preserved even when the fast path reorders across rows |
| `resilience.e2e` | listener backend terminated mid-run → reconnects on its own and resumes without loss |
