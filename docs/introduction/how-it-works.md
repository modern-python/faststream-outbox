# How it works

`faststream-outbox` is a FastStream broker integration whose transport is
Postgres rows, not a message bus. A producer writes an outbox row in the
same SQLAlchemy transaction as its domain entity; a subscriber polls the
table, claims rows with `FOR UPDATE SKIP LOCKED`, runs the handler, and
deletes the row on success.

## The transactional outbox pattern

Distributed systems need two writes to atomically succeed or fail together:
the business write (place an order) and the message-bus write (notify
downstream). Brokers don't participate in your database transaction, so a
crash between the two leaves them out of sync.

The outbox solves this by collapsing both writes into a single database
transaction. Instead of publishing to a broker, you `INSERT` a row into an
`outbox` table on the same `AsyncSession` that holds your domain write. A
separate process polls the table and forwards rows to their consumers. The
row commits or rolls back with your domain write.

In `faststream-outbox` that separate process is an outbox subscriber, and
you choose what it does with each row:

- Standalone: the Postgres table is the queue and the subscriber's handler
  is the consumer. No other message bus is involved.
- Relay: the subscriber forwards each row to Kafka, RabbitMQ, NATS or Redis
  through a foreign-broker publisher decorator. See
  [Relay to a foreign broker](../usage/relay.md).

*See [Comparison](../concepts/comparison.md) for when CDC or Kafka
transactions are the better fit.*

## Producer side

`broker.publish(body, *, queue, session, ...)` inserts an outbox row through
the caller's `AsyncSession` (or `AsyncConnection`, for Core code). It does not
flush, commit, or open its own transaction; the row must commit with the caller's domain writes:

```python
async with session_factory() as session, session.begin():
    session.add(order)  # domain write
    await broker.publish(order.id, queue="orders", session=session)
    # session.begin() commits both atomically on exit
```

`publish_batch(*bodies, queue, session, ...)` does the same with a single
round-trip for many rows.

A single `publish` also sends `pg_notify('outbox_<table>', queue)` in the
INSERT's `RETURNING` clause, so the wakeup costs no extra round trip.
`publish_batch` sends a separate `SELECT pg_notify(...)` after its INSERT.
Neither notifies when the row is genuinely future-dated (a future
`activate_in` / `activate_at`; a *past* `activate_at`, e.g. a recovered
idempotency token, still notifies), and a `timer_id` conflict returns no
row, so it sends no NOTIFY either. NOTIFY is transactional, so listeners only see it
after the user's transaction commits, so atomicity with the row insert is
automatic.

Repeated publishes to the same queue within one transaction emit a single
`pg_notify` (Postgres coalesces identical notifications at delivery anyway), so a
bulk publish costs one NOTIFY, not one per row.

## Subscriber fetch and worker loops

The broker runs one fetch scheduler and each subscriber runs its own workers.
The scheduler can claim for several ready subscribers in one statement when
their queue sets are disjoint and their lease TTLs match. Each subscriber has
its own row limit across its queues. Subscribers with overlapping queues use
individual claims.

Each claim borrows a pooled connection and returns it before waiting for work.
The broker shares one dedicated asyncpg connection for `LISTEN outbox_<table>`
and routes notifications to subscribers serving the payload queue. The SQL
below shows an individual claim.

```sql
WITH queues AS (SELECT DISTINCT unnest(:queues) AS name),
pending AS (
    SELECT p.id, p.next_attempt_at FROM queues JOIN LATERAL (
        SELECT id, next_attempt_at FROM outbox
        WHERE queue = queues.name AND next_attempt_at <= now()
          AND acquired_token IS NULL
        ORDER BY next_attempt_at, id LIMIT :batch
        FOR UPDATE SKIP LOCKED
    ) p ON true
),
expired AS (
    -- the same per-queue scan for leases older than :lease_ttl
),
ready AS (
    SELECT id FROM (SELECT * FROM pending UNION ALL SELECT * FROM expired) c
    ORDER BY next_attempt_at, id LIMIT :batch
)
UPDATE outbox
SET acquired_token = :uuid, acquired_at = now(),
    deliveries_count = deliveries_count + 1
WHERE id IN (SELECT id FROM ready)
RETURNING *
```

Each queue gets its own ordered scan of `outbox_pending_idx`, which stops
after `:batch` unlocked rows, so a fetch costs the same with ten ready rows
or a million. A single `WHERE ... OR ...` over `queue = ANY(:queues)` would
claim the same rows, but Postgres would have to read and sort the whole
backlog first. [ADR 0003](https://github.com/modern-python/faststream-outbox/blob/main/docs/adr/0003-fetch-query-shape.md)
records why the query has this shape.

The query reclaims both unleased rows AND rows whose lease has expired
(`acquired_at < now() - lease_ttl_seconds`), so there is no separate stuck-row
reaper. The idle-sleep is short-circuited by NOTIFY via an `asyncio.Event`, so
idle dispatch latency drops from up to `max_fetch_interval` (default 10s) to
~10ms. Subscribers keep polling while LISTEN is unavailable, including
while the broker reconnects its listener.

The worker loop (× `max_workers`) pulls from an in-process
`asyncio.Queue(maxsize=fetch_batch_size)`, dispatches each row via
`OutboxSubscriber.dispatch_one` (which runs the handler), then
flushes the row's terminal state (`DELETE` on success, `UPDATE
next_attempt_at` for retry). Once workers have taken half of that queue, they
wake the fetch loop for the next claim, so a backlog drains at database speed
without waiting for a NOTIFY or the poll interval. A worker borrows a
connection for each terminal flush batch or immediate retry or terminal write.
Handlers run without a connection reserved by their worker.

## The lease-token invariant

Every terminal write filters on `acquired_token`:

```sql
DELETE FROM outbox WHERE id = :id AND acquired_token = :token
```

If a slow handler's lease expired and another worker reclaimed the row with
a fresh token, the slow handler's `DELETE` finds `rowcount == 0` and is
silently dropped, which keeps it from clobbering the new lease holder. This
is the load-bearing invariant; any new fetch or terminal path must preserve
it.

`lease_ttl_seconds` (default `60.0`, per-subscriber) must exceed the P99
handler duration with margin; otherwise healthy in-flight handlers race
their own lease expiry and trigger duplicate deliveries. The lease cutoff is
computed server-side via `make_interval(secs => :lease_ttl)`, so it's
immune to worker / DB clock skew.

When the invariant fires, the broker emits a WARNING with structured fields:

```python
extra = {"event": "lease_lost", "phase": "terminal" | "retry", "row_id": ..., "queue": ..., "deliveries_count": ...}
```

Recurring `event=lease_lost` records mean `lease_ttl_seconds < handler P99`;
that's the operator playbook signal. Log-pipeline aggregators can alert
on the `event` field without parsing the message.

## At-least-once delivery

An outbox row becomes eligible for delivery after its transaction commits
and any scheduled time arrives. If a worker dies before settlement commits,
the row can be claimed again when its lease expires. The handler may already
have completed its side effects, so make those effects idempotent. If the
delete committed and the worker lost the response, the row is already gone.

Retry and delivery limits can end processing. When retries run out, the broker
deletes the row or moves it to the dead-letter queue if one is configured.
`max_deliveries` counts claims, including claims interrupted before the handler
runs. Leave it unset for unlimited claims.

Recovery after PostgreSQL failover also depends on the promoted server having
the committed outbox row. Asynchronous replication can lose recent commits
during promotion.

## Opt-in DLQ on terminal failure

By default, terminal failures `DELETE` the row, with no archive table and no
dead-letter queue. Pass `dlq_table=make_dlq_table(metadata)` to the broker
and terminal-by-failure rows are copied into a sibling audit table in the
same Postgres statement as the `DELETE`:

```python
from sqlalchemy import MetaData
from sqlalchemy.ext.asyncio import create_async_engine
from faststream_outbox import OutboxBroker, make_dlq_table, make_outbox_table

metadata = MetaData()
outbox_table = make_outbox_table(metadata, table_name="outbox")
dlq_table = make_dlq_table(metadata, table_name="outbox_dlq")
engine = create_async_engine("postgresql+asyncpg://outbox:outbox@localhost:5432/outbox")
broker = OutboxBroker(engine, outbox_table=outbox_table, dlq_table=dlq_table)
```

Successful rows are never archived; the success path stays a plain
`DELETE`. Three failure paths land in the DLQ with a `failure_reason`
column: `max_deliveries`, `retry_terminal`, `rejected`. Atomicity is via a
single CTE (`DELETE … RETURNING` → `INSERT INTO <dlq>`), so DLQ-write
failures roll back the `DELETE`. Misconfiguration surfaces as outbox
growth plus `lease_lost` spikes, not silent audit loss. When
`dlq_table` is configured, `broker.validate_schema()` checks both tables
in one call and reports drift on either one. See the
[Dead-letter queue](../usage/dlq.md) page for the schema, atomicity, and
retention story.

If you don't want a DLQ, you can still preserve failed messages by logging
from the handler before the terminal failure propagates, or by attaching
an audit column to the outbox table (the schema validator ignores extras
you add).

## Failure modes

- Handlers must be idempotent. A crash after a side effect can cause redelivery. See [At-least-once delivery](#at-least-once-delivery).
- Ordering is best-effort only. `FOR UPDATE SKIP LOCKED` does not preserve strict order under concurrent workers. If you need strict per-aggregate ordering, route to a single subscriber and run a single worker.
- The DLQ is opt-in. Without `dlq_table=`, terminal failures `DELETE` the row.

## Relay to Kafka / RabbitMQ / NATS / Redis

An `OutboxSubscriber` can source a FastStream-native cross-broker chain:
stack a foreign-broker publisher decorator on the subscriber
(`@kafka_pub @broker_outbox.subscriber("q")`) and the handler's return
value is forwarded to the real bus. The outbox row stays the durability
boundary: the row commits with the domain write, and the relay carries
at-least-once end to end. Recovery comes from two tiers, so a bus outage
never loses the row: a transient blip is absorbed by the client library
(e.g. `aiokafka`), where the in-handler publish blocks until the broker returns,
which the subscriber sees as one slow *successful* publish with no nack; a
sustained outage eventually raises into the handler, which nacks the row
and hands it to the configured `retry_strategy` to reschedule. (The one path
that recovers via lease expiry rather than `retry_strategy` is a
mis-composed publisher chain; see [relay guardrails](../usage/relay.md#what-not-to-do).)

For a worked end-to-end example, see the [Relay tutorial](../tutorials/add-kafka-relay.md).

## Acknowledgements

The architecture of this package is heavily informed by Arseniy Popov's
[PR #2704](https://github.com/ag2ai/faststream/pull/2704) (`feat: add sqla
broker`) on upstream FastStream. The FastStream broker/registrator/subscriber
wiring, the `SELECT … FOR UPDATE SKIP LOCKED` fetch-and-claim CTE, the retry
strategy hierarchy, and the in-transaction publish contract all originate
from there. This package is a Postgres-only reimplementation that diverges in
storage model (lease tokens instead of an explicit state column, opt-in
DLQ instead of a mandatory archive table), loop structure (two loops
instead of four), wake-up mechanism (`LISTEN/NOTIFY`), and adds timer
mechanics. Credit for the original design
belongs to Arseniy.
