# Public API

This page defines the compatibility contract for faststream-outbox 1.x. The
listed imports and the behavior documented in the linked guides are the
supported surface. Changes that break that contract require a new major
version. Deprecations announced before 1.0 are listed separately below.

## Supported imports

| Import path | Supported surface |
| --- | --- |
| `faststream_outbox` | `OutboxBroker`, `OutboxRouter`, `OutboxPublisher`, `OutboxMessage`, `OutboxResponse`, `TimerConflict`, `TestOutboxBroker`, `make_outbox_table`, `make_dlq_table`, `outbox_autovacuum_ddl`, `RetryStrategyProto`, `NoRetry`, `ConstantRetry`, `LinearRetry`, `ExponentialRetry`, `MetricsRecorder` |
| `faststream_outbox.annotations` | `ContextRepo`, `Logger`, `NoCast` and the `OutboxBroker`, `OutboxMessage`, `OutboxProducer` and `OutboxClient` handler injection aliases |
| `faststream_outbox.fastapi` | FastAPI `OutboxRouter`, `Context`, `ContextRepo`, `Logger` and the four FastAPI handler injection aliases |
| `faststream_outbox.metrics.prometheus` and `faststream_outbox.metrics.opentelemetry` | `PrometheusRecorder` and `OpenTelemetryRecorder`, respectively |
| `faststream_outbox.prometheus` and `faststream_outbox.opentelemetry` | `OutboxPrometheusMiddleware`, `OutboxMetricsSettingsProvider`, `OutboxTelemetryMiddleware` and `OutboxTelemetrySettingsProvider` in their respective modules |

Use the [publisher](publisher.md), [subscriber](subscriber.md), [router](router.md),
[FastAPI](fastapi.md), [timers](timers.md), and [testing](testing.md) guides for
the supported operations and options. Handler injection aliases support access
to the configured objects. Implementing or swapping storage adapters and
calling private scheduler or lease operations are outside the extension
contract. Use the broker or scoped publisher for application writes and
`broker.fetch_unprocessed()` for occasional inspection.

## Delivery and operations

- Publishing uses the caller's SQLAlchemy `AsyncSession` or `AsyncConnection`.
  The caller commits or rolls back. The broker does not dispose a caller-owned
  engine. Publishing can use a supplied transaction even when the broker has no
  engine of its own.
- Delivery is at least once after commit, subject to the configured retry and
  terminal policies. A crash or expired lease can cause duplicate delivery.
  Handlers need to tolerate duplicates. Terminal writes are guarded by the
  current lease token.
- A queue is matched by its literal name. Use explicit queue names for
  namespaces. The outbox does not support request/reply or pull consumption
  through `get_one()` or async iteration.
- The [DLQ failure reason values](dlq.md) and documented
  [instrumentation events](observability.md) are part of the compatibility
  contract. Recorders and native FastStream middleware observe different
  lifecycle events and can be used together.
- Database layout and migration requirements are documented in
  [Alembic migrations](../operations/alembic.md) and
  [schema validation](schema-validation.md). Apply the required indexes and
  constraints before using a new schema. Use `broker.validate_schema()` to
  check the deployed schema.
- The current dependency range is Python 3.11 through 3.x, FastStream 0.7.6
  through the 0.7 series, and PostgreSQL 13 or later. CI covers PostgreSQL 13
  and 17. See [installation](../introduction/installation.md) for drivers,
  optional extras and free-threaded Python support.

## Deprecated before 1.0

`faststream_outbox.router.OutboxRoute` and the `handlers` constructor argument
on the broker-level `OutboxRouter` are deprecated. See
[upgrading to faststream-outbox 1.x](../migration/to-1.x.md#delayed-route-registration)
for the direct registration form.
