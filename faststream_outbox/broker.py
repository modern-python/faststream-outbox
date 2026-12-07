"""OutboxBroker — a FastStream broker whose queue is a Postgres table.

Producers call ``broker.publish(body, queue=..., session=session)`` inside their
own SQLAlchemy transaction; the row commits with their domain writes. The broker
owns subscribers on the consumer side.
"""

import asyncio
import datetime as dt
import logging
import typing
import warnings
from collections.abc import Iterable, Sequence
from contextlib import AbstractAsyncContextManager
from types import TracebackType

import anyio
from faststream import BaseMiddleware
from faststream._internal.basic_types import LoggerProto
from faststream._internal.broker import BrokerUsecase
from faststream._internal.broker.registrator import Registrator
from faststream._internal.constants import EMPTY
from faststream._internal.di import FastDependsConfig
from faststream._internal.logger import DefaultLoggerStorage, make_logger_state
from faststream._internal.logger.logging import get_broker_logger
from faststream._internal.types import BrokerMiddleware, CustomCallable
from faststream.exceptions import IncorrectState
from faststream.specification.schema import BrokerSpec
from faststream.specification.schema.extra import Tag, TagDict
from typing_extensions import override

from faststream_outbox._fetch_scheduler import FetchScheduler
from faststream_outbox._listener import run_listener
from faststream_outbox._session import SessionOrConnection, require_session_or_connection
from faststream_outbox.client import AbstractOutboxClient, OutboxClient
from faststream_outbox.configs import LastExceptionRenderer, OutboxBrokerConfig
from faststream_outbox.message import OutboxInnerMessage, TimerConflict
from faststream_outbox.metrics import MetricsRecorder, _noop_recorder
from faststream_outbox.metrics.prometheus import PrometheusRecorder
from faststream_outbox.publisher.producer import OutboxProducer
from faststream_outbox.registrator import OutboxRegistrator
from faststream_outbox.response import _REQUEST_UNSUPPORTED_MSG, OutboxPublishCommand, _validate_publish_args
from faststream_outbox.subscriber.usecase import OutboxSubscriber


_logger = logging.getLogger(__name__)


if typing.TYPE_CHECKING:
    from weakref import WeakSet

    from fast_depends.dependencies import Dependant
    from fast_depends.library.serializer import SerializerProto
    from faststream._internal.basic_types import SendableMessage
    from faststream._internal.context.repository import ContextRepo
    from sqlalchemy import Table
    from sqlalchemy.ext.asyncio import AsyncEngine


def _spec_url(engine: "AsyncEngine | None", outbox_table: "Table") -> list[str]:
    """AsyncAPI server URL(s) for the broker spec.

    **Must be non-empty.** Upstream's AsyncAPI generator only emits channels/operations
    for brokers whose spec carries a non-empty ``url`` (it populates ``broker_servers``
    inside ``for url in specification.url``); an empty list yields a structurally blank
    document — no servers, channels, or operations — silently discarding every
    per-subscriber/per-publisher schema. Derive a password-masked DSN from the engine
    when wired, else a stable placeholder keyed on the table name (test broker /
    pre-connect construction, where the engine isn't available yet).
    """
    if engine is not None:
        return [engine.url.render_as_string(hide_password=True)]
    return [f"postgresql://outbox/{outbox_table.name}"]


class _CaptureExceptionMiddleware(BaseMiddleware):
    """Stash the handler exception on the inner row before AckMiddleware nacks.

    FastStream's AcknowledgementMiddleware catches the handler exception in its
    own ``after_processed`` and calls ``message.nack()`` directly — the exception
    never propagates back to the worker loop. Without this middleware,
    ``OutboxInnerMessage._nack`` sees ``last_exception=None`` and retry strategies
    that branch on exception type can't work. We sit one step closer to the handler
    in the middleware stack so our ``after_processed`` runs before AckMiddleware's,
    capturing ``exc_val`` onto the row.
    """

    async def after_processed(
        self,
        exc_type: type[BaseException] | None = None,  # noqa: ARG002
        exc_val: BaseException | None = None,
        exc_tb: TracebackType | None = None,  # noqa: ARG002
    ) -> bool | None:
        if exc_val is not None and isinstance(self.msg, OutboxInnerMessage):
            self.msg.last_exception = exc_val
        return False


class OutboxParamsStorage(DefaultLoggerStorage):
    def __init__(self) -> None:
        super().__init__()
        self._max_queue_len = 7

    def register_subscriber(self, params: dict[str, typing.Any]) -> None:
        self._max_queue_len = max(self._max_queue_len, len(params.get("queue", "")))

    def get_logger(self, *, context: "ContextRepo") -> LoggerProto:
        if logger := self._get_logger_ref():
            return logger
        logger = get_broker_logger(
            name="outbox",
            default_context={"queue": "", "message_id": ""},
            message_id_ln=-1,
            fmt=f"%(asctime)s %(levelname)-8s - %(queue)-{self._max_queue_len}s | %(message_id)s - %(message)s",
            context=context,
            log_level=self.logger_log_level,
        )
        self._logger_ref.add(logger)
        return logger


class OutboxBroker(
    OutboxRegistrator,
    BrokerUsecase[OutboxInnerMessage, "AsyncEngine", OutboxBrokerConfig],
):
    """FastStream broker backed by a Postgres outbox table."""

    # P25: the runtime container is a WeakSet (set by the upstream Registrator), not a
    # list — annotate it accurately so the _subscribers/subscribers distinction is clear.
    _subscribers: "WeakSet[OutboxSubscriber]"  # ty: ignore[incompatible-attribute-override]

    def __init__(  # noqa: PLR0913
        self,
        engine: "AsyncEngine | None" = None,
        *,
        outbox_table: "Table",
        dlq_table: "Table | None" = None,
        decoder: CustomCallable | None = None,
        parser: CustomCallable | None = None,
        dependencies: Sequence["Dependant"] = (),
        middlewares: Sequence[type[BaseMiddleware] | BrokerMiddleware[OutboxInnerMessage]] = (),
        graceful_timeout: float | None = 15.0,
        routers: Sequence[Registrator[OutboxInnerMessage]] = (),
        # Metrics
        metrics_recorder: MetricsRecorder | None = None,
        # DLQ exception rendering (F3-01): None → repr(exc); set to redact PII/secrets or drop it.
        last_exception_renderer: "LastExceptionRenderer | None" = None,
        # Logging
        logger: LoggerProto | None = EMPTY,
        log_level: int = logging.INFO,
        # FastDepends
        apply_types: bool = True,
        serializer: "SerializerProto | None" = EMPTY,
        # AsyncAPI
        description: str | None = None,
        tags: Iterable[Tag | TagDict] = (),
    ) -> None:
        self._outbox_table = outbox_table
        self._dlq_table = dlq_table
        self._queue_lag: AbstractAsyncContextManager[None] | None = None
        client = OutboxClient(engine, outbox_table, dlq_table=dlq_table) if engine is not None else None
        fd_config = FastDependsConfig(use_fastdepends=apply_types, serializer=serializer)
        recorder: MetricsRecorder = metrics_recorder or _noop_recorder
        producer = OutboxProducer(
            table=outbox_table,
            parser=parser,
            decoder=decoder,
            metrics_recorder=recorder,
        )
        broker_config = OutboxBrokerConfig(
            engine=engine,
            client=client,
            metrics_recorder=recorder,
            dlq_table=dlq_table,
            last_exception_renderer=last_exception_renderer,
            broker_middlewares=(_CaptureExceptionMiddleware, *middlewares),
            broker_parser=parser,
            broker_decoder=decoder,
            logger=make_logger_state(
                logger=logger,
                log_level=log_level,
                default_storage_cls=OutboxParamsStorage,
            ),
            fd_config=fd_config,
            broker_dependencies=dependencies,
            graceful_timeout=graceful_timeout,
            extra_context={"broker": self},
            producer=producer,
        )
        # Serializer lives on fd_config — wire it onto the producer so encoded
        # bodies use the same path as the broker's own publish flow.
        producer.serializer = fd_config._serializer  # noqa: SLF001
        producer.broker_config = broker_config
        specification = BrokerSpec(
            url=_spec_url(engine, outbox_table),
            protocol="postgresql",
            protocol_version=None,
            description=description,
            tags=tags,
            security=None,
        )
        super().__init__(config=broker_config, specification=specification, routers=routers)
        # Track which foreign-broker config ids we've already warned about so
        # repeated start() calls (e.g. the test harness calls start() twice) each
        # only emit the warning once.
        self._warned_foreign_config_ids: set[int] = set()
        self._fetch_scheduler = FetchScheduler()
        self._listener_task: asyncio.Task[None] | None = None
        self._stop_task: asyncio.Task[None] | None = None
        self._lifecycle_lock = asyncio.Lock()

    @property
    def client(self) -> AbstractOutboxClient:
        client = self.config.broker_config.client
        if client is None:
            msg = "OutboxBroker is not connected; pass an AsyncEngine to the constructor."
            raise RuntimeError(msg)
        return client

    @override
    async def _connect(self) -> "AsyncEngine":
        engine = self.config.broker_config.engine
        if engine is None:
            msg = "Engine not available. Pass an AsyncEngine to OutboxBroker(...)."
            raise IncorrectState(msg)
        return engine

    @override
    async def __aenter__(self) -> typing.Self:
        # Upstream equivalent (replaced):
        #   BrokerUsecase.__aenter__ -> faststream/_internal/broker/broker.py
        # Upstream's __aenter__ only connects; we upgrade to a full start() so the
        # subscriber loops spin up under `async with broker:`. Re-check this if upstream
        # changes __aenter__/__aexit__ pairing (P26).
        await self.start()
        return self

    @override
    async def start(self) -> None:
        if self._stop_task is not None and not self._stop_task.done():
            await asyncio.shield(self._stop_task)
        async with self._lifecycle_lock:
            if self.running:
                return
            try:
                await self._start()
            except BaseException:
                await self._stop()
                raise

    async def _start(self) -> None:
        await self.connect()
        await super().start()
        self._start_fetch_scheduler()
        self._warn_on_unstarted_foreign_publishers()
        self._warn_on_duplicate_queues()
        await self._start_queue_lag()
        client = self.config.broker_config.client
        engine = client.engine if client is not None else None
        if (
            self._listener_task is None
            and engine is not None
            and engine.url.drivername == "postgresql+asyncpg"
            and any(sub.calls for sub in self.subscribers)
        ):
            self._listener_task = asyncio.create_task(
                run_listener(engine, f"outbox_{self._outbox_table.name}", self._wake_subscribers)
            )

    def _start_fetch_scheduler(self) -> None:
        self._fetch_scheduler.start(sub for sub in self.subscribers if isinstance(sub, OutboxSubscriber) and sub.calls)

    def _wake_subscribers(self, queue: str | None) -> None:
        self._fetch_scheduler.notify(queue)

    async def _start_queue_lag(self) -> None:
        """Start the recorder's sampler for the queues registered on this broker."""
        config = self.config.broker_config
        recorder = config.metrics_recorder
        if self._queue_lag is not None or not isinstance(recorder, PrometheusRecorder) or config.engine is None:
            return
        if recorder._queue_lag_interval_seconds is None:  # noqa: SLF001
            return
        lease_ttl_by_queue: dict[str, float] = {}
        for sub in self.subscribers:
            if not isinstance(sub, OutboxSubscriber):
                continue
            ttl = sub._config.lease_ttl_seconds  # noqa: SLF001
            for queue in sub._queues:  # noqa: SLF001
                lease_ttl_by_queue[queue] = min(ttl, lease_ttl_by_queue.get(queue, ttl))
        context = recorder._queue_lag_context(config.engine, self._outbox_table, lease_ttl_by_queue)  # noqa: SLF001
        if context is not None:
            await context.__aenter__()
            self._queue_lag = context

    def _warn_on_duplicate_queues(self) -> None:
        # P22: the registration-time overlap warning only sees the broker's own
        # _subscribers, so duplicates introduced via include_router slip through. Re-check
        # at start() over the full ``subscribers`` property — but warn only for queues a
        # router contributed to, since same-broker overlaps were already flagged at
        # registration time (avoids double-warning one mistake).
        direct = set(self._subscribers)
        counts: dict[str, int] = {}
        router_queues: set[str] = set()
        for sub in self.subscribers:
            from_router = sub not in direct
            for q in getattr(sub, "_queues", []):
                counts[q] = counts.get(q, 0) + 1
                if from_router:
                    router_queues.add(q)
        duplicated = sorted(q for q, n in counts.items() if n > 1 and q in router_queues)
        if duplicated:
            warnings.warn(
                f"Multiple subscribers serve queue(s) {duplicated}: their workers compete "
                f"for the same rows (nondeterministic via SKIP LOCKED). Use one subscriber "
                f"per queue, or attach multiple handlers to a single subscriber.",
                UserWarning,
                stacklevel=2,
            )

    def _warn_on_unstarted_foreign_publishers(self) -> None:
        """Emit one WARNING per foreign-publisher broker that has not been started.

        Foreign-publisher decorators stacked on outbox subscribers only work if
        the foreign broker's producer is wired. When it is not, the first
        relayed row fails deep inside the foreign publisher with an opaque
        AttributeError; this preflight pushes the diagnostic up to start() so
        operators see the cause immediately.

        The broker-level ``_warned_foreign_config_ids`` set deduplicates across
        repeated start() calls (the test harness calls start() twice).
        """
        for sub in self.subscribers:
            for call in sub.calls:
                for pub in call.handler._publishers:  # noqa: SLF001
                    outer = pub._outer_config  # noqa: SLF001  # ty: ignore[missing-attribute]
                    # An internal outbox publisher's ``outer`` is this broker's own config,
                    # which carries a (truthy) ``producer`` — so the wired-producer check
                    # below already skips it; no separate ``outer is self.config`` branch needed.
                    producer = getattr(outer, "producer", None)
                    if producer:
                        continue  # already wired / started
                    key = id(outer)
                    if key in self._warned_foreign_config_ids:
                        continue
                    self._warned_foreign_config_ids.add(key)
                    # P21: name the queue(s) of the subscriber actually decorated by this
                    # foreign publisher, not every subscriber on the broker.
                    queues = sorted(getattr(sub, "_queues", []))
                    _logger.warning(
                        "Foreign publisher %r is decorated on outbox subscriber(s) for "
                        "queue(s) %s, but its broker has not been started yet. The first "
                        "relay attempt will fail and the row will retry until the broker "
                        "starts. Call `await foreign_broker.start()` or "
                        "`foreign_broker.connect` in your app's startup hook.",
                        pub,
                        queues,
                    )

    @override
    async def stop(self, *_args: object, **_kwargs: object) -> None:
        if self._stop_task is None or self._stop_task.done():
            self.running = False
            self._fetch_scheduler.pause()
            self._stop_task = asyncio.create_task(self._stop_serialized())
        await asyncio.shield(self._stop_task)

    async def _stop_serialized(self) -> None:
        async with self._lifecycle_lock:
            await self._stop()

    async def _stop(self) -> None:
        # Concurrent subscriber stop. Sequential parent stop (BrokerUsecase.stop's
        # ``for sub in subscribers: await sub.stop()``) would give a total bound of
        # N x graceful_timeout, exceeding K8s default terminationGracePeriodSeconds=30s
        # for N>=2 subscribers under the default 15s budget. Gather collapses that
        # to ~max(per-sub) ~ graceful_timeout.
        #
        # return_exceptions=True so one stuck subscriber doesn't block the others
        # from draining; failures are logged but never re-raised — shutdown must
        # complete even if individual subscribers misbehave.
        #
        # Upstream equivalent (replaced):
        #   BrokerUsecase.stop -> faststream/_internal/broker/broker.py
        # P20: snapshot once — re-evaluating the ``subscribers`` property after the await
        # (e.g. a mid-shutdown include_router) would desync the strict zip and raise out of
        # stop(), defeating its never-raise contract.
        subs = list(self.subscribers)
        # F1-03: shutdown is irreversible from here, so flip running BEFORE the await —
        # otherwise an external cancellation of stop() during the gather leaves
        # running=True over already-stopped subscribers (ping() would lie).
        self.running = False
        scheduler, self._fetch_scheduler = self._fetch_scheduler, FetchScheduler()
        scheduler.pause()
        listener, self._listener_task = self._listener_task, None
        if listener is not None:
            listener.cancel()
        queue_lag, self._queue_lag = self._queue_lag, None
        try:
            if queue_lag is not None:
                await queue_lag.__aexit__(None, None, None)
            results = await asyncio.gather(
                *(sub.stop() for sub in subs),
                return_exceptions=True,
            )
        finally:
            await scheduler.stop()
            if listener is not None:
                await asyncio.gather(listener, return_exceptions=True)
        for sub, result in zip(subs, results, strict=True):
            if isinstance(result, BaseException):
                self._log_subscriber_stop_error(sub, result)

    def _log_subscriber_stop_error(self, sub: object, exc: BaseException) -> None:
        logger_state = self.config.broker_config.logger
        log = logger_state.logger.logger if logger_state is not None else None
        if log is not None:
            log.log(
                logging.ERROR,
                "Outbox subscriber %s stop raised: %r",
                sub,
                exc,
                exc_info=exc,
            )

    @override
    async def ping(self, timeout: float | None = None) -> bool:
        """Return ``True`` when the database answers and every subscriber task is alive.

        The database check takes a connection from the engine's pool, so a pool the
        application's own sessions have exhausted fails it too, after up to 5 seconds or
        *timeout*, whichever is shorter. That suits a readiness probe. Behind a liveness
        probe, leave the pool room for the check, or a busy pod gets restarted.
        """
        # ``move_on_after(None)`` is an unbounded scope, so threading the caller's
        # timeout keeps the historical "wait forever" default while honoring a bound
        # when given — a black-holed TCP or a stuck pool checkout can no longer hang
        # the probe past *timeout*, which is the exact partition ``ping`` exists to
        # detect (upstream brokers wrap their probe the same way).
        with anyio.move_on_after(timeout):
            client = self.config.broker_config.client
            if client is None:
                return False
            if not await client.ping():
                return False
            # Walk the ``subscribers`` property, not the ``_subscribers`` list, so
            # router-registered subscribers (the FastAPI pattern) are health-checked
            # too — a dead worker task on a router subscriber must fail the probe.
            for subscriber in self.subscribers:
                outbox_sub = typing.cast("OutboxSubscriber", subscriber)
                for task in outbox_sub.tasks:
                    if task.done():
                        return False
            return self._fetch_scheduler.is_alive()
        # Only reached when the timeout scope cancelled the probe.
        return False

    async def validate_schema(self, *, check_autovacuum: bool = False) -> None:
        """Validate the user's table matches what the package expects. Opt-in.

        Pass ``check_autovacuum=True`` to also enforce the recommended autovacuum
        reloptions; see :meth:`OutboxClient.validate_schema`.
        """
        await self.client.validate_schema(check_autovacuum=check_autovacuum)

    # Deliberate signature divergence: the outbox contract adds session/activate_*/timer_id.
    async def publish(  # ty: ignore[incompatible-method-override]
        self,
        body: typing.Any,
        *,
        queue: str,
        session: SessionOrConnection,
        headers: dict[str, str] | None = None,
        correlation_id: str | None = None,
        activate_in: dt.timedelta | None = None,
        activate_at: dt.datetime | None = None,
        timer_id: str | None = None,
        timer_conflict: TimerConflict = "ignore",
    ) -> int | None:
        """Insert one outbox row using *session*'s open transaction.

        *session* is an ``AsyncSession`` or, for Core code, an ``AsyncConnection``.
        Must be called inside a transaction the caller owns (typically inside an
        ``async with session.begin():`` block). ``publish`` does not flush, commit,
        or open its own transaction — that is the whole point of the transactional
        outbox pattern: the row commits atomically with the caller's domain writes.

        Schedule a delayed delivery by passing exactly one of *activate_in* (relative)
        or *activate_at* (absolute, tz-aware). Pass *timer_id* to keep at most one live
        row per ``(queue, timer_id)``; *timer_conflict* decides what re-publishing the
        same id does. Cancel a not-yet-leased timer with :meth:`cancel_timer`.

        *timer_conflict* picks what a re-publish does when a live row holds the same
        ``(queue, timer_id)``. ``"ignore"`` (the default) leaves that row alone and
        returns ``None``. ``"extend"`` updates a row no worker has leased, in place:
        its deadline becomes the later of the stored and the requested one, and only
        when the requested one is later does the row take the new payload and
        headers and drop its retry history. Either way it returns the row id. It
        returns ``None`` only when a worker holds the lease: that worker's handler
        runs for the deadline it claimed, and the caller has to handle that case.

        Returns the row's ``id`` (BigInt PK), or ``None`` as described above.
        """
        cmd = OutboxPublishCommand(
            body,
            queue=queue,
            session=session,
            headers=headers,
            correlation_id=correlation_id,
            activate_in=activate_in,
            activate_at=activate_at,
            timer_id=timer_id,
            timer_conflict=timer_conflict,
        )
        result = await self._basic_publish(cmd, producer=self.config.producer)
        return typing.cast("int | None", result)

    # Deliberate signature divergence: the outbox contract adds session/activate_*.
    async def publish_batch(  # ty: ignore[incompatible-method-override]
        self,
        *bodies: typing.Any,
        queue: str,
        session: SessionOrConnection,
        headers: dict[str, str] | None = None,
        activate_in: dt.timedelta | None = None,
        activate_at: dt.datetime | None = None,
    ) -> None:
        """Insert multiple outbox rows via *session*. Same transactional contract as ``publish``.

        Each row gets its own auto-generated ``correlation_id``; pass *headers* to
        share static headers across all rows. *activate_in* / *activate_at* schedule
        every row in the batch identically — per-row timer dedup is not supported,
        use :meth:`publish` for that.
        """
        # P1: validate the session type up front so an empty batch fails the same way a
        # non-empty one does (the command constructor that checks it is only built below).
        require_session_or_connection(session, "broker.publish_batch")
        if not bodies:
            # Validate queue + activate args even when there's no work so an empty
            # batch rejects the same misconfigurations a non-empty one does (F4-06).
            # (session is already checked above; the re-check here is a no-op.)
            _validate_publish_args(
                "broker.publish_batch",
                queue=queue,
                session=session,
                activate_in=activate_in,
                activate_at=activate_at,
            )
            return
        first, *rest = bodies
        cmd = OutboxPublishCommand(
            first,
            *rest,
            queue=queue,
            session=session,
            headers=headers,
            activate_in=activate_in,
            activate_at=activate_at,
        )
        await self._basic_publish_batch(cmd, producer=self.config.producer)

    async def cancel_timer(
        self,
        *,
        queue: str,
        timer_id: str,
        session: SessionOrConnection,
    ) -> bool:
        """Delete a not-yet-leased timer row. Idempotent at the ``(queue, timer_id)`` level.

        Same transactional contract as :meth:`publish` — runs on the caller's session and
        commits with their transaction.

        Returns ``True`` if *this call* deleted the row. ``False`` means the row is no
        longer cancelable by you, which covers three cases:

        1. A worker has claimed the row (``acquired_token IS NOT NULL``). The
           ``acquired_token IS NULL`` guard prevents this call from clobbering the
           lease. Normally the delivery then completes. If that worker died, the lease
           stays set until ``lease_ttl_seconds`` passes and the row is delivered again;
           ``cancel_timer`` can't stop that redelivery.
        2. Another caller already canceled the same ``(queue, timer_id)`` in a concurrent
           transaction.
        3. No row exists with that ``(queue, timer_id)`` — either the timer was never
           scheduled, the original ``publish(..., timer_id=...)`` hit the
           ``ON CONFLICT DO NOTHING`` path and returned ``None``, or (most common in
           long-running deployments) the row was already delivered and removed by a
           worker before this call.

        Treat ``False`` as "no cancellation needed from your transaction", not as
        "cancellation failed".

        Like :meth:`publish`, this runs on your session **without committing** — a returned
        ``True`` only becomes durable when your transaction commits. If you branch on it and
        then roll back, the cancellation rolls back with you.
        """
        return await self.client.cancel_timer(queue=queue, timer_id=timer_id, session=session)

    async def fetch_unprocessed(
        self,
        *,
        session: SessionOrConnection,
        queue: str | None = None,
        limit: int = 1000,
    ) -> list[OutboxInnerMessage]:
        """Return outbox rows currently in the table — pending, in-flight, or future-dated.

        Intended for test assertions and lease-free operator inspection (the lease-free
        read path `get_one()`/`__aiter__()` point you here): a successful delivery deletes
        the row, so anything still in the table is "unprocessed". Pass *queue* to filter to a single queue;
        omit it to return rows across all queues. *limit* caps the result set
        (default 1000) so an accidental call against a backlogged production table
        does not OOM the process. Runs on the caller's session (same transactional
        contract as :meth:`publish`); does not acquire a lease and does not mutate
        row state, so it is safe to call alongside running subscribers.

        No index covers the *queue* filter, so for a rare or empty queue Postgres reads
        the whole table. Keep it for tests and occasional inspection, not a hot path.
        """
        return await self.client.fetch_unprocessed(session=session, queue=queue, limit=limit)

    async def request(
        self,
        message: "SendableMessage" = None,
        queue: str = "",
        /,
        timeout: float = 0.5,  # noqa: ASYNC109  # mirrors upstream BrokerUsecase.request; never used (always raises)
    ) -> typing.NoReturn:
        # Mirror upstream BrokerUsecase.request's signature (message, queue, /, timeout)
        # so callers and IDEs see the real contract — the outbox is fire-and-forget, so
        # the only surprise is the NotImplementedError, not an opaque (*args, **kwargs).
        raise NotImplementedError(_REQUEST_UNSUPPORTED_MSG)
