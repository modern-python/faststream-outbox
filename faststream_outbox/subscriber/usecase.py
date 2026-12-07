"""Outbox subscriber — the consume loop that backs ``@broker.subscriber("queue")``.

The broker schedules claims. Each subscriber queues claimed rows locally and runs
one worker loop per configured worker. Terminal writes check the lease token.

Fetch and terminal writes borrow connections from the engine for each operation.
"""

import asyncio
import functools
import logging
import random
import time
import typing
from collections import defaultdict
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from itertools import chain

import anyio
from faststream._internal.endpoint.subscriber import SubscriberSpecification, SubscriberUsecase
from faststream._internal.endpoint.subscriber.mixins import TasksMixin
from faststream.exceptions import StopConsume, SubscriberNotFound
from faststream.response.utils import ensure_response
from faststream.specification.asyncapi.utils import resolve_payloads
from faststream.specification.schema import Message, Operation, SubscriberSpec
from typing_extensions import override

from faststream_outbox.message import ENVELOPE_MANAGED_HEADERS, OutboxInnerMessage
from faststream_outbox.parser.parser import OutboxParser
from faststream_outbox.publisher.fake import OutboxFakePublisher
from faststream_outbox.response import OutboxResponse, _OutboxConfigError
from faststream_outbox.subscriber._settlement import LeaseSettlement, SharedLeaseSettlement
from faststream_outbox.subscriber.config import OutboxSubscriberConfig, OutboxSubscriberSpecificationConfig


_BACKOFF_EXP_CAP = 30
_BACKOFF_MAX_SECONDS = 30.0

_BACKOFF_RESET_THRESHOLD_SECONDS = 60.0
# Fallback drain budget when graceful_timeout is None. None means "unbounded" for
# ping(), but an unbounded drain lets a single wedged handler hang stop() forever
# (anyio.move_on_after(None) has deadline=inf), so the drain path clamps to this.
# Mirrors OutboxBroker/OutboxRouter's graceful_timeout=15.0 default.
_DEFAULT_DRAIN_TIMEOUT_SECONDS = 15.0


_UNSUPPORTED_PEEK_MSG = (
    "OutboxBroker does not support get_one() / async iteration. "
    "Use `broker.fetch_unprocessed(session=..., queue=...)` for lease-free read access."
)
_T = typing.TypeVar("_T")


def _compute_backoff(attempt: int, ceiling: float, *, base: float = 1.0) -> float:
    """Exponential backoff with ±50% jitter, capped at *ceiling*.

    *attempt* is 1-based — the first attempt sleeps ~``base * U(0.5, 1.5)``.
    """
    return min(base * (2.0 ** (attempt - 1)) * random.uniform(0.5, 1.5), ceiling)  # noqa: S311


if typing.TYPE_CHECKING:
    from faststream._internal.endpoint.publisher import PublisherProto
    from faststream._internal.endpoint.subscriber.call_item import CallsCollection
    from faststream.message import StreamMessage
    from faststream.response.response import Response
    from sqlalchemy.ext.asyncio import AsyncConnection

    from faststream_outbox.client import AbstractOutboxClient, OutboxClient
    from faststream_outbox.configs import OutboxBrokerConfig


class OutboxSubscriberSpecification(SubscriberSpecification["OutboxBrokerConfig", OutboxSubscriberSpecificationConfig]):
    @property
    def channel_labels(self) -> list[str]:
        """The queues this subscriber drains, one per AsyncAPI channel.

        Deduped through a dict rather than a set: set order varies per process and would
        reach the document as the order of its channels.
        """
        return list(dict.fromkeys(self.config.queues))

    def get_schema(self) -> dict[str, SubscriberSpec]:
        payloads = self.get_payloads()
        labels = self.channel_labels
        split = len(labels) > 1

        schema = {}
        for queue in labels:
            key = self._channel_key(queue, split=split)
            schema[key] = SubscriberSpec(
                address=queue,
                description=self.description,
                operation=Operation(
                    message=Message(
                        title=f"{key}:Message",
                        payload=resolve_payloads(payloads),
                    ),
                    bindings=None,
                ),
                bindings=None,
            )
        return schema


class OutboxSubscriber(TasksMixin, SubscriberUsecase[OutboxInnerMessage]):
    _outer_config: "OutboxBrokerConfig"  # ty: ignore[incompatible-mutable-override]

    def __init__(
        self,
        config: OutboxSubscriberConfig,
        specification: OutboxSubscriberSpecification,
        calls: "CallsCollection[typing.Any]",
    ) -> None:
        parser = OutboxParser()
        config.parser = parser.parse_message
        config.decoder = parser.decode_message
        super().__init__(config, specification, calls)
        self._config = config
        self._inflight: asyncio.Queue[OutboxInnerMessage] = asyncio.Queue(
            maxsize=config.fetch_batch_size,
        )
        # Held for a whole claim (fetch plus enqueue), so stop() can wait out one that is running.
        self._claim_lock = asyncio.Lock()
        self._claim_result: asyncio.Future[int] | None = None
        self._shared_settlement: SharedLeaseSettlement | None = None
        self._stop_task: asyncio.Task[None] | None = None
        # Frozen set of served queues for the O(1) NOTIFY-payload filter (P14); the
        # queue list is fixed per subscriber, so caching it here clarifies intent.
        self._served_queues: frozenset[str] = frozenset(config.queues)
        self._notify_event = asyncio.Event()
        self._fetch_wakeup: Callable[[], None] | None = None
        self._refill_at: int = max(1, config.fetch_batch_size // 2)
        # Set by stop() to halt claims before tasks are cancelled. Distinct
        # from self.running: running must stay True during drain so FastStream's
        # SubscriberUsecase.consume() doesn't early-exit on rows already in _inflight.
        self._stopping: bool = False

    @property
    def _client(self) -> "AbstractOutboxClient":
        client = self._outer_config.client
        if client is None:
            msg = "OutboxSubscriber is not connected; the broker has no client."
            raise RuntimeError(msg)
        return client

    @property
    def _queues(self) -> list[str]:
        return self._config.queues

    @functools.cached_property
    def _call_name(self) -> str:
        # Exposed as the ``subscriber`` tag, which adapters map to FastStream's ``handler`` label.
        return self.specification.call_name

    @functools.cached_property
    def _fetch_tags(self) -> dict[str, typing.Any]:
        return self._base_tags(self._queues[0] if self._queues else "")

    def _base_tags(self, queue: str) -> dict[str, typing.Any]:
        return {"queue": queue, "subscriber": self._call_name}

    def _emit_metric(self, event: str, tags: Mapping[str, typing.Any]) -> None:
        try:
            self._outer_config.metrics_recorder(event, tags)
        except Exception as exc:  # noqa: BLE001
            # Match the producer's swallow-and-log shape (with ``exc_info``) so
            # operators see the same traceback whether the recorder raised on a
            # subscriber or publisher event.
            self._log(
                log_level=logging.DEBUG,
                message="metrics recorder raised",
                exc_info=exc,
            )

    @override
    async def start(self) -> None:
        await super().start()
        self._stopping = False
        self._wake_fetch()
        self._post_start()
        if not self.calls:
            return
        if self._config.max_workers > 1 and self._config.terminal_flush_batch_size > 1:
            self._shared_settlement = SharedLeaseSettlement(self)
            self.add_task(
                functools.partial(self._run_with_reconnect, name="settlement", inner=self._shared_settlement.run)
            )
        for _ in range(self._config.max_workers):
            self.add_task(self._worker_loop)

    @override
    async def stop(self) -> None:
        # Strict-bound drain. We intentionally DON'T call super().stop() because
        # SubscriberUsecase.stop's MultiLock.wait_release(graceful_timeout) would
        # either return instantly (healthy path; we already waited via
        # _inflight.join, which is a stricter wait — it covers the whole
        # dispatch_one including the handler that holds the MultiLock entry) or
        # re-wait the same stuck handlers for another full budget (wedged path;
        # 2x regression vs today). Inline TasksMixin's cleanup instead.
        #
        # Why two flags: flipping running=False first would defeat drain via
        # SubscriberUsecase.consume()'s early-exit (queued rows would skip the
        # handler). Halt fetch with _stopping, wake the fetch scheduler,
        # drain _inflight within graceful budget, then flip running and cancel
        # any stragglers.
        #
        # Upstream equivalent (replaced):
        #   TasksMixin.stop -> faststream/_internal/endpoint/subscriber/mixins.py
        #   SubscriberUsecase.stop -> faststream/_internal/endpoint/subscriber/usecase.py
        self._stopping = True
        self._wake_fetch()
        # graceful_timeout=None stays "unbounded" for ping(), but the drain must be
        # strict-bound or one wedged handler hangs stop() forever — clamp None to a
        # finite fallback so move_on_after always has a real deadline (audit 2026-06-14).
        drain_timeout = self._outer_config.graceful_timeout
        if drain_timeout is None:
            drain_timeout = _DEFAULT_DRAIN_TIMEOUT_SECONDS
        with anyio.move_on_after(drain_timeout) as drain_scope:
            async with self._claim_lock:
                pass
            await self._inflight.join()
        if drain_scope.cancelled_caught:
            # F1-04: the drain timed out — in-flight rows are abandoned to lease-expiry
            # retry. Surface it (otherwise a timed-out drain is indistinguishable from a
            # clean one) so operators can tell a rolling deploy left work behind.
            queue = self._config.queues[0] if self._config.queues else ""
            self._log(
                log_level=logging.WARNING,
                message=(
                    f"Outbox drain timed out after {drain_timeout}s; in-flight rows abandoned "
                    "to lease-expiry retry (another replica/restart reclaims them)"
                ),
            )
            self._emit_metric("drain_timeout", {**self._base_tags(queue), "drain_timeout_seconds": drain_timeout})
        self.running = False
        tasks: list[asyncio.Future[typing.Any]] = list(self.tasks)
        if self._claim_result is not None:
            tasks.append(self._claim_result)
        for task in tasks:
            if not task.done():
                task.cancel()
        # P16: await the cancellations so the loops have actually unwound (and released
        # their connections) before stop() returns — otherwise a caller's immediate
        # engine.dispose() races the teardown. return_exceptions swallows CancelledError.
        await asyncio.gather(*tasks, return_exceptions=True)
        self.tasks.clear()
        if self._shared_settlement is not None:
            self._shared_settlement.abandon_queued()
            self._shared_settlement = None
        self._reset_inflight()

    def _reset_inflight(self) -> None:
        """Drop rows still queued in memory; their leases expire and another fetch reclaims them."""
        self._inflight = asyncio.Queue(maxsize=self._config.fetch_batch_size)

    async def _stop_from_handler(self, *, exit_app: bool) -> None:
        if asyncio.current_task() in self.tasks:
            # stop() drains in-flight rows, including the one this worker still holds.
            self._stop_task = asyncio.create_task(self._stop_from_handler(exit_app=exit_app))
            return
        await self.stop()
        if exit_app and (app := self._outer_config.fd_config.context.get("app")):
            app.exit()

    def _wake_for_notification(self, queue: str | None) -> None:
        if self.running and (queue is None or queue in self._served_queues):
            self._wake_fetch()

    def _wake_fetch(self) -> None:
        self._notify_event.set()
        if self._fetch_wakeup is not None:
            self._fetch_wakeup()

    @property
    def _can_claim(self) -> bool:
        return self.running and not self._stopping and self._outer_config.client is not None

    @property
    def _free_slots(self) -> int:
        return self._inflight.maxsize - self._inflight.qsize()

    async def _claim_once(self) -> int:
        async with self._claim_lock:
            if not self._can_claim:
                return 0
            async with self._operation_connection() as fetch_conn:
                rows = await self._bounded(
                    fetch_conn,
                    self._client.fetch(
                        fetch_conn,
                        self._queues,
                        limit=self._free_slots,
                        lease_ttl_seconds=self._config.lease_ttl_seconds,
                    ),
                )
            return self._enqueue_claimed(rows)

    @staticmethod
    async def _claim_group(results: dict["OutboxSubscriber", asyncio.Future[int]]) -> None:
        """Hold claim locks through enqueue and resolve the future for each subscriber."""
        try:
            async with AsyncExitStack() as locks:
                for sub in results:
                    await locks.enter_async_context(sub._claim_lock)  # noqa: SLF001
                active = [sub for sub, result in results.items() if not result.cancelled() and sub._can_claim]  # noqa: SLF001
                if active:
                    await OutboxSubscriber._fetch_and_enqueue_group(active, results)
        except Exception as exc:  # noqa: BLE001
            for result in results.values():
                if not result.done():
                    result.set_exception(exc)
        finally:
            for result in results.values():
                if not result.done():
                    result.cancel()

    @staticmethod
    async def _fetch_and_enqueue_group(
        subscribers: list["OutboxSubscriber"], results: dict["OutboxSubscriber", asyncio.Future[int]]
    ) -> None:
        strictest = min(subscribers, key=lambda sub: sub._config.query_timeout)  # noqa: SLF001
        client = typing.cast("OutboxClient", strictest._client)  # noqa: SLF001
        requests = [(sub._served_queues, sub._free_slots) for sub in subscribers]  # noqa: SLF001
        async with strictest._operation_connection() as conn:  # noqa: SLF001
            rows = await strictest._bounded(  # noqa: SLF001
                conn,
                client._fetch_group(  # noqa: SLF001
                    typing.cast("AsyncConnection", conn),
                    requests,
                    lease_ttl_seconds=strictest._config.lease_ttl_seconds,  # noqa: SLF001
                ),
            )

        subscriber_by_queue = {queue: sub for sub in subscribers for queue in sub._served_queues}  # noqa: SLF001
        rows_by_subscriber: dict[OutboxSubscriber, list[OutboxInnerMessage]] = defaultdict(list)
        for row in rows:
            rows_by_subscriber[subscriber_by_queue[row.queue]].append(row)
        for sub in subscribers:
            if not results[sub].cancelled():
                results[sub].set_result(sub._enqueue_claimed(rows_by_subscriber[sub]))  # noqa: SLF001

    def _enqueue_claimed(self, rows: list[OutboxInnerMessage]) -> int:
        for row in rows:
            self._inflight.put_nowait(row)
        self._emit_metric("fetched", {**self._fetch_tags, "count": len(rows)})
        return len(rows)

    async def _bounded(self, conn: "AsyncConnection | None", statement: Awaitable[_T]) -> _T:
        """Cap a fetch/terminal write at ``query_timeout`` so a silently dropped socket raises.

        On timeout the connection is invalidated (closed without a round-trip on the dead
        socket) and the error propagates, so the outer loop reconnects.
        """
        try:
            async with asyncio.timeout(self._config.query_timeout):
                return await statement
        except TimeoutError:
            if conn is not None:
                await conn.invalidate()
            raise

    async def _worker_loop(self) -> None:
        await self._run_with_reconnect(name="worker", inner=self._worker_inner)

    @asynccontextmanager
    async def _operation_connection(
        self, existing: "AsyncConnection | None" = None
    ) -> AsyncGenerator["AsyncConnection | None"]:
        """Borrow an autocommit connection for one operation, or use the caller's connection."""
        if existing is not None:
            yield existing
            return
        engine = self._client.engine
        if engine is None:
            yield None
            return
        async with AsyncExitStack() as stack:
            async with asyncio.timeout(self._config.query_timeout):
                conn = await stack.enter_async_context(engine.connect())
                conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
            yield conn

    async def _run_with_reconnect(
        self,
        *,
        name: str,
        inner: Callable[[], Awaitable[None]],
    ) -> None:
        """Restart a failed worker loop with exponential backoff."""
        error_attempt = 0
        while self.running:
            if self._outer_config.client is None:
                return
            started = time.monotonic()
            try:
                await inner()
            except Exception as e:  # noqa: BLE001
                if time.monotonic() - started >= _BACKOFF_RESET_THRESHOLD_SECONDS:
                    error_attempt = 0
                self._log(
                    log_level=logging.ERROR,
                    message=f"Outbox {name} loop error: {e!r}; reconnecting",
                    exc_info=e,
                )
                error_attempt = min(error_attempt + 1, _BACKOFF_EXP_CAP)
                await anyio.sleep(_compute_backoff(error_attempt, _BACKOFF_MAX_SECONDS))

    async def _worker_inner(self, *, writer_conn: "AsyncConnection | None" = None) -> None:
        """Dispatch claimed rows and flush completed writes when due or idle."""
        shared = self._shared_settlement if writer_conn is None else None
        settlement = shared or LeaseSettlement(self, writer_conn=writer_conn, batch=True)
        try:
            while self.running:
                if settlement.has_pending:
                    try:
                        row = self._inflight.get_nowait()
                    except asyncio.QueueEmpty:
                        await settlement.flush()
                        row = await self._inflight.get()
                else:
                    row = await self._inflight.get()
                if self._free_slots >= self._refill_at:
                    self._wake_fetch()
                buffered = False
                try:
                    buffered = await self.dispatch_one(row, settlement=settlement)
                except _OutboxConfigError as e:
                    # P18: a config error (e.g. OutboxResponse + foreign publisher) is not a
                    # connection failure. Letting it propagate to _run_with_reconnect would tear
                    # down the worker loop and back off (up to 30s), throttling unrelated
                    # rows. dispatch_one already wrote the recorded outcome, so the retry
                    # strategy applies; log it and continue until the configuration is fixed.
                    self._log(
                        log_level=logging.ERROR,
                        message=f"Outbox configuration error (fix required; row retried per its strategy): {e!r}",
                        exc_info=e,
                    )
                finally:
                    if not buffered:
                        self._inflight.task_done()
                if settlement.flush_due:
                    await settlement.flush()
        finally:
            await settlement.flush_on_exit()

    async def dispatch_one(  # linear pipeline: guard, consume, branch on outcome, flush
        self,
        row: OutboxInnerMessage,
        *,
        writer_conn: "AsyncConnection | None" = None,
        settlement: LeaseSettlement | None = None,
    ) -> bool:
        """Run a single already-leased row through the full consume pipeline.

        Mirrors the per-row body of ``_worker_loop`` so ``TestOutboxBroker`` can drive
        the handler synchronously from ``broker.publish``, matching the FastStream
        test-broker idiom (``TestKafkaBroker`` / ``TestRabbitBroker``). The caller is
        responsible for having acquired the row's lease before invoking this.

        Handler exceptions are logged and swallowed. Production write failures propagate
        to the worker loop for backoff. Synchronous fake dispatch logs and swallows them.

        Returns True iff the row was buffered for batched flush (its ``task_done``/metric
        are deferred until settlement flushes); False when handled inline (flushed here, or
        skipped).
        """
        if settlement is None:
            settlement = LeaseSettlement(self, writer_conn=writer_conn)
        logger = self._outer_config.logger.logger.logger if self._outer_config.logger else None
        row.retry_strategy = self._config.retry_strategy
        base = self._base_tags(row.queue)
        if not row.allow_delivery(max_deliveries=self._config.max_deliveries, logger=logger):
            tags = {**base, "deliveries_count": row.deliveries_count, "reason": "max_deliveries"}
            return await settlement.write_terminal(
                row,
                event="nacked_terminal",
                tags=tags,
            )
        # AckPolicy middleware catches handler exceptions; _CaptureExceptionMiddleware
        # stashes exc onto row.last_exception before nack runs, so retry strategies
        # can branch on exception type. We still wrap to log any escapes (manual-ack
        # fallback that itself raises, etc.) so the dispatch contract is robust.
        self._emit_metric(
            "dispatched",
            {**base, "deliveries_count": row.deliveries_count, "size_bytes": len(row.payload)},
        )
        start_perf = time.perf_counter()
        try:
            await self.consume(row)
        except asyncio.CancelledError:
            row.handler_duration_seconds = time.perf_counter() - start_perf
            self._emit_dispatch_abandoned(row)
            raise
        except _OutboxConfigError:
            # A programming guard tripped after the handler ran. Write the outcome the ack
            # middleware recorded, then re-raise: sync test dispatch surfaces it from
            # outbox.publish, and _worker_inner logs it at ERROR. Settle inline,
            # because a buffered row would be task_done'd twice once the error unwinds.
            row.handler_duration_seconds = time.perf_counter() - start_perf
            await settlement.write_outcome(row, base, inline=True)
            raise
        except Exception as e:  # noqa: BLE001
            # No ack/nack metric here: the row was never marked terminal/retry, so
            # its state is undefined — flushing or emitting an ack/nack would lie.
            # The lease will expire and the row will be reclaimed; the ERROR log is
            # the operator signal.
            self._log(
                log_level=logging.ERROR,
                message=f"Outbox handler error escaped consume(); row left to lease-expiry retry: {e!r}",
                exc_info=e,
            )
            row.handler_duration_seconds = time.perf_counter() - start_perf
            self._emit_dispatch_abandoned(row)
            return False
        row.handler_duration_seconds = time.perf_counter() - start_perf
        return await settlement.write_outcome(row, base)

    def _emit_dispatch_abandoned(self, row: OutboxInnerMessage) -> None:
        """Record a dispatched row left to lease expiry without an outcome write, closing its ``dispatched``."""
        if row.handler_duration_seconds is None:
            return
        self._emit_metric(
            "dispatch_abandoned",
            {
                **self._base_tags(row.queue),
                "deliveries_count": row.deliveries_count,
                "duration_seconds": row.handler_duration_seconds,
            },
        )

    @override
    async def get_one(self, *, timeout: float = 5.0) -> typing.NoReturn:
        raise NotImplementedError(_UNSUPPORTED_PEEK_MSG)

    @override
    def __aiter__(self) -> AsyncIterator["StreamMessage[OutboxInnerMessage]"]:
        # Native FakeStream subscribers (e.g. redis ListSubscriber.__aiter__) implement
        # this against a blocking pop; for the outbox, a true peek would acquire a lease
        # and bump deliveries_count — surprising semantics for a "look but don't touch"
        # API. Route operators at ``broker.fetch_unprocessed`` instead, which is
        # lease-free and doesn't mutate row state.
        raise NotImplementedError(_UNSUPPORTED_PEEK_MSG)

    @override
    async def consume(self, msg: OutboxInnerMessage) -> typing.Any:
        """Override to propagate ``_OutboxConfigError`` from programming guards.

        ``SubscriberUsecase.consume`` swallows all ``Exception`` subclasses except
        ``StopConsume`` / ``SystemExit``. Programming guards (e.g. the
        ``OutboxResponse + foreign-publisher`` dual-fire check in
        ``process_message``) raise ``_OutboxConfigError`` (a ``RuntimeError``
        subclass) so the guard is distinguishable from handler-raised
        ``RuntimeError``s. Re-raising here lets ``dispatch_one`` write the recorded
        outcome and surface the error: sync test dispatch exposes it from
        ``outbox.publish``, and the worker loop logs it at ERROR.

        # Upstream equivalent (extended):
        #   SubscriberUsecase.consume
        #   -> faststream/_internal/endpoint/subscriber/usecase.py
        """
        if not self.running:
            return None
        try:
            return await self.process_message(msg)
        except _OutboxConfigError:
            raise
        except StopConsume:
            await self._stop_from_handler(exit_app=False)
        except SystemExit:
            await self._stop_from_handler(exit_app=True)
        except Exception:  # noqa: BLE001, S110
            # All other exceptions were logged by CriticalLogMiddleware
            pass
        return None

    def _make_response_publisher(
        self,
        message: "StreamMessage[OutboxInnerMessage]",  # noqa: ARG002
    ) -> Sequence["PublisherProto"]:
        # OutboxFakePublisher gates internally on ``isinstance(cmd, OutboxPublishCommand)``,
        # so plain handler returns (None, dict, etc.) become no-ops here. Only handlers
        # that explicitly ``return OutboxResponse(...)`` produce a published row.
        # ty diagnostic: OutboxFakePublisher implements ``_publish`` (the only method
        # SubscriberUsecase.process_message calls on a response publisher) but skips
        # the ``publish``/``request`` boilerplate from the native FakePublisher base.
        # Safe to ignore — those methods are unreachable for response publishers.
        return (OutboxFakePublisher(producer=self._outer_config.producer),)  # ty: ignore[invalid-explicit-return]

    @override
    async def process_message(self, msg: OutboxInnerMessage) -> "Response":
        """Outbox-specific process_message — header propagation (G3) hook.

        Optionally fills empty Response headers with the inbound message's
        headers when ``propagate_inbound_headers=True``, and runs the
        OutboxResponse + foreign-publisher dual-fire guard here too.

        # Upstream equivalent (replaced):
        #   SubscriberUsecase.process_message
        #   -> faststream/_internal/endpoint/subscriber/usecase.py

        Divergence from upstream is strictly additive — the chain composition,
        middleware ordering, parsing-error rethrow, and AckPolicy semantics are
        preserved verbatim. Any new cleanup added upstream to process_message
        must be mirrored here.
        """
        context = self._outer_config.fd_config.context
        logger_state = self._outer_config.logger

        async with AsyncExitStack() as stack:
            stack.enter_context(self.lock)
            stack.enter_context(context.scope("handler_", self))
            stack.enter_context(context.scope("logger", logger_state.logger.logger))
            for k, v in self._outer_config.extra_context.items():
                stack.enter_context(context.scope(k, v))

            middlewares: list[typing.Any] = []
            try:
                for base_m in self._SubscriberUsecase__build__middlewares_stack():  # ty: ignore[missing-attribute]
                    middleware = base_m(msg, context=context)
                    await middleware.__aenter__()
                    middlewares.append(middleware)

                cache: dict[typing.Any, typing.Any] = {}
                for h in self.calls:
                    message = await h.is_suitable(msg, cache)
                    if message is not None:
                        break
                else:
                    error_msg = f"There is no suitable handler for {msg=}"
                    raise SubscriberNotFound(error_msg)

                stack.enter_context(context.scope("log_context", self.get_log_context(message)))
                stack.enter_context(context.scope("message", message))
            finally:
                for middleware in middlewares:
                    stack.push_async_exit(middleware.__aexit__)

            result_msg = ensure_response(
                await h.call(
                    message=message,
                    _extra_middlewares=(m.consume_scope for m in middlewares[::-1]),
                ),
            )

            if not result_msg.correlation_id:
                result_msg.correlation_id = message.correlation_id

            self._maybe_propagate_inbound_headers(result_msg, message)
            self._reject_outbox_response_with_foreign_publisher(result_msg, h.handler)

            for p in chain(
                self._SubscriberUsecase__get_response_publisher(message),  # ty: ignore[missing-attribute]
                h.handler._publishers,  # noqa: SLF001
            ):
                await p._publish(  # noqa: SLF001
                    result_msg.as_publish_command(),
                    _extra_middlewares=(m.publish_scope for m in middlewares[::-1]),
                )

            return result_msg

        return ensure_response(None)

    def _maybe_propagate_inbound_headers(
        self,
        result_msg: "Response",
        message: typing.Any,
    ) -> None:
        """Fill empty Response headers from the inbound message when configured.

        ``propagate_inbound_headers=True`` carries the inbound row's headers onto a
        response that didn't set its own. For a chained ``OutboxResponse`` the
        envelope-managed ``content-type``/``correlation_id`` are dropped first: that
        response re-encodes through ``_encode_payload``, which re-derives content-type
        from the new body and reads correlation_id from the dedicated field, so
        propagating the inbound values would make it raise and nack the *successful*
        inbound row (audit F5-01/F5-02). Foreign-publisher relays don't re-encode and
        keep forwarding these headers verbatim.
        """
        if not (self._config.propagate_inbound_headers and not result_msg.headers):
            return
        propagated = dict(message.headers)
        if isinstance(result_msg, OutboxResponse):
            for managed in ENVELOPE_MANAGED_HEADERS:
                propagated.pop(managed, None)
        result_msg.headers = propagated

    @staticmethod
    def _reject_outbox_response_with_foreign_publisher(
        result_msg: "Response",
        handler: typing.Any,
    ) -> None:
        """Refuse the dual-fire combination: OutboxResponse + foreign publisher.

        OutboxResponse(body=..., queue=..., session=...) writes to the outbox in
        the caller's transaction; a foreign-publisher decorator also publishes
        the relayed body. Both would fire from the chain. That is almost
        certainly not intended — pick one.
        """
        if not isinstance(result_msg, OutboxResponse):
            return
        foreign = [
            p
            for p in handler._publishers  # noqa: SLF001
            if not isinstance(p, OutboxFakePublisher)
        ]
        if not foreign:
            return
        msg = (
            "Handler returned OutboxResponse and is also decorated by a foreign-broker "
            "publisher — this would dual-fire (insert a row into the outbox AND publish "
            "to the foreign broker). Pick one: return a plain value to use the foreign "
            "publisher as a relay, or remove the foreign publisher decorator and keep "
            "OutboxResponse for outbox fan-out."
        )
        raise _OutboxConfigError(msg)

    def get_log_context(
        self,
        message: "StreamMessage[OutboxInnerMessage] | None",
    ) -> dict[str, str]:
        with suppress(Exception):
            if message and message.raw_message:
                return {
                    "queue": message.raw_message.queue,
                    "message_id": getattr(message, "message_id", ""),
                }
        return {"queue": ",".join(self._config.queues), "message_id": ""}
