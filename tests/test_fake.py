import asyncio
import datetime as dt
import json
import logging
import typing
import uuid
from collections.abc import Awaitable, Callable, Mapping
from types import TracebackType
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from faststream import BaseMiddleware, FastStream, StreamMessage
from faststream import Context as _Context
from faststream._internal.producer import ProducerProto
from faststream.exceptions import NackMessage, StopConsume
from faststream.middlewares import AckPolicy
from sqlalchemy import MetaData
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession
from typing_extensions import get_protocol_members

from faststream_outbox import (
    ConstantRetry,
    NoRetry,
    OutboxBroker,
    OutboxMessage,
    OutboxResponse,
    OutboxRouter,
    RetryStrategyProto,
    TestOutboxBroker,
    make_dlq_table,
    make_outbox_table,
)
from faststream_outbox.annotations import (
    OutboxBroker as AnnotatedOutboxBroker,
)
from faststream_outbox.annotations import (
    OutboxClient as AnnotatedOutboxClient,
)
from faststream_outbox.annotations import (
    OutboxMessage as AnnotatedOutboxMessage,
)
from faststream_outbox.annotations import (
    OutboxProducer as AnnotatedOutboxProducer,
)
from faststream_outbox.client import AbstractOutboxClient
from faststream_outbox.configs import OutboxBrokerConfig
from faststream_outbox.envelope import _encode_payload as encode_payload
from faststream_outbox.response import OutboxPublishCommand
from faststream_outbox.router import OutboxRoute
from faststream_outbox.subscriber.config import OutboxSubscriberConfig
from faststream_outbox.testing import FakeOutboxClient, _FakeRow, _to_inner, fake_session


def _make_broker() -> OutboxBroker:
    metadata = MetaData()
    t = make_outbox_table(metadata)
    return OutboxBroker(outbox_table=t)


async def _wait_until(predicate: Callable[[], object], *, timeout: float = 2.0) -> None:  # noqa: ASYNC109
    # Used by run_loops=True tests; sync-mode tests assert directly after publish.
    deadline = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.05)
    msg = "timed out waiting for predicate"  # pragma: no cover - only when the predicate times out, failing the test
    raise AssertionError(msg)  # pragma: no cover - only when the predicate times out, failing the test


async def test_test_broker_producer_satisfies_producer_proto() -> None:
    """The producer the test broker swaps in satisfies ProducerProto: no missing structural members."""
    broker = _make_broker()
    async with TestOutboxBroker(broker):
        producer = broker.config.broker_config.producer
    missing = get_protocol_members(ProducerProto) - set(dir(producer))
    assert not missing, f"test-broker producer missing ProducerProto attrs: {missing}"


async def test_test_broker_producer_refuses_request() -> None:
    broker = _make_broker()
    async with TestOutboxBroker(broker):
        producer = broker.config.broker_config.producer
        with pytest.raises(NotImplementedError, match="request-reply"):
            await producer.request(OutboxPublishCommand(b"x", queue="orders", session=fake_session()))


# --- Sync-mode tests (default TestOutboxBroker) ---------------------------------------


async def test_fake_broker_publish_triggers_handler() -> None:
    """INVARIANT: in sync mode the handler runs before ``publish`` returns.

    This is what makes the test broker usable without background tasks, matching the
    ``TestKafkaBroker`` / ``TestRabbitBroker`` idiom. Routing sync mode through its own simplified
    path rather than the real ``dispatch_one`` would let handler-side behaviour -- ack policy,
    retry, terminal routing -- diverge from production while every test still passed.
    """
    broker = _make_broker()
    received: list[dict] = []

    @broker.subscriber("orders")
    async def handle(body: dict) -> None:
        received.append(body)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish({"order_id": 1}, queue="orders", session=fake_session())

    assert received == [{"order_id": 1}]
    assert test_broker.fake_client.rows == []  # row deleted after ack


async def test_publish_on_a_core_connection_dispatches_under_the_test_broker() -> None:
    broker = _make_broker()
    received: list[dict] = []

    @broker.subscriber("orders")
    async def handle(body: dict) -> None:
        received.append(body)

    async with TestOutboxBroker(broker):
        await broker.publish({"order_id": 1}, queue="orders", session=AsyncMock(spec=AsyncConnection))

    assert received == [{"order_id": 1}]


async def test_sync_batch_inserts_whole_batch_before_dispatch_and_published_first() -> None:
    """S5: sync-mode batch inserts the whole batch before any handler runs, and ``published`` precedes delivery."""
    events: list[str] = []
    seen_counts: list[int] = []
    metadata = MetaData()
    t = make_outbox_table(metadata)

    def _recorder(event: str, tags: Mapping[str, typing.Any]) -> None:
        del tags
        events.append(event)

    broker = OutboxBroker(outbox_table=t, metrics_recorder=_recorder)

    @broker.subscriber("orders")
    async def handle(body: str) -> None:
        del body
        seen_counts.append(len(test_broker.fake_client.rows))

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish_batch("a", "b", "c", queue="orders", session=fake_session())

    # The whole 3-row batch was present before the first handler ran (the old per-feed
    # dispatch would have shown only 1), and ``published`` was emitted before delivery.
    assert seen_counts
    assert seen_counts[0] == 3
    assert events
    assert events[0] == "published"


async def test_fake_broker_publish_batch_triggers_handler() -> None:
    broker = _make_broker()
    received: list[str] = []

    @broker.subscriber("orders")
    async def handle(body: str) -> None:
        received.append(body)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish_batch("a", "b", "c", queue="orders", session=fake_session())

    assert received == ["a", "b", "c"]
    assert test_broker.fake_client.rows == []


async def test_fake_broker_multi_queue_subscriber() -> None:
    broker = _make_broker()
    seen: list[str] = []

    @broker.subscriber(["orders", "shipments"])
    async def handle(body: str) -> None:
        seen.append(body)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish("o-1", queue="orders", session=fake_session())
        await broker.publish("s-1", queue="shipments", session=fake_session())

    assert seen == ["o-1", "s-1"]


async def test_fake_broker_publish_to_unhandled_queue_leaves_row() -> None:
    """Publishing to a queue with no matching subscriber leaves the row in the fake client."""
    broker = _make_broker()

    @broker.subscriber("orders")
    async def handle(body: str) -> None: ...

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish("not-mine", queue="other-queue", session=fake_session())

    assert len(test_broker.fake_client.rows) == 1
    assert test_broker.fake_client.rows[0].queue == "other-queue"


async def test_fake_broker_failing_handler_with_no_retry_deletes_row() -> None:
    broker = _make_broker()

    @broker.subscriber("orders", retry_strategy=NoRetry())
    async def handle(body: str) -> None:
        del body
        msg = "boom"
        raise RuntimeError(msg)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish("x", queue="orders", session=fake_session())

    assert test_broker.fake_client.rows == []


async def test_fake_broker_failing_handler_with_default_retry_keeps_row() -> None:
    """The default retry policy must reschedule (not delete) on a transient handler error."""
    broker = _make_broker()

    @broker.subscriber("orders")
    async def handle(body: str) -> None:
        del body
        msg = "boom"
        raise RuntimeError(msg)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish("x", queue="orders", session=fake_session())

    assert len(test_broker.fake_client.rows) == 1
    row = test_broker.fake_client.rows[0]
    assert row.attempts_count == 1
    assert row.next_attempt_at > dt.datetime.now(tz=dt.UTC)  # rescheduled, not deleted


async def test_fake_broker_correlation_id_in_handler_context() -> None:
    from faststream import Context  # noqa: PLC0415

    broker = _make_broker()
    seen: list[str] = []

    @broker.subscriber("orders")
    async def handle(body: dict, correlation_id: str = Context("message.correlation_id")) -> None:
        del body
        seen.append(correlation_id)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish({"x": 1}, queue="orders", correlation_id="trace-xyz", session=fake_session())

    assert seen == ["trace-xyz"]


async def test_fake_broker_no_handler_no_dispatch() -> None:
    broker = _make_broker()
    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        # No subscribers registered — publishing should leave the row in the fake client.
        await broker.publish("nope", queue="orders", session=fake_session())
    assert len(test_broker.fake_client.rows) == 1


async def test_fake_broker_request_raises() -> None:
    broker = _make_broker()
    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        with pytest.raises(NotImplementedError):
            await broker.request(b"x")


async def test_fake_broker_publish_with_timer_id_dedups() -> None:
    broker = _make_broker()
    # No subscriber for "timers": rows persist so we can observe dedup behavior.
    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        first = await broker.publish("x", queue="timers", timer_id="email-1", session=fake_session())
        second = await broker.publish("y", queue="timers", timer_id="email-1", session=fake_session())
    assert first is not None
    assert second is None
    assert len(test_broker.fake_client.rows) == 1


async def test_fake_broker_publish_with_timer_conflict_extend_updates_the_row() -> None:
    broker = _make_broker()
    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        first = await broker.publish("x", queue="timers", timer_id="op-1", session=fake_session())
        second = await broker.publish(
            "y",
            queue="timers",
            timer_id="op-1",
            timer_conflict="extend",
            activate_in=dt.timedelta(minutes=10),
            session=fake_session(),
        )
    assert first is not None
    assert second == first
    [row] = test_broker.fake_client.rows
    assert row.payload == encode_payload("y")[0]
    assert row.next_attempt_at > dt.datetime.now(tz=dt.UTC)


async def test_extend_of_a_stored_timer_is_not_dispatched_again() -> None:
    broker = _make_broker()
    received: list[str] = []

    @broker.subscriber("timers")
    async def handle(body: str) -> None:
        received.append(body)  # pragma: no cover  # the extend must not dispatch

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        rid = test_broker.feed("timers", b"x", timer_id="op-1")
        extended = await broker.publish(
            "y", queue="timers", timer_id="op-1", timer_conflict="extend", session=fake_session()
        )
    assert extended == rid
    assert received == []


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({"timer_conflict": "extend"}, "timer_conflict='extend' requires a timer_id"),
        ({"timer_id": "op-1", "timer_conflict": "replace"}, "timer_conflict must be one of"),
    ],
)
async def test_fake_broker_publish_rejects_a_bad_timer_conflict(kwargs: dict[str, typing.Any], match: str) -> None:
    broker = _make_broker()
    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        with pytest.raises(ValueError, match=match):
            await broker.publish("x", queue="timers", session=fake_session(), **kwargs)
    assert test_broker.fake_client.rows == []


async def test_fake_broker_publish_with_activate_in_dispatches_immediately() -> None:
    """Sync mode ignores activate_in — timers fire immediately."""
    broker = _make_broker()
    received: list[str] = []

    @broker.subscriber("orders")
    async def handle(body: str) -> None:
        received.append(body)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish(
            "delayed",
            queue="orders",
            activate_in=dt.timedelta(seconds=5),
            session=fake_session(),
        )

    assert received == ["delayed"]
    assert test_broker.fake_client.rows == []


async def test_fake_broker_publish_with_activate_at_dispatches_immediately() -> None:
    broker = _make_broker()
    received: list[str] = []

    @broker.subscriber("orders")
    async def handle(body: str) -> None:
        received.append(body)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        future = dt.datetime.now(tz=dt.UTC) + dt.timedelta(seconds=5)
        await broker.publish("at-future", queue="orders", activate_at=future, session=fake_session())

    assert received == ["at-future"]
    assert test_broker.fake_client.rows == []


async def test_fake_broker_publish_batch_with_activate_in_dispatches_immediately() -> None:
    broker = _make_broker()
    received: list[str] = []

    @broker.subscriber("orders")
    async def handle(body: str) -> None:
        received.append(body)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish_batch(
            "a",
            "b",
            queue="orders",
            activate_in=dt.timedelta(seconds=5),
            session=fake_session(),
        )

    assert received == ["a", "b"]
    assert test_broker.fake_client.rows == []


async def test_fake_broker_publish_batch_with_activate_at_dispatches_immediately() -> None:
    broker = _make_broker()
    received: list[str] = []

    @broker.subscriber("orders")
    async def handle(body: str) -> None:
        received.append(body)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        future = dt.datetime.now(tz=dt.UTC) + dt.timedelta(seconds=5)
        await broker.publish_batch("a", "b", queue="orders", activate_at=future, session=fake_session())

    assert received == ["a", "b"]
    assert test_broker.fake_client.rows == []


async def test_fake_broker_publish_rejects_both_activate_in_and_activate_at() -> None:
    broker = _make_broker()
    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        with pytest.raises(ValueError, match="at most one of activate_in / activate_at"):
            await broker.publish(
                "x",
                queue="orders",
                activate_in=dt.timedelta(seconds=1),
                activate_at=dt.datetime.now(tz=dt.UTC),
                session=fake_session(),
            )


async def test_fake_broker_publish_batch_rejects_both_activate_in_and_activate_at() -> None:
    broker = _make_broker()
    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        with pytest.raises(ValueError, match="at most one of activate_in / activate_at"):
            await broker.publish_batch(
                "x",
                queue="orders",
                activate_in=dt.timedelta(seconds=1),
                activate_at=dt.datetime.now(tz=dt.UTC),
                session=fake_session(),
            )


async def test_fake_broker_publish_rejects_naive_activate_at() -> None:
    """Parity with real broker: a naive activate_at must raise so tests catch the bug pre-prod."""
    broker = _make_broker()
    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        with pytest.raises(ValueError, match="requires activate_at to be timezone-aware"):
            await broker.publish(
                "x",
                queue="orders",
                activate_at=dt.datetime.now(),  # noqa: DTZ005
                session=fake_session(),
            )


async def test_fake_broker_publish_batch_rejects_naive_activate_at() -> None:
    broker = _make_broker()
    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        with pytest.raises(ValueError, match="requires activate_at to be timezone-aware"):
            await broker.publish_batch(
                "x",
                queue="orders",
                activate_at=dt.datetime.now(),  # noqa: DTZ005
                session=fake_session(),
            )


async def test_fake_broker_publish_batch_empty_bodies_is_noop() -> None:
    broker = _make_broker()
    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish_batch(queue="orders", session=fake_session())
    assert test_broker.fake_client.rows == []


async def test_fake_broker_cancel_timer_removes_row() -> None:
    broker = _make_broker()
    test_broker = TestOutboxBroker(broker)
    # No handler for "timers" — row persists after publish so we can cancel it.
    async with test_broker:
        await broker.publish("x", queue="timers", timer_id="email-1", session=fake_session())
        assert len(test_broker.fake_client.rows) == 1
        cancelled = await broker.cancel_timer(queue="timers", timer_id="email-1", session=fake_session())
        assert cancelled is True
        assert test_broker.fake_client.rows == []


async def test_fake_broker_fetch_unprocessed_reads_fake_client() -> None:
    """``broker.fetch_unprocessed`` in test mode reads the in-memory store, not SQLAlchemy."""
    broker = _make_broker()
    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        # No subscriber — rows stay in fake client.
        await broker.publish("a", queue="q1", session=fake_session())
        await broker.publish("b", queue="q2", session=fake_session())

        all_rows = await broker.fetch_unprocessed(session=fake_session())
        assert [r.queue for r in all_rows] == ["q1", "q2"]

        q1_only = await broker.fetch_unprocessed(queue="q1", session=fake_session())
        assert [r.queue for r in q1_only] == ["q1"]


async def test_fake_broker_fetch_unprocessed_respects_limit() -> None:
    """B16: limit= (production signature) must be accepted and cap the result set under the test broker."""
    broker = _make_broker()
    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        for i in range(5):
            await broker.publish(str(i), queue="q1", session=fake_session())
        limited = await broker.fetch_unprocessed(limit=2, session=fake_session())
        assert len(limited) == 2
        all_rows = await broker.fetch_unprocessed(session=fake_session())
        assert len(all_rows) == 5


async def test_fake_broker_fetch_unprocessed_rejects_non_positive_limit() -> None:
    """F4-04: the test broker mirrors the real limit validation (no silent rows[:-1] divergence on limit=-1)."""
    broker = _make_broker()
    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        for bad in (0, -1):
            with pytest.raises(ValueError, match="limit"):
                await broker.fetch_unprocessed(limit=bad, session=fake_session())


async def test_fake_broker_router_subscriber_receives_publish() -> None:
    received: list[str] = []
    router = OutboxRouter()

    @router.subscriber("orders")
    async def handle(body: str) -> None:
        received.append(body)

    broker = _make_broker()
    broker.include_router(router)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish("via-router", queue="orders", session=fake_session())

    assert received == ["via-router"]


async def test_outbox_route_accepts_ack_policy() -> None:
    """B4: ``OutboxRoute(..., ack_policy=...)`` flows through to the registered subscriber."""

    async def handle(body: str) -> None:
        del body

    router = OutboxRouter(handlers=(OutboxRoute(handle, queues="orders", ack_policy=AckPolicy.REJECT_ON_ERROR),))

    broker = _make_broker()
    broker.include_router(router)
    # Router-registered subscribers live on the router, not directly on
    # ``broker._subscribers``; ``broker.subscribers`` (property) walks both.
    sub = broker.subscribers[0]
    assert sub.ack_policy is AckPolicy.REJECT_ON_ERROR

    # Drive a publish so the handler actually runs end-to-end — exercises
    # ack_policy through the full dispatch path (not just the stored value).
    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish("payload", queue="orders", session=fake_session())
    assert test_broker.fake_client.rows == []  # handler succeeded → row deleted


async def test_fake_broker_publish_invokes_flush_terminal_when_lease_lost() -> None:
    """``delete_with_lease`` returning False is logged and skipped, not raised."""

    class LeaseLostClient(FakeOutboxClient):
        async def delete_with_lease(self, *args: object, **kwargs: object) -> bool:  # noqa: ARG002
            return False

    events: list[tuple[str, dict[str, typing.Any]]] = []

    def recorder(event: str, tags: Mapping[str, typing.Any]) -> None:
        events.append((event, dict(tags)))

    broker = OutboxBroker(outbox_table=make_outbox_table(MetaData()), metrics_recorder=recorder)
    received: list[str] = []

    @broker.subscriber("orders")
    async def handle(body: str) -> None:
        received.append(body)

    test_broker = TestOutboxBroker(broker)
    test_broker.fake_client = LeaseLostClient()
    async with test_broker:
        await broker.publish("lease-lost", queue="orders", session=fake_session())

    assert received == ["lease-lost"]
    # P17 + lease-lost: the failed delete emits lease_lost(phase=terminal); the paired
    # ``acked`` is suppressed (emit-after-flush), so a lease-lost row isn't double-counted.
    assert [tags["phase"] for ev, tags in events if ev == "lease_lost"] == ["terminal"]
    assert "acked" not in [ev for ev, _ in events]


async def test_fake_broker_publish_invokes_flush_retry_when_lease_lost() -> None:
    """``mark_pending_with_lease`` returning False is logged and skipped on a nacked handler."""

    class LeaseLostRetryClient(FakeOutboxClient):
        async def mark_pending_with_lease(self, *args: object, **kwargs: object) -> bool:  # noqa: ARG002
            return False

    events: list[tuple[str, dict[str, typing.Any]]] = []

    def recorder(event: str, tags: Mapping[str, typing.Any]) -> None:
        events.append((event, dict(tags)))

    broker = OutboxBroker(outbox_table=make_outbox_table(MetaData()), metrics_recorder=recorder)
    attempts: list[str] = []

    @broker.subscriber("orders", retry_strategy=ConstantRetry(delay_seconds=0.05, max_attempts=10))
    async def handle(body: str) -> None:
        attempts.append(body)
        msg = "always fails"
        raise RuntimeError(msg)

    test_broker = TestOutboxBroker(broker)
    test_broker.fake_client = LeaseLostRetryClient()
    async with test_broker:
        await broker.publish("never-cleared", queue="orders", session=fake_session())

    assert attempts == ["never-cleared"]
    # The failed retry-update emits lease_lost(phase=retry); the paired ``nacked_retried``
    # is suppressed (emit-after-flush), so a lease-lost row isn't double-counted.
    assert [tags["phase"] for ev, tags in events if ev == "lease_lost"] == ["retry"]
    assert "nacked_retried" not in [ev for ev, _ in events]


async def test_fake_broker_publish_swallows_post_consume_failure() -> None:
    """``dispatch_one``'s outer except catches a delete that raises, so the next publish still works."""

    class RaisingDeleteClient(FakeOutboxClient):
        def __init__(self) -> None:
            super().__init__()
            self.calls = 0

        async def delete_with_lease(
            self,
            conn: object,
            message_id: int,
            acquired_token: uuid.UUID,
            *,
            dlq_payload: "typing.Mapping[str, typing.Any] | None" = None,
        ) -> bool:
            self.calls += 1
            if self.calls == 1:
                msg = "delete blew up"
                raise RuntimeError(msg)
            return await super().delete_with_lease(conn, message_id, acquired_token, dlq_payload=dlq_payload)

    broker = _make_broker()
    received: list[str] = []

    @broker.subscriber("orders")
    async def handle(body: str) -> None:
        received.append(body)

    test_broker = TestOutboxBroker(broker)
    raising = RaisingDeleteClient()
    test_broker.fake_client = raising
    async with test_broker:
        await broker.publish("first-fails-on-delete", queue="orders", session=fake_session())
        await broker.publish("second-ok", queue="orders", session=fake_session())

    assert raising.calls >= 2
    assert received == ["first-fails-on-delete", "second-ok"]


async def test_fake_broker_retry_strategy_receives_handler_exception() -> None:
    """RetryStrategyProto.get_next_attempt_delay must see the raised exception."""
    seen_exceptions: list[BaseException | None] = []

    class RecordingStrategy(RetryStrategyProto):
        def get_next_attempt_delay(
            self,
            *,
            first_attempt_at: dt.datetime,  # noqa: ARG002
            last_attempt_at: dt.datetime,  # noqa: ARG002
            attempts_count: int,  # noqa: ARG002
            exception: BaseException | None = None,
        ) -> float | None:
            seen_exceptions.append(exception)
            return None  # terminal

    broker = _make_broker()

    @broker.subscriber("orders", retry_strategy=RecordingStrategy())
    async def handle(body: str) -> None:
        del body
        msg = "boom-transient"
        raise RuntimeError(msg)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish("payload", queue="orders", session=fake_session())

    assert len(seen_exceptions) == 1
    exc = seen_exceptions[0]
    assert isinstance(exc, RuntimeError)
    assert str(exc) == "boom-transient"


# --- Loop-mode tests (run_loops=True) -------------------------------------------------


async def test_loop_mode_feed_wakes_fetch_loop_via_notify() -> None:
    """P30: feeding a row in loop mode wakes the fetch loop via NOTIFY, not the full poll interval.

    With a deliberately slow 30s poll, the handler must still run within 2s — a 15x margin
    that the poll path provably cannot meet, so only the _notify_event wakeup (the production
    NOTIFY analogue) can deliver it in time. F7-07: makes a broken NOTIFY fail, not flake.
    """
    broker = _make_broker()
    handled = asyncio.Event()

    @broker.subscriber("orders", min_fetch_interval=30.0, max_fetch_interval=30.0)
    async def handle(body: str) -> None:
        del body
        handled.set()

    test_broker = TestOutboxBroker(broker, run_loops=True)
    async with test_broker:
        await asyncio.sleep(0.05)  # let the loop do its first (empty) fetch and enter the idle wait
        payload, hdrs = encode_payload("x")
        test_broker.feed("orders", payload, headers=hdrs)
        await asyncio.wait_for(handled.wait(), timeout=2.0)  # ~30s without the notify wakeup


async def test_loop_mode_backlog_drains_without_waiting_for_the_poll_interval() -> None:
    """INVARIANT: a fetch loop with a full in-flight queue refetches as soon as workers free space.

    One NOTIFY wakes the loop for a 30-row backlog with a 10-row batch and a 30 s poll. If the
    full-queue branch waits on the poll timer instead of on workers freeing slots, every batch after
    the first waits `min_fetch_interval`, and a backlog that arrives without a NOTIFY (restart,
    retries, timers coming due) drains at `fetch_batch_size / min_fetch_interval` whatever
    `max_workers` is.
    """
    broker = _make_broker()
    handled: list[str] = []

    @broker.subscriber("orders", fetch_batch_size=10, min_fetch_interval=30.0, max_fetch_interval=30.0)
    async def handle(body: str) -> None:
        handled.append(body)

    test_broker = TestOutboxBroker(broker, run_loops=True)
    async with test_broker:
        await asyncio.sleep(0.05)
        for i in range(30):
            payload, hdrs = encode_payload(f"m{i}")
            test_broker.feed("orders", payload, headers=hdrs)
        await _wait_until(lambda: len(handled) == 30)


async def test_loop_mode_fetch_loop_claims_at_least_half_a_batch_per_fetch() -> None:
    """INVARIANT: the fetch loop claims only once half a batch of in-flight slots is free.

    Fetching whenever a single slot frees up turns each claim into a one-row round trip, so the
    fetch CTE runs about once per message and `fetch_batch_size` stops mattering.
    """
    fetched: list[int] = []

    def recorder(event: str, tags: typing.Mapping[str, typing.Any]) -> None:
        if event == "fetched" and tags["count"]:
            fetched.append(tags["count"])

    broker = OutboxBroker(outbox_table=make_outbox_table(MetaData()), metrics_recorder=recorder)
    handled: list[str] = []

    @broker.subscriber("orders", fetch_batch_size=10, min_fetch_interval=30.0, max_fetch_interval=30.0)
    async def handle(body: str) -> None:
        await asyncio.sleep(0)
        handled.append(body)

    test_broker = TestOutboxBroker(broker, run_loops=True)
    async with test_broker:
        await asyncio.sleep(0.05)
        for i in range(100):
            payload, hdrs = encode_payload(f"m{i}")
            test_broker.feed("orders", payload, headers=hdrs)
        await _wait_until(lambda: len(handled) == 100)

    assert sum(fetched) == 100
    assert min(fetched[:-1]) >= 5, fetched


async def test_loop_mode_publish_wakes_fetch_loop_via_notify() -> None:
    """P30: broker.publish in loop mode wakes the fetch loop (single-publish notify path)."""
    broker = _make_broker()
    handled = asyncio.Event()

    @broker.subscriber("orders", min_fetch_interval=30.0, max_fetch_interval=30.0)
    async def handle(body: str) -> None:
        del body
        handled.set()

    test_broker = TestOutboxBroker(broker, run_loops=True)
    async with test_broker:
        await asyncio.sleep(0.05)
        await broker.publish("x", queue="orders", session=fake_session())
        await asyncio.wait_for(handled.wait(), timeout=2.0)


async def test_loop_mode_publish_batch_wakes_fetch_loop_via_notify() -> None:
    """P30: broker.publish_batch in loop mode wakes the fetch loop (batch notify path)."""
    broker = _make_broker()
    handled: list[str] = []
    done = asyncio.Event()

    @broker.subscriber("orders", min_fetch_interval=30.0, max_fetch_interval=30.0)
    async def handle(body: str) -> None:
        handled.append(body)
        if len(handled) == 2:
            done.set()

    test_broker = TestOutboxBroker(broker, run_loops=True)
    async with test_broker:
        await asyncio.sleep(0.05)
        await broker.publish_batch("a", "b", queue="orders", session=fake_session())
        await asyncio.wait_for(done.wait(), timeout=2.0)


async def test_loop_mode_failing_handler_with_retry_reschedules() -> None:
    broker = _make_broker()
    attempts: list[str] = []

    @broker.subscriber(
        "orders",
        min_fetch_interval=0.01,
        max_fetch_interval=0.05,
        retry_strategy=ConstantRetry(delay_seconds=0.05, max_attempts=3),
    )
    async def handle(body: str) -> None:
        attempts.append(body)
        if len(attempts) < 3:
            msg = "transient"
            raise RuntimeError(msg)

    test_broker = TestOutboxBroker(broker, run_loops=True)
    async with test_broker:
        p, h = encode_payload("retry-me")
        test_broker.feed("orders", p, headers=h)
        await _wait_until(lambda: len(attempts) == 3, timeout=3.0)
        await _wait_until(lambda: not test_broker.fake_client.rows, timeout=1.0)


async def test_loop_mode_max_deliveries_drops_row() -> None:
    broker = _make_broker()

    @broker.subscriber(
        "orders",
        min_fetch_interval=0.01,
        max_fetch_interval=0.05,
        max_deliveries=1,
    )
    async def handle(body: str) -> None: ...

    test_broker = TestOutboxBroker(broker, run_loops=True)
    async with test_broker:
        p, h = encode_payload("never")
        test_broker.feed("orders", p, headers=h)
        # Pre-bump deliveries_count so allow_delivery rejects on first claim — handler
        # never runs, the row is just dropped.
        test_broker.fake_client.rows[0].deliveries_count = 5
        await _wait_until(lambda: not test_broker.fake_client.rows, timeout=2.0)


async def test_loop_mode_expired_lease_is_reclaimed() -> None:
    broker = _make_broker()
    received: list[str] = []

    @broker.subscriber(
        "orders",
        min_fetch_interval=0.01,
        max_fetch_interval=0.05,
        lease_ttl_seconds=0.1,
    )
    async def handle(body: str) -> None:
        received.append(body)

    test_broker = TestOutboxBroker(broker, run_loops=True)
    async with test_broker:
        # Manually create a row with an expired lease — fetch must reclaim it.
        old = dt.datetime.now(tz=dt.UTC) - dt.timedelta(seconds=10)
        test_broker.fake_client._rows.append(  # noqa: SLF001
            _FakeRow(
                id=99,
                queue="orders",
                payload=encode_payload("stuck-payload")[0],
                headers=encode_payload("stuck-payload")[1],
                acquired_at=old,
                acquired_token=uuid.uuid4(),
            ),
        )
        test_broker.fake_client._next_id = 100  # noqa: SLF001
        await _wait_until(lambda: received, timeout=3.0)


async def test_loop_mode_delays_delivery_by_next_attempt_at() -> None:
    broker = _make_broker()
    received: list[str] = []

    @broker.subscriber("orders", min_fetch_interval=0.01, max_fetch_interval=0.05)
    async def handle(body: str) -> None:
        received.append(body)

    test_broker = TestOutboxBroker(broker, run_loops=True)
    async with test_broker:
        future = dt.datetime.now(tz=dt.UTC) + dt.timedelta(milliseconds=300)
        test_broker.feed("orders", b'"delayed"', next_attempt_at=future, headers={"content-type": "application/json"})
        # Before the gate opens: nothing delivered.
        await asyncio.sleep(0.1)
        assert received == []
        # After the gate opens (and at least one fetch tick): delivered.
        await _wait_until(lambda: received, timeout=2.0)
    assert received == ["delayed"]


async def test_shared_fetch_loop_keeps_other_subscribers_moving_during_a_stalled_claim() -> None:
    started = asyncio.Event()
    release = asyncio.Event()
    delivered = asyncio.Event()

    class StallingFetchClient(FakeOutboxClient):
        async def fetch(self, conn, queues, *, limit, lease_ttl_seconds):
            if queues == ["slow"]:
                started.set()
                await release.wait()
            return await super().fetch(conn, queues, limit=limit, lease_ttl_seconds=lease_ttl_seconds)

    broker = _make_broker()

    @broker.subscriber("slow")
    async def slow(body: str) -> None: ...

    @broker.subscriber("fast")
    async def fast(body: str) -> None:
        assert body == "ready"
        delivered.set()

    test_broker = TestOutboxBroker(broker, run_loops=True)
    test_broker.fake_client = StallingFetchClient()
    async with test_broker:
        try:
            assert all(len(sub.tasks) == 1 for sub in broker._subscribers)  # noqa: SLF001
            await asyncio.wait_for(started.wait(), timeout=2.0)
            payload, headers = encode_payload("ready")
            test_broker.feed("fast", payload, headers=headers)
            await asyncio.wait_for(delivered.wait(), timeout=2.0)
        finally:
            release.set()


async def test_shared_fetch_loop_bounds_concurrent_claims_and_serves_waiting_subscribers() -> None:
    started: set[str] = set()
    release = asyncio.Event()
    broker = _make_broker()
    queues = {f"queue_{i}" for i in range(10)}

    class BlockingFetchClient(FakeOutboxClient):
        async def fetch(self, conn, queues, *, limit, lease_ttl_seconds):
            started.update(queues)
            await release.wait()
            return await super().fetch(conn, queues, limit=limit, lease_ttl_seconds=lease_ttl_seconds)

    async def handle(body: str) -> None: ...

    for queue in sorted(queues):
        broker.subscriber(queue)(handle)

    test_broker = TestOutboxBroker(broker, run_loops=True)
    test_broker.fake_client = BlockingFetchClient()
    async with test_broker:
        try:
            await _wait_until(lambda: len(started) >= 8, timeout=1.0)
            assert len(started) == 8
        finally:
            release.set()
        await _wait_until(lambda: started == queues, timeout=1.0)


async def test_shared_fetch_notifications_leave_other_idle_subscribers_asleep() -> None:
    polls: list[str] = []
    delivered = asyncio.Event()
    broker = _make_broker()

    class RecordingFetchClient(FakeOutboxClient):
        async def fetch(self, conn, queues, *, limit, lease_ttl_seconds):
            polls.extend(queues)
            return await super().fetch(conn, queues, limit=limit, lease_ttl_seconds=lease_ttl_seconds)

    @broker.subscriber("target", min_fetch_interval=30.0, max_fetch_interval=30.0)
    async def handle_target(body: str) -> None:
        assert body == "message"
        delivered.set()

    @broker.subscriber("other", min_fetch_interval=30.0, max_fetch_interval=30.0)
    async def handle_other(body: str) -> None: ...

    test_broker = TestOutboxBroker(broker, run_loops=True)
    test_broker.fake_client = RecordingFetchClient()
    async with test_broker:
        await _wait_until(lambda: set(polls) == {"target", "other"})
        polls.clear()
        payload, headers = encode_payload("message")
        test_broker.feed("target", payload, headers=headers)
        await asyncio.wait_for(delivered.wait(), timeout=1.0)

    assert set(polls) == {"target"}


async def test_loop_mode_fetch_loop_recovers_from_client_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("faststream_outbox._fetch_scheduler._BACKOFF_RESET_THRESHOLD_SECONDS", 0.0)
    first_poll = asyncio.Event()
    failed = asyncio.Event()

    class FlakyFetchClient(FakeOutboxClient):
        async def fetch(self, conn, queues, *, limit, lease_ttl_seconds):
            if not first_poll.is_set():
                first_poll.set()
                return []
            if not failed.is_set():
                failed.set()
                msg = "transient db error"
                raise RuntimeError(msg)
            return await super().fetch(conn, queues, limit=limit, lease_ttl_seconds=lease_ttl_seconds)

    broker = _make_broker()
    received: list[str] = []

    @broker.subscriber("orders", min_fetch_interval=0.01, max_fetch_interval=0.05)
    async def handle(body: str) -> None:
        received.append(body)

    test_broker = TestOutboxBroker(broker, run_loops=True)
    test_broker.fake_client = FlakyFetchClient()
    async with test_broker:
        await asyncio.wait_for(failed.wait(), timeout=1.0)
        p, h = encode_payload("after-error")
        test_broker.feed("orders", p, headers=h)
        await _wait_until(lambda: received, timeout=5.0)


async def test_loop_mode_fetch_loop_backs_off_when_inflight_full() -> None:
    broker = _make_broker()
    handler_started = asyncio.Event()
    release_handler = asyncio.Event()
    received: list[str] = []

    @broker.subscriber(
        "orders",
        max_workers=1,
        fetch_batch_size=1,
        min_fetch_interval=0.01,
        max_fetch_interval=0.05,
    )
    async def handle(body: str) -> None:
        handler_started.set()
        await release_handler.wait()
        received.append(body)

    test_broker = TestOutboxBroker(broker, run_loops=True)
    async with test_broker:
        p, h = encode_payload("first")
        test_broker.feed("orders", p, headers=h)
        await asyncio.wait_for(handler_started.wait(), timeout=2.0)
        # Second feed while worker is busy: fetch loop sees inflight queue full,
        # takes the short-sleep branch.
        p2, h2 = encode_payload("second")
        test_broker.feed("orders", p2, headers=h2)
        await asyncio.sleep(0.1)
        release_handler.set()
        await _wait_until(lambda: len(received) == 2, timeout=5.0)


async def test_loop_mode_flush_with_no_lease_token_is_noop() -> None:
    """Fetch strips the lease token → _flush_terminal early-returns. Loop-only path."""

    class TokenStrippingClient(FakeOutboxClient):
        async def fetch(self, conn, queues, *, limit, lease_ttl_seconds):
            rows = await super().fetch(conn, queues, limit=limit, lease_ttl_seconds=lease_ttl_seconds)
            for row in rows:
                row.acquired_token = None
            return rows

    broker = _make_broker()
    received: list[str] = []

    @broker.subscriber("orders", min_fetch_interval=0.01, max_fetch_interval=0.05)
    async def handle(body: str) -> None:
        received.append(body)

    test_broker = TestOutboxBroker(broker, run_loops=True)
    test_broker.fake_client = TokenStrippingClient()
    async with test_broker:
        p, h = encode_payload("no-token")
        test_broker.feed("orders", p, headers=h)
        await _wait_until(lambda: received, timeout=5.0)

    # The worker's row had its lease token stripped at fetch -> _flush_terminal early-returns
    # without deleting. Pin that the no-op preserved the row (was: only the handler ran).
    assert len(test_broker.fake_client.rows) == 1


async def test_loop_mode_flush_retry_with_no_lease_token_is_noop() -> None:
    class TokenStrippingClient(FakeOutboxClient):
        async def fetch(self, conn, queues, *, limit, lease_ttl_seconds):
            rows = await super().fetch(conn, queues, limit=limit, lease_ttl_seconds=lease_ttl_seconds)
            for row in rows:
                row.acquired_token = None
            return rows

    broker = _make_broker()
    attempts: list[str] = []

    @broker.subscriber(
        "orders",
        min_fetch_interval=0.01,
        max_fetch_interval=0.05,
        retry_strategy=ConstantRetry(delay_seconds=0.05, max_attempts=3),
    )
    async def handle(body: str) -> None:
        attempts.append(body)
        msg = "fail"
        raise RuntimeError(msg)

    test_broker = TestOutboxBroker(broker, run_loops=True)
    test_broker.fake_client = TokenStrippingClient()
    async with test_broker:
        p, h = encode_payload("retry-no-token")
        test_broker.feed("orders", p, headers=h)
        await _wait_until(lambda: attempts, timeout=5.0)

    # _flush_retry early-returns on the stripped token -> the row is neither rescheduled nor
    # lost; pin that it survives (was: only the handler ran).
    assert len(test_broker.fake_client.rows) == 1


async def test_loop_mode_retry_strategy_can_branch_on_exception_type() -> None:
    """Subclass pattern from retry.py docstring: retry transient, terminate on permanent."""
    attempts: list[str] = []

    class TransientOnlyStrategy(RetryStrategyProto):
        def get_next_attempt_delay(
            self,
            *,
            first_attempt_at: dt.datetime,  # noqa: ARG002
            last_attempt_at: dt.datetime,  # noqa: ARG002
            attempts_count: int,  # noqa: ARG002
            exception: BaseException | None = None,
        ) -> float | None:
            if isinstance(exception, ValueError):
                return None  # permanent → terminal
            return 0.05  # transient → retry

    broker = _make_broker()

    @broker.subscriber(
        "orders",
        min_fetch_interval=0.01,
        max_fetch_interval=0.05,
        retry_strategy=TransientOnlyStrategy(),
    )
    async def handle(body: str) -> None:
        attempts.append(body)
        if len(attempts) == 1:
            msg = "transient"
            raise RuntimeError(msg)
        msg = "permanent"
        raise ValueError(msg)

    test_broker = TestOutboxBroker(broker, run_loops=True)
    async with test_broker:
        p, h = encode_payload("body")
        test_broker.feed("orders", p, headers=h)
        await _wait_until(lambda: not test_broker.fake_client.rows, timeout=5.0)

    assert len(attempts) == 2


async def test_subscriber_with_no_handler_skips_loop_setup() -> None:
    """Calling subscriber.start() with no handler attached early-returns; no loops spawn."""
    from faststream_outbox.subscriber.factory import create_subscriber  # noqa: PLC0415

    metadata = MetaData()
    t = make_outbox_table(metadata)
    broker = OutboxBroker(outbox_table=t)
    sub = create_subscriber(
        queues=["empty-queue"],
        max_workers=1,
        retry_strategy=None,
        fetch_batch_size=1,
        min_fetch_interval=1.0,
        max_fetch_interval=10.0,
        lease_ttl_seconds=60.0,
        max_deliveries=None,
        terminal_flush_batch_size=1,
        config=broker.config.broker_config,  # type: ignore[arg-type]
    )
    broker._subscribers.add(sub)  # noqa: SLF001
    async with TestOutboxBroker(broker, run_loops=True):
        # Inside the test broker the logger is wired; call start() directly so the
        # ``if not self.calls: return`` branch fires (no add_call() was performed).
        await sub.start()
        assert sub.tasks == [] or all(t.done() for t in sub.tasks)


async def test_loop_mode_spawns_each_loop_once() -> None:
    """B14: the upstream harness calls the patched start() twice; loops must spawn once, not 2x."""
    broker = _make_broker()

    @broker.subscriber("orders", max_workers=1, min_fetch_interval=0.01, max_fetch_interval=0.05)
    async def handle(body: str) -> None: ...

    test_broker = TestOutboxBroker(broker, run_loops=True)
    async with test_broker:
        sub = next(iter(broker._subscribers))  # noqa: SLF001
        assert len(sub.tasks) == 1


async def test_loop_mode_cancels_loop_tasks_on_context_exit() -> None:
    """B15: spawned fetch/worker tasks must be cancelled and cleared on exit, not leaked pending."""
    broker = _make_broker()

    @broker.subscriber("orders", max_workers=1, min_fetch_interval=0.01, max_fetch_interval=0.05)
    async def handle(body: str) -> None: ...

    test_broker = TestOutboxBroker(broker, run_loops=True)
    async with test_broker:
        sub = next(iter(broker._subscribers))  # noqa: SLF001
        assert sub.tasks  # loops are running

    assert sub.tasks == []  # _fake_close cancelled + cleared them


# --- Drain (off-Postgres) -------------------------------------------------------------
# These exercise the REAL OutboxSubscriber.stop() drain in loop mode. NB: the test broker
# mocks broker.stop() (upstream _patch_broker), so drain tests must drive sub.stop()
# directly — broker.stop() inside the context is a no-op. (See the 2026-06-12 audit, T8.)


async def test_drain_finishes_inflight_rows_before_returning_in_fake_mode() -> None:
    """INVARIANT: ``stop()`` waits for in-flight rows to reach a terminal write before returning.

    ``running`` therefore stays True for the whole drain -- flipping it first would make
    ``consume()`` early-exit on every queued row and the drain would do nothing while appearing to
    succeed. ``_inflight.join()`` is the barrier, which is also why a buffered terminal delete
    defers its ``task_done()`` to the flush rather than to dispatch.
    """
    fetched_total = 0

    def recorder(event: str, fields: Mapping[str, typing.Any]) -> None:
        nonlocal fetched_total
        if event == "fetched":
            fetched_total += fields["count"]

    metadata = MetaData()
    t = make_outbox_table(metadata)
    broker = OutboxBroker(outbox_table=t, graceful_timeout=5.0, metrics_recorder=recorder)
    handled: list[int] = []

    @broker.subscriber("orders", min_fetch_interval=0.01, max_fetch_interval=0.05, max_workers=2, fetch_batch_size=10)
    async def handle(body: dict) -> None:
        await asyncio.sleep(0.05)
        handled.append(body["i"])

    test_broker = TestOutboxBroker(broker, run_loops=True)
    async with test_broker:
        for i in range(6):
            payload, hdrs = encode_payload({"i": i})
            test_broker.feed("orders", payload, headers=hdrs)
        await _wait_until(lambda: fetched_total >= 6, timeout=3.0)
        sub = next(iter(broker._subscribers))  # noqa: SLF001
        await sub.stop()  # real drain — broker.stop() is mocked here

    assert sorted(handled) == list(range(6))  # every claimed row ran to completion
    assert test_broker.fake_client.rows == []  # all acked → deleted


async def test_broker_stop_cancels_wedged_handler_within_graceful_timeout_in_fake_mode() -> None:
    """INVARIANT: a wedged handler cannot extend ``stop()`` beyond ``graceful_timeout``.

    The subscriber skips ``super().stop()`` for this reason: its ``MultiLock.wait_release`` would
    re-wait the same stuck handlers for a second full budget, doubling shutdown on exactly the path
    where the budget matters. Restoring the ``super()`` call looks like correct cleanup and
    regresses rolling deploys past the pod's termination grace period.
    """
    metadata = MetaData()
    t = make_outbox_table(metadata)
    graceful_timeout = 1.0  # larger TTL -> load jitter is small relative to the 1x/2x gap
    broker = OutboxBroker(outbox_table=t, graceful_timeout=graceful_timeout)
    started = asyncio.Event()

    @broker.subscriber("orders", min_fetch_interval=0.01, max_fetch_interval=0.05)
    async def handle(body: dict) -> None:
        del body
        started.set()
        await asyncio.sleep(60.0)  # wedged — never returns voluntarily

    test_broker = TestOutboxBroker(broker, run_loops=True)
    async with test_broker:
        payload, hdrs = encode_payload({"i": 0})
        test_broker.feed("orders", payload, headers=hdrs)
        await asyncio.wait_for(started.wait(), timeout=3.0)
        sub = next(iter(broker._subscribers))  # noqa: SLF001
        start = asyncio.get_event_loop().time()
        await sub.stop()
        elapsed = asyncio.get_event_loop().time() - start

    # Drain waits ~graceful_timeout for the wedged handler, then cancels (~1x). The 2x
    # regression (super().stop() re-waiting another full budget) would take ~2x. A 1.6x
    # bound separates them with generous slack so CI load can't flake it.
    assert elapsed < graceful_timeout * 1.6, f"sub.stop() took {elapsed:.3f}s — 2x-drain regression"
    assert len(test_broker.fake_client.rows) == 1  # handler cancelled pre-ack → row preserved (lease set)


async def test_drain_timeout_emits_warning_and_metric_in_fake_mode() -> None:
    """INVARIANT: a timed-out drain is observable -- a WARNING plus a ``drain_timeout`` metric.

    Abandoned in-flight rows are left to lease-expiry retry, which is correct but indistinguishable
    from a clean shutdown in the logs. Without the signal an operator cannot tell a deploy that
    drained from one that gave up, and the redelivery spike that follows has no attributable cause.
    """
    events: list[str] = []

    def recorder(event: str, fields: Mapping[str, typing.Any]) -> None:
        del fields
        events.append(event)

    metadata = MetaData()
    t = make_outbox_table(metadata)
    broker = OutboxBroker(outbox_table=t, graceful_timeout=0.2, metrics_recorder=recorder)
    started = asyncio.Event()

    @broker.subscriber("orders", min_fetch_interval=0.01, max_fetch_interval=0.05)
    async def handle(body: dict) -> None:
        del body
        started.set()
        await asyncio.sleep(60.0)  # wedged — drain will time out

    test_broker = TestOutboxBroker(broker, run_loops=True)
    async with test_broker:
        payload, hdrs = encode_payload({"i": 0})
        test_broker.feed("orders", payload, headers=hdrs)
        await asyncio.wait_for(started.wait(), timeout=3.0)
        sub = next(iter(broker._subscribers))  # noqa: SLF001
        with patch.object(sub, "_log", wraps=sub._log) as log_spy:  # noqa: SLF001
            await sub.stop()

    assert "drain_timeout" in events  # the recorder seam fired
    assert events.count("dispatched") == events.count("dispatch_abandoned") == 1
    warned = any(
        call.kwargs.get("log_level") == logging.WARNING and "drain timed out" in str(call.kwargs.get("message", ""))
        for call in log_spy.call_args_list
    )
    assert warned, "expected a WARNING naming the timed-out drain"


async def test_sync_publish_skips_callless_subscriber() -> None:
    """``_find_subscriber_for_queue`` must skip subscribers that have no registered call."""
    from faststream_outbox.subscriber.factory import create_subscriber  # noqa: PLC0415

    metadata = MetaData()
    t = make_outbox_table(metadata)
    broker = OutboxBroker(outbox_table=t)
    # Add a call-less subscriber for "orphans" — sync-dispatch's lookup must skip it
    # so the row stays in the fake client instead of crashing on a missing handler.
    sub = create_subscriber(
        queues=["orphans"],
        max_workers=1,
        retry_strategy=None,
        fetch_batch_size=1,
        min_fetch_interval=1.0,
        max_fetch_interval=10.0,
        lease_ttl_seconds=60.0,
        max_deliveries=None,
        terminal_flush_batch_size=1,
        config=broker.config.broker_config,  # type: ignore[arg-type]
    )
    broker._subscribers.add(sub)  # noqa: SLF001

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish("ignored", queue="orphans", session=fake_session())

    assert len(test_broker.fake_client.rows) == 1


# --- TestOutboxBroker plumbing --------------------------------------------------------


async def test_fake_connect_is_noop() -> None:
    broker = _make_broker()
    test_broker = TestOutboxBroker(broker)
    await test_broker._fake_connect(broker)  # noqa: SLF001


async def test_test_broker_feed_forwards_timer_id() -> None:
    broker = _make_broker()
    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        first = test_broker.feed("orders", b"x", timer_id="email-1")
        second = test_broker.feed("orders", b"y", timer_id="email-1")
    assert first is not None
    assert second is None
    assert len(test_broker.fake_client.rows) == 1
    assert test_broker.fake_client.rows[0].timer_id == "email-1"


# --- FakeOutboxClient unit tests ------------------------------------------------------


async def test_fake_client_feed_timer_id_dedup() -> None:
    fake = FakeOutboxClient()
    first = fake.feed(queue="q", payload=b"x", timer_id="email-1")
    second = fake.feed(queue="q", payload=b"y", timer_id="email-1")
    assert first is not None
    assert second is None
    assert len(fake.rows) == 1
    assert fake.rows[0].payload == b"x"


async def test_fake_client_feed_timer_id_different_queues_allowed() -> None:
    fake = FakeOutboxClient()
    a = fake.feed(queue="q1", payload=b"x", timer_id="email-1")
    b = fake.feed(queue="q2", payload=b"y", timer_id="email-1")
    assert a is not None
    assert b is not None
    assert len(fake.rows) == 2


async def test_fake_client_cancel_timer_removes_unleased_row() -> None:
    fake = FakeOutboxClient()
    fake.feed(queue="q", payload=b"x", timer_id="email-1")
    assert await fake.cancel_timer(queue="q", timer_id="email-1", session=fake_session()) is True
    assert fake.rows == []


def test_fake_client_feed_rejects_naive_next_attempt_at() -> None:
    """P31: feed() rejects a naive datetime up front, matching the tz-strict publish path."""
    fake = FakeOutboxClient()
    with pytest.raises(ValueError, match="timezone-aware"):
        fake.feed(queue="q", payload=b"x", next_attempt_at=dt.datetime.now())  # noqa: DTZ005  # naive on purpose


@pytest.mark.parametrize(
    ("kwargs", "error"),
    [
        ({"queue": "q" * 256}, "queue"),
        ({"queue": "q", "timer_id": "t" * 256}, "timer_id"),
        ({"queue": "q", "headers": {"k": object()}}, "headers"),
    ],
)
def test_fake_client_feed_rejects_rows_postgres_would_reject(kwargs: dict[str, typing.Any], error: str) -> None:
    fake = FakeOutboxClient()
    with pytest.raises(ValueError, match=error):
        fake.feed(payload=b"x", **kwargs)
    assert fake.rows == []


@pytest.mark.parametrize("batch", [False, True])
async def test_fake_publish_emits_published_error_on_encode_failure(batch: bool) -> None:
    events: list[tuple[str, dict[str, typing.Any]]] = []

    def recorder(event: str, tags: Mapping[str, typing.Any]) -> None:
        events.append((event, dict(tags)))

    broker = OutboxBroker(outbox_table=make_outbox_table(MetaData()), metrics_recorder=recorder)
    unencodable = object()
    async with TestOutboxBroker(broker):
        publish = (
            broker.publish_batch("ok", unencodable, queue="orders", session=fake_session())
            if batch
            else broker.publish(unencodable, queue="orders", session=fake_session())
        )
        with pytest.raises(Exception):  # noqa: B017, PT011  # whatever the serializer raises, the metric must record it
            await publish

    published = [tags for event, tags in events if event == "published"]
    assert len(published) == 1
    assert published[0]["status"] == "error"
    assert published[0]["count"] == 0
    assert "exception_type" in published[0]


async def test_fake_publish_reports_a_measured_duration() -> None:
    durations: list[float] = []

    def recorder(event: str, tags: Mapping[str, typing.Any]) -> None:
        if event == "published":
            durations.append(tags["duration_seconds"])

    broker = OutboxBroker(outbox_table=make_outbox_table(MetaData()), metrics_recorder=recorder)
    async with TestOutboxBroker(broker):
        await broker.publish("one", queue="orders", session=fake_session())
        await broker.publish_batch("a", "b", queue="orders", session=fake_session())

    assert len(durations) == 2
    assert all(d > 0.0 for d in durations)


async def test_test_broker_fake_client_matches_the_broker_dlq_config() -> None:
    without_dlq = OutboxBroker(outbox_table=make_outbox_table(MetaData()))
    with_dlq = OutboxBroker(
        outbox_table=make_outbox_table(MetaData()),
        dlq_table=make_dlq_table(MetaData()),
    )
    token = uuid.uuid4()
    payload = {"failure_reason": "boom", "last_exception": None}

    no_dlq_client = TestOutboxBroker(without_dlq).fake_client
    rid = no_dlq_client.feed(queue="q", payload=b"x")
    assert rid is not None
    no_dlq_client.rows[0].acquired_token = token
    with pytest.raises(RuntimeError, match="no dlq_table"):
        await no_dlq_client.delete_with_lease(None, rid, token, dlq_payload=payload)

    dlq_client = TestOutboxBroker(with_dlq).fake_client
    rid = dlq_client.feed(queue="q", payload=b"x")
    assert rid is not None
    dlq_client.rows[0].acquired_token = token
    assert await dlq_client.delete_with_lease(None, rid, token, dlq_payload=payload)
    assert len(dlq_client.dlq_rows) == 1


async def test_fake_headers_not_shared_by_reference() -> None:
    """P32: the fake must copy headers at its boundaries so handler/caller mutation can't corrupt rows."""
    fake = FakeOutboxClient()
    src = {"k": "v"}
    fake.feed(queue="q", payload=b"x", headers=src)
    src["k"] = "mutated-by-caller"
    assert fake.rows[0].headers == {"k": "v"}  # stored copy is independent of the caller's dict

    inner = _to_inner(fake.rows[0])
    assert inner.headers is not None
    inner.headers["k"] = "mutated-by-handler"
    assert fake.rows[0].headers == {"k": "v"}  # persisted row unaffected by inner-message mutation


async def test_fake_client_cancel_timer_unknown_returns_false() -> None:
    fake = FakeOutboxClient()
    assert await fake.cancel_timer(queue="q", timer_id="never-existed", session=fake_session()) is False


async def test_fake_client_cancel_timer_skips_leased_row() -> None:
    fake = FakeOutboxClient()
    fake.feed(queue="q", payload=b"x", timer_id="email-1")
    fake.rows[0].acquired_token = uuid.uuid4()
    fake.rows[0].acquired_at = dt.datetime.now(tz=dt.UTC)
    assert await fake.cancel_timer(queue="q", timer_id="email-1", session=fake_session()) is False
    assert len(fake.rows) == 1


async def test_fake_client_terminal_writes_reject_none_token() -> None:
    """SQL parity: a None lease token never matches (NULL = NULL is NULL), even on an unleased row."""
    fake = FakeOutboxClient()
    row_id = fake.feed(queue="q", payload=b"x")  # unleased -> acquired_token is None
    assert row_id is not None
    assert fake.rows[0].acquired_token is None
    now = dt.datetime.now(tz=dt.UTC)
    # Without the ``acquired_token is not None`` guard the fake's ``None == None`` would match
    # this row, deleting / rescheduling where the real client's SQL no-ops.
    assert await fake.delete_with_lease(None, row_id, None) is False  # ty: ignore[invalid-argument-type]
    assert len(fake.rows) == 1  # not deleted
    assert (
        await fake.mark_pending_with_lease(
            None,
            row_id,
            None,  # ty: ignore[invalid-argument-type]
            delay_seconds=1.0,
            attempts_count=1,
            first_attempt_at=now,
            last_attempt_at=now,
        )
        is False
    )
    assert fake.rows[0].acquired_token is None  # unchanged


# --- AckPolicy plumbing (A) ----------------------------------------------------------


async def test_fake_broker_reject_on_error_deletes_row_on_first_failure() -> None:
    """REJECT_ON_ERROR ignores retry strategies and deletes on the first handler error."""
    broker = _make_broker()
    attempts: list[str] = []

    @broker.subscriber("orders", ack_policy=AckPolicy.REJECT_ON_ERROR)
    async def handle(body: str) -> None:
        attempts.append(body)
        msg = "boom"
        raise RuntimeError(msg)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish("x", queue="orders", session=fake_session())

    # Handler ran once, then row was deleted — no retry despite default ExponentialRetry.
    assert attempts == ["x"]
    assert test_broker.fake_client.rows == []


async def test_fake_broker_nack_on_error_default_keeps_row_for_retry() -> None:
    """Explicit NACK_ON_ERROR matches the default behavior — row kept for retry."""
    broker = _make_broker()

    @broker.subscriber("orders", ack_policy=AckPolicy.NACK_ON_ERROR)
    async def handle(body: str) -> None:
        del body
        msg = "boom"
        raise RuntimeError(msg)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish("x", queue="orders", session=fake_session())

    # Row rescheduled, not deleted — same as the no-ack_policy default.
    assert len(test_broker.fake_client.rows) == 1
    row = test_broker.fake_client.rows[0]
    assert row.attempts_count == 1
    assert row.next_attempt_at > dt.datetime.now(tz=dt.UTC)


async def test_fake_broker_manual_policy_handler_exception_retries_not_deletes() -> None:
    """B5: AckPolicy.MANUAL + handler exception must redeliver (honor retry), not DELETE the row."""
    broker = _make_broker()

    @broker.subscriber("orders", ack_policy=AckPolicy.MANUAL)
    async def handle(body: str) -> None:
        del body  # MANUAL handler raises before any manual ack/nack
        boom = "db blip before ack"
        raise RuntimeError(boom)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish("x", queue="orders", session=fake_session())

    # The row survived: the default ExponentialRetry rescheduled it instead of
    # the destructive reject fallback deleting it.
    assert len(test_broker.fake_client.rows) == 1
    row = test_broker.fake_client.rows[0]
    assert row.attempts_count == 1
    assert row.next_attempt_at > dt.datetime.now(tz=dt.UTC)


async def test_fake_broker_nack_message_exception_retries_not_deletes() -> None:
    """B6: ``raise NackMessage(delay=…)`` (native idiom) must reschedule, not DELETE under NACK_ON_ERROR."""
    broker = _make_broker()

    @broker.subscriber("orders", ack_policy=AckPolicy.NACK_ON_ERROR)
    async def handle(body: str) -> None:
        del body
        raise NackMessage(delay=5)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish("x", queue="orders", session=fake_session())

    # The kwargs no longer TypeError inside the ack middleware -> no reject fallback.
    assert len(test_broker.fake_client.rows) == 1
    row = test_broker.fake_client.rows[0]
    assert row.attempts_count == 1
    assert row.next_attempt_at > dt.datetime.now(tz=dt.UTC)


async def test_fake_broker_manual_handler_without_ack_is_rejected_via_dispatch() -> None:
    """T2: a forgetful MANUAL handler (returns, no ack/nack/reject, no exception) is rejected through dispatch.

    Goes through the full ``broker.publish -> dispatch_one`` path (not a direct
    ``assert_state_set`` call). Deleting the fallback would emit a false ``acked``
    and leave the row to redeliver forever; here the row must be DELETEd (rejected).
    """
    broker = _make_broker()

    @broker.subscriber("orders", ack_policy=AckPolicy.MANUAL)
    async def handle(body: str) -> None:
        del body  # forgetful: neither acks/nacks/rejects nor raises

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish("x", queue="orders", session=fake_session())

    # Rejected → row DELETEd. The mutation (no assert_state_set) leaves the row in place
    # (and emits a false ``acked``), so it would redeliver forever.
    assert test_broker.fake_client.rows == []


# --- Publisher tests --------------------------------------------------------------------


async def test_publisher_publish_inserts_row_into_fake_store() -> None:
    """``publisher.publish`` routes through the real producer into the fake client store."""
    broker = _make_broker()
    received: list[dict] = []

    @broker.subscriber("orders")
    async def handle(body: dict) -> None:
        received.append(body)

    pub = broker.publisher("orders")
    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        result = await pub.publish({"id": 1}, session=fake_session())
    assert isinstance(result, int)
    assert received == [{"id": 1}]


async def test_publisher_static_headers_merge_with_per_call() -> None:
    """Per-call headers override the publisher's static headers (inspect fake row directly)."""
    broker = _make_broker()
    # No subscriber so the row stays in the fake store for inspection — sync
    # dispatch on an ack'ed delivery would delete it before we can read headers.
    pub = broker.publisher("orders", headers={"source": "default", "trace": "abc"})
    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await pub.publish(b"x", session=fake_session(), headers={"source": "override"})

    assert len(test_broker.fake_client.rows) == 1
    row_headers = test_broker.fake_client.rows[0].headers
    assert row_headers is not None
    assert row_headers["source"] == "override"  # per-call wins
    assert row_headers["trace"] == "abc"  # static still present


async def test_publisher_with_timer_id_dedups() -> None:
    """Second publish with the same timer_id is a no-op (returns None)."""
    broker = _make_broker()
    # No subscriber — sync dispatch would delete the first row before the second
    # publish runs, masking the dedup behavior. Without a handler the row stays
    # in the fake store and the second publish's ``(queue, timer_id)`` check fires.
    pub = broker.publisher("orders")
    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        first = await pub.publish(b"hello", session=fake_session(), timer_id="dedup-key")
        second = await pub.publish(b"hello", session=fake_session(), timer_id="dedup-key")

    assert first is not None
    assert second is None  # dedup'd
    assert len(test_broker.fake_client.rows) == 1


async def test_publisher_forwards_timer_conflict() -> None:
    broker = _make_broker()
    pub = broker.publisher("orders")
    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        first = await pub.publish(b"a", session=fake_session(), timer_id="op-1")
        second = await pub.publish(b"b", session=fake_session(), timer_id="op-1", timer_conflict="extend")
    assert second == first
    [row] = test_broker.fake_client.rows
    assert row.payload == b"b"


async def test_publisher_with_activate_in_records_next_attempt() -> None:
    """Future-dated rows are stored with next_attempt_at; sync mode dispatches immediately."""
    broker = _make_broker()

    # No subscriber for "backlog" — the row stays in the fake store so we can
    # inspect next_attempt_at without sync dispatch deleting it.
    pub = broker.publisher("backlog")
    test_broker = TestOutboxBroker(broker)
    before = dt.datetime.now(tz=dt.UTC)
    async with test_broker:
        await pub.publish(b"x", session=fake_session(), activate_in=dt.timedelta(seconds=30))
        assert len(test_broker.fake_client.rows) == 1
        assert test_broker.fake_client.rows[0].next_attempt_at > before


async def test_publisher_decorator_chain_rejected_at_setup() -> None:
    """Stacking ``@publisher @broker.subscriber`` is rejected at decoration time."""
    broker = _make_broker()
    pub = broker.publisher("relay")

    async def handler(body: dict) -> None: ...

    with pytest.raises(NotImplementedError, match="cannot decorate"):
        pub(handler)


async def test_publisher_publish_batch_via_broker_still_works() -> None:
    """Sanity: the publisher's existence doesn't break broker.publish_batch."""
    broker = _make_broker()
    received: list[str] = []

    @broker.subscriber("orders")
    async def handle(body: str) -> None:
        received.append(body)

    broker.publisher("orders")  # registers AsyncAPI spec but isn't called

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish_batch("a", "b", queue="orders", session=fake_session())

    assert received == ["a", "b"]


async def test_subscriber_config_ack_policy_returns_explicit_value() -> None:
    """The non-EMPTY branch of OutboxSubscriberConfig.ack_policy is now reachable."""
    cfg = OutboxSubscriberConfig(
        _outer_config=OutboxBrokerConfig(),
        _ack_policy=AckPolicy.REJECT_ON_ERROR,
        queues=["q"],
        max_workers=1,
        retry_strategy=None,
        fetch_batch_size=10,
        min_fetch_interval=1.0,
        max_fetch_interval=10.0,
        lease_ttl_seconds=60.0,
        max_deliveries=None,
        terminal_flush_batch_size=1,
        propagate_inbound_headers=False,
    )
    assert cfg.ack_policy is AckPolicy.REJECT_ON_ERROR


# --- OutboxResponse + annotations tests ---------------------------------------------


async def test_handler_returning_outbox_response_publishes_followup_row() -> None:
    """Handler returns OutboxResponse → row lands on target queue, both rows deleted."""
    broker = _make_broker()
    next_received: list[dict] = []

    @broker.subscriber("orders")
    async def handle(body: dict) -> OutboxResponse:
        return OutboxResponse(
            body={"echoed": body["x"]},
            queue="downstream",
            session=fake_session(),
        )

    @broker.subscriber("downstream")
    async def handle_next(body: dict) -> None:
        next_received.append(body)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish({"x": "hi"}, queue="orders", session=fake_session())

    assert next_received == [{"echoed": "hi"}]
    assert test_broker.fake_client.rows == []


async def test_propagate_inbound_headers_does_not_poison_cross_content_type_outbox_relay() -> None:
    """INVARIANT: envelope-managed headers are stripped when propagating into a chained ``OutboxResponse``.

    That response re-encodes through ``_encode_payload``, which re-derives ``content-type`` from the
    new body and reads ``correlation_id`` from its own field. Forwarding the inbound row's values
    makes the encode raise on any cross-content-type relay -- nacking a **successful** inbound row
    to retry exhaustion. Foreign-broker relays do not re-encode, so they must keep forwarding these
    headers verbatim; the strip is specific to the outbox-to-outbox case.
    """
    broker = _make_broker()
    next_received: list[dict] = []

    @broker.subscriber("orders", propagate_inbound_headers=True)
    async def handle(body: str) -> OutboxResponse:
        return OutboxResponse(
            body={"echoed": body},
            queue="downstream",
            session=fake_session(),
        )

    @broker.subscriber("downstream")
    async def handle_next(body: dict) -> None:
        next_received.append(body)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish("hi", queue="orders", session=fake_session())

    assert next_received == [{"echoed": "hi"}]
    assert test_broker.fake_client.rows == []


async def test_propagate_inbound_headers_does_not_poison_custom_correlation_id_outbox_relay() -> None:
    """propagate_inbound_headers must not copy correlation_id onto a chained OutboxResponse.

    Regression for audit F5-02: the inbound correlation_id rode along in the
    propagated headers and conflicted with the handler's explicit
    ``OutboxResponse(correlation_id=...)`` in ``_encode_payload``, nacking the
    successful inbound row instead of publishing the follow-on with the chosen id.
    """
    broker = _make_broker()
    downstream_cors: list[str] = []

    @broker.subscriber("orders", propagate_inbound_headers=True)
    async def handle(body: dict) -> OutboxResponse:
        del body
        return OutboxResponse(
            body={"v": 1},
            queue="downstream",
            session=fake_session(),
            correlation_id="custom-cid",
        )

    @broker.subscriber("downstream")
    async def handle_next(
        body: dict,
        correlation_id: str = _Context("message.correlation_id"),
    ) -> None:
        del body
        downstream_cors.append(correlation_id)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish({"x": 1}, queue="orders", correlation_id="inbound-cid", session=fake_session())

    assert downstream_cors == ["custom-cid"]


async def test_handler_returning_outbox_response_inherits_correlation_id() -> None:
    """When OutboxResponse.correlation_id is None, FastStream inherits from inbound."""
    broker = _make_broker()
    downstream_cors: list[str] = []

    @broker.subscriber("orders")
    async def handle(body: dict) -> OutboxResponse:
        del body
        return OutboxResponse(body={"v": 1}, queue="downstream", session=fake_session())

    @broker.subscriber("downstream")
    async def handle_next(
        body: dict,
        correlation_id: str = _Context("message.correlation_id"),
    ) -> None:
        del body
        downstream_cors.append(correlation_id)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish({"x": 1}, queue="orders", correlation_id="trace-xyz", session=fake_session())

    assert downstream_cors == ["trace-xyz"]


async def test_handler_returning_outbox_response_with_activate_in_records_future_next_attempt_at() -> None:
    """OutboxResponse(activate_in=...) records a future next_attempt_at on the new row."""
    broker = _make_broker()

    @broker.subscriber("orders")
    async def handle(body: dict) -> OutboxResponse:
        del body
        return OutboxResponse(
            body="delayed",
            queue="downstream",  # no subscriber — row persists for inspection
            session=fake_session(),
            activate_in=dt.timedelta(seconds=60),
        )

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish({"x": 1}, queue="orders", session=fake_session())

    downstream = [r for r in test_broker.fake_client.rows if r.queue == "downstream"]
    assert len(downstream) == 1
    assert downstream[0].next_attempt_at > dt.datetime.now(tz=dt.UTC)


async def test_handler_returning_outbox_response_with_timer_id_dedups() -> None:
    """Returning the same timer_id twice produces only one row."""
    broker = _make_broker()

    @broker.subscriber("orders")
    async def handle(body: dict) -> OutboxResponse:
        del body
        return OutboxResponse(
            body="once",
            queue="downstream",
            session=fake_session(),
            timer_id="dedupe-key",
        )

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish({"x": 1}, queue="orders", session=fake_session())
        await broker.publish({"x": 2}, queue="orders", session=fake_session())

    downstream = [r for r in test_broker.fake_client.rows if r.queue == "downstream"]
    assert len(downstream) == 1
    assert downstream[0].timer_id == "dedupe-key"


async def test_handler_returning_outbox_response_forwards_timer_conflict() -> None:
    broker = _make_broker()

    @broker.subscriber("orders")
    async def handle(body: dict) -> OutboxResponse:
        return OutboxResponse(
            body=body,
            queue="downstream",
            session=fake_session(),
            timer_id="op-1",
            timer_conflict="extend",
        )

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish({"x": 1}, queue="orders", session=fake_session())
        await broker.publish({"x": 2}, queue="orders", session=fake_session())

    [downstream] = [r for r in test_broker.fake_client.rows if r.queue == "downstream"]
    assert json.loads(downstream.payload) == {"x": 2}


async def test_handler_returning_plain_value_does_not_publish_followup_row() -> None:
    """Plain handler returns are silently skipped — no spurious rows on isinstance gate."""
    broker = _make_broker()

    @broker.subscriber("orders")
    async def handle(body: dict) -> dict:
        return {"unrelated": body["x"]}

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish({"x": 1}, queue="orders", session=fake_session())

    # Inbound row deleted on ack; no extra rows from the dict return.
    assert test_broker.fake_client.rows == []


async def test_handler_raising_before_returning_outbox_response_does_not_publish() -> None:
    """An exception inside the handler bypasses the response-publisher path entirely."""
    broker = _make_broker()

    @broker.subscriber("orders", retry_strategy=NoRetry())
    async def handle(body: dict) -> OutboxResponse:
        # Build the response then raise — process_message exits on exception
        # before iterating the response publishers, so nothing lands downstream.
        _unused = OutboxResponse(body="never", queue="downstream", session=fake_session())
        del _unused, body
        msg = "boom"
        raise RuntimeError(msg)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish({"x": 1}, queue="orders", session=fake_session())

    # Inbound deleted by NoRetry; downstream untouched.
    assert test_broker.fake_client.rows == []


async def test_annotations_inject_message_broker_producer_client() -> None:
    """Annotated context shortcuts resolve to the runtime objects FastStream registers."""
    broker = _make_broker()
    captured: dict[str, object] = {}

    @broker.subscriber("orders")
    async def handle(
        body: dict,
        msg: AnnotatedOutboxMessage,
        ob_broker: AnnotatedOutboxBroker,
        producer: AnnotatedOutboxProducer,
        client: AnnotatedOutboxClient,
    ) -> None:
        del body
        captured["msg"] = msg
        captured["broker"] = ob_broker
        captured["producer"] = producer
        captured["client"] = client

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        swapped_producer = broker.config.broker_config.producer
        await broker.publish({"x": 1}, queue="orders", session=fake_session())

    assert isinstance(captured["msg"], OutboxMessage)
    assert captured["broker"] is broker
    assert captured["producer"] is swapped_producer
    assert isinstance(captured["client"], AbstractOutboxClient)
    assert captured["client"] is test_broker.fake_client


# --- DLQ end-to-end through TestOutboxBroker -----------------------------------


def _make_broker_with_dlq(
    *,
    recorder: typing.Any = None,
    max_deliveries: int | None = None,
    retry_strategy: RetryStrategyProto | None = None,
    ack_policy: AckPolicy | None = None,
    last_exception_renderer: Callable[[BaseException], str | None] | None = None,
) -> tuple[OutboxBroker, list[str], list[Exception]]:
    """Build a broker with DLQ wired in. Returns (broker, received_payloads, raised)."""
    metadata = MetaData()
    table = make_outbox_table(metadata, table_name=f"dlq_test_{uuid.uuid4().hex[:8]}")
    dlq = make_dlq_table(metadata, table_name=f"dlq_dlq_{uuid.uuid4().hex[:8]}")
    kwargs: dict[str, typing.Any] = {"outbox_table": table, "dlq_table": dlq}
    if recorder is not None:
        kwargs["metrics_recorder"] = recorder
    if last_exception_renderer is not None:
        kwargs["last_exception_renderer"] = last_exception_renderer
    broker = OutboxBroker(**kwargs)

    received: list[str] = []
    raised: list[Exception] = []

    sub_kwargs: dict[str, typing.Any] = {}
    if max_deliveries is not None:
        sub_kwargs["max_deliveries"] = max_deliveries
    if retry_strategy is not None:
        sub_kwargs["retry_strategy"] = retry_strategy
    if ack_policy is not None:
        sub_kwargs["ack_policy"] = ack_policy

    @broker.subscriber("orders", **sub_kwargs)
    async def handle(body: str) -> None:
        received.append(body)
        if raised:
            raise raised[0]

    return broker, received, raised


async def test_fake_dlq_captures_retry_terminal_failure() -> None:
    broker, _received, raised = _make_broker_with_dlq(retry_strategy=NoRetry())
    raised.append(RuntimeError("boom"))
    test_broker = TestOutboxBroker(broker)

    async with test_broker:
        await broker.publish("audit-me", queue="orders", session=fake_session())

    assert test_broker.fake_client.rows == []
    assert len(test_broker.fake_client.dlq_rows) == 1
    row = test_broker.fake_client.dlq_rows[0]
    assert row["queue"] == "orders"
    assert row["failure_reason"] == "retry_terminal"
    assert "RuntimeError" in row["last_exception"]
    assert row["payload"]  # encoded body present
    assert row["original_id"] is not None
    # F7-05: the headers audit column must round-trip into the DLQ (the str body's
    # envelope content-type is the off-Postgres guard for the fake's DLQ header copy).
    assert row["headers"]["content-type"] == "text/plain"


async def test_fake_dlq_redacts_last_exception_with_renderer() -> None:
    """F3-01: last_exception_renderer transforms the DLQ exception text (here, to the class name only)."""
    broker, _received, raised = _make_broker_with_dlq(
        retry_strategy=NoRetry(),
        last_exception_renderer=lambda exc: type(exc).__name__,
    )
    raised.append(RuntimeError("secret-token=abc123"))  # message would leak under the default repr
    test_broker = TestOutboxBroker(broker)

    async with test_broker:
        await broker.publish("audit-me", queue="orders", session=fake_session())

    row = test_broker.fake_client.dlq_rows[0]
    assert row["last_exception"] == "RuntimeError"  # redacted: no message, no payload
    assert "secret-token" not in row["last_exception"]


async def test_fake_dlq_drops_last_exception_when_renderer_returns_none() -> None:
    """F3-01: a renderer returning None stores no exception detail at all."""
    broker, _received, raised = _make_broker_with_dlq(
        retry_strategy=NoRetry(),
        last_exception_renderer=lambda _exc: None,
    )
    raised.append(RuntimeError("boom"))
    test_broker = TestOutboxBroker(broker)

    async with test_broker:
        await broker.publish("audit-me", queue="orders", session=fake_session())

    assert test_broker.fake_client.dlq_rows[0]["last_exception"] is None


async def test_fake_dlq_captures_rejected_failure() -> None:
    """``REJECT_ON_ERROR`` ack policy + raising handler → DLQ row with reason ``rejected``."""
    broker, _received, raised = _make_broker_with_dlq(ack_policy=AckPolicy.REJECT_ON_ERROR)
    raised.append(ValueError("poison message"))
    test_broker = TestOutboxBroker(broker)

    async with test_broker:
        await broker.publish("poison", queue="orders", session=fake_session())

    assert test_broker.fake_client.rows == []
    assert len(test_broker.fake_client.dlq_rows) == 1
    row = test_broker.fake_client.dlq_rows[0]
    assert row["failure_reason"] == "rejected"
    assert "ValueError" in row["last_exception"]


async def test_fake_dlq_captures_max_deliveries_failure() -> None:
    """A pre-seeded row over the max_deliveries cap routes through allow_delivery to DLQ."""
    broker, _received, _raised = _make_broker_with_dlq(max_deliveries=1)
    test_broker = TestOutboxBroker(broker)

    async with test_broker:
        # Seed the row directly with deliveries_count past the cap so dispatch_one's
        # allow_delivery check fires immediately instead of running the handler.
        test_broker.fake_client.feed(queue="orders", payload=b'"x"')
        row = test_broker.fake_client.rows[0]
        row.deliveries_count = 5
        row.acquired_token = uuid.uuid4()
        row.acquired_at = dt.datetime.now(tz=dt.UTC)
        sub = next(iter(broker._subscribers))  # noqa: SLF001
        await sub.dispatch_one(_to_inner(row), writer_conn=None)

    assert test_broker.fake_client.rows == []
    assert len(test_broker.fake_client.dlq_rows) == 1
    assert test_broker.fake_client.dlq_rows[0]["failure_reason"] == "max_deliveries"


async def test_fake_dlq_unconfigured_silently_deletes() -> None:
    """Without ``dlq_table=...``, terminal failures DELETE and leave no audit trail."""
    broker = _make_broker()

    @broker.subscriber("orders", retry_strategy=NoRetry())
    async def handle(body: str) -> None:
        del body
        msg = "boom"
        raise RuntimeError(msg)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish("x", queue="orders", session=fake_session())

    assert test_broker.fake_client.rows == []
    assert test_broker.fake_client.dlq_rows == []


async def test_fake_dlq_emits_dlq_written_metric() -> None:
    events: list[tuple[str, dict]] = []

    def recorder(event: str, tags: typing.Any) -> None:
        events.append((event, dict(tags)))

    broker, _received, raised = _make_broker_with_dlq(retry_strategy=NoRetry(), recorder=recorder)
    raised.append(RuntimeError("metric-boom"))
    test_broker = TestOutboxBroker(broker)

    async with test_broker:
        await broker.publish("x", queue="orders", session=fake_session())

    dlq_events = [t for e, t in events if e == "dlq_written"]
    assert len(dlq_events) == 1
    assert dlq_events[0]["failure_reason"] == "retry_terminal"
    assert dlq_events[0]["exception_type"] == "RuntimeError"
    assert dlq_events[0]["queue"] == "orders"


async def test_fake_dlq_not_emitted_on_handler_success() -> None:
    events: list[tuple[str, dict]] = []

    def recorder(event: str, tags: typing.Any) -> None:
        events.append((event, dict(tags)))

    broker, _received, _raised = _make_broker_with_dlq(recorder=recorder)
    test_broker = TestOutboxBroker(broker)

    async with test_broker:
        await broker.publish("happy", queue="orders", session=fake_session())

    assert not any(e == "dlq_written" for e, _ in events)
    assert test_broker.fake_client.dlq_rows == []
    # And the row should be deleted (handler succeeded).
    assert test_broker.fake_client.rows == []


async def test_fake_dlq_written_omits_exception_type_when_no_exception() -> None:
    """P34: dlq_written must omit exception_type (not emit None) for a max_deliveries terminal."""
    events: list[tuple[str, dict]] = []

    def recorder(event: str, tags: typing.Any) -> None:
        events.append((event, dict(tags)))

    broker, _received, _raised = _make_broker_with_dlq(max_deliveries=1, recorder=recorder)
    test_broker = TestOutboxBroker(broker)

    async with test_broker:
        sub = next(iter(broker._subscribers))  # noqa: SLF001
        test_broker.feed("orders", b"x")
        row = test_broker.fake_client.rows[0]
        row.deliveries_count = 5  # over max_deliveries=1 → terminal without ever running the handler
        row.acquired_token = uuid.uuid4()
        row.acquired_at = dt.datetime.now(tz=dt.UTC)
        await sub.dispatch_one(_to_inner(row), writer_conn=None)

    dlq_events = [t for e, t in events if e == "dlq_written"]
    assert len(dlq_events) == 1
    assert dlq_events[0]["failure_reason"] == "max_deliveries"
    assert "exception_type" not in dlq_events[0]  # omitted, not None


async def test_test_broker_aenter_returns_single_outbox_broker() -> None:
    """0.7.1's EnterType binding means TestOutboxBroker yields a single OutboxBroker, not a list/tuple.

    Guards the contract through the upstream typing refactor: even if the base
    class signature changes again, our single-broker subclass must always hand
    back a single broker instance.
    """
    broker = _make_broker()
    async with TestOutboxBroker(broker) as br:
        assert isinstance(br, OutboxBroker)


async def _raising_parser(msg: object, original: Callable[[object], Awaitable[StreamMessage[typing.Any]]]) -> None:
    del original
    msg = f"unparseable: {msg!r}"
    raise ValueError(msg)


async def test_parser_error_leaves_row_for_retry() -> None:
    """A custom parser that raises never reaches the handler; the row is nacked for retry, not dropped."""
    broker = _make_broker()

    @broker.subscriber("orders", parser=_raising_parser)
    async def handle(body: dict) -> None: ...

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish({"order_id": 1}, queue="orders", session=fake_session())

    assert len(test_broker.fake_client.rows) == 1
    assert test_broker.fake_client.rows[0].deliveries_count == 1


async def test_no_matching_filter_leaves_row_for_retry() -> None:
    """A row no handler's filter accepts is nacked for retry, not dropped."""
    broker = _make_broker()
    sub = broker.subscriber("orders")

    @sub(filter=lambda _msg: False)
    async def handle(body: dict) -> None: ...

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish({"order_id": 1}, queue="orders", session=fake_session())

    assert len(test_broker.fake_client.rows) == 1


async def test_middleware_entry_failure_unwinds_entered_middleware() -> None:
    exits: list[type[BaseException] | None] = []

    class FirstMiddleware(BaseMiddleware):
        async def after_processed(
            self,
            exc_type: type[BaseException] | None = None,
            exc_val: BaseException | None = None,
            exc_tb: TracebackType | None = None,
        ) -> None:
            del exc_val, exc_tb
            exits.append(exc_type)

    class FailingMiddleware(BaseMiddleware):
        async def on_receive(self) -> None:
            msg = "middleware entry failed"
            raise RuntimeError(msg)

    broker = OutboxBroker(
        outbox_table=make_outbox_table(MetaData()),
        middlewares=[FirstMiddleware, FailingMiddleware],
    )

    @broker.subscriber("orders")
    async def handle(body: str) -> None:
        pytest.fail(f"handler ran after middleware entry failed: {body}")  # pragma: no cover

    async with TestOutboxBroker(broker):
        await broker.publish("order", queue="orders", session=fake_session())

    assert exits == [RuntimeError]


class _SuppressingMiddleware(BaseMiddleware):
    async def after_processed(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: TracebackType | None = None,
    ) -> bool:
        del exc_type, exc_val, exc_tb
        return True


async def test_middleware_suppressing_no_handler_error_rejects_row() -> None:
    """A middleware that swallows the no-handler error leaves no ack state, so the row takes the reject fallback."""
    broker = OutboxBroker(outbox_table=make_outbox_table(MetaData()), middlewares=[_SuppressingMiddleware])
    sub = broker.subscriber("orders")

    @sub(filter=lambda _msg: False)
    async def handle(body: dict) -> None: ...

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish({"order_id": 1}, queue="orders", session=fake_session())

    assert test_broker.fake_client.rows == []


async def test_handler_stop_consume_stops_subscriber() -> None:
    """A handler raising ``StopConsume`` stops its subscriber and leaves the row for redelivery."""
    broker = _make_broker()
    sub = broker.subscriber("orders")

    @sub
    async def handle(body: dict) -> None:
        del body
        raise StopConsume

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await broker.publish({"order_id": 1}, queue="orders", session=fake_session())
        assert not sub.running

    assert len(test_broker.fake_client.rows) == 1


async def test_handler_system_exit_stops_subscriber_and_exits_app() -> None:
    """A handler raising ``SystemExit`` stops its subscriber and asks the owning app to exit."""
    broker = _make_broker()
    app = FastStream(broker)
    sub = broker.subscriber("orders")

    @sub
    async def handle(body: dict) -> None:
        del body
        raise SystemExit

    test_broker = TestOutboxBroker(broker)
    with patch.object(app, "exit") as app_exit:
        async with test_broker:
            await broker.publish({"order_id": 1}, queue="orders", session=fake_session())
            assert not sub.running

    app_exit.assert_called_once_with()
    assert len(test_broker.fake_client.rows) == 1


async def test_loop_mode_handler_stop_consume_stops_without_waiting_out_the_drain() -> None:
    """INVARIANT: ``StopConsume`` raised by a handler on a worker writes the row's outcome and stops promptly.

    ``stop()`` waits for every in-flight row to reach its terminal write. Calling it inline from
    the worker that is still holding a row makes it wait on itself until ``graceful_timeout``, then
    cancel and gather the very task it runs in. The stop has to run outside the worker.
    """
    events: list[str] = []
    broker = OutboxBroker(
        outbox_table=make_outbox_table(MetaData()),
        graceful_timeout=3.0,
        metrics_recorder=lambda event, _tags: events.append(event),
    )
    sub = broker.subscriber("orders", min_fetch_interval=30.0, max_fetch_interval=30.0)

    @sub
    async def handle(body: str) -> None:
        del body
        raise StopConsume

    test_broker = TestOutboxBroker(broker, run_loops=True)
    async with test_broker:
        await asyncio.sleep(0.05)
        payload, hdrs = encode_payload("x")
        test_broker.feed("orders", payload, headers=hdrs)
        await _wait_until(lambda: not sub.running, timeout=1.0)
        await _wait_until(lambda: not sub.tasks, timeout=1.0)

    assert "drain_timeout" not in events
    [row] = test_broker.fake_client.rows
    assert row.acquired_token is None


async def test_stop_waits_for_a_claim_in_progress_before_draining() -> None:
    """INVARIANT: ``stop()`` lets a claim that is already running finish and drains the rows it claimed.

    The fetch loop only checks for a stop between claims. If ``stop()`` drains while a claim is
    still running and then cancels the fetch loop, the claimed rows never reach a worker: they sit
    leased until ``lease_ttl`` with ``deliveries_count`` bumped and no handler run.
    """
    broker = _make_broker()
    handled: list[str] = []
    sub = broker.subscriber("orders", min_fetch_interval=30.0, max_fetch_interval=30.0)

    @sub
    async def handle(body: str) -> None:
        handled.append(body)

    test_broker = TestOutboxBroker(broker, run_loops=True)
    claiming = asyncio.Event()
    fake = test_broker.fake_client
    original_fetch = fake.fetch

    async def slow_fetch(*args: typing.Any, **kwargs: typing.Any) -> typing.Any:
        rows = await original_fetch(*args, **kwargs)
        if rows:
            claiming.set()
            await asyncio.sleep(0.2)
        return rows

    with patch.object(fake, "fetch", slow_fetch):
        async with test_broker:
            await asyncio.sleep(0.05)
            payload, hdrs = encode_payload("x")
            test_broker.feed("orders", payload, headers=hdrs)
            await asyncio.wait_for(claiming.wait(), timeout=1.0)
            await sub.stop()

    assert handled == ["x"]
    assert fake.rows == []


async def test_subscriber_stop_cancels_a_claim_that_exceeds_the_drain_timeout() -> None:
    started = asyncio.Event()
    cancelled = asyncio.Event()
    broker = OutboxBroker(outbox_table=make_outbox_table(MetaData()), graceful_timeout=0.05)
    sub = broker.subscriber("orders")

    @sub
    async def handle(body: str) -> None: ...

    test_broker = TestOutboxBroker(broker, run_loops=True)

    async def stall(*args: object, **kwargs: object) -> None:  # noqa: ARG001
        started.set()
        try:
            await asyncio.Future()
        finally:
            cancelled.set()

    with patch.object(test_broker.fake_client, "fetch", stall):
        async with test_broker:
            await asyncio.wait_for(started.wait(), timeout=1.0)
            await asyncio.wait_for(sub.stop(), timeout=1.0)
            assert cancelled.is_set()


async def test_stop_discards_rows_left_in_memory_after_a_drain_timeout() -> None:
    """INVARIANT: after ``stop()`` returns, no claimed row is left waiting in the subscriber's memory.

    When the drain times out, rows still queued in memory keep their leases, and another replica
    may reclaim them. A later ``start()`` that dispatches them anyway runs a duplicate under a stale
    lease, and their unfinished count makes the next drain wait for rows that no worker holds.
    """
    graceful_timeout = 0.2
    broker = OutboxBroker(outbox_table=make_outbox_table(MetaData()), graceful_timeout=graceful_timeout)
    started = asyncio.Event()
    sub = broker.subscriber("orders", fetch_batch_size=4, min_fetch_interval=30.0, max_fetch_interval=30.0)

    @sub
    async def handle(body: str) -> None:
        del body
        started.set()
        await asyncio.sleep(60.0)

    test_broker = TestOutboxBroker(broker, run_loops=True)
    async with test_broker:
        await asyncio.sleep(0.05)
        for i in range(3):
            payload, hdrs = encode_payload(f"m{i}")
            test_broker.feed("orders", payload, headers=hdrs)
        await asyncio.wait_for(started.wait(), timeout=1.0)
        await sub.stop()
        assert sub._inflight.empty()  # noqa: SLF001
        await asyncio.wait_for(sub._inflight.join(), timeout=0.1)  # noqa: SLF001


async def test_loop_mode_reentered_context_does_not_dispatch_the_previous_contexts_rows() -> None:
    """INVARIANT: leaving a loop-mode ``TestOutboxBroker`` context drops the rows its subscribers had claimed.

    Module-level brokers are reused across tests. Rows a closed context left in memory would be
    handed to the next test's handler even though they are not in that test's fake client.
    """
    broker = _make_broker()
    handled: list[str] = []
    gate = asyncio.Event()
    started = asyncio.Event()

    @broker.subscriber("orders", fetch_batch_size=4, min_fetch_interval=30.0, max_fetch_interval=30.0)
    async def handle(body: str) -> None:
        handled.append(body)
        started.set()
        await gate.wait()

    first = TestOutboxBroker(broker, run_loops=True)
    async with first:
        await asyncio.sleep(0.05)
        for i in range(3):
            payload, hdrs = encode_payload(f"old{i}")
            first.feed("orders", payload, headers=hdrs)
        await asyncio.wait_for(started.wait(), timeout=1.0)

    handled.clear()
    gate.set()
    second = TestOutboxBroker(broker, run_loops=True)
    async with second:
        await asyncio.sleep(0.05)
        payload, hdrs = encode_payload("fresh")
        second.feed("orders", payload, headers=hdrs)
        await _wait_until(lambda: "fresh" in handled)
        await asyncio.sleep(0.05)

    assert handled == ["fresh"]


async def test_loop_mode_consumes_after_an_earlier_stop_consume_on_the_same_broker() -> None:
    """INVARIANT: a ``TestOutboxBroker`` context starts its subscribers fresh, even after one stopped.

    ``start()`` clears the stop flag so a stopped subscriber fetches again. The test broker replaces
    ``start()``; if it doesn't clear the flag too, the fetch loop exits at once and a later loop-mode
    test on the same broker silently consumes nothing.
    """
    broker = _make_broker()
    handled: list[str] = []

    @broker.subscriber("orders", min_fetch_interval=30.0, max_fetch_interval=30.0)
    async def handle(body: str) -> None:
        handled.append(body)
        if body == "stop":
            raise StopConsume

    async with TestOutboxBroker(broker):
        await broker.publish("stop", queue="orders", session=fake_session())

    handled.clear()
    test_broker = TestOutboxBroker(broker, run_loops=True)
    async with test_broker:
        await asyncio.sleep(0.05)
        payload, hdrs = encode_payload("again")
        test_broker.feed("orders", payload, headers=hdrs)
        await _wait_until(lambda: handled == ["again"])


async def test_fetch_loop_does_not_claim_after_stop_took_the_claim_lock() -> None:
    """INVARIANT: the fetch loop re-checks for a stop after taking the claim lock.

    ``stop()`` takes the claim lock before draining. A fetch loop that was already waiting on the
    lock would otherwise claim rows right after the drain finished, and those rows would sit leased
    with no worker left to handle them.
    """
    broker = _make_broker()
    sub = broker.subscriber("orders", min_fetch_interval=30.0, max_fetch_interval=30.0)

    @sub
    async def handle(body: str) -> None: ...

    test_broker = TestOutboxBroker(broker, run_loops=True)
    async with test_broker:
        await asyncio.sleep(0.05)
        async with sub._claim_lock:  # noqa: SLF001
            payload, hdrs = encode_payload("x")
            test_broker.feed("orders", payload, headers=hdrs)
            await asyncio.sleep(0.05)
            sub._stopping = True  # noqa: SLF001
        await asyncio.sleep(0.05)
        [row] = test_broker.fake_client.rows
        assert row.acquired_token is None


async def test_loop_mode_buffered_deletes_flush_before_the_lease_expires() -> None:
    """INVARIANT: buffered terminal deletes are flushed once the oldest was claimed half a lease TTL ago.

    The buffer otherwise flushes only when full or when the in-flight queue runs dry. Under a
    steady backlog the oldest buffered row waits about ``terminal_flush_batch_size`` handler
    durations, its lease expires, and another fetch reclaims and re-runs it. Timing from the claim
    rather than from buffering also covers the time a row spent queued in memory before dispatch.
    """
    broker = _make_broker()
    handled: list[str] = []

    @broker.subscriber(
        "orders",
        terminal_flush_batch_size=100,
        lease_ttl_seconds=1.0,
        min_fetch_interval=0.01,
        max_fetch_interval=0.05,
    )
    async def handle(body: str) -> None:
        handled.append(body)
        await asyncio.sleep(0.03)

    test_broker = TestOutboxBroker(broker, run_loops=True)
    async with test_broker:
        for i in range(60):
            payload, hdrs = encode_payload(f"m{i}")
            test_broker.feed("orders", payload, headers=hdrs)
        await _wait_until(lambda: not test_broker.fake_client.rows, timeout=10.0)

    assert sorted(handled) == sorted(f"m{i}" for i in range(60))


async def test_handler_returning_outbox_response_takes_correlation_id_from_headers() -> None:
    broker = _make_broker()
    downstream_cors: list[str] = []

    @broker.subscriber("orders")
    async def handle(body: dict) -> OutboxResponse:
        del body
        return OutboxResponse(
            body={"v": 1}, queue="downstream", session=fake_session(), headers={"correlation_id": "from-header"}
        )

    @broker.subscriber("downstream")
    async def handle_next(body: dict, correlation_id: str = _Context("message.correlation_id")) -> None:
        del body
        downstream_cors.append(correlation_id)

    async with TestOutboxBroker(broker):
        await broker.publish({"x": 1}, queue="orders", correlation_id="inbound", session=fake_session())

    assert downstream_cors == ["from-header"]


async def test_outbox_response_on_a_session_without_a_transaction_retries_the_inbound_row() -> None:
    broker = _make_broker()
    closed_session = fake_session()
    closed_session.in_transaction = MagicMock(return_value=False)

    @broker.subscriber("orders")
    async def handle(body: dict) -> OutboxResponse:
        return OutboxResponse(body=body, queue="downstream", session=closed_session)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        with pytest.raises(RuntimeError, match="transaction"):
            await broker.publish({"x": 1}, queue="orders", session=fake_session())

    assert [(r.queue, r.attempts_count, r.acquired_token) for r in test_broker.fake_client.rows] == [
        ("orders", 1, None)
    ]


async def test_config_error_under_manual_ack_retries_the_row() -> None:
    broker = _make_broker()
    closed_session = fake_session()
    closed_session.in_transaction = MagicMock(return_value=False)

    @broker.subscriber("orders", ack_policy=AckPolicy.MANUAL)
    async def handle(body: dict) -> OutboxResponse:
        return OutboxResponse(body=body, queue="downstream", session=closed_session)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        with pytest.raises(RuntimeError, match="transaction"):
            await broker.publish({"x": 1}, queue="orders", session=fake_session())

    assert [(r.queue, r.attempts_count, r.acquired_token) for r in test_broker.fake_client.rows] == [
        ("orders", 1, None)
    ]


_MIDDLEWARE_PUBLISHES: list[str] = []


class _PublishSpyMiddleware(BaseMiddleware):
    async def publish_scope(
        self,
        call_next: Callable[[typing.Any], Awaitable[typing.Any]],
        cmd: typing.Any,
    ) -> typing.Any:
        _MIDDLEWARE_PUBLISHES.append(cmd.destination)
        return await call_next(cmd)


@pytest.mark.parametrize("path", ["broker", "publisher", "response"])
async def test_publish_middleware_runs_under_test_broker(path: str) -> None:
    """#219: every publish path runs the broker's publish middlewares, as in production."""
    _MIDDLEWARE_PUBLISHES.clear()
    broker = OutboxBroker(outbox_table=make_outbox_table(MetaData()), middlewares=[_PublishSpyMiddleware])
    delivered: list[str] = []

    @broker.subscriber("orders")
    async def handle(body: str) -> OutboxResponse | None:
        delivered.append(body)
        if path == "response":
            return OutboxResponse(body="next", queue="downstream", session=fake_session())
        return None

    @broker.subscriber("downstream")
    async def downstream(body: str) -> None:
        delivered.append(body)

    async with TestOutboxBroker(broker):
        if path == "publisher":
            await broker.publisher("orders").publish("first", session=fake_session())
        else:
            await broker.publish("first", queue="orders", session=fake_session())

    assert delivered == (["first", "next"] if path == "response" else ["first"])
    assert (["orders", "downstream"] if path == "response" else ["orders"]) == _MIDDLEWARE_PUBLISHES


@pytest.mark.parametrize("batch", [False, True])
async def test_publish_without_session_raises_under_test_broker(batch: bool) -> None:
    broker = _make_broker()

    @broker.subscriber("orders")
    async def handle(body: str) -> None: ...

    publish = broker.publish_batch if batch else broker.publish
    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        with pytest.raises(TypeError, match="AsyncSession"):
            await publish("a", queue="orders", session=None)  # ty: ignore[invalid-argument-type]
    assert test_broker.fake_client.rows == []


async def test_sync_publish_emits_published_before_the_handler_runs() -> None:
    events: list[tuple[str, dict[str, typing.Any]]] = []

    def _recorder(event: str, tags: Mapping[str, typing.Any]) -> None:
        events.append((event, dict(tags)))

    broker = OutboxBroker(outbox_table=make_outbox_table(MetaData()), metrics_recorder=_recorder)

    @broker.subscriber("orders")
    async def handle(body: str) -> None:
        del body
        events.append(("handler", {}))

    async with TestOutboxBroker(broker):
        await broker.publish("a", queue="orders", session=fake_session())

    names = [name for name, _ in events]
    assert names.index("published") < names.index("handler")
    assert events[names.index("published")][1]["status"] == "success"


async def test_config_error_raised_by_dispatch_is_not_a_failed_publish() -> None:
    """A guard re-raised by sync dispatch surfaces from publish, but the row was stored, so ``published`` succeeded."""
    events: list[tuple[str, dict[str, typing.Any]]] = []

    def _recorder(event: str, tags: Mapping[str, typing.Any]) -> None:
        events.append((event, dict(tags)))

    broker = OutboxBroker(outbox_table=make_outbox_table(MetaData()), metrics_recorder=_recorder)
    closed = AsyncMock(spec=AsyncSession)
    closed.in_transaction.return_value = False

    @broker.subscriber("orders")
    async def handle(body: str) -> OutboxResponse:
        del body
        return OutboxResponse(body="next", queue="downstream", session=closed)

    async with TestOutboxBroker(broker):
        with pytest.raises(RuntimeError, match="no open transaction"):
            await broker.publish("a", queue="orders", session=fake_session())

    published = [tags for name, tags in events if name == "published"]
    assert [(tags["queue"], tags["status"]) for tags in published] == [("orders", "success")]


async def test_rows_inserted_without_a_publish_are_not_dispatched_after_reentry() -> None:
    broker = _make_broker()
    received: list[bytes] = []

    @broker.subscriber("orders")
    async def handle(body: bytes) -> None:
        received.append(body)

    test_broker = TestOutboxBroker(broker)
    async with test_broker:
        await test_broker.fake_client.insert(fake_session(), queue="orders", payload=b"direct", headers=None)
    async with test_broker:
        await broker.publish(b"published", queue="orders", session=fake_session())

    assert received == [b"published"]
