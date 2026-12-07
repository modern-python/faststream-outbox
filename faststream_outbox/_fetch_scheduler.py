"""Schedule subscriber claims from one broker-owned loop."""

import asyncio
import dataclasses
import logging
import typing
from collections import defaultdict
from collections.abc import Iterable
from contextlib import AsyncExitStack, suppress

from faststream_outbox.client import OutboxClient
from faststream_outbox.subscriber.usecase import (
    _BACKOFF_EXP_CAP,
    _BACKOFF_MAX_SECONDS,
    _BACKOFF_RESET_THRESHOLD_SECONDS,
    OutboxSubscriber,
    _compute_backoff,
)


if typing.TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncConnection

    from faststream_outbox.message import OutboxInnerMessage


_MAX_CONCURRENT_CLAIMS = 8
_MAX_SUBSCRIBERS_PER_CLAIM = 8


@dataclasses.dataclass(slots=True)
class _ClaimState:
    has_disjoint_queues: bool = False
    idle_until: float = 0.0
    idle_count: int = 0
    retry_at: float = 0.0
    error_count: int = 0
    healthy_since: float = 0.0


class FetchScheduler:
    """Track subscriber readiness and own the lifetime of in-flight claims."""

    def __init__(self) -> None:
        self._states: dict[OutboxSubscriber, _ClaimState] = {}
        self._subscribers_by_queue: dict[str, list[OutboxSubscriber]] = defaultdict(list)
        self._wake = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._group_tasks: set[asyncio.Task[None]] = set()
        self._paused = False

    def start(self, subscribers: Iterable[OutboxSubscriber]) -> None:
        for subscriber in subscribers:
            self._states.setdefault(subscriber, _ClaimState())
            subscriber._fetch_wakeup = self._wake.set  # noqa: SLF001
        self._subscribers_by_queue.clear()
        for sub in self._states:
            for queue in sub._served_queues:  # noqa: SLF001
                self._subscribers_by_queue[queue].append(sub)
        for sub, state in self._states.items():
            state.has_disjoint_queues = all(len(self._subscribers_by_queue[queue]) == 1 for queue in sub._served_queues)  # noqa: SLF001
        if self._states and self._task is None:
            self._task = asyncio.create_task(self._run())
        self._wake.set()

    def notify(self, queue: str | None) -> None:
        subscribers = self._states if queue is None else self._subscribers_by_queue.get(queue, ())
        for sub in subscribers:
            sub._wake_for_notification(queue)  # noqa: SLF001

    def is_alive(self) -> bool:
        return self._task is None or not self._task.done()

    def pause(self) -> None:
        self._paused = True
        self._wake.set()

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
        for subscriber in self._states:
            subscriber._fetch_wakeup = None  # noqa: SLF001
            subscriber._claim_result = None  # noqa: SLF001
        self._states.clear()
        self._subscribers_by_queue.clear()

    async def _run(self) -> None:
        clock = asyncio.get_running_loop().time
        try:
            while True:
                self._wake.clear()
                next_poll = self._schedule(clock())
                with suppress(TimeoutError):
                    async with asyncio.timeout_at(next_poll):
                        await self._wake.wait()
        finally:
            tasks: list[asyncio.Future[typing.Any]] = list(self._group_tasks)
            tasks.extend(task for sub in self._states if (task := sub._claim_result) is not None)  # noqa: SLF001
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    def _schedule(self, now: float) -> float | None:
        capacity = _MAX_CONCURRENT_CLAIMS - len(self._group_tasks)
        for sub, state in self._states.items():
            result = sub._claim_result  # noqa: SLF001
            if result is None:
                continue
            if result.done():
                self._finish_claim(sub, state, result, now)
            elif isinstance(result, asyncio.Task):
                capacity -= 1

        if self._paused or capacity == 0:
            return None

        batches, next_poll = self._ready_batches(now)
        for batch in batches[:capacity]:
            for sub in batch:
                sub._notify_event.clear()  # noqa: SLF001
                # Move scheduled subscribers behind those still waiting for a slot.
                self._states[sub] = self._states.pop(sub)
            if len(batch) == 1:
                sub = batch[0]
                task = asyncio.create_task(sub._claim_once())  # noqa: SLF001
                sub._claim_result = task  # noqa: SLF001
                task.add_done_callback(self._claim_done)
            else:
                self._start_group(batch)
        return next_poll if len(batches) < capacity else None

    def _ready_batches(self, now: float) -> tuple[list[list[OutboxSubscriber]], float | None]:
        next_poll = None
        batches: list[list[OutboxSubscriber]] = []
        groups_with_room: dict[tuple[OutboxClient, float], list[OutboxSubscriber]] = {}
        for sub, state in self._states.items():
            if sub._claim_result is not None or not sub._can_claim or sub._free_slots < sub._refill_at:  # noqa: SLF001
                continue
            idle_until = 0.0 if sub._notify_event.is_set() else state.idle_until  # noqa: SLF001
            due = max(state.retry_at, idle_until)
            if due > now:
                next_poll = due if next_poll is None else min(next_poll, due)
                continue
            key = self._group_key(sub, state)
            if key is None:
                batches.append([sub])
                continue

            group = groups_with_room.get(key)
            if group is None:
                group = []
                groups_with_room[key] = group
                batches.append(group)
            group.append(sub)
            if len(group) == _MAX_SUBSCRIBERS_PER_CLAIM:
                del groups_with_room[key]

        return batches, next_poll

    @staticmethod
    def _group_key(sub: OutboxSubscriber, state: _ClaimState) -> tuple[OutboxClient, float] | None:
        client = sub._client  # noqa: SLF001
        if state.has_disjoint_queues and not state.retry_at and isinstance(client, OutboxClient):
            return client, sub._config.lease_ttl_seconds  # noqa: SLF001
        return None

    def _start_group(self, subscribers: list[OutboxSubscriber]) -> None:
        loop = asyncio.get_running_loop()
        results: dict[OutboxSubscriber, asyncio.Future[int]] = {}
        for sub in subscribers:
            result = loop.create_future()
            results[sub] = result
            sub._claim_result = result  # noqa: SLF001
        task = asyncio.create_task(_run_group_claim(results))
        self._group_tasks.add(task)
        task.add_done_callback(self._group_done)

    def _group_done(self, task: asyncio.Task[None]) -> None:
        self._group_tasks.remove(task)
        self._wake.set()

    def _claim_done(self, _: asyncio.Task[int]) -> None:
        self._wake.set()

    @staticmethod
    def _finish_claim(sub: OutboxSubscriber, state: _ClaimState, result: asyncio.Future[int], now: float) -> None:
        sub._claim_result = None  # noqa: SLF001
        if result.cancelled():
            return
        try:
            claimed = result.result()
        except Exception as exc:  # noqa: BLE001
            if state.healthy_since and now - state.healthy_since >= _BACKOFF_RESET_THRESHOLD_SECONDS:
                state.error_count = 0
            state.healthy_since = 0.0
            sub._log(  # noqa: SLF001
                log_level=logging.ERROR,
                message=f"Outbox fetch loop error: {exc!r}; reconnecting",
                exc_info=exc,
            )
            state.error_count = min(state.error_count + 1, _BACKOFF_EXP_CAP)
            state.retry_at = now + _compute_backoff(state.error_count, _BACKOFF_MAX_SECONDS)
            state.idle_count = 0
            state.idle_until = 0.0
            return

        state.retry_at = 0.0
        state.healthy_since = state.healthy_since or now
        if claimed:
            state.idle_count = 0
            state.idle_until = 0.0
            return
        state.idle_count = min(state.idle_count + 1, _BACKOFF_EXP_CAP)
        config = sub._config  # noqa: SLF001
        state.idle_until = now + _compute_backoff(
            state.idle_count, config.max_fetch_interval, base=config.min_fetch_interval
        )


async def _run_group_claim(results: dict[OutboxSubscriber, asyncio.Future[int]]) -> None:
    """Hold claim locks through enqueue and resolve the future for each subscriber."""
    try:
        async with AsyncExitStack() as locks:
            for sub in results:
                await locks.enter_async_context(sub._claim_lock)  # noqa: SLF001
            active = [sub for sub, result in results.items() if not result.cancelled() and sub._can_claim]  # noqa: SLF001
            if active:
                await _fetch_and_enqueue_group(active, results)
    except Exception as exc:  # noqa: BLE001
        for result in results.values():
            if not result.done():
                result.set_exception(exc)
    finally:
        for result in results.values():
            if not result.done():
                result.cancel()


async def _fetch_and_enqueue_group(
    subscribers: list[OutboxSubscriber], results: dict[OutboxSubscriber, asyncio.Future[int]]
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
