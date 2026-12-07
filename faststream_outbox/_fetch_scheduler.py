"""Schedule subscriber claims from one broker-owned loop."""

import asyncio
import dataclasses
import heapq
import logging
import typing
from collections import OrderedDict, defaultdict
from collections.abc import Iterable
from contextlib import AsyncExitStack, suppress
from functools import partial
from itertools import count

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
_Deadline = tuple[float, int, OutboxSubscriber]


@dataclasses.dataclass(slots=True)
class _ClaimState:
    has_disjoint_queues: bool = False
    idle_until: float = 0.0
    idle_count: int = 0
    retry_at: float = 0.0
    error_count: int = 0
    healthy_since: float = 0.0
    deadline: _Deadline | None = None


class FetchScheduler:
    """Track subscriber readiness and own the lifetime of in-flight claims."""

    def __init__(self) -> None:
        self._states: dict[OutboxSubscriber, _ClaimState] = {}
        self._subscribers_by_queue: dict[str, list[OutboxSubscriber]] = defaultdict(list)
        self._wake = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._claims: set[asyncio.Task[typing.Any]] = set()
        self._ready: OrderedDict[OutboxSubscriber, _ClaimState] = OrderedDict()
        self._deadlines: list[_Deadline] = []
        self._deadline_order = count()
        self._paused = False

    def start(self, subscribers: Iterable[OutboxSubscriber]) -> None:
        for subscriber in subscribers:
            self._states.setdefault(subscriber, _ClaimState())
            subscriber._fetch_wakeup = partial(self._request, subscriber)  # noqa: SLF001
            self._request(subscriber)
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
        self._ready.clear()
        self._deadlines.clear()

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
            # Done callbacks can remove entries while cancellation is awaited.
            claims = tuple(self._claims)
            for task in claims:
                task.cancel()
            await asyncio.gather(*claims, return_exceptions=True)

    def _request(self, sub: OutboxSubscriber) -> None:
        if not self._paused and sub._claim_result is None:  # noqa: SLF001
            self._ready[sub] = self._states[sub]
            self._wake.set()

    def _delay(self, sub: OutboxSubscriber, state: _ClaimState, due: float) -> None:
        if state.deadline is not None and state.deadline[0] == due:
            return
        entry = (due, next(self._deadline_order), sub)
        state.deadline = entry
        heapq.heappush(self._deadlines, entry)
        if len(self._deadlines) > max(64, 2 * len(self._states)):
            self._deadlines[:] = [item for item in self._deadlines if self._states[item[2]].deadline is item]
            heapq.heapify(self._deadlines)

    def _promote_due(self, now: float) -> float | None:
        while self._deadlines:
            entry = self._deadlines[0]
            due, _, sub = entry
            state = self._states[sub]
            if state.deadline is entry:
                if due > now:
                    return due
                state.deadline = None
                self._ready[sub] = state
            heapq.heappop(self._deadlines)
        return None

    def _schedule(self, now: float) -> float | None:
        capacity = _MAX_CONCURRENT_CLAIMS - len(self._claims)
        if self._paused or not capacity:
            return None

        self._promote_due(now)
        for batch in self._take_batches(capacity, now):
            for sub in batch:
                sub._notify_event.clear()  # noqa: SLF001
            if len(batch) == 1:
                sub = batch[0]
                task = asyncio.create_task(sub._claim_once())  # noqa: SLF001
                sub._claim_result = task  # noqa: SLF001
                self._track_claim(task, {sub: task})
            else:
                self._start_group(batch)

        if len(self._claims) == _MAX_CONCURRENT_CLAIMS:
            return None
        if self._ready:
            return now
        return self._promote_due(now)

    def _take_batches(self, capacity: int, now: float) -> list[list[OutboxSubscriber]]:
        batches: list[list[OutboxSubscriber]] = []
        groups_with_room: dict[tuple[OutboxClient, float], list[OutboxSubscriber]] = {}
        postponed: list[tuple[OutboxSubscriber, _ClaimState]] = []
        for _ in range(min(len(self._ready), capacity * _MAX_SUBSCRIBERS_PER_CLAIM)):
            sub, state = self._ready.popitem(last=False)
            if not sub._can_claim or sub._free_slots < sub._refill_at:  # noqa: SLF001
                state.deadline = None
                continue
            idle_until = 0.0 if sub._notify_event.is_set() else state.idle_until  # noqa: SLF001
            due = max(state.retry_at, idle_until)
            if due > now:
                self._delay(sub, state, due)
                continue
            state.deadline = None
            key = self._group_key(sub, state)
            if key is not None and (group := groups_with_room.get(key)) is not None:
                group.append(sub)
                if len(group) == _MAX_SUBSCRIBERS_PER_CLAIM:
                    del groups_with_room[key]
            elif len(batches) == capacity:
                postponed.append((sub, state))
            else:
                group = [sub]
                batches.append(group)
                if key is not None:
                    groups_with_room[key] = group

        for sub, state in reversed(postponed):
            self._ready[sub] = state
            self._ready.move_to_end(sub, last=False)
        return batches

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
        self._track_claim(task, results)

    def _track_claim(
        self, task: asyncio.Task[typing.Any], results: dict[OutboxSubscriber, asyncio.Future[int]]
    ) -> None:
        self._claims.add(task)
        task.add_done_callback(partial(self._claim_done, results))

    def _claim_done(self, results: dict[OutboxSubscriber, asyncio.Future[int]], task: asyncio.Task[typing.Any]) -> None:
        self._claims.remove(task)
        now = asyncio.get_running_loop().time()
        for sub, result in results.items():
            state = self._states[sub]
            if not result.done():
                result.cancel()
            self._finish_claim(sub, state, result, now)
            self._request(sub)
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
