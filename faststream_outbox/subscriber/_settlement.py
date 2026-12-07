"""Settle leased rows and batch terminal deletes."""

import asyncio
import dataclasses
import logging
import time
import typing
from collections.abc import Callable
from contextlib import suppress

from typing_extensions import override

from faststream_outbox.message import OutboxInnerMessage, Retry, Terminal


if typing.TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncConnection

    from faststream_outbox.client import AbstractOutboxClient
    from faststream_outbox.subscriber.usecase import OutboxSubscriber


_FLUSH_ON_EXIT_TIMEOUT_SECONDS = 2.0
_SHARED_FLUSH_DELAY_SECONDS = 0.002


@dataclasses.dataclass(slots=True)
class _PendingFlush:
    """A batchable terminal delete awaiting its batch flush, with the metric to emit once it lands."""

    row: OutboxInnerMessage
    event: str
    tags: dict[str, typing.Any]


# Cap for the ``last_exception`` string written to the DLQ. Some exceptions carry
# huge payloads (validation errors with the full request body, asyncpg ``DataError``
# with the rejected row, etc.). An unbounded ``repr`` would extend the writer
# round-trip on a poison row by hundreds of ms and bloat the DLQ table. 8 KiB is
# generous enough to keep tracebacks and structured detail intact while bounding
# worst-case write cost. Truncation appends ``…[truncated]``.
_LAST_EXCEPTION_MAX_CHARS = 8192
_TRUNCATION_SUFFIX = "…[truncated]"


def _truncate_str(rendered: str) -> str:
    """Bound *rendered* to ``_LAST_EXCEPTION_MAX_CHARS``, appending ``…[truncated]`` if cut."""
    if len(rendered) <= _LAST_EXCEPTION_MAX_CHARS:
        return rendered
    keep = _LAST_EXCEPTION_MAX_CHARS - len(_TRUNCATION_SUFFIX)
    return rendered[:keep] + _TRUNCATION_SUFFIX


def _render_last_exception(
    exc: BaseException | None,
    renderer: "Callable[[BaseException], str | None] | None",
) -> str | None:
    """Render *exc* for the DLQ ``last_exception`` column, then bound its length.

    Default (``renderer is None``) is ``repr(exc)`` — full forensic detail. A deployment
    handling PII can pass ``last_exception_renderer`` to redact (e.g. ``type(exc).__name__``)
    or drop it entirely (return ``None``) so payload/credential-bearing reprs never land in
    the audit table (F3-01). The custom renderer's output is still length-capped.
    """
    if exc is None:
        return None
    rendered = renderer(exc) if renderer is not None else repr(exc)
    return None if rendered is None else _truncate_str(rendered)


class LeaseSettlement:
    """Own one worker's pending writes and complete queue tasks when they settle."""

    def __init__(
        self,
        subscriber: "OutboxSubscriber",
        *,
        writer_conn: "AsyncConnection | None" = None,
        batch: bool = False,
    ) -> None:
        self._subscriber = subscriber
        self._writer_conn = writer_conn
        self._outer_config = subscriber._outer_config  # noqa: SLF001
        self._batch_size = subscriber._config.terminal_flush_batch_size if batch else 1  # noqa: SLF001
        self._max_buffer_age = subscriber._config.lease_ttl_seconds / 2  # noqa: SLF001
        self._task_done = subscriber._inflight.task_done  # noqa: SLF001
        self._operation_connection = subscriber._operation_connection  # noqa: SLF001
        self._bounded = subscriber._bounded  # noqa: SLF001
        self._emit_metric = subscriber._emit_metric  # noqa: SLF001
        self._emit_dispatch_abandoned = subscriber._emit_dispatch_abandoned  # noqa: SLF001
        self._base_tags = subscriber._base_tags  # noqa: SLF001
        self._log = subscriber._log  # noqa: SLF001
        self._pending: list[_PendingFlush] = []

    @property
    def _client(self) -> "AbstractOutboxClient":
        return self._subscriber._client  # noqa: SLF001

    @property
    def has_pending(self) -> bool:
        return bool(self._pending)

    @property
    def flush_due(self) -> bool:
        return bool(self._pending) and (
            len(self._pending) >= self._batch_size
            or time.monotonic() - self._pending[0].row.claimed_at_monotonic >= self._max_buffer_age
        )

    async def flush_on_exit(self) -> None:
        """Bound the final flush so an unresponsive writer cannot hang worker exit."""
        if self._pending:
            with suppress(Exception):
                async with asyncio.timeout(_FLUSH_ON_EXIT_TIMEOUT_SECONDS):
                    await self.flush()

    @staticmethod
    def _with_exception_type(tags: dict[str, typing.Any], row: OutboxInnerMessage) -> dict[str, typing.Any]:
        """Add the ``exception_type`` tag iff the row captured a handler exception (terminal/retry metrics)."""
        if row.last_exception is not None:
            tags["exception_type"] = type(row.last_exception).__name__
        return tags

    async def write_outcome(
        self,
        row: OutboxInnerMessage,
        base: dict[str, typing.Any],
        *,
        inline: bool = False,
    ) -> bool:
        """Write the outcome recorded during consume and emit its metric. Returns True iff buffered."""
        logger = self._outer_config.logger
        logger = logger.logger.logger if logger else None
        # Shutdown race: SubscriberUsecase.consume() returns None without invoking
        # process_message when self.running has been flipped to False by stop().
        # Detecting that here lets us preserve the row instead of falling through
        # to assert_state_set → reject() → _safe_flush → DELETE. The row's lease
        # expires after lease_ttl_seconds and is reclaimed on next start.
        if not row.state_set and not self._subscriber.running:
            self._emit_dispatch_abandoned(row)
            return False
        await row.assert_state_set(logger)
        common = {**base, "deliveries_count": row.deliveries_count, "duration_seconds": row.handler_duration_seconds}
        # Match on the disjoint ``Outcome`` variant recorded by ack/nack/reject:
        # Terminal -> nacked_terminal (delete + DLQ), Retry -> reschedule, Ack -> delete.
        # The variants are mutually exclusive, so there is no ordering dependence between
        # the arms (e.g. a manual ``msg.reject()`` records ``Terminal("rejected")``
        # directly, independent of ``last_exception``).
        outcome = row.outcome
        if isinstance(outcome, Terminal):
            tags = self._with_exception_type({**common, "reason": outcome.reason}, row)
            event = "nacked_terminal"
        elif isinstance(outcome, Retry):
            retry_tags = self._with_exception_type({**common, "next_delay_seconds": outcome.delay_seconds}, row)
            # Retry is a per-row UPDATE -- never batched. Flush inline.
            # P17: emit only after the flush lands; a lease-lost update emits lease_lost instead.
            if await self._safe_flush(row, terminal=False):
                self._emit_metric("nacked_retried", retry_tags)
            return False
        else:  # Ack (assert_state_set guaranteed outcome is set, so this is Ack, never None)
            event, tags = "acked", common
        # Terminal delete: batch it if batchable, else flush inline. P17 holds either way —
        # the metric fires only when the delete lands (inline here, or deferred until the batch flushes).
        return await self.write_terminal(
            row,
            event=event,
            tags=tags,
            inline=inline,
        )

    async def _safe_flush(
        self,
        row: OutboxInnerMessage,
        *,
        terminal: bool,
    ) -> bool:
        """Write an outcome and report whether it landed under the current lease."""
        flush = self._flush_terminal if terminal else self._flush_retry
        try:
            return await flush(row)
        except BaseException as e:
            self._emit_dispatch_abandoned(row)
            if not isinstance(e, Exception) or self._writer_conn is not None or self._client.engine is not None:
                raise
            self._log(
                log_level=logging.ERROR,
                message=f"Outbox terminal-flush error (swallowed; no writer connection): {e!r}",
                exc_info=e,
            )
            return False

    async def write_terminal(
        self,
        row: OutboxInnerMessage,
        *,
        event: str,
        tags: dict[str, typing.Any],
        inline: bool = False,
    ) -> bool:
        """Buffer a batchable terminal delete, or flush it inline. Returns True iff buffered.

        Batchable = plain terminal DELETE (no DLQ payload) with batching enabled and a real
        buffer (worker path). Otherwise flush inline exactly as before and emit the metric
        here. When buffered, the metric is deferred to :meth:`flush`.
        """
        if not inline and self._batch_size > 1 and not self._terminal_has_dlq(row):
            await self._buffer(_PendingFlush(row=row, event=event, tags=tags))
            return True
        if await self._safe_flush(row, terminal=True):
            self._emit_metric(event, tags)
        return False

    async def _buffer(self, pending: _PendingFlush) -> None:
        self._pending.append(pending)

    async def flush(self) -> None:
        """Delete all buffered rows in one statement, emit their per-row metrics, task_done each.

        On DB error OR cancellation (the bounded exit-flush timeout), task_done every buffered
        row (so ``_inflight.join()`` can't hang), clear the buffer, and re-raise so
        ``_worker_loop`` backs off; the undeleted rows keep their leases and
        redeliver via lease expiry.
        """
        try:
            await self._delete_buffer(self._pending)
        finally:
            self._pending.clear()

    def _abandon(self, pending: _PendingFlush) -> None:
        self._emit_dispatch_abandoned(pending.row)
        self._task_done()

    async def _delete_buffer(self, buffer: list[_PendingFlush]) -> None:
        if not buffer:
            return
        pairs = [(p.row.id, p.row.acquired_token) for p in buffer if p.row.acquired_token is not None]
        try:
            async with self._operation_connection(self._writer_conn) as conn:
                deleted = await self._bounded(conn, self._client.delete_batch_with_lease(conn, pairs))
        except BaseException:  # incl. CancelledError from the exit-flush timeout: balance task_done before re-raising
            for pending in buffer:
                self._abandon(pending)
            raise
        for pending in buffer:
            if (pending.row.id, pending.row.acquired_token) in deleted:
                self._emit_metric(pending.event, pending.tags)
            else:
                self._emit_lease_lost(pending.row, phase="terminal")
            self._task_done()

    def _emit_lease_lost(self, row: OutboxInnerMessage, *, phase: str) -> None:
        """Log + record the ``lease_lost`` event shared by the terminal and retry flush paths.

        A terminal/retry write that finds ``rowcount == 0`` means a newer fetch reclaimed
        the row (its lease expired mid-handler) — the row will be redelivered, so the
        caller must NOT also emit an acked/nacked metric (P17). Both flush paths report
        this identically apart from ``phase`` (``"terminal"`` | ``"retry"``).
        """
        self._log(
            log_level=logging.WARNING,
            message=f"Outbox row {row} lease expired before {phase} write; skipping",
            extra={
                "event": "lease_lost",
                "phase": phase,
                "row_id": row.id,
                "queue": row.queue,
                "deliveries_count": row.deliveries_count,
            },
        )
        tags: dict[str, typing.Any] = {
            **self._base_tags(row.queue),
            "phase": phase,
            "row_id": row.id,
            "deliveries_count": row.deliveries_count,
        }
        if row.handler_duration_seconds is not None:
            tags["duration_seconds"] = row.handler_duration_seconds
        self._emit_metric("lease_lost", tags)

    def _terminal_has_dlq(self, row: OutboxInnerMessage) -> bool:
        """Report whether this terminal row must write a DLQ audit copy (a CTE, not a plain DELETE)."""
        return row.terminal_failure_reason is not None and self._outer_config.dlq_table is not None

    async def _flush_terminal(
        self,
        row: OutboxInnerMessage,
    ) -> bool:
        if row.acquired_token is None:
            return False
        # Build the DLQ payload only when this row is terminal-by-failure AND the
        # broker is configured with a DLQ table. Success-by-ack rows reach this
        # method too (routed here as a plain terminal delete) but carry
        # ``terminal_failure_reason is None`` and must not land in the DLQ.
        dlq_payload: dict[str, typing.Any] | None = None
        if row.terminal_failure_reason is not None and self._outer_config.dlq_table is not None:
            dlq_payload = {
                "failure_reason": row.terminal_failure_reason,
                "last_exception": _render_last_exception(
                    row.last_exception,
                    self._outer_config.last_exception_renderer,
                ),
            }
        async with self._operation_connection(self._writer_conn) as conn:
            deleted = await self._bounded(
                conn,
                self._client.delete_with_lease(conn, row.id, row.acquired_token, dlq_payload=dlq_payload),
            )
        if not deleted:
            self._emit_lease_lost(row, phase="terminal")
            return False
        if dlq_payload is not None:
            # P34: omit exception_type when there's no exception (e.g. max_deliveries)
            # rather than emitting it as None, matching the nacked_terminal convention.
            dlq_tags: dict[str, typing.Any] = {
                **self._base_tags(row.queue),
                "deliveries_count": row.deliveries_count,
                "failure_reason": row.terminal_failure_reason,
            }
            if row.last_exception is not None:
                dlq_tags["exception_type"] = type(row.last_exception).__name__
            self._emit_metric("dlq_written", dlq_tags)
        return True

    async def _flush_retry(
        self,
        row: OutboxInnerMessage,
    ) -> bool:
        if row.acquired_token is None or row.pending_delay_seconds is None:
            return False
        # P19: first_attempt_at / last_attempt_at are the worker's clock; next_attempt_at
        # is computed server-side (now() + delay) inside mark_pending_with_lease, so the
        # reschedule time stays clock-skew-immune even though these audit timestamps don't.
        async with self._operation_connection(self._writer_conn) as conn:
            updated = await self._bounded(
                conn,
                self._client.mark_pending_with_lease(
                    conn,
                    row.id,
                    row.acquired_token,
                    delay_seconds=row.pending_delay_seconds,
                    attempts_count=row.attempts_count,
                    first_attempt_at=row.first_attempt_at,  # ty: ignore[invalid-argument-type]
                    last_attempt_at=row.last_attempt_at,  # ty: ignore[invalid-argument-type]
                ),
            )
        if not updated:
            self._emit_lease_lost(row, phase="retry")
            return False
        return True


class SharedLeaseSettlement(LeaseSettlement):
    """Bound completed rows to one queued batch plus one batch being written."""

    def __init__(self, subscriber: "OutboxSubscriber") -> None:
        super().__init__(subscriber, batch=True)
        self._completed: asyncio.Queue[tuple[float, _PendingFlush]] = asyncio.Queue(maxsize=self._batch_size)

    @override
    async def _buffer(self, pending: _PendingFlush) -> None:
        deadline = min(
            time.monotonic() + _SHARED_FLUSH_DELAY_SECONDS,
            pending.row.claimed_at_monotonic + self._max_buffer_age,
        )
        try:
            await self._completed.put((deadline, pending))
        except asyncio.CancelledError:
            self._emit_dispatch_abandoned(pending.row)
            raise

    async def run(self) -> None:
        """Flush a full batch or one whose oldest row has reached its deadline."""
        while True:
            deadline, first = await self._completed.get()
            self._completed.task_done()
            batch = [first]
            try:
                while len(batch) < self._batch_size:
                    try:
                        pending_deadline, pending = self._completed.get_nowait()
                    except asyncio.QueueEmpty:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            break
                        async with asyncio.timeout(remaining):
                            pending_deadline, pending = await self._completed.get()
                    self._completed.task_done()
                    batch.append(pending)
                    deadline = min(deadline, pending_deadline)
            except TimeoutError:
                pass
            except asyncio.CancelledError:
                for pending in batch:
                    self._abandon(pending)
                raise
            await self._delete_buffer(batch)

    def abandon_queued(self) -> None:
        """Retire queued rows after the writer and workers have finished."""
        while not self._completed.empty():
            _, pending = self._completed.get_nowait()
            self._abandon(pending)
            self._completed.task_done()
