"""Broker-owned PostgreSQL notification listener."""

import asyncio
import logging
import time
import typing
from collections.abc import Callable
from contextlib import suppress

from faststream_outbox.subscriber.usecase import (
    _BACKOFF_EXP_CAP,
    _BACKOFF_MAX_SECONDS,
    _BACKOFF_RESET_THRESHOLD_SECONDS,
    _compute_backoff,
)


if typing.TYPE_CHECKING:
    import asyncpg
    from sqlalchemy.ext.asyncio import AsyncEngine


_logger = logging.getLogger(__name__)
_HEALTH_CHECK_INTERVAL = 5.0
_LISTENER_TIMEOUT = 5.0


async def run_listener(engine: "AsyncEngine", channel: str, wake: Callable[[str | None], None]) -> None:
    """Listen and reconnect independently of the subscribers' polling loops."""
    attempt = 0

    def on_notify(_conn: "asyncpg.Connection", _pid: int, _channel: str, payload: str) -> None:
        wake(payload)

    while True:
        conn: asyncpg.Connection | None = None
        started: float | None = None
        try:
            async with asyncio.timeout(_LISTENER_TIMEOUT):
                pooled = await engine.raw_connection()
                conn = typing.cast("asyncpg.Connection", pooled.driver_connection)
                pooled.detach()
                disconnected = asyncio.Event()
                conn.add_termination_listener(lambda _, event=disconnected: event.set())
                await conn.add_listener(channel, on_notify)
            started = time.monotonic()
            wake(None)
            while not disconnected.is_set():
                try:
                    await asyncio.wait_for(disconnected.wait(), timeout=_HEALTH_CHECK_INTERVAL)
                except TimeoutError:
                    async with asyncio.timeout(_LISTENER_TIMEOUT):
                        await conn.fetchval("/* outbox listener health */ SELECT 1")
            _logger.warning("Outbox LISTEN connection closed for %s; polling continues", channel)
        except Exception:
            _logger.warning("Outbox LISTEN failed for %s; polling continues", channel, exc_info=True)
        finally:
            if conn is not None:
                await _close(conn)
        if started is not None and time.monotonic() - started >= _BACKOFF_RESET_THRESHOLD_SECONDS:
            attempt = 0
        attempt = min(attempt + 1, _BACKOFF_EXP_CAP)
        await asyncio.sleep(_compute_backoff(attempt, _BACKOFF_MAX_SECONDS))


async def _close(conn: "asyncpg.Connection") -> None:
    try:
        with suppress(Exception):
            async with asyncio.timeout(_LISTENER_TIMEOUT):
                await conn.close()
    finally:
        if not conn.is_closed():
            with suppress(Exception):
                conn.terminate()
