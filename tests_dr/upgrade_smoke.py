"""Exercise the same PostgreSQL outbox across two installed wheels."""

import asyncio
import os
import sys
from datetime import timedelta
from importlib.metadata import version
from pathlib import Path
from uuid import uuid4

from sqlalchemy import MetaData, Table, func, select, update
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

import faststream_outbox
from faststream_outbox import OutboxBroker, make_dlq_table, make_outbox_table


QUEUE = "upgrade"
TIMER_ID = "scheduled-before-upgrade"


async def seed(engine: AsyncEngine, outbox: Table, dlq: Table) -> None:
    async with engine.begin() as conn:
        await conn.run_sync(outbox.metadata.create_all)

    broker = OutboxBroker(engine, outbox_table=outbox, dlq_table=dlq, logger=None)
    async with broker, engine.begin() as conn:
        await broker.publish({"name": "ready"}, queue=QUEUE, session=conn)
        expired_id = await broker.publish({"name": "expired"}, queue=QUEUE, session=conn)
        assert expired_id is not None
        await conn.execute(
            update(outbox)
            .where(outbox.c.id == expired_id)
            .values(
                acquired_at=func.now() - timedelta(minutes=2),
                acquired_token=uuid4(),
                deliveries_count=1,
            )
        )
        await broker.publish(
            {"name": "timer"}, queue=QUEUE, session=conn, timer_id=TIMER_ID, activate_in=timedelta(seconds=15)
        )


async def exercise(engine: AsyncEngine, outbox: Table, dlq: Table) -> None:
    broker = OutboxBroker(engine, outbox_table=outbox, dlq_table=dlq, logger=None)
    await broker.validate_schema()
    handled: list[str] = []
    backlog_delivered = asyncio.Event()
    timer_delivered = asyncio.Event()
    timer_claimed_when_due: bool | None = None
    timer = select(outbox.c.next_attempt_at, outbox.c.acquired_at).where(outbox.c.timer_id == TIMER_ID)
    drain_started = asyncio.Event()
    allow_drain = asyncio.Event()

    @broker.subscriber(QUEUE)
    async def handle(body: dict[str, str]) -> None:
        nonlocal timer_claimed_when_due
        name = body["name"]
        if name == "drain":
            drain_started.set()
            await allow_drain.wait()
        handled.append(name)
        if {"ready", "expired"} <= set(handled):
            backlog_delivered.set()
        if name == "timer":
            async with engine.connect() as conn:
                due_at, acquired_at = (await conn.execute(timer)).one()
            timer_claimed_when_due = acquired_at >= due_at
            timer_delivered.set()

    async with asyncio.timeout(45), broker:
        await backlog_delivered.wait()
        async with engine.connect() as conn:
            due_at, acquired_at, db_now = (await conn.execute(timer.add_columns(func.clock_timestamp()))).one()
        assert acquired_at is None
        assert db_now < due_at
        assert "timer" not in handled
        await timer_delivered.wait()
        assert timer_claimed_when_due

        async with engine.begin() as conn:
            await broker.publish({"name": "drain"}, queue=QUEUE, session=conn)
        await drain_started.wait()
        async with asyncio.TaskGroup() as tasks:
            stop = tasks.create_task(broker.stop())
            try:
                await asyncio.sleep(0)
                assert not broker.running
                assert not stop.done()
            finally:
                allow_drain.set()

    assert sorted(handled) == ["drain", "expired", "ready", "timer"]
    async with engine.connect() as conn:
        assert await conn.scalar(select(func.count()).select_from(outbox)) == 0
        assert await conn.scalar(select(func.count()).select_from(dlq)) == 0


async def run(phase: str, table_name: str) -> None:
    engine = create_async_engine(os.environ["POSTGRES_DSN"])
    metadata = MetaData()
    outbox = make_outbox_table(metadata, table_name)
    dlq = make_dlq_table(metadata, f"{table_name}_dlq")
    try:
        async with asyncio.timeout(60):
            match phase:
                case "seed":
                    await seed(engine, outbox, dlq)
                case "exercise":
                    await exercise(engine, outbox, dlq)
                case "cleanup":
                    async with engine.begin() as conn:
                        await conn.run_sync(metadata.drop_all)
                case _:
                    msg = f"Unknown upgrade smoke test phase {phase!r}"
                    raise ValueError(msg)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    phase, expected_version, table_name = sys.argv[1:]
    assert version("faststream-outbox") == expected_version
    assert Path(faststream_outbox.__file__).resolve().is_relative_to(Path(sys.prefix).resolve())
    asyncio.run(run(phase, table_name))
