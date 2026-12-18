import asyncio
from uuid import uuid4

from faststream_outbox import OutboxBroker, make_outbox_table
from sqlalchemy import Column, Integer, MetaData, String, Table, func, insert, select, update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy_inbox import Inbox, make_inbox_table

metadata = MetaData()
orders = Table(
    "orders",
    metadata,
    Column("id", String, primary_key=True),
    Column("quantity", Integer, nullable=False),
)
inventory = Table(
    "inventory",
    metadata,
    Column("sku", String, primary_key=True),
    Column("available", Integer, nullable=False),
)
outbox = make_outbox_table(metadata, table_name="outbox")
inbox = make_inbox_table(metadata, table_name="inbox")

engine = create_async_engine(
    "postgresql+asyncpg://demo:demo@localhost:55432/demo"
)
sessions = async_sessionmaker(engine)
broker = OutboxBroker(engine, outbox_table=outbox)


async def place_order(event: dict) -> None:
    async with sessions() as session, session.begin():
        await session.execute(
            insert(orders).values(id=event["order_id"], quantity=event["quantity"])
        )
        await broker.publish(event, queue="orders", session=session)


@broker.subscriber("orders")
async def reserve_stock(event: dict) -> None:
    async with sessions() as session, session.begin():
        if not await Inbox(session, inbox).claim(
            scope="inventory.reserve-stock.v1",
            message_id=event["event_id"],
        ):
            print("Duplicate skipped")
            return

        await session.execute(
            update(inventory)
            .where(inventory.c.sku == event["sku"])
            .values(available=inventory.c.available - event["quantity"])
        )


async def main() -> None:
    try:
        sku = str(uuid4())
        event = {
            "event_id": str(uuid4()),
            "order_id": str(uuid4()),
            "sku": sku,
            "quantity": 2,
        }

        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
            await conn.execute(insert(inventory).values(sku=sku, available=10))

        async with broker:
            await place_order(event)

            async with sessions() as session, session.begin():
                await broker.publish(event, queue="orders", session=session)

            async with asyncio.timeout(15):
                while True:
                    async with sessions() as session:
                        pending = await session.scalar(
                            select(func.count()).select_from(outbox)
                        )
                        if pending == 0:
                            available = await session.scalar(
                                select(inventory.c.available)
                                .where(inventory.c.sku == sku)
                            )
                            assert available == 8
                            print(f"Available stock: {available}")
                            break
                    await asyncio.sleep(0.1)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
