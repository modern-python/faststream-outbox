# Transactional messaging

An order is placed for two units of a product. The order service commits the order, then tries to notify the inventory service. If the message broker is unavailable at that moment, the stock never gets reserved. If the message arrives twice, the stock could be reduced twice.

Use a transactional outbox to keep the event alongside the order, and a transactional inbox to keep track of the events each consumer has processed.

## How the order travels

<div class="mp-message-flow" role="group" aria-label="Order event flow: order service, relay, inventory service" markdown>

<div class="mp-flow-node" markdown>

**Order service**

Order + outbox event

*One database transaction*

</div>

<span class="mp-flow-arrow" aria-hidden="true">→</span>

<div class="mp-flow-node" markdown>

**Relay**

Deliver event

*May retry*

</div>

<span class="mp-flow-arrow" aria-hidden="true">→</span>

<div class="mp-flow-node" markdown>

**Inventory service**

Inbox marker + stock update

*One database transaction*

</div>

</div>

The order service writes its business data and the event in one transaction. A worker delivers committed events. In the inventory service, the inbox marker commits alongside the stock update, and the delivery is acknowledged after that commit.

## Try it locally

The example starts with ten units in stock, places an order for two, and deliberately delivers the same event twice. You'll end with eight units available.

You'll need Python 3.11+, [uv](https://docs.astral.sh/uv/) and Docker. PostgreSQL serves as the message queue in this demo.

Start a disposable database.

```bash
docker run --rm -d --name messaging-postgres \
  -e POSTGRES_USER=demo -e POSTGRES_PASSWORD=demo -e POSTGRES_DB=demo \
  -p 127.0.0.1:55432:5432 postgres:17
```

Wait until PostgreSQL accepts connections.

```bash
docker exec messaging-postgres pg_isready -U demo -d demo
```

[Download the example](../assets/examples/transactional_messaging.py.txt){ .md-button .md-button--primary download="transactional_messaging.py" }

Run the downloaded script from its directory.

```bash
uv run --with 'faststream-outbox[asyncpg]' --with sqlalchemy-inbox \
  python transactional_messaging.py
```

Alongside the worker logs, you should see:

```text
Duplicate skipped
Available stock: 8
```

The example creates its tables and publishes both messages. The second delivery reaches the consumer, but the inbox prevents another stock deduction.

## Write the order and event together

The example uses [faststream-outbox](../index.md) to store the event in PostgreSQL. The broker receives the same SQLAlchemy session used to insert the order.

```python
async def place_order(event: dict) -> None:
    async with sessions() as session, session.begin():
        await session.execute(
            insert(orders).values(id=event["order_id"], quantity=event["quantity"])
        )
        await broker.publish(event, queue="orders", session=session)
```

When this transaction commits, the order and event become visible together. If it rolls back, neither is saved. The worker can pick up the event even after the producer process has crashed.

Generate the event ID once when the order is placed. Keep it in the payload and reuse it across retries of that event.

## Deduplicate in the inventory transaction

A worker can deliver a message and crash before acknowledging it. Another worker may deliver the same event later.

The consumer uses [sqlalchemy-inbox](https://github.com/modern-python/sqlalchemy-inbox) to claim the event before changing inventory.

```python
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
```

The inbox identifies a processing operation by its scope and event ID. The first claim succeeds, and the stock update commits alongside the marker. A second claim for that key returns false and leaves stock unchanged. If the stock update fails, its transaction rolls back the marker too, leaving the next delivery free to try again.

The inbox protects the database effects for as long as it retains the marker. Use stable scopes for logical consumers and retain markers for at least your longest replay or redelivery window.

## Send events to another service

The demo delivers events directly from PostgreSQL. When the services run separately, the order service keeps its outbox and the inventory service keeps its own inbox. The outbox worker forwards events to a shared message broker.

For Kafka, the relay simply returns the event to a publisher:

```python
@publisher
@broker.subscriber("orders")
async def relay(event: dict) -> dict:
    return event
```

Configure the publisher with `KafkaBroker.publisher("orders")` and connect both brokers before starting the relay. The inventory subscriber can use the same transaction and claim logic with its own database.

Follow the [Kafka relay tutorial](add-kafka-relay.md) for a working two-broker configuration. Set the consumer's acknowledgement and retry policy so a failed transaction can be retried or sent to a dead-letter queue.

## Plan for failure

| If this happens | Expected behavior |
| --- | --- |
| The order transaction rolls back | No order or event is saved. |
| The relay crashes after publishing | The event may be delivered again. |
| The inventory transaction rolls back | The stock and inbox marker are rolled back; a retry can reserve stock. |
| The consumer commits before losing its acknowledgement | The next delivery skips the existing marker. |

!!! note "Delivery guarantees"

    The outbox makes at-least-once delivery attempts, subject to retry and delivery limits. The inbox prevents repeated committed database effects for retained event IDs. External actions such as email or payment requests need idempotency at their own boundaries.

## Before deploying

- Create the outbox and inbox tables with Alembic migrations.
- Configure retries and a [dead-letter table](../usage/dlq.md) to retain terminal outbox failures. Monitor backlog, retry counts and dead-letter growth.
- Retry the entire consumer transaction on serialization failures at stronger isolation levels. Define ordering requirements explicitly if concurrent deliveries could conflict.
- Apply stock validation and other domain constraints in the real inventory transaction.

See the [outbox operations checklist](../operations/checklist.md) and [inbox guarantees](https://github.com/modern-python/sqlalchemy-inbox#guarantees) for more detail.

Stop the demo database when you're finished.

```bash
docker stop messaging-postgres
```

Further reading: [AWS transactional outbox pattern](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/transactional-outbox.html) and [RabbitMQ acknowledgement and confirmation semantics](https://www.rabbitmq.com/docs/confirms).
