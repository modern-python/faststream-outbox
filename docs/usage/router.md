# Router

`OutboxRouter` lets you define subscribers in separate modules and attach
them to the broker, the same as FastStream's built-in router pattern. This
page covers the vanilla FastStream router; for the FastAPI variant see
[FastAPI integration](./fastapi.md).

## Creating a router

```python
from faststream_outbox import OutboxRouter


router = OutboxRouter()


@router.subscriber("orders")
async def handle_order(order_id: int) -> None:
    print(f"order {order_id}")
```

## No `prefix`

Unlike some FastStream routers, `OutboxRouter` does not accept a
`prefix` argument, and `broker.include_router(router, prefix=...)` raises
`ValueError`. Queues are routed by their literal name, so producers
and consumers must agree on the exact string. If you want namespacing
(e.g., one Postgres instance shared across services), put it in the queue
name itself:

```python
@router.subscriber("checkout.orders")
async def handle_order(...): ...
```

Prefixes are left out because the outbox row's `queue` column is what the fetch
CTE filters on, and adding an implicit prefix would mean producers need to
know which router published the subscriber. Explicit queue names keep that
contract local.

## Including a router in the broker

```python
from faststream import FastStream
from faststream_outbox import OutboxBroker

from myapp.routers import router

broker = OutboxBroker(engine, outbox_table=outbox_table)
broker.include_router(router)
app = FastStream(broker)
```

## Migrating delayed route registration

`faststream_outbox.router.OutboxRoute` and the broker router's
`OutboxRouter(handlers=...)` argument are deprecated. Both emit
`DeprecationWarning` and still register handlers during the deprecation period.

Replace `OutboxRouter(handlers=[OutboxRoute(handle_order, "orders", max_workers=4)])`
with direct registration. This form works for handlers imported from other
modules or discovered at runtime.

```python
from faststream_outbox import OutboxRouter


async def handle_order(order_id: int) -> None:
    print(f"order {order_id}")


router = OutboxRouter()
router.subscriber("orders", max_workers=4)(handle_order)
```

Register handlers before passing the router to `broker.include_router(router)`.
For multiple handlers, keep the same registration order. Pass the original
[subscriber options](subscriber.md), including dependencies, parser, decoder,
and AsyncAPI metadata, to `router.subscriber()`.

## Gotcha: walking every subscriber

Subscribers registered via `OutboxRouter` (then
`broker.include_router(router)`) live on the router. If you need to
introspect every subscriber on a broker (counting active queues,
asserting on schema, etc.), walk `broker.subscribers`:

```python
for sub in broker.subscribers:
    ...
```

The property covers both inline and router-attached subscribers.
