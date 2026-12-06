# Upgrading to faststream-outbox 1.x

This guide covers migrating from 0.x to 1.x. If you register subscribers with
`OutboxRoute` or pass `handlers` to the broker-level `OutboxRouter`, migrate
those registrations before upgrading. The replacement already works in 0.23.0.
See the [public API reference](../usage/public-api.md) for the 1.x compatibility
contract.

## Delayed route registration

| Deprecated API | Replacement |
| --- | --- |
| `faststream_outbox.router.OutboxRoute(handler, queues, **options)` | `router.subscriber(queues, **options)(handler)` |
| `OutboxRouter(handlers=[...])` | Instantiate the router and register each handler before including it. |

Both entry points emit `DeprecationWarning` and continue to register handlers
during the deprecation period.

### Before

```python
from faststream_outbox import OutboxRouter
from faststream_outbox.router import OutboxRoute

from .handlers import handle_order

router = OutboxRouter(handlers=[OutboxRoute(handle_order, "orders", max_workers=4)])
```

### After

```python
from faststream_outbox import OutboxRouter

from .handlers import handle_order

router = OutboxRouter()
router.subscriber("orders", max_workers=4)(handle_order)
```

Register handlers before calling `broker.include_router(router)`. When
migrating multiple routes, keep their registration order. Pass the original
[subscriber options](../usage/subscriber.md), including dependencies, parser,
decoder, and AsyncAPI metadata, to `router.subscriber()`.
