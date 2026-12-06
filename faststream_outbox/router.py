import warnings
from collections.abc import Awaitable, Callable, Iterable, Sequence
from typing import TYPE_CHECKING

from faststream._internal.basic_types import SendableMessage
from faststream._internal.broker.router import BrokerRouter, SubscriberRoute
from faststream._internal.types import BrokerMiddleware, CustomCallable
from faststream.middlewares import AckPolicy

from faststream_outbox.configs import OutboxBrokerConfig
from faststream_outbox.message import OutboxInnerMessage
from faststream_outbox.registrator import OutboxRegistrator


if TYPE_CHECKING:
    from fast_depends.dependencies import Dependant

    from faststream_outbox.retry import RetryStrategyProto


class OutboxRoute(SubscriberRoute):
    """Deprecated delayed registration. Use ``router.subscriber(queue)(handler)``."""

    def __init__(  # noqa: PLR0913
        self,
        call: Callable[..., SendableMessage] | Callable[..., Awaitable[SendableMessage]],
        queues: str | list[str],
        *,
        max_workers: int = 1,
        retry_strategy: "RetryStrategyProto | None" = None,
        fetch_batch_size: int | None = 10,
        min_fetch_interval: float = 1.0,
        max_fetch_interval: float = 10.0,
        lease_ttl_seconds: float = 60.0,
        query_timeout_seconds: float | None = None,
        max_deliveries: int | None = None,
        terminal_flush_batch_size: int = 1,
        ack_policy: AckPolicy | None = None,
        propagate_inbound_headers: bool = False,
        dependencies: Sequence["Dependant"] = (),
        parser: CustomCallable | None = None,
        decoder: CustomCallable | None = None,
        title_: str | None = None,
        description_: str | None = None,
        include_in_schema: bool = True,
    ) -> None:
        warnings.warn(
            "OutboxRoute is deprecated. Use router.subscriber(queues, **options)(handler).",
            DeprecationWarning,
            stacklevel=2,
        )
        super().__init__(
            call=call,
            queues=queues,
            max_workers=max_workers,
            retry_strategy=retry_strategy,
            fetch_batch_size=fetch_batch_size,
            min_fetch_interval=min_fetch_interval,
            max_fetch_interval=max_fetch_interval,
            lease_ttl_seconds=lease_ttl_seconds,
            query_timeout_seconds=query_timeout_seconds,
            max_deliveries=max_deliveries,
            terminal_flush_batch_size=terminal_flush_batch_size,
            ack_policy=ack_policy,
            propagate_inbound_headers=propagate_inbound_headers,
            dependencies=dependencies,
            parser=parser,
            decoder=decoder,
            title_=title_,
            description_=description_,
            include_in_schema=include_in_schema,
        )


class OutboxRouter(OutboxRegistrator, BrokerRouter[OutboxInnerMessage, OutboxBrokerConfig]):
    """Includable router for ``OutboxBroker``.

    Use it to register subscribers in a separate module and attach them to the
    broker via ``broker.include_router(router)``. There is no ``prefix`` knob:
    queues are routed by their literal name, so producers and consumers must
    agree on the exact string. If you want namespacing, put it in the queue name.
    """

    def __init__(
        self,
        handlers: Iterable[OutboxRoute] | None = None,
        *,
        dependencies: Sequence["Dependant"] = (),
        middlewares: Sequence[BrokerMiddleware[OutboxInnerMessage]] = (),
        parser: CustomCallable | None = None,
        decoder: CustomCallable | None = None,
        include_in_schema: bool | None = None,
        routers: Sequence[OutboxRegistrator] = (),
    ) -> None:
        if handlers is not None:
            warnings.warn(
                "OutboxRouter(handlers=...) is deprecated. Register handlers with "
                "router.subscriber(queues, **options)(handler) before including the router.",
                DeprecationWarning,
                stacklevel=2,
            )
        # OutboxBrokerConfig (vs the parent BrokerConfig) keeps the typed-config
        # contract of OutboxRegistrator. The outbox-specific fields (engine, client)
        # stay None on the router; broker.include_router merges the broker's
        # populated config in, so the router never needs them itself.
        super().__init__(
            config=OutboxBrokerConfig(
                broker_middlewares=middlewares,
                broker_dependencies=dependencies,
                broker_parser=parser,
                broker_decoder=decoder,
                include_in_schema=include_in_schema,
            ),
            handlers=() if handlers is None else handlers,
            routers=routers,
        )
