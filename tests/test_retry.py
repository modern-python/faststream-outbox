import datetime as dt
import math
from collections.abc import Callable

import pytest

from faststream_outbox import ConstantRetry, ExponentialRetry, LinearRetry, NoRetry
from faststream_outbox.retry import RetryStrategyProto, _default_retry_strategy


def _make_times() -> tuple[dt.datetime, dt.datetime]:
    first = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
    last = first + dt.timedelta(seconds=10)
    return first, last


def test_no_retry_always_terminal() -> None:
    first, last = _make_times()
    assert (
        NoRetry().get_next_attempt_delay(
            first_attempt_at=first,
            last_attempt_at=last,
            attempts_count=1,
        )
        is None
    )


def test_constant_retry_returns_delay() -> None:
    first, last = _make_times()
    delay = ConstantRetry(delay_seconds=30).get_next_attempt_delay(
        first_attempt_at=first,
        last_attempt_at=last,
        attempts_count=1,
    )
    assert delay == 30.0


def test_constant_retry_max_attempts_reached() -> None:
    first, last = _make_times()
    s = ConstantRetry(delay_seconds=1, max_attempts=3)
    assert s.get_next_attempt_delay(first_attempt_at=first, last_attempt_at=last, attempts_count=3) is None
    assert s.get_next_attempt_delay(first_attempt_at=first, last_attempt_at=last, attempts_count=2) is not None


def test_constant_retry_max_total_delay_exceeded() -> None:
    first, last = _make_times()
    s = ConstantRetry(delay_seconds=100, max_total_delay_seconds=50)
    assert s.get_next_attempt_delay(first_attempt_at=first, last_attempt_at=last, attempts_count=1) is None


def test_linear_retry_grows_with_attempts() -> None:
    first, last = _make_times()
    s = LinearRetry(initial_delay_seconds=10, step_seconds=5)
    d1 = s.get_next_attempt_delay(first_attempt_at=first, last_attempt_at=last, attempts_count=1)
    d2 = s.get_next_attempt_delay(first_attempt_at=first, last_attempt_at=last, attempts_count=3)
    assert d1 is not None
    assert d2 is not None
    assert d2 > d1


def test_exponential_retry_caps_at_max_delay() -> None:
    first, last = _make_times()
    s = ExponentialRetry(initial_delay_seconds=1, multiplier=2, max_delay_seconds=10)
    delay = s.get_next_attempt_delay(first_attempt_at=first, last_attempt_at=last, attempts_count=10)
    assert delay == 10.0


def test_exponential_retry_with_jitter_within_bounds() -> None:
    # Symmetric jitter ±jitter_factor/2 of the base delay.
    first, last = _make_times()
    s = ExponentialRetry(initial_delay_seconds=10, multiplier=1.0, jitter_factor=0.5)
    delay = s.get_next_attempt_delay(first_attempt_at=first, last_attempt_at=last, attempts_count=1)
    assert delay is not None
    assert 7.5 <= delay <= 12.5


def test_exponential_retry_jitter_respects_max_delay() -> None:
    # Jitter must be applied before the clamp — otherwise max_delay_seconds is leaky.
    first, last = _make_times()
    s = ExponentialRetry(
        initial_delay_seconds=100,
        multiplier=1.0,
        max_delay_seconds=10.0,
        jitter_factor=0.5,
    )
    for _ in range(200):
        delay = s.get_next_attempt_delay(first_attempt_at=first, last_attempt_at=last, attempts_count=1)
        assert delay is not None
        assert delay <= 10.0


def test_exponential_retry_does_not_overflow_at_extreme_attempts() -> None:
    """B7: ExponentialRetry with no max_attempts/max_delay must not raise OverflowError."""
    strategy = ExponentialRetry(initial_delay_seconds=1.0, multiplier=2.0)
    now = dt.datetime.now(tz=dt.UTC)
    delay = strategy.get_next_attempt_delay(first_attempt_at=now, last_attempt_at=now, attempts_count=2000)
    assert delay is not None
    assert math.isfinite(delay)
    assert delay <= 100.0 * 365.0 * 24.0 * 60.0 * 60.0  # clamped at the absolute ceiling


def test_constant_retry_with_jitter_within_bounds() -> None:
    # Symmetric jitter ±jitter_factor/2 of the base delay (10).
    first, last = _make_times()
    s = ConstantRetry(delay_seconds=10.0, jitter_factor=0.4)
    saw_variation = False
    last_delay: float | None = None
    for _ in range(100):
        delay = s.get_next_attempt_delay(first_attempt_at=first, last_attempt_at=last, attempts_count=1)
        assert delay is not None
        assert 8.0 <= delay <= 12.0
        if last_delay is not None and delay != last_delay:
            saw_variation = True
        last_delay = delay
    assert saw_variation, "jitter should produce variation across calls"


def test_constant_retry_without_jitter_is_deterministic() -> None:
    # Default jitter_factor=0.0 must preserve the pre-existing exact-delay behavior.
    first, last = _make_times()
    s = ConstantRetry(delay_seconds=7.5)
    for _ in range(10):
        delay = s.get_next_attempt_delay(first_attempt_at=first, last_attempt_at=last, attempts_count=1)
        assert delay == 7.5


def test_linear_retry_with_jitter_within_bounds() -> None:
    # attempts_count=3 → base = 1 + 2*(3-1) = 5; jitter_factor=0.5 → [3.75, 6.25].
    first, last = _make_times()
    s = LinearRetry(initial_delay_seconds=1.0, step_seconds=2.0, jitter_factor=0.5)
    for _ in range(100):
        delay = s.get_next_attempt_delay(first_attempt_at=first, last_attempt_at=last, attempts_count=3)
        assert delay is not None
        assert 3.75 <= delay <= 6.25


def test_linear_retry_without_jitter_is_deterministic() -> None:
    first, last = _make_times()
    s = LinearRetry(initial_delay_seconds=1.0, step_seconds=2.0)
    delay = s.get_next_attempt_delay(first_attempt_at=first, last_attempt_at=last, attempts_count=3)
    assert delay == 5.0


def test_default_retry_strategy_pins_documented_parameters() -> None:
    """INVARIANT: the default retry strategy is ``ExponentialRetry``, exactly as documented.

    "Delete on first error" is the wrong default for an outbox -- it converts a transient broker
    blip into permanent message loss -- so opting out is explicit (``NoRetry()``). These five
    parameters are published in ``docs/operations/checklist.md`` and operators size alerts against
    them, so drifting any of them silently changes every deployment that never set one.
    """
    strategy = _default_retry_strategy()
    assert isinstance(strategy, ExponentialRetry)
    assert strategy.initial_delay_seconds == 1.0
    assert strategy.multiplier == 2.0
    assert strategy.max_delay_seconds == 300.0
    assert strategy.max_attempts == 10
    assert strategy.jitter_factor == 0.2


@pytest.mark.parametrize(
    ("strategy", "kwargs", "field"),
    [
        pytest.param(
            ConstantRetry, {"delay_seconds": 1.0, "jitter_factor": 2.5}, "jitter_factor", id="oversize-jitter"
        ),
        pytest.param(ConstantRetry, {"delay_seconds": 0.0}, "delay_seconds", id="constant-zero-delay"),
        pytest.param(
            ExponentialRetry, {"initial_delay_seconds": 0.0}, "initial_delay_seconds", id="exponential-zero-delay"
        ),
        pytest.param(ConstantRetry, {"delay_seconds": 1.0, "max_attempts": 0}, "max_attempts", id="zero-max-attempts"),
        pytest.param(
            ConstantRetry,
            {"delay_seconds": 1.0, "max_total_delay_seconds": 0.0},
            "max_total_delay_seconds",
            id="zero-max-total-delay",
        ),
        pytest.param(
            LinearRetry,
            {"initial_delay_seconds": 0.0, "step_seconds": 1.0},
            "initial_delay_seconds",
            id="linear-zero-delay",
        ),
        pytest.param(
            LinearRetry, {"initial_delay_seconds": 1.0, "step_seconds": -1.0}, "step_seconds", id="negative-step"
        ),
        pytest.param(
            ExponentialRetry,
            {"initial_delay_seconds": 1.0, "multiplier": 0.0},
            "multiplier",
            id="zero-multiplier",
        ),
        pytest.param(
            ExponentialRetry,
            {"initial_delay_seconds": 1.0, "max_delay_seconds": 0.0},
            "max_delay_seconds",
            id="zero-max-delay",
        ),
    ],
)
def test_retry_strategy_rejects_invalid_configuration(
    strategy: Callable[..., RetryStrategyProto],
    kwargs: dict[str, int | float],
    field: str,
) -> None:
    with pytest.raises(ValueError, match=field):
        strategy(**kwargs)
