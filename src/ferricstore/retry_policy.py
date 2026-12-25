"""When and how often failed work is tried again."""

from __future__ import annotations

from dataclasses import dataclass

from ferricstore.config_validation import validate_bounded_nonnegative_int

_MAX_RETRIES = 1_000
_MAX_DELAY_MS = 2_592_000_000
_BACKOFF_KINDS = frozenset({"none", "fixed", "linear", "exponential"})


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """How often work that failed is tried again, and how long to wait before each try.

    Give it to ``install_policy`` for a whole type, or to one state of a workflow. The
    values left out are those of this class, not those of the server: a type without any
    policy gets 3 retries, 1 second apart and doubling up to 30 seconds, with 20 % jitter.

    Attributes:
        max_retries: How many failed attempts are allowed before the Flow goes to
            ``exhausted_to``, up to 1,000. 0 never tries again.
        backoff: How the wait grows: ``"none"``, ``"fixed"`` (always ``base_ms``),
            ``"linear"`` or ``"exponential"`` (doubles each time).
        base_ms: The first wait, in milliseconds.
        max_ms: The longest wait, in milliseconds, up to 30 days.
        jitter_pct: Change each wait by up to this many percent at random, so that a
            thousand Flows that failed together do not all come back together.
        exhausted_to: The state the Flow goes to after the last failure: ``"failed"``, or
            one of your own where a person looks at it.

    Raises:
        ValueError: A number is out of range, or ``backoff`` is unknown.

    Example:
        Give a payment provider an hour to come back, then ask a person:

        >>> from ferricstore import RetryPolicy
        >>> patient = RetryPolicy(
        ...     max_retries=8,
        ...     backoff="exponential",
        ...     base_ms=5_000,
        ...     max_ms=900_000,
        ...     jitter_pct=20,
        ...     exhausted_to="needs_help",
        ... )
        >>> client.install_policy("charge", retry=patient).retry["exhausted_to"]
        'needs_help'
    """

    max_retries: int = 3
    backoff: str = "fixed"
    base_ms: int = 100
    max_ms: int = 1_000
    jitter_pct: int = 0
    exhausted_to: str = "failed"

    def __post_init__(self) -> None:
        """Refuse values that could not work, before anything is sent."""
        validate_bounded_nonnegative_int(
            self.max_retries,
            name="max_retries",
            maximum=_MAX_RETRIES,
        )
        if self.backoff not in _BACKOFF_KINDS:
            raise ValueError("backoff must be one of: none, fixed, linear, exponential")
        validate_bounded_nonnegative_int(
            self.base_ms,
            name="base_ms",
            maximum=_MAX_DELAY_MS,
        )
        validate_bounded_nonnegative_int(
            self.max_ms,
            name="max_ms",
            maximum=_MAX_DELAY_MS,
        )
        validate_bounded_nonnegative_int(
            self.jitter_pct,
            name="jitter_pct",
            maximum=100,
        )
        if not isinstance(self.exhausted_to, str) or not self.exhausted_to:
            raise ValueError("exhausted_to must be a non-empty string")
        if self.exhausted_to == "running":
            raise ValueError("exhausted_to cannot be running")


__all__ = ["RetryPolicy"]
