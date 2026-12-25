"""The partitions a claim takes Flows from first (ferricstore2 ADR-050).

A preference orders a claim, it does not narrow it: once the preferred
partitions have no due Flow, the claim takes the oldest of the others. The
window bounds how long that can make a Flow wait: none is passed over for one
that fell due a window or more after it (the server's default is a minute).
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any, TypeVar

from ferricstore.config_validation import (
    MAX_PREFER_WINDOW_MS,
    validate_bounded_positive_int,
    validate_partition_key_sequence,
)

MAX_CLAIM_FOOTPRINT = 64

_PageSize = TypeVar("_PageSize", int, int | None)
#: Partitions to take Flows from first: a list, or a function asked before every claim.
PreferredPartitions = Sequence[str | bytes] | Callable[[], Sequence[str | bytes]]


def _name(partition: str | bytes) -> bytes:
    return partition.encode() if isinstance(partition, str) else partition


def _validate_window(prefer_partitions: object, prefer_window_ms: object) -> int | None:
    window = (
        validate_bounded_positive_int(
            prefer_window_ms,
            name="prefer_window_ms",
            maximum=MAX_PREFER_WINDOW_MS,
        )
        if prefer_window_ms is not None
        else None
    )
    if window is not None and prefer_partitions is None:
        raise ValueError("prefer_window_ms requires prefer_partitions")
    return window


def own_partition_scope(
    partition_key: str | bytes | None,
    partition_keys: Sequence[str | bytes] | None,
) -> frozenset[str | bytes | None]:
    """Precomputed partition membership for a worker's configured claim scope."""
    return frozenset(partition_keys) if partition_keys else frozenset((partition_key,))


def append_claim_preference(
    args: list[Any],
    prefer_partitions: Sequence[str | bytes] | None,
    prefer_window_ms: int | None,
) -> None:
    """Add the preference to a claim; an empty list prefers nothing."""
    window = _validate_window(prefer_partitions, prefer_window_ms)
    if prefer_partitions is None:
        return
    partitions = validate_partition_key_sequence(prefer_partitions, name="prefer_partitions")
    if not partitions:
        return
    args.extend(["PREFER_PARTITIONS", len(partitions), *partitions])
    if window is not None:
        args.extend(["PREFER_WINDOW_MS", window])


@dataclass(frozen=True, slots=True)
class ClaimPreference:
    """What a worker prefers: a fixed list, or a function asked before each claim."""

    partitions: PreferredPartitions = ()
    window_ms: int | None = None

    @classmethod
    def build(
        cls,
        prefer_partitions: PreferredPartitions | None,
        prefer_window_ms: int | None,
    ) -> ClaimPreference:
        window = _validate_window(prefer_partitions, prefer_window_ms)
        if prefer_partitions is None:
            return cls()
        if callable(prefer_partitions):
            return cls(prefer_partitions, window)
        partitions = validate_partition_key_sequence(prefer_partitions, name="prefer_partitions")
        return cls(list(partitions), window)

    def claim_options(self, within: Sequence[str | bytes] | None = None) -> dict[str, Any]:
        """The options of the next claim: none when nothing is preferred now.

        `within` are the partitions of a claim narrower than the worker's own,
        which can prefer only among those.
        """
        if not self.partitions:
            return {}
        if callable(self.partitions):
            raw = self.partitions()
            if raw is None:
                return {}
            partitions: Sequence[str | bytes] = list(
                validate_partition_key_sequence(raw, name="prefer_partitions")
            )
        else:
            partitions = self.partitions
        if not partitions:
            return {}
        if within is not None:
            claimed = {_name(partition) for partition in within}
            partitions = [name for name in partitions if _name(name) in claimed]
            if not partitions:
                return {}
        return {"prefer_partitions": partitions, "prefer_window_ms": self.window_ms}

    def options_for_scope(
        self,
        own_partitions: frozenset[str | bytes | None],
        partition_key: str | bytes | None,
        partition_keys: Sequence[str | bytes] | None,
    ) -> dict[str, Any]:
        """Claim options for one claim, narrowed when covering a subset of own partitions."""
        if not self.partitions:
            return {}
        if partition_keys is None:
            if partition_key is None:
                return self.claim_options()
            if len(own_partitions) == 1 and partition_key in own_partitions:
                return self.claim_options()
            return self.claim_options((partition_key,))
        if not partition_keys:
            return self.claim_options()
        narrower = (
            len(partition_keys) < len(own_partitions) or frozenset(partition_keys) != own_partitions
        )
        return self.claim_options(partition_keys if narrower else None)

    def page_size(
        self,
        configured: _PageSize,
        partition_keys: Sequence[str | bytes] | None,
        *,
        state_count: int = 1,
    ) -> _PageSize:
        """How many of a worker's partitions one claim covers.

        All of them when it prefers some, bounded by the server's claim filter
        footprint limit (``64 // max(1, state_count)``): the server chooses
        among the partitions of one claim, so a claim of one page has nothing
        to choose.
        """
        if not self.partitions or not partition_keys:
            return configured
        max_partitions = max(1, MAX_CLAIM_FOOTPRINT // max(1, state_count))
        return min(len(partition_keys), max_partitions)


def given_preference(
    prefer_partitions: Sequence[str | bytes] | None,
    prefer_window_ms: int | None,
) -> dict[str, Any]:
    """The options a caller gave, to pass on to another claim call."""
    given = {"prefer_partitions": prefer_partitions, "prefer_window_ms": prefer_window_ms}
    return {name: value for name, value in given.items() if value is not None}


__all__ = [
    "MAX_CLAIM_FOOTPRINT",
    "ClaimPreference",
    "PreferredPartitions",
    "append_claim_preference",
    "given_preference",
    "own_partition_scope",
]
