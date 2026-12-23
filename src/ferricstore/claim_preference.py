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
    validate_optional_positive_int,
    validate_partition_key_sequence,
)

_PageSize = TypeVar("_PageSize", int, int | None)
PreferredPartitions = Sequence[str | bytes] | Callable[[], Sequence[str | bytes]]


def _name(partition: str | bytes) -> bytes:
    return partition.encode() if isinstance(partition, str) else partition


def _validate_window(prefer_partitions: object, prefer_window_ms: object) -> int | None:
    window = validate_optional_positive_int(prefer_window_ms, name="prefer_window_ms")
    if window is not None and prefer_partitions is None:
        raise ValueError("prefer_window_ms requires prefer_partitions")
    return window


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
        partitions = self.partitions() if callable(self.partitions) else self.partitions
        if within is not None:
            claimed = {_name(partition) for partition in within}
            partitions = [name for name in partitions or () if _name(name) in claimed]
        if not partitions:
            return {}
        return {"prefer_partitions": partitions, "prefer_window_ms": self.window_ms}

    def page_size(
        self, configured: _PageSize, partition_keys: Sequence[str | bytes] | None
    ) -> _PageSize:
        """How many of a worker's partitions one claim covers.

        All of them when it prefers some: the server chooses among the
        partitions of one claim, so a claim of one page has nothing to choose.
        """
        return len(partition_keys) if self.partitions and partition_keys else configured


def given_preference(
    prefer_partitions: Sequence[str | bytes] | None,
    prefer_window_ms: int | None,
) -> dict[str, Any]:
    """The options a caller gave, to pass on to another claim call."""
    given = {"prefer_partitions": prefer_partitions, "prefer_window_ms": prefer_window_ms}
    return {name: value for name, value in given.items() if value is not None}


__all__ = [
    "ClaimPreference",
    "PreferredPartitions",
    "append_claim_preference",
    "given_preference",
]
