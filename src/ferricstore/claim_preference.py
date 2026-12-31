"""The partitions and states a claim takes Flows from first (ferricstore2 ADR-050, ADR-066).

A preference orders a claim, it does not narrow it: once the preferred
partitions or states have no due Flow, the claim takes the oldest of the others.
The window bounds how long that can make a Flow wait: none is passed over for
one that fell due a window or more after it (the server's default is a minute).
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Sequence
from dataclasses import dataclass
from typing import Any, TypeVar

from ferricstore.config_validation import (
    MAX_PREFER_WINDOW_MS,
    validate_bounded_positive_int,
    validate_partition_key_sequence,
    validate_string_sequence,
)

MAX_PREFER_PARTITIONS = 16
MAX_PREFER_STATES = 16
MAX_CLAIM_FOOTPRINT = 64

_PageSize = TypeVar("_PageSize", int, int | None)
#: Partitions to take Flows from first: a list, or a function asked before every claim.
PreferredPartitions = Sequence[str | bytes] | Callable[[], Sequence[str | bytes]]
#: States to take Flows from first: a list, or a function asked before every claim.
PreferredStates = Sequence[str] | Callable[[], Sequence[str]]


def _name(partition: str | bytes) -> bytes:
    return partition.encode() if isinstance(partition, str) else partition


def _dedupe_partitions(items: Sequence[str | bytes]) -> tuple[str | bytes, ...]:
    seen: set[bytes] = set()
    unique: list[str | bytes] = []
    for item in items:
        key = _name(item)
        if key not in seen:
            seen.add(key)
            unique.append(item)
    return tuple(unique)


def validate_prefer_partitions(
    prefer_partitions: object,
    *,
    cap: int | None = MAX_PREFER_PARTITIONS,
) -> tuple[str | bytes, ...]:
    """Validate and deduplicate preferred partitions while preserving order."""
    validated = validate_partition_key_sequence(prefer_partitions, name="prefer_partitions")
    unique = _dedupe_partitions(validated)
    if cap is not None and len(unique) > cap:
        raise ValueError(f"prefer_partitions cannot exceed {cap} unique partitions")
    return unique


def validate_prefer_states(
    prefer_states: object,
    *,
    state: str | None = None,
    states: Sequence[str] | None = None,
) -> tuple[str, ...]:
    """Validate and deduplicate preferred states while preserving order."""
    validated = validate_string_sequence(prefer_states, name="prefer_states")
    unique = tuple(dict.fromkeys(validated))
    for item in unique:
        if item.lower() in {"running", "any"}:
            raise ValueError(f"prefer_states cannot contain reserved state {item!r}")
    if len(unique) > MAX_PREFER_STATES:
        raise ValueError(f"prefer_states cannot exceed {MAX_PREFER_STATES} unique states")
    if state is not None and state.lower() != "any":
        for item in unique:
            if item != state:
                raise ValueError(f"prefer_states entry {item!r} is not in claimed state {state!r}")
    if states is not None:
        allowed = set(states)
        for item in unique:
            if item not in allowed:
                raise ValueError(f"prefer_states entry {item!r} is not in claimed states")
    return unique


def validate_preference_footprint(
    partitions: Sequence[str | bytes],
    states: Sequence[str],
) -> None:
    """Validate the combined preference footprint (partitions * states <= 64)."""
    if max(1, len(partitions)) * max(1, len(states)) > MAX_CLAIM_FOOTPRINT:
        raise ValueError(
            f"prefer_partitions ({len(partitions)}) * prefer_states ({len(states)}) "
            f"cannot exceed {MAX_CLAIM_FOOTPRINT}"
        )


def max_preferred_partitions_for_states(prefer_states_count: int) -> int:
    """Return the maximum number of preferred partitions allowed alongside preferred states."""
    return min(MAX_PREFER_PARTITIONS, MAX_CLAIM_FOOTPRINT // max(1, prefer_states_count))


def _validate_window(
    prefer_partitions: object,
    prefer_window_ms: object,
    prefer_states: object = None,
) -> int | None:
    window = (
        validate_bounded_positive_int(
            prefer_window_ms,
            name="prefer_window_ms",
            maximum=MAX_PREFER_WINDOW_MS,
        )
        if prefer_window_ms is not None
        else None
    )
    if window is not None and prefer_partitions is None and prefer_states is None:
        raise ValueError("prefer_window_ms requires prefer_partitions or prefer_states")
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
    prefer_states: Sequence[str] | None = None,
    *,
    state: str | None = None,
    states: Sequence[str] | None = None,
) -> None:
    """Add partition/state preferences to a claim; empty lists prefer nothing."""
    window = _validate_window(prefer_partitions, prefer_window_ms, prefer_states)
    partitions = (
        validate_prefer_partitions(prefer_partitions) if prefer_partitions is not None else ()
    )
    preferred_states = (
        validate_prefer_states(prefer_states, state=state, states=states)
        if prefer_states is not None
        else ()
    )
    if not partitions and not preferred_states:
        return
    validate_preference_footprint(partitions, preferred_states)
    if partitions:
        args.extend(["PREFER_PARTITIONS", len(partitions), *partitions])
    if preferred_states:
        args.extend(["PREFER_STATES", len(preferred_states), *preferred_states])
    if window is not None:
        args.extend(["PREFER_WINDOW_MS", window])


@dataclass(frozen=True, slots=True)
class ClaimPreference:
    """What a worker prefers: fixed lists, or functions asked before each claim."""

    partitions: PreferredPartitions = ()
    window_ms: int | None = None
    states: PreferredStates = ()
    cap_partitions: bool = False

    @property
    def has_states(self) -> bool:
        """Return whether preferred states are configured (static or dynamic)."""
        return bool(self.states)

    @property
    def has_partitions(self) -> bool:
        """Return whether preferred partitions are configured (static or dynamic)."""
        return bool(self.partitions)

    @classmethod
    def build(
        cls,
        prefer_partitions: PreferredPartitions | None,
        prefer_window_ms: int | None,
        prefer_states: PreferredStates | None = None,
        *,
        state: str | None = None,
        states: Sequence[str] | None = None,
        cap_partitions: bool = False,
    ) -> ClaimPreference:
        window = _validate_window(prefer_partitions, prefer_window_ms, prefer_states)
        resolved_partitions: PreferredPartitions
        if prefer_partitions is None:
            resolved_partitions = ()
        elif callable(prefer_partitions):
            resolved_partitions = prefer_partitions
        else:
            resolved_partitions = list(
                validate_prefer_partitions(
                    prefer_partitions,
                    cap=None if cap_partitions else MAX_PREFER_PARTITIONS,
                )
            )
        resolved_states: PreferredStates
        if prefer_states is None:
            resolved_states = ()
        elif callable(prefer_states):
            resolved_states = prefer_states
        else:
            resolved_states = list(
                validate_prefer_states(prefer_states, state=state, states=states)
            )
        if (
            not cap_partitions
            and not callable(resolved_partitions)
            and not callable(resolved_states)
            and resolved_partitions
            and resolved_states
        ):
            validate_preference_footprint(resolved_partitions, resolved_states)
        return cls(resolved_partitions, window, resolved_states, cap_partitions)

    def resolve_states(
        self,
        *,
        within_states: Collection[str] | None = None,
    ) -> list[str]:
        """Resolve the preferred states for the next claim."""
        if not self.states:
            return []
        if callable(self.states):
            raw = self.states()
            if raw is None:
                return []
            resolved = list(validate_prefer_states(raw))
        else:
            resolved = list(self.states)
        if within_states is not None:
            resolved = [item for item in resolved if item in within_states]
        return resolved

    def claim_options(
        self,
        within: Sequence[str | bytes] | None = None,
        *,
        within_states: Collection[str] | None = None,
    ) -> dict[str, Any]:
        """The options of the next claim: none when nothing is preferred now.

        `within` are the partitions of a claim narrower than the worker's own,
        which can prefer only among those.
        """
        if not self.partitions and not self.states:
            return {}
        preferred_states = self.resolve_states(within_states=within_states)
        partitions: list[str | bytes] = []
        if self.partitions:
            if callable(self.partitions):
                raw = self.partitions()
                if raw is not None:
                    partitions = list(
                        validate_prefer_partitions(
                            raw,
                            cap=None if self.cap_partitions else MAX_PREFER_PARTITIONS,
                        )
                    )
            else:
                partitions = list(self.partitions)
            if partitions and within is not None:
                claimed = {_name(partition) for partition in within}
                partitions = [name for name in partitions if _name(name) in claimed]
            if partitions and self.cap_partitions:
                limit = max_preferred_partitions_for_states(len(preferred_states))
                partitions = partitions[:limit]
        if not partitions and not preferred_states:
            return {}
        if not self.cap_partitions:
            validate_preference_footprint(partitions, preferred_states)
        options: dict[str, Any] = {"prefer_window_ms": self.window_ms}
        if partitions:
            options["prefer_partitions"] = partitions
        if preferred_states:
            options["prefer_states"] = preferred_states
        return options

    def options_for_scope(
        self,
        own_partitions: frozenset[str | bytes | None],
        partition_key: str | bytes | None,
        partition_keys: Sequence[str | bytes] | None,
        *,
        within_states: Collection[str] | None = None,
    ) -> dict[str, Any]:
        """Claim options for one claim, narrowed when covering a subset of own partitions."""
        if not self.partitions and not self.states:
            return {}
        if partition_keys is None:
            if partition_key is None:
                return self.claim_options(within_states=within_states)
            if len(own_partitions) == 1 and partition_key in own_partitions:
                return self.claim_options(within_states=within_states)
            return self.claim_options((partition_key,), within_states=within_states)
        if not partition_keys:
            return self.claim_options(within_states=within_states)
        narrower = (
            len(partition_keys) < len(own_partitions) or frozenset(partition_keys) != own_partitions
        )
        return self.claim_options(
            partition_keys if narrower else None,
            within_states=within_states,
        )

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
    prefer_states: Sequence[str] | None = None,
) -> dict[str, Any]:
    """The options a caller gave, to pass on to another claim call."""
    given = {
        "prefer_partitions": prefer_partitions,
        "prefer_states": prefer_states,
        "prefer_window_ms": prefer_window_ms,
    }
    return {name: value for name, value in given.items() if value is not None}


__all__ = [
    "MAX_CLAIM_FOOTPRINT",
    "MAX_PREFER_PARTITIONS",
    "MAX_PREFER_STATES",
    "ClaimPreference",
    "PreferredPartitions",
    "PreferredStates",
    "append_claim_preference",
    "given_preference",
    "max_preferred_partitions_for_states",
    "own_partition_scope",
    "validate_prefer_partitions",
    "validate_prefer_states",
    "validate_preference_footprint",
]
