"""Where a handler's named values come from when the claim did not bring them."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any


def reference_of(meta: Any) -> str | None:
    """Return the reference that a Flow's ``value_refs`` hold for one name."""
    if isinstance(meta, dict):
        meta = meta.get("ref") or meta.get(b"ref")
    if isinstance(meta, bytes):
        return meta.decode()
    return meta if isinstance(meta, str) and meta else None


def references(names: Sequence[str], value_refs: Mapping[str, Any] | None) -> dict[str, str]:
    """Return the references of those of ``names`` that the Flow has."""
    found = {name: reference_of((value_refs or {}).get(name)) for name in names}
    return {name: ref for name, ref in found.items() if ref is not None}


def left_out(values: Sequence[Any]) -> tuple[list[int], int]:
    """Return which answers are only the size of a large value, and the largest size."""
    sizes = {
        index: int(value.get("value_size") or 0)
        for index, value in enumerate(values)
        if isinstance(value, dict) and value.get("value_omitted") is True and "ref" in value
    }
    return list(sizes), max(sizes.values(), default=0)


__all__ = ["left_out", "reference_of", "references"]
