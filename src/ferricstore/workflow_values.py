"""Where a handler's named values come from when the claim did not bring them."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from ferricstore.durable_step import durable_step_value_name


def reference_of(meta: Any) -> str | None:
    """Return the reference that a Flow's ``value_refs`` hold for one name."""
    if isinstance(meta, dict):
        meta = meta.get("ref") or meta.get(b"ref")
    if isinstance(meta, bytes):
        return meta.decode()
    return meta if isinstance(meta, str) and meta else None


def references(names: Sequence[str], value_refs: Mapping[str, Any] | None) -> dict[str, str]:
    """Return the references of those of ``names`` that the Flow has.

    A name is that of a named value, or else that of a step, whose result ``ctx.step`` keeps.
    """
    refs = value_refs or {}
    found = {name: reference_of(refs.get(name)) or _step_result(name, refs) for name in names}
    return {name: ref for name, ref in found.items() if ref is not None}


def _step_result(name: str, value_refs: Mapping[str, Any]) -> str | None:
    return reference_of(value_refs.get(durable_step_value_name(name))) if name.strip() else None


__all__ = ["reference_of", "references"]
