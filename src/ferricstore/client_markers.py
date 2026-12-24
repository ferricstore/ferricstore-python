"""A marker that tells a plain client from an ``async`` one."""

from __future__ import annotations


class SyncFlowClientMarker:
    """Lightweight marker used to reject sync clients in async entry points."""


__all__ = ["SyncFlowClientMarker"]
