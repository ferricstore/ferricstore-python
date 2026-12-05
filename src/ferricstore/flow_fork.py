"""FLOW.FORK commands (FerricStore 0.12.25+).

A fork copies a Flow as it stood at one of its history events into isolated
runs of a fork group's arm. Forks have the type ``<type>#fork:<group>:<arm>``
and live in the partition ``__flow_fork__:<group>``, so live claims of the
type never see them; claim one arm with ``claim_due(type, fork=(group, arm))``.
"""

from __future__ import annotations

import builtins
from collections.abc import Mapping
from typing import Any

from ferricstore.client_helpers import _append


def _fork_command_args(
    id: str,
    *,
    to_event: str,
    group: str,
    arm: str,
    count: int | None = None,
    partition_key: str | bytes | None = None,
    expected_version: int | None = None,
    run_at_ms: int | None = None,
    ttl_ms: int | None = None,
    attributes: Mapping[str, Any] | None = None,
    now_ms: int | None = None,
) -> builtins.list[Any]:
    args: builtins.list[Any] = ["FLOW.FORK", id, "TO_EVENT", to_event, "GROUP", group, "ARM", arm]
    _append(args, "COUNT", count)
    _append(args, "PARTITION", partition_key)
    _append(args, "EXPECTED_VERSION", expected_version)
    _append(args, "RUN_AT", run_at_ms)
    _append(args, "TTL_MS", ttl_ms)
    for name, value in (attributes or {}).items():
        args.extend(["ATTRIBUTE", name, value])
    _append(args, "NOW", now_ms)
    return args


def _fork_cancel_args(group: str, reason: str | None) -> builtins.list[Any]:
    args: builtins.list[Any] = ["FLOW.FORK.CANCEL", group]
    _append(args, "REASON", reason)
    return args


def _fork_response(value: Any) -> Any:
    """Decode a fork reply into plain ``str``-keyed dicts, lists and text."""
    if isinstance(value, Mapping):
        return {_fork_text(key): _fork_response(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_fork_response(item) for item in value]
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).decode("utf-8", errors="replace")
    return value


def _fork_text(value: Any) -> Any:
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).decode("utf-8", errors="replace")
    return value
