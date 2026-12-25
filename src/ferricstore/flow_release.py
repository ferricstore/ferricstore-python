"""FLOW.RELEASE commands (ferricstore2 0.2.11+).

A release hands a leased Flow back: it returns to the state it ran from, due
at once or at ``run_at_ms``, with no attempt spent. Whatever the old holder
still sends for it is refused.
"""

from __future__ import annotations

import builtins
from collections.abc import Iterable
from typing import Any

from ferricstore.client_helpers import (
    _append,
    _append_bool,
    _append_claimed_items_args,
    _now_ms,
    _validate_claim_guard,
)
from ferricstore.config_validation import validate_release_reason
from ferricstore.errors import FlowNotFoundError, FlowWrongStateError, StaleLeaseError
from ferricstore.types import ClaimedFlow
from ferricstore.worker_core import expand_many_result, many_item_error

_LEASE_GONE = (StaleLeaseError, FlowNotFoundError, FlowWrongStateError)


def release_command_args(
    id: str,
    *,
    lease_token: bytes,
    fencing_token: int,
    partition_key: str | bytes | None = None,
    run_at_ms: int | None = None,
    reason: str | None = None,
    now_ms: int | None = None,
) -> builtins.list[Any]:
    _validate_claim_guard(lease_token, fencing_token)
    args: builtins.list[Any] = [
        "FLOW.RELEASE",
        id,
        lease_token,
        "FENCING",
        fencing_token,
        "NOW",
        now_ms if now_ms is not None else _now_ms(),
    ]
    _append(args, "PARTITION", partition_key)
    _append(args, "RUN_AT", run_at_ms)
    _append(args, "REASON", validate_release_reason(reason))
    return args


def release_many_args(
    partition_key: str | bytes | None,
    items: builtins.list[ClaimedFlow],
    *,
    run_at_ms: int | None = None,
    reason: str | None = None,
    now_ms: int | None = None,
    independent: bool | None = None,
) -> builtins.list[Any]:
    args: builtins.list[Any] = [
        "FLOW.RELEASE_MANY",
        "MIXED" if partition_key is None else partition_key,
    ]
    _append(args, "RUN_AT", run_at_ms)
    _append(args, "REASON", validate_release_reason(reason))
    _append(args, "NOW", now_ms if now_ms is not None else _now_ms())
    _append_bool(args, "INDEPENDENT", independent)
    return _append_claimed_items_args(args, partition_key, items, "FLOW.RELEASE_MANY")


def released_count(
    response: Any, expected_count: int, *, operation: str = "FLOW.RELEASE_MANY"
) -> int:
    """How many Flows a release, or another command that gives them back, handed back.

    A Flow whose lease was already gone is not ours to hand back, so it is
    left out of the count and is no error.
    """
    released = 0
    items: Iterable[Any] = expand_many_result(response, expected_count, operation=operation)
    for item in items:
        error = many_item_error(item)
        if error is None:
            released += 1
        elif not isinstance(error, _LEASE_GONE):
            raise error
    return released


__all__ = ["release_command_args", "release_many_args", "released_count"]
