"""Turns what ``install_policy`` was given into the arguments of ``FLOW.POLICY.SET``."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

from ferricstore.client_helpers import _append, _append_bool
from ferricstore.config_validation import (
    normalize_optional_max_active_ms,
    validate_bool,
    validate_optional_max_releases,
    validate_optional_policy_generation,
    validate_optional_positive_int,
    validate_string_sequence,
)
from ferricstore.governance_validation import validate_nonempty_string
from ferricstore.retry_policy import RetryPolicy
from ferricstore.types import FlowStatePolicy, normalize_flow_state_mode

if TYPE_CHECKING:
    from ferricstore.types import FlowStatePolicyLike


def install_policy_args(
    type: str,
    *,
    retry: RetryPolicy | None,
    states: Mapping[str, FlowStatePolicyLike] | None,
    retention_ttl_ms: int | None,
    history_max_events: int | None,
    indexed_attributes: Sequence[str] | None,
    indexed_state_meta: str | None,
    max_active_ms: int | float | str | None,
    max_releases: int | None,
    replace: bool,
    expected_generation: int | None,
) -> list[Any]:
    """Check the options of a policy and return the command that sets it."""
    validate_nonempty_string(type, name="type")
    if indexed_state_meta is not None:
        validate_nonempty_string(indexed_state_meta, name="indexed_state_meta")
    if indexed_attributes is not None:
        indexed_attributes = list(
            validate_string_sequence(indexed_attributes, name="indexed_attributes")
        )
    args: list[Any] = ["FLOW.POLICY.SET", type]
    _append(args, "EXPECTED_GENERATION", validate_optional_policy_generation(expected_generation))
    _append_bool(args, "REPLACE", validate_bool(replace, name="replace"))
    _append(args, "MAX_ACTIVE_MS", normalize_optional_max_active_ms(max_active_ms))
    _append(args, "MAX_RELEASES", validate_optional_max_releases(max_releases))
    _append(args, "INDEXED_STATE_META", indexed_state_meta)
    _append(args, "INDEXED_ATTRIBUTES", indexed_attributes)
    # The command has a text form and a map form, and no form takes every option.
    text_only = any(
        value is not None for value in (retention_ttl_ms, history_max_events, indexed_state_meta)
    )
    _append_retention(args, retention_ttl_ms, history_max_events)
    if retry is not None:
        _append_retry(args, retry)
    for state, policy in (states or {}).items():
        validate_nonempty_string(state, name="state")
        args.extend(["STATE", state])
        _append_state(args, policy, text_only=text_only)
    return args


def _append_retention(
    args: list[Any], retention_ttl_ms: int | None, history_max_events: int | None
) -> None:
    _append(
        args,
        "RETENTION_TTL_MS",
        validate_optional_positive_int(retention_ttl_ms, name="retention_ttl_ms"),
    )
    _append(
        args,
        "HISTORY_MAX_EVENTS",
        validate_optional_positive_int(history_max_events, name="history_max_events"),
    )


def _append_retry(args: list[Any], policy: RetryPolicy) -> None:
    args.extend(["MAX_RETRIES", policy.max_retries, "BACKOFF", policy.backoff])
    args.extend(["BASE_MS", policy.base_ms, "MAX_MS", policy.max_ms])
    args.extend(["JITTER_PCT", policy.jitter_pct, "EXHAUSTED_TO", policy.exhausted_to])


def _append_state(args: list[Any], policy: FlowStatePolicyLike, *, text_only: bool) -> None:
    if isinstance(policy, RetryPolicy):
        _append_retry(args, policy)
        return
    if not isinstance(policy, FlowStatePolicy):
        raise TypeError("state policies must be RetryPolicy or FlowStatePolicy")
    mode = normalize_flow_state_mode(policy.mode)
    if mode is not None:
        args.extend(["MODE", mode.upper()])
    _append_retention(args, policy.retention_ttl_ms, policy.history_max_events)
    if policy.retry is not None:
        _append_retry(args, policy.retry)
    if policy.max_running is not None:
        if text_only:
            raise ValueError(
                "max_running of a state and retention_ttl_ms, history_max_events or "
                "indexed_state_meta of the type need two calls: no server takes them together"
            )
        args.extend(["GOVERNANCE", {"limits": {"running": {"limit": policy.max_running}}}])


def merge_state_policies(
    first: Mapping[str, FlowStatePolicyLike], second: Mapping[str, FlowStatePolicyLike] | None
) -> dict[str, FlowStatePolicyLike]:
    """Put two sets of state policies together. What ``second`` names wins."""
    merged = dict(first)
    for state, policy in (second or {}).items():
        base = merged.get(state)
        merged[state] = policy if base is None else _merge_state(base, policy)
    return merged


def _merge_state(base: FlowStatePolicyLike, policy: FlowStatePolicyLike) -> FlowStatePolicy:
    base = FlowStatePolicy(retry=base) if isinstance(base, RetryPolicy) else base
    policy = FlowStatePolicy(retry=policy) if isinstance(policy, RetryPolicy) else policy

    def pick(name: str) -> Any:
        value = getattr(policy, name)
        return getattr(base, name) if value is None else value

    return FlowStatePolicy(
        mode=pick("mode"),
        retry=pick("retry"),
        retention_ttl_ms=pick("retention_ttl_ms"),
        history_max_events=pick("history_max_events"),
        max_running=pick("max_running"),
    )


__all__ = ["install_policy_args", "merge_state_policies"]
