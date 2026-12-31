"""Shared helpers and state models for sync and async push subscriptions."""

from __future__ import annotations

import contextlib
import threading
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from typing import Any

from ferricstore.batch_core import batch_results
from ferricstore.claim_preference import (
    _validate_window,
    max_preferred_partitions_for_states,
    validate_prefer_partitions,
    validate_prefer_states,
    validate_preference_footprint,
)
from ferricstore.command_waits import _clear_command_timeout_override
from ferricstore.errors import FerricStoreError, RequestOutcomeUnknownError
from ferricstore.protocol_constants import (
    _FLAG_CUSTOM_PAYLOAD,
    _OP_FLOW_COMPLETE_AND_CLAIM,
    _OP_FLOW_PUSH_BATCH,
    _OP_FLOW_PUSH_UNSUBSCRIBE,
    ProtocolCommand,
    ProtocolResponse,
)
from ferricstore.protocol_flow_codec import (
    _compact_complete_and_claim_payload,
    _compact_flow_push_unsubscribe_payload,
)
from ferricstore.protocol_pipeline_codec import _command_wait_s
from ferricstore.protocol_transport_commands import compact_preferred_claim_request

#: Maximum number of previous wire subscriptions allowed to drain concurrently during switches.
MAX_DRAINING_SUBSCRIPTIONS = 16
_DEFAULT_DRAINING_WAIT_TIMEOUT_S = 30.0
_POOL_SWITCH_WAIT_TIMEOUT_S = 0.5
_BG_JOIN_TIMEOUT_S = 2.0
_MAX_GRANT_RETRY_ATTEMPTS = 16


@dataclass(slots=True)
class _PushSubState:
    """Per-wire-subscription credit and lifecycle state."""

    sub_id: int
    credits: int = 0
    in_flight_grants: int = 0
    active: bool = True
    closed_by_server: bool = False
    unsubscribing: bool = False

    def ready_to_unsubscribe(self) -> bool:
        return (
            not self.active
            and not self.closed_by_server
            and not self.unsubscribing
            and self.in_flight_grants == 0
            and self.credits <= 0
        )


def _is_transport_disconnect_error(exc: BaseException) -> bool:
    if isinstance(exc, (OSError, RequestOutcomeUnknownError)):
        return True
    if isinstance(exc, FerricStoreError):
        lower = exc.message.lower()
        return any(
            token in lower
            for token in (
                "protocol connection closed",
                "protocol connection is closed",
                "connection closed",
                "connection lost",
                "connection reset",
                "transport closed",
            )
        )
    return False


def _is_closed_push_subscription_error(exc: BaseException) -> bool:
    if _is_transport_disconnect_error(exc):
        return False
    if not isinstance(exc, FerricStoreError):
        return False
    lower = exc.message.lower()
    return (
        "unknown flow push subscription" in lower
        or "unknown push subscription" in lower
        or "unknown subscription" in lower
        or "subscription closed" in lower
        or "subscription is closed" in lower
        or "subscription not found" in lower
        or (
            "subscription" in lower
            and ("unknown" in lower or "closed" in lower or "not found" in lower)
        )
    )


def _is_broken_transport_error(exc: BaseException) -> bool:
    """Return whether ``exc`` indicates a closed or broken transport rather than a timeout."""
    if isinstance(exc, TimeoutError):
        return False
    if isinstance(exc, OSError):
        return True
    if isinstance(exc, FerricStoreError):
        lower = exc.message.lower()
        if any(
            token in lower
            for token in (
                "protocol connection closed",
                "protocol connection is closed",
                "protocol write failed",
                "protocol write cancelled",
                "connection closed",
                "connection lost",
                "connection reset",
                "transport closed",
            )
        ):
            return True
        if isinstance(exc.raw, BaseException) and _is_broken_transport_error(exc.raw):
            return True
    return False


def _is_unknown_subscribe_outcome(
    exc: BaseException,
    *,
    extra_timeout_types: tuple[type[BaseException], ...] = (),
) -> bool:
    """Return whether SUBSCRIBE failed with an unknown outcome on a live transport."""
    if isinstance(exc, TimeoutError) or (
        extra_timeout_types and isinstance(exc, extra_timeout_types)
    ):
        return True
    if isinstance(exc, RequestOutcomeUnknownError):
        return not _is_broken_transport_error(exc)
    return False


def _adapter_transport_closed(adapter: Any) -> bool:
    """Return whether a real native adapter's underlying transport is closed or absent."""
    if bool(getattr(adapter, "_closed", False)):
        return True
    if hasattr(adapter, "_sock") and getattr(adapter, "_sock", None) is None:
        return True
    if hasattr(adapter, "_writer"):
        writer = getattr(adapter, "_writer", None)
        if writer is None or writer.is_closing():
            return True
    return False


def _schedule_sync_best_effort_unsubscribe(
    adapter: Any,
    lane_id: int,
    sub_id: int,
) -> None:
    """Send a non-blocking best-effort UNSUBSCRIBE for an unknown-outcome initial SUBSCRIBE."""
    if _adapter_transport_closed(adapter):
        return
    body = _compact_flow_push_unsubscribe_payload(sub_id)
    request_on_lane = getattr(adapter, "_request_on_lane", adapter._request)

    def _send() -> None:
        if _adapter_transport_closed(adapter):
            return
        with contextlib.suppress(Exception), _clear_command_timeout_override():
            response = request_on_lane(
                _OP_FLOW_PUSH_UNSUBSCRIBE,
                lane_id,
                body,
                _FLAG_CUSTOM_PAYLOAD,
            )
            adapter._response_value(response)

    thread = threading.Thread(
        target=_send,
        name=f"ferricstore-push-unsub-{sub_id}",
        daemon=True,
    )
    with contextlib.suppress(RuntimeError):
        thread.start()


def _pool_desired_claim_payload(
    base_claim_options: dict[str, Any] | None,
    partitions: Sequence[str | bytes],
    prefer_states: tuple[str, ...],
    prefer_window_ms: int | None,
) -> dict[str, Any] | None:
    if base_claim_options is None:
        return None
    cap = max_preferred_partitions_for_states(len(prefer_states))
    return build_push_claim_payload(
        **base_claim_options,
        prefer_partitions=partitions[:cap],
        prefer_states=prefer_states or None,
        prefer_window_ms=prefer_window_ms,
    )


def _resolve_pool_switch_wait_timeout(configured: float | None) -> float:
    if configured is not None:
        return min(_POOL_SWITCH_WAIT_TIMEOUT_S, max(0.0, float(configured)))
    return _POOL_SWITCH_WAIT_TIMEOUT_S


def _resolve_draining_wait_timeout(
    adapter: Any,
    override: float | None,
    configured: float | None,
) -> float:
    if override is not None:
        return max(0.0, float(override))
    if configured is not None:
        return max(0.0, float(configured))
    adapter_timeout = getattr(adapter, "timeout", None)
    if (
        isinstance(adapter_timeout, (int, float))
        and not isinstance(adapter_timeout, bool)
        and adapter_timeout > 0
    ):
        return float(adapter_timeout)
    return _DEFAULT_DRAINING_WAIT_TIMEOUT_S


def adapter_supports_flow_push(adapter: Any) -> bool:
    """Whether the server of this connection can push Flows."""
    codecs = getattr(adapter, "_compact_response_codecs", None)
    return isinstance(codecs, dict) and codecs.get(_OP_FLOW_PUSH_BATCH) == "flow_push_batch_v1"


def require_push_preference(adapter: Any, claim_payload: dict[str, Any]) -> None:
    """Refuse a preference that the server's only subscribe form cannot carry."""
    if "prefer_partitions" in claim_payload and not getattr(adapter, "_claim_preference", False):
        raise FerricStoreError(
            "this server does not support prefer_partitions; it needs ferricstore2 0.2.12 or newer",
            retryable=False,
            safe_to_retry=False,
        )
    if "prefer_states" in claim_payload and not getattr(adapter, "_claim_state_preference", False):
        raise FerricStoreError(
            "this server does not support prefer_states; it needs ferricstore2 0.2.18 or newer",
            retryable=False,
            safe_to_retry=False,
        )


def _is_complete_and_claim_pair(commands: list[tuple[Any, ...]]) -> bool:
    if len(commands) != 2 or not commands[0] or not commands[1]:
        return False
    first = commands[0][0]
    second = commands[1][0]
    if isinstance(first, bytes):
        first = first.decode("ascii", errors="ignore")
    if isinstance(second, bytes):
        second = second.decode("ascii", errors="ignore")
    return (
        isinstance(first, str)
        and isinstance(second, str)
        and first.upper() == "FLOW.COMPLETE_MANY"
        and second.upper() == "FLOW.CLAIM_DUE"
    )


def _try_complete_and_claim_payload(
    host: Any,
    commands: list[tuple[Any, ...]],
    protocol_commands: list[ProtocolCommand] | None,
) -> bytes | None:
    if not _is_complete_and_claim_pair(commands):
        return None
    codecs = getattr(host, "_compact_response_codecs", None)
    if not isinstance(codecs, dict) or codecs.get(_OP_FLOW_COMPLETE_AND_CLAIM) != (
        "flow_complete_and_claim_v1"
    ):
        return None
    if protocol_commands is not None and len(protocol_commands) == 2:
        complete_cmd, claim_cmd = protocol_commands
    else:
        complete_cmd = host._build_protocol_command(*commands[0])
        claim_cmd = host._build_protocol_command(*commands[1])
    claim_payload, claim_flags = compact_preferred_claim_request(
        host,
        claim_cmd.opcode,
        claim_cmd.payload,
        claim_cmd.flags,
    )
    if claim_payload is not claim_cmd.payload or claim_flags != claim_cmd.flags:
        claim_cmd = replace(claim_cmd, payload=claim_payload, flags=claim_flags)
    return _compact_complete_and_claim_payload(complete_cmd, claim_cmd)


def _unpack_complete_and_claim_value(value: Any) -> tuple[Any, Any]:
    if not isinstance(value, tuple) or len(value) != 2:
        raise FerricStoreError(
            "unexpected FLOW.COMPLETE_AND_CLAIM response payload",
            raw=value,
        )
    return value[0], value[1]


def _try_execute_complete_and_claim(
    host: Any,
    request: Callable[..., ProtocolResponse],
    lane_id: int,
    commands: list[tuple[Any, ...]],
    protocol_commands: list[ProtocolCommand] | None,
    *,
    wait_s: float | None = None,
) -> list[Any] | None:
    if not _is_complete_and_claim_pair(commands):
        return None
    ensure_connected = getattr(host, "_ensure_connected", None)
    if callable(ensure_connected) and (
        hasattr(host, "_connect_lock") or "_ensure_connected" in getattr(host, "__dict__", {})
    ):
        ensure_connected()
    fused_payload = _try_complete_and_claim_payload(host, commands, protocol_commands)
    if fused_payload is None:
        return None
    effective_wait_s = _command_wait_s(commands[1]) if wait_s is None else wait_s
    if effective_wait_s:
        response = request(
            _OP_FLOW_COMPLETE_AND_CLAIM,
            lane_id,
            fused_payload,
            _FLAG_CUSTOM_PAYLOAD,
            wait_s=effective_wait_s,
        )
    else:
        response = request(
            _OP_FLOW_COMPLETE_AND_CLAIM,
            lane_id,
            fused_payload,
            _FLAG_CUSTOM_PAYLOAD,
        )
    complete_value, claim_value = _unpack_complete_and_claim_value(host._response_value(response))
    return batch_results([complete_value, claim_value])


def build_push_claim_payload(
    *,
    flow_type: str,
    worker: str,
    max_batch: int,
    state: str | None = None,
    lease_ms: int = 30_000,
    partition_key: str | bytes | None = None,
    partition_keys: Sequence[str | bytes] | None = None,
    return_mode: str = "JOBS_COMPACT",
    reclaim_expired: bool = False,
    reclaim_ratio: int = 25,
    priority: int | None = None,
    prefer_partitions: Sequence[str | bytes] | None = None,
    prefer_states: Sequence[str] | None = None,
    prefer_window_ms: int | None = None,
) -> dict[str, Any]:
    """Turn the options of a push subscription into the claim the server repeats for it."""
    claim_payload: dict[str, Any] = {
        "type": flow_type,
        "worker": worker,
        "lease_ms": lease_ms,
        "limit": max_batch,
        "return": return_mode,
        "reclaim_expired": reclaim_expired,
        "reclaim_ratio": reclaim_ratio,
    }
    if state is not None:
        claim_payload["state"] = state
    if partition_key is not None:
        claim_payload["partition_key"] = partition_key
    if partition_keys is not None:
        claim_payload["partition_keys"] = list(partition_keys)
    if priority is not None:
        claim_payload["priority"] = priority
    window = _validate_window(prefer_partitions, prefer_window_ms, prefer_states)
    preferred_partitions = (
        validate_prefer_partitions(prefer_partitions) if prefer_partitions is not None else ()
    )
    preferred_states = (
        validate_prefer_states(prefer_states, state=state) if prefer_states is not None else ()
    )
    if preferred_partitions or preferred_states:
        validate_preference_footprint(preferred_partitions, preferred_states)
        if preferred_partitions:
            claim_payload["prefer_partitions"] = list(preferred_partitions)
        if preferred_states:
            claim_payload["prefer_states"] = list(preferred_states)
        if window is not None:
            claim_payload["prefer_window_ms"] = window
    return claim_payload


def push_return_mode(*, include_state: bool, include_attributes: bool) -> str:
    """Name the row format that has the fields asked for."""
    if include_state and include_attributes:
        return "JOBS_COMPACT_STATE_ATTRS"
    if include_state:
        return "JOBS_COMPACT_STATE"
    if include_attributes:
        return "JOBS_COMPACT_ATTRS"
    return "JOBS_COMPACT"


__all__ = [
    "MAX_DRAINING_SUBSCRIPTIONS",
    "_BG_JOIN_TIMEOUT_S",
    "_DEFAULT_DRAINING_WAIT_TIMEOUT_S",
    "_MAX_GRANT_RETRY_ATTEMPTS",
    "_POOL_SWITCH_WAIT_TIMEOUT_S",
    "_PushSubState",
    "_adapter_transport_closed",
    "_is_broken_transport_error",
    "_is_closed_push_subscription_error",
    "_is_complete_and_claim_pair",
    "_is_transport_disconnect_error",
    "_is_unknown_subscribe_outcome",
    "_pool_desired_claim_payload",
    "_resolve_draining_wait_timeout",
    "_resolve_pool_switch_wait_timeout",
    "_schedule_sync_best_effort_unsubscribe",
    "_try_complete_and_claim_payload",
    "_try_execute_complete_and_claim",
    "_unpack_complete_and_claim_value",
    "adapter_supports_flow_push",
    "build_push_claim_payload",
    "push_return_mode",
    "require_push_preference",
]
