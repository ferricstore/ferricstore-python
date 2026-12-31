"""Writes the compact forms of the ``FLOW`` requests."""

from __future__ import annotations

import struct
from typing import Any, cast

from ferricstore.config_validation import MAX_PREFER_WINDOW_MS
from ferricstore.protocol_compact_budget import (
    _bounded_maybe_bytes,
    _bounded_optional_bytes,
    _CompactPayloadBudget,
    current_compact_encoding_policy,
)
from ferricstore.protocol_constants import (
    _COMPACT_FLOW_CANCEL_MANY_OK_REQUEST,
    _COMPACT_FLOW_CANCEL_MANY_REQUEST,
    _COMPACT_FLOW_CLAIM_DUE_REQUEST,
    _COMPACT_FLOW_COMPLETE_AND_CLAIM_REQUEST,
    _COMPACT_FLOW_COMPLETE_MANY_OK_REQUEST,
    _COMPACT_FLOW_COMPLETE_MANY_REQUEST,
    _COMPACT_FLOW_CREATE_MANY_MIXED_REQUEST,
    _COMPACT_FLOW_CREATE_MANY_PARTITION_REQUEST,
    _COMPACT_FLOW_CREATE_MANY_REQUEST,
    _COMPACT_FLOW_PUSH_CREDIT_REQUEST,
    _COMPACT_FLOW_PUSH_SUBSCRIBE_REQUEST,
    _COMPACT_FLOW_PUSH_UNSUBSCRIBE_REQUEST,
    _COMPACT_FLOW_TRANSITION_MANY_OK_REQUEST,
    _COMPACT_FLOW_TRANSITION_MANY_REQUEST,
    _COMPACT_FLOW_VALUE_MGET_REQUEST,
    _COMPACT_I64,
    _COMPACT_PIPELINE_REQUEST,
    _COMPACT_U32,
    _FLAG_CUSTOM_PAYLOAD,
    _I64_MIN,
    _NULL_U32,
    _OP_FLOW_CLAIM_DUE,
    _OP_FLOW_COMPLETE_MANY,
    ProtocolCommand,
)

_I64_MAX = (1 << 63) - 1
# Set in a claim's partition mode when the partitions or states it prefers follow.
_COMPACT_CLAIM_PREFERS = 0x80
_COMPACT_CLAIM_PREFERS_STATES = 0x40


def _new_compact_budget(initial_size: int) -> _CompactPayloadBudget | None:
    policy = current_compact_encoding_policy()
    if not policy.enabled:
        return None
    return _CompactPayloadBudget(initial_size=initial_size, policy=policy)


def _compact_i64(value: Any) -> int | None:
    """Return an exactly typed wire integer or decline compact encoding."""
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    if value < _I64_MIN or value > _I64_MAX:
        return None
    return value


def _compact_flow_create_many_payload(payload: dict[str, Any]) -> bytes | None:
    allowed = {
        "type",
        "state",
        "partition_key",
        "now_ms",
        "run_at_ms",
        "independent",
        "items",
        "return",
    }
    if not set(payload).issubset(allowed):
        return None
    items = payload.get("items")
    if not isinstance(items, list):
        return None
    budget = _new_compact_budget(1 + struct.calcsize(">qqBBI"))
    if budget is None:
        return None
    type_value = _bounded_maybe_bytes(payload.get("type"), budget=budget)
    state = _bounded_maybe_bytes(payload.get("state"), budget=budget)
    now_ms = _compact_i64(payload.get("now_ms"))
    run_at_ms = _compact_i64(payload.get("run_at_ms"))
    if type_value is None or state is None or now_ms is None or run_at_ms is None:
        return None
    return_mode = _compact_create_many_return_mode(payload.get("return"))
    if return_mode is None:
        return None
    partition_value = _bounded_optional_bytes(payload.get("partition_key"), budget=budget)
    if partition_value is False:
        return None
    partition_key = cast(bytes | None, partition_value)
    mixed = partition_key is None and all(
        isinstance(item, list) and len(item) == 3 for item in items
    )

    parts = [
        bytes(
            [
                _COMPACT_FLOW_CREATE_MANY_MIXED_REQUEST
                if mixed
                else (
                    _COMPACT_FLOW_CREATE_MANY_REQUEST
                    if partition_key is None
                    else _COMPACT_FLOW_CREATE_MANY_PARTITION_REQUEST
                )
            ]
        ),
        _compact_binary(type_value),
        _compact_binary(state),
    ]
    if partition_key is not None:
        parts.append(_compact_optional_binary(partition_key))
    parts.append(
        struct.pack(
            ">qqBBI",
            now_ms,
            run_at_ms,
            _compact_bool_marker(payload.get("independent")),
            return_mode,
            len(items),
        )
    )
    for item in items:
        if not isinstance(item, list) or len(item) != (3 if mixed else 2):
            return None
        item_id = _bounded_maybe_bytes(item[0], budget=budget)
        item_payload = _bounded_maybe_bytes(item[2] if mixed else item[1], budget=budget)
        if item_id is None or item_payload is None:
            return None
        parts.append(_compact_binary(item_id))
        if mixed:
            item_partition = _bounded_maybe_bytes(item[1], budget=budget)
            if item_partition is None:
                return None
            parts.append(_compact_binary(item_partition))
        parts.append(_compact_binary(item_payload))
    return b"".join(parts)


def _compact_flow_claim_due_payload(
    payload: dict[str, Any],
    *,
    preference: bool = False,
    state_preference: bool = False,
) -> bytes | None:
    """A claim in the compact form, or ``None`` when it has to go as a map.

    ``preference`` says that the server announced ``claim_preference``, and
    ``state_preference`` says that it announced ``claim_state_preference``.
    Without the matching capability, a preferred claim stays a map so capability
    checks or older servers can refuse it by option name.
    """
    allowed = {
        "type",
        "state",
        "worker",
        "lease_ms",
        "limit",
        "partition_key",
        "partition_keys",
        "return",
        "block_ms",
        "reclaim_expired",
        "reclaim_ratio",
        "priority",
    }
    if preference:
        allowed |= {"prefer_partitions", "prefer_window_ms"}
    if state_preference:
        allowed |= {"prefer_states", "prefer_window_ms"}
    if not set(payload).issubset(allowed):
        return None
    if "partition_key" in payload and "partition_keys" in payload:
        return None
    budget = _new_compact_budget(1 + struct.calcsize(">qqqBqqBB"))
    if budget is None:
        return None
    type_value = _bounded_maybe_bytes(payload.get("type"), budget=budget)
    state = _bounded_optional_bytes(payload.get("state"), budget=budget)
    if state is None:
        budget.reserve(4)
    worker = _bounded_maybe_bytes(payload.get("worker"), budget=budget)
    lease_ms = _compact_i64(payload.get("lease_ms"))
    limit = _compact_i64(payload.get("limit"))
    block_ms = _compact_i64(payload.get("block_ms", -1))
    reclaim_ratio = _compact_i64(payload.get("reclaim_ratio", 25))
    priority = _compact_i64(payload.get("priority", _I64_MIN))
    if (
        type_value is None
        or state is False
        or worker is None
        or lease_ms is None
        or limit is None
        or block_ms is None
        or reclaim_ratio is None
        or priority is None
    ):
        return None
    return_mode = _compact_return_mode(payload.get("return"))
    if return_mode is None:
        return None

    partition_mode, partition_body = _compact_partition_request(payload, budget=budget)
    if partition_mode is None:
        return None
    has_partitions = "prefer_partitions" in payload
    has_states = "prefer_states" in payload
    if "prefer_window_ms" in payload and not (has_partitions or has_states):
        return None
    if has_partitions or has_states:
        if "prefer_window_ms" in payload:
            window_ms = _compact_i64(payload["prefer_window_ms"])
            if window_ms is None or window_ms <= 0 or window_ms > MAX_PREFER_WINDOW_MS:
                return None
        else:
            window_ms = -1
        preferred_partitions = b""
        if has_partitions:
            encoded_partitions = _compact_partition_list(
                payload["prefer_partitions"], budget=budget
            )
            if encoded_partitions is None:
                return None
            preferred_partitions = encoded_partitions
            partition_mode |= _COMPACT_CLAIM_PREFERS
        preferred_states = b""
        if has_states:
            encoded_states = _compact_partition_list(payload["prefer_states"], budget=budget)
            if encoded_states is None:
                return None
            preferred_states = encoded_states
            partition_mode |= _COMPACT_CLAIM_PREFERS_STATES
        budget.reserve(_COMPACT_I64.size)
        partition_body += _COMPACT_I64.pack(window_ms) + preferred_partitions + preferred_states

    return b"".join(
        [
            bytes([_COMPACT_FLOW_CLAIM_DUE_REQUEST]),
            _compact_binary(type_value),
            _compact_optional_binary(cast(bytes | None, state)),
            _compact_binary(worker),
            struct.pack(
                ">qqqBqqBB",
                lease_ms,
                limit,
                block_ms,
                1 if payload.get("reclaim_expired", True) else 0,
                reclaim_ratio,
                priority,
                return_mode,
                partition_mode,
            ),
            partition_body,
        ]
    )


def _compact_complete_and_claim_payload(
    complete_command: ProtocolCommand,
    claim_command: ProtocolCommand,
) -> bytes | None:
    if (
        complete_command.opcode != _OP_FLOW_COMPLETE_MANY
        or claim_command.opcode != _OP_FLOW_CLAIM_DUE
        or complete_command.flags != _FLAG_CUSTOM_PAYLOAD
        or claim_command.flags != _FLAG_CUSTOM_PAYLOAD
        or not isinstance(complete_command.payload, (bytes, bytearray))
        or not isinstance(claim_command.payload, (bytes, bytearray))
    ):
        return None
    total = 1 + len(complete_command.payload) + len(claim_command.payload)
    if _new_compact_budget(total) is None:
        return None
    out = bytearray(total)
    out[0] = _COMPACT_FLOW_COMPLETE_AND_CLAIM_REQUEST
    complete_end = 1 + len(complete_command.payload)
    out[1:complete_end] = complete_command.payload
    out[complete_end:] = claim_command.payload
    return bytes(out)


def _compact_flow_push_subscribe_payload(
    subscription_id: int,
    initial_credits: int,
    max_batch: int,
    claim_payload: dict[str, Any],
) -> bytes | None:
    if (
        subscription_id <= 0
        or subscription_id > 0xFFFFFFFFFFFFFFFF
        or initial_credits < 0
        or initial_credits > 0xFFFFFFFF
        or max_batch <= 0
        or max_batch > 0xFFFFFFFF
    ):
        return None
    claim_copy = dict(claim_payload)
    claim_copy["limit"] = max_batch
    claim_copy.setdefault("block_ms", -1)
    claim_bytes = _compact_flow_claim_due_payload(
        claim_copy,
        preference=True,
        state_preference=True,
    )
    if claim_bytes is None:
        return None
    return (
        struct.pack(
            ">BQII",
            _COMPACT_FLOW_PUSH_SUBSCRIBE_REQUEST,
            subscription_id,
            initial_credits,
            max_batch,
        )
        + claim_bytes
    )


def _compact_flow_push_credit_payload(subscription_id: int, grant_credits: int) -> bytes:
    if subscription_id <= 0 or subscription_id > 0xFFFFFFFFFFFFFFFF:
        raise ValueError("subscription_id must be a positive u64")
    if grant_credits < 0 or grant_credits > 0xFFFFFFFF:
        raise ValueError("grant_credits must fit in u32")
    return struct.pack(">BQI", _COMPACT_FLOW_PUSH_CREDIT_REQUEST, subscription_id, grant_credits)


def _compact_flow_push_unsubscribe_payload(subscription_id: int) -> bytes:
    if subscription_id <= 0 or subscription_id > 0xFFFFFFFFFFFFFFFF:
        raise ValueError("subscription_id must be a positive u64")
    return struct.pack(">BQ", _COMPACT_FLOW_PUSH_UNSUBSCRIBE_REQUEST, subscription_id)


def _compact_flow_complete_many_payload(payload: dict[str, Any]) -> bytes | None:
    return _compact_flow_claimed_many_payload(
        payload,
        request_kind=_COMPACT_FLOW_COMPLETE_MANY_REQUEST,
        ok_request_kind=_COMPACT_FLOW_COMPLETE_MANY_OK_REQUEST,
        extra_allowed={"terminal_local_only"},
    )


def _compact_flow_claimed_many_payload(
    payload: dict[str, Any],
    *,
    request_kind: int,
    ok_request_kind: int,
    extra_allowed: set[str],
) -> bytes | None:
    allowed = {"partition_key", "now_ms", "independent", "items", "return"} | extra_allowed
    if not set(payload).issubset(allowed):
        return None
    now_ms = _compact_i64(payload.get("now_ms"))
    items = payload.get("items")
    if now_ms is None or not isinstance(items, list):
        return None
    fixed_size = (
        struct.calcsize(">qqBI") if "run_at_ms" in extra_allowed else struct.calcsize(">qBI")
    )
    budget = _new_compact_budget(1 + fixed_size)
    if budget is None:
        return None
    return_mode = payload.get("return")
    if return_mode is None:
        pass
    else:
        if isinstance(return_mode, bytes):
            return_mode_text = return_mode.decode("utf-8", errors="replace")
        else:
            return_mode_text = str(return_mode)
        if return_mode_text.upper() != "OK_ON_SUCCESS":
            return None
        request_kind = ok_request_kind
    partition_value = _bounded_optional_bytes(payload.get("partition_key"), budget=budget)
    if partition_value is False:
        return None
    partition_key = cast(bytes | None, partition_value)
    if partition_key is None:
        budget.reserve(4)

    pack_u32 = _COMPACT_U32.pack
    pack_i64 = _COMPACT_I64.pack
    body = bytearray()
    body.append(request_kind)
    if partition_key is None:
        body.extend(pack_u32(_NULL_U32))
    else:
        body.extend(pack_u32(len(partition_key)))
        body.extend(partition_key)

    if "run_at_ms" in extra_allowed:
        run_at_ms = _compact_i64(payload.get("run_at_ms"))
        if run_at_ms is None:
            return None
        body.extend(
            struct.pack(
                ">qqBI",
                now_ms,
                run_at_ms,
                _compact_bool_marker(payload.get("independent")),
                len(items),
            )
        )
    else:
        body.extend(
            struct.pack(
                ">qBI",
                now_ms,
                _compact_terminal_independent_marker(payload),
                len(items),
            )
        )

    for item in items:
        if not isinstance(item, list) or len(item) not in {3, 4}:
            return None
        item_id = _bounded_maybe_bytes(item[0], budget=budget)
        item_partition = None
        if len(item) == 4:
            item_partition = _bounded_maybe_bytes(item[1], budget=budget)
            if item_partition is None:
                return None
            lease_token = _bounded_maybe_bytes(item[2], budget=budget)
            fencing_token = item[3]
        else:
            lease_token = _bounded_maybe_bytes(item[1], budget=budget)
            fencing_token = item[2]
        fencing_token = _compact_i64(fencing_token)
        if item_id is None or lease_token is None or fencing_token is None:
            return None
        if item_partition is None:
            budget.reserve(4)
        budget.reserve(_COMPACT_I64.size)
        body.extend(pack_u32(len(item_id)))
        body.extend(item_id)
        if item_partition is None:
            body.extend(pack_u32(_NULL_U32))
        else:
            body.extend(pack_u32(len(item_partition)))
            body.extend(item_partition)
        body.extend(pack_u32(len(lease_token)))
        body.extend(lease_token)
        body.extend(pack_i64(fencing_token))
    return bytes(body)


def _compact_flow_cancel_many_payload(payload: dict[str, Any]) -> bytes | None:
    allowed = {"partition_key", "now_ms", "independent", "items", "return"}
    if not set(payload).issubset(allowed):
        return None
    now_ms = _compact_i64(payload.get("now_ms"))
    items = payload.get("items")
    if now_ms is None or not isinstance(items, list):
        return None
    budget = _new_compact_budget(1 + struct.calcsize(">qBI"))
    if budget is None:
        return None
    return_mode = payload.get("return")
    if return_mode is None:
        request_kind = _COMPACT_FLOW_CANCEL_MANY_REQUEST
    else:
        return_mode_text = (
            return_mode.decode("utf-8", errors="replace")
            if isinstance(return_mode, bytes)
            else str(return_mode)
        )
        if return_mode_text.upper() != "OK_ON_SUCCESS":
            return None
        request_kind = _COMPACT_FLOW_CANCEL_MANY_OK_REQUEST
    partition_key = _bounded_optional_bytes(payload.get("partition_key"), budget=budget)
    if partition_key is False:
        return None
    if partition_key is None:
        budget.reserve(4)

    parts = [
        bytes([request_kind]),
        _compact_optional_binary(cast(bytes | None, partition_key)),
        struct.pack(">qBI", now_ms, _compact_bool_marker(payload.get("independent")), len(items)),
    ]
    for item in items:
        if not isinstance(item, dict):
            return None
        item_id = _bounded_maybe_bytes(item.get("id"), budget=budget)
        item_partition = _bounded_optional_bytes(item.get("partition_key"), budget=budget)
        fencing_token = item.get("fencing_token")
        fencing_token = _compact_i64(fencing_token)
        if item_id is None or item_partition is False or fencing_token is None:
            return None
        if item_partition is None:
            budget.reserve(4)
        budget.reserve(_COMPACT_I64.size)
        parts.append(_compact_binary(item_id))
        parts.append(_compact_optional_binary(cast(bytes | None, item_partition)))
        parts.append(struct.pack(">q", fencing_token))
    return b"".join(parts)


def _compact_flow_transition_many_payload(payload: dict[str, Any]) -> bytes | None:
    allowed = {
        "partition_key",
        "from_state",
        "to_state",
        "now_ms",
        "run_at_ms",
        "independent",
        "items",
        "return",
    }
    if not set(payload).issubset(allowed):
        return None
    budget = _new_compact_budget(1 + struct.calcsize(">qqBI"))
    if budget is None:
        return None
    from_state = _bounded_maybe_bytes(payload.get("from_state"), budget=budget)
    to_state = _bounded_maybe_bytes(payload.get("to_state"), budget=budget)
    now_ms = _compact_i64(payload.get("now_ms"))
    run_at_ms = _compact_i64(payload.get("run_at_ms"))
    items = payload.get("items")
    if (
        from_state is None
        or to_state is None
        or now_ms is None
        or run_at_ms is None
        or not isinstance(items, list)
    ):
        return None
    return_mode = payload.get("return")
    if return_mode is None:
        request_kind = _COMPACT_FLOW_TRANSITION_MANY_REQUEST
    else:
        return_mode_text = (
            return_mode.decode("utf-8", errors="replace")
            if isinstance(return_mode, bytes)
            else str(return_mode)
        )
        if return_mode_text.upper() != "OK_ON_SUCCESS":
            return None
        request_kind = _COMPACT_FLOW_TRANSITION_MANY_OK_REQUEST
    partition_key = _bounded_optional_bytes(payload.get("partition_key"), budget=budget)
    if partition_key is False:
        return None
    if partition_key is None:
        budget.reserve(4)

    parts = [
        bytes([request_kind]),
        _compact_binary(from_state),
        _compact_binary(to_state),
        _compact_optional_binary(cast(bytes | None, partition_key)),
        struct.pack(
            ">qqBI",
            now_ms,
            run_at_ms,
            _compact_bool_marker(payload.get("independent")),
            len(items),
        ),
    ]
    for item in items:
        if not isinstance(item, dict):
            return None
        item_id = _bounded_maybe_bytes(item.get("id"), budget=budget)
        item_partition = _bounded_optional_bytes(item.get("partition_key"), budget=budget)
        lease_token = _bounded_optional_bytes(item.get("lease_token"), budget=budget)
        fencing_token = item.get("fencing_token")
        fencing_token = _compact_i64(fencing_token)
        if (
            item_id is None
            or item_partition is False
            or lease_token is False
            or fencing_token is None
        ):
            return None
        if item_partition is None:
            budget.reserve(4)
        if lease_token is None:
            budget.reserve(4)
        budget.reserve(_COMPACT_I64.size)
        parts.append(_compact_binary(item_id))
        parts.append(_compact_optional_binary(cast(bytes | None, item_partition)))
        parts.append(struct.pack(">q", fencing_token))
        parts.append(_compact_optional_binary(cast(bytes | None, lease_token)))
    return b"".join(parts)


def _compact_flow_value_mget_payload(payload: dict[str, Any]) -> bytes | None:
    if not set(payload).issubset({"refs", "max_bytes"}):
        return None
    refs = payload.get("refs")
    if not isinstance(refs, list):
        return None
    max_bytes_value = _compact_i64(payload.get("max_bytes", _I64_MIN))
    if max_bytes_value is None:
        return None
    budget = _new_compact_budget(1 + struct.calcsize(">qI"))
    if budget is None:
        return None

    parts = [
        bytes([_COMPACT_FLOW_VALUE_MGET_REQUEST]),
        struct.pack(">qI", max_bytes_value, len(refs)),
    ]
    for ref in refs:
        encoded = _bounded_maybe_bytes(ref, budget=budget)
        if encoded is None:
            return None
        parts.append(_compact_binary(encoded))
    return b"".join(parts)


def _raw_int(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, (int, str, bytes)):
        return None
    try:
        return int(value)
    except (OverflowError, TypeError, ValueError):
        return None


def _ok_on_success_return_mode(value: Any) -> bool:
    normalized = _maybe_bytes(value)
    return normalized is not None and normalized.upper() == b"OK_ON_SUCCESS"


def _compact_flow_value_put_payload(mode: int, items: list[dict[str, Any]]) -> bytes | None:
    if not items:
        return None
    budget = _new_compact_budget(struct.calcsize(">BBI"))
    if budget is None:
        return None

    parts = [struct.pack(">BBI", _COMPACT_PIPELINE_REQUEST, 0x80 | mode, len(items))]
    if mode in {7, 15}:
        for item in items:
            now_ms = _compact_i64(item.get("now_ms"))
            if now_ms is None:
                return None
            value = _bounded_maybe_bytes(item.get("value"), budget=budget)
            if value is None:
                return None
            budget.reserve(_COMPACT_I64.size)
            parts.append(_compact_binary(value))
            parts.append(struct.pack(">q", now_ms))
        return b"".join(parts)

    if mode in {8, 14}:
        for item in items:
            now_ms = _compact_i64(item.get("now_ms"))
            if now_ms is None:
                return None
            value = _bounded_maybe_bytes(item.get("value"), budget=budget)
            owner_flow_id = _bounded_maybe_bytes(item.get("owner_flow_id"), budget=budget)
            name = _bounded_maybe_bytes(item.get("name"), budget=budget)
            partition_value = _bounded_optional_bytes(
                item.get("partition_key"),
                budget=budget,
            )
            if value is None or owner_flow_id is None or name is None or partition_value is False:
                return None
            if partition_value is None:
                budget.reserve(4)
            budget.reserve(_COMPACT_I64.size)
            parts.append(_compact_binary(value))
            parts.append(_compact_binary(owner_flow_id))
            parts.append(_compact_binary(name))
            parts.append(_compact_optional_binary(cast(bytes | None, partition_value)))
            parts.append(struct.pack(">q", now_ms))
        return b"".join(parts)

    return None


def _compact_partition_request(
    payload: dict[str, Any],
    *,
    budget: _CompactPayloadBudget | None = None,
) -> tuple[int | None, bytes]:
    if "partition_key" in payload:
        value = _bounded_maybe_bytes(payload.get("partition_key"), budget=budget)
        if value is None:
            return None, b""
        return 1, _compact_binary(value)
    if "partition_keys" in payload:
        body = _compact_partition_list(payload.get("partition_keys"), budget=budget)
        return (None, b"") if body is None else (2, body)
    return 0, b""


def _compact_partition_list(
    values: Any,
    *,
    budget: _CompactPayloadBudget | None = None,
) -> bytes | None:
    if not isinstance(values, list):
        return None
    if budget is not None:
        budget.reserve(_COMPACT_U32.size)
    parts = [struct.pack(">I", len(values))]
    for value in values:
        encoded = _bounded_maybe_bytes(value, budget=budget)
        if encoded is None:
            return None
        parts.append(_compact_binary(encoded))
    return b"".join(parts)


def _maybe_bytes(value: Any) -> bytes | None:
    return _bounded_maybe_bytes(value)


def _optional_bytes(value: Any) -> bytes | bool | None:
    if value is None:
        return None
    encoded = _maybe_bytes(value)
    return encoded if encoded is not None else False


def _compact_binary(value: bytes) -> bytes:
    return struct.pack(">I", len(value)) + value


def _compact_optional_binary(value: bytes | None) -> bytes:
    if value is None:
        return struct.pack(">I", _NULL_U32)
    return _compact_binary(value)


def _compact_bool_marker(value: Any) -> int:
    if value is None:
        return 0
    return 2 if bool(value) else 1


def _compact_terminal_independent_marker(payload: dict[str, Any]) -> int:
    if payload.get("terminal_local_only"):
        return 3 if payload.get("independent") is True else 4
    return _compact_bool_marker(payload.get("independent"))


def _compact_return_mode(value: Any) -> int | None:
    if value is None:
        return None
    if value in {"jobs_compact", "JOBS_COMPACT"}:
        return 1
    if value in {"jobs_compact_state", "JOBS_COMPACT_STATE"}:
        return 2
    if value in {
        "jobs_compact_attrs",
        "JOBS_COMPACT_ATTRS",
        "jobs_compact_attributes",
        "JOBS_COMPACT_ATTRIBUTES",
    }:
        return 3
    if value in {
        "jobs_compact_state_attrs",
        "JOBS_COMPACT_STATE_ATTRS",
        "jobs_compact_with_state_attrs",
        "JOBS_COMPACT_WITH_STATE_ATTRS",
        "jobs_compact_state_attributes",
        "JOBS_COMPACT_STATE_ATTRIBUTES",
        "jobs_compact_with_state_attributes",
        "JOBS_COMPACT_WITH_STATE_ATTRIBUTES",
    }:
        return 4
    return None


def _compact_create_many_return_mode(value: Any) -> int | None:
    if value is None:
        return 0
    normalized = _maybe_bytes(value)
    if normalized is None:
        return None
    if normalized.upper() == b"OK_ON_SUCCESS":
        return 1
    return None


__all__ = [
    "_compact_binary",
    "_compact_bool_marker",
    "_compact_create_many_return_mode",
    "_compact_flow_cancel_many_payload",
    "_compact_flow_claim_due_payload",
    "_compact_flow_claimed_many_payload",
    "_compact_flow_complete_many_payload",
    "_compact_flow_create_many_payload",
    "_compact_flow_transition_many_payload",
    "_compact_flow_value_mget_payload",
    "_compact_flow_value_put_payload",
    "_compact_i64",
    "_compact_optional_binary",
    "_compact_partition_request",
    "_compact_return_mode",
    "_compact_terminal_independent_marker",
    "_maybe_bytes",
    "_ok_on_success_return_mode",
    "_optional_bytes",
    "_raw_int",
]
