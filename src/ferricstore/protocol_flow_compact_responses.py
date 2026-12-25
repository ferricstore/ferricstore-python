"""Reads the compact answers of the push and complete-and-claim requests."""

from __future__ import annotations

import struct
from collections.abc import Callable
from typing import Any

from ferricstore.errors import FerricStoreError, classify_server_error
from ferricstore.protocol_codec import (
    DecodeBudget,
    DecodedCollectionLimitError,
    DuplicateProtocolMapKeyError,
)
from ferricstore.protocol_constants import (
    _COMPACT_FLOW_COMPLETE_AND_CLAIM,
    _COMPACT_FLOW_PUSH_BATCH,
)
from ferricstore.protocol_response_primitives import (
    _read_compact_binary,
    _read_u32,
    _require_available,
)

_ClaimJobsDecoder = Callable[
    [bytes, int, int, int, DecodeBudget],
    list[list[Any]] | None,
]


def _decode_jobs_any_width(
    data: bytes,
    offset: int,
    count: int,
    budget: DecodeBudget,
    decode_width: _ClaimJobsDecoder,
) -> list[list[Any]] | None:
    budget.consume(count)
    checkpoint = budget.checkpoint()
    limit_error: DecodedCollectionLimitError | None = None
    for width in (6, 5, 4):
        budget.restore(checkpoint)
        try:
            decoded = decode_width(data, offset, count, width, budget)
        except DecodedCollectionLimitError as exc:
            if limit_error is None:
                limit_error = exc
            continue
        if decoded is not None:
            return decoded
    if limit_error is not None:
        raise limit_error
    return None


def decode_fast_complete_and_claim(
    data: bytes,
    offset: int,
    budget: DecodeBudget,
    decode_width: _ClaimJobsDecoder,
) -> tuple[Any, Any] | None:
    if offset >= len(data) or data[offset] != _COMPACT_FLOW_COMPLETE_AND_CLAIM:
        return None
    try:
        offset += 1
        _require_available(data, offset, 1)
        complete_kind = data[offset]
        offset += 1
        complete_value: Any
        if complete_kind == 0:
            count = _read_u32(data, offset)
            offset += 4
            complete_value = [] if count == 0 else b"OK"
        elif complete_kind == 1:
            count = _read_u32(data, offset)
            offset += 4
            budget.consume(count)
            outcomes: list[Any] = []
            for _ in range(count):
                _require_available(data, offset, 1)
                item_status = data[offset]
                offset += 1
                if item_status == 0:
                    outcomes.append(b"ok")
                elif item_status == 1:
                    msg, offset = _read_compact_binary(data, offset)
                    outcomes.append([b"error", msg])
                else:
                    return None
            complete_value = outcomes
        elif complete_kind == 2:
            _require_available(data, offset, 2)
            offset += 2
            msg, offset = _read_compact_binary(data, offset)
            complete_value = classify_server_error(msg.decode("utf-8", errors="replace"))
        else:
            return None

        _require_available(data, offset, 1)
        claim_kind = data[offset]
        offset += 1
        claim_value: Any
        if claim_kind == 0:
            count = _read_u32(data, offset)
            offset += 4
            decoded_jobs = _decode_jobs_any_width(data, offset, count, budget, decode_width)
            if decoded_jobs is None:
                return None
            claim_value = decoded_jobs
        elif claim_kind == 1:
            _require_available(data, offset, 2)
            offset += 2
            msg, offset = _read_compact_binary(data, offset)
            if offset != len(data):
                return None
            claim_value = classify_server_error(msg.decode("utf-8", errors="replace"))
        else:
            return None
        return (complete_value, claim_value)
    except (DecodedCollectionLimitError, DuplicateProtocolMapKeyError):
        raise
    except (IndexError, struct.error, FerricStoreError):
        return None


def decode_fast_push_batch(
    data: bytes,
    offset: int,
    budget: DecodeBudget,
    decode_width: _ClaimJobsDecoder,
) -> tuple[int, str, Any] | None:
    if offset >= len(data) or data[offset] != _COMPACT_FLOW_PUSH_BATCH:
        return None
    try:
        offset += 1
        _require_available(data, offset, 9)
        sub_id = struct.unpack_from(">Q", data, offset)[0]
        offset += 8
        kind = data[offset]
        offset += 1
        if kind == 0:
            count = _read_u32(data, offset)
            offset += 4
            decoded_jobs = _decode_jobs_any_width(data, offset, count, budget, decode_width)
            if decoded_jobs is None:
                return None
            return (sub_id, "jobs", decoded_jobs)
        if kind == 1:
            _require_available(data, offset, 2)
            offset += 2
            msg, offset = _read_compact_binary(data, offset)
            if offset != len(data):
                return None
            return (
                sub_id,
                "terminated",
                classify_server_error(msg.decode("utf-8", errors="replace")),
            )
        return None
    except (DecodedCollectionLimitError, DuplicateProtocolMapKeyError):
        raise
    except (IndexError, struct.error, FerricStoreError):
        return None


__all__ = [
    "decode_fast_complete_and_claim",
    "decode_fast_push_batch",
]
