from __future__ import annotations

import struct

from ferricstore.claim_limits import limit_is_full
from ferricstore.errors import FerricStoreError, GovernanceError
from ferricstore.protocol_codec import DecodeBudget
from ferricstore.protocol_constants import (
    _COMPACT_FLOW_CLAIM_DUE_REQUEST,
    _COMPACT_FLOW_COMPLETE_AND_CLAIM,
    _COMPACT_FLOW_COMPLETE_AND_CLAIM_REQUEST,
    _COMPACT_FLOW_COMPLETE_MANY_OK_REQUEST,
    _FLAG_CUSTOM_PAYLOAD,
    _OP_FLOW_CLAIM_DUE,
    _OP_FLOW_COMPLETE_AND_CLAIM,
    _OP_FLOW_COMPLETE_MANY,
    ProtocolCommand,
)
from ferricstore.protocol_flow_codec import _compact_complete_and_claim_payload
from ferricstore.protocol_responses import (
    _supported_compact_response_codec_names,
    _try_fast_complete_and_claim,
)


def _bin(data: bytes) -> bytes:
    return struct.pack(">I", len(data)) + data


def test_supported_codecs_includes_complete_and_claim_only_when_advertised() -> None:
    assert "flow_complete_and_claim_v1" in _supported_compact_response_codec_names(
        {_OP_FLOW_COMPLETE_AND_CLAIM: "flow_complete_and_claim_v1"}
    )
    assert "flow_complete_and_claim_v1" not in _supported_compact_response_codec_names(
        {_OP_FLOW_CLAIM_DUE: "flow_claim_jobs_v1"}
    )


def test_compact_complete_and_claim_payload_concatenates_sections() -> None:
    complete_bytes = bytes([_COMPACT_FLOW_COMPLETE_MANY_OK_REQUEST, 1, 2, 3])
    claim_bytes = bytes([_COMPACT_FLOW_CLAIM_DUE_REQUEST, 4, 5])
    complete_cmd = ProtocolCommand(
        opcode=_OP_FLOW_COMPLETE_MANY,
        lane_id=1,
        payload=complete_bytes,
        flags=_FLAG_CUSTOM_PAYLOAD,
    )
    claim_cmd = ProtocolCommand(
        opcode=_OP_FLOW_CLAIM_DUE,
        lane_id=1,
        payload=claim_bytes,
        flags=_FLAG_CUSTOM_PAYLOAD,
    )
    fused = _compact_complete_and_claim_payload(complete_cmd, claim_cmd)
    assert fused == bytes([_COMPACT_FLOW_COMPLETE_AND_CLAIM_REQUEST]) + complete_bytes + claim_bytes

    # Non-compact or wrong opcodes are declined.
    non_compact = ProtocolCommand(
        opcode=_OP_FLOW_COMPLETE_MANY,
        lane_id=1,
        payload={"items": []},
        flags=0,
    )
    assert _compact_complete_and_claim_payload(non_compact, claim_cmd) is None


def test_decode_complete_and_claim_all_ok_and_jobs() -> None:
    # Tag 0x8A, complete all-ok (2), claim ok (1 job with empty attributes map).
    empty_map = b"\x06\x00\x00\x00\x00"
    body = (
        bytes([_COMPACT_FLOW_COMPLETE_AND_CLAIM, 0])
        + struct.pack(">I", 2)
        + bytes([0])
        + struct.pack(">I", 1)
        + _bin(b"job-1")
        + _bin(b"__flow_auto__:1")
        + _bin(b"w1:1:1")
        + struct.pack(">q", 7)
        + empty_map
    )
    decoded = _try_fast_complete_and_claim(body, 0, DecodeBudget(10_000))
    assert decoded is not None
    complete_val, claim_val = decoded
    assert complete_val == b"OK"
    assert claim_val == [[b"job-1", b"__flow_auto__:1", b"w1:1:1", 7, {}]]


def test_decode_complete_and_claim_partial_item_errors_and_service_errors() -> None:
    # Partial item failure on completions + valid 1 job (width 4).
    body = (
        bytes([_COMPACT_FLOW_COMPLETE_AND_CLAIM, 1])
        + struct.pack(">I", 2)
        + bytes([0])
        + bytes([1])
        + _bin(b"ERR stale lease")
        + bytes([0])
        + struct.pack(">I", 1)
        + _bin(b"job-2")
        + _bin(b"p1")
        + _bin(b"w1:2:1")
        + struct.pack(">q", 3)
    )
    decoded = _try_fast_complete_and_claim(body, 0, DecodeBudget(10_000))
    assert decoded is not None
    complete_val, claim_val = decoded
    assert complete_val == [b"OK", [b"error", b"ERR stale lease"]]
    assert claim_val == [[b"job-2", b"p1", b"w1:2:1", 3]]

    # Complete all-ok + claim service error.
    body_err = (
        bytes([_COMPACT_FLOW_COMPLETE_AND_CLAIM, 0])
        + struct.pack(">I", 1)
        + bytes([1])
        + struct.pack(">H", 4)
        + _bin(b"BUSY flow shards are overloaded")
    )
    decoded_err = _try_fast_complete_and_claim(body_err, 0, DecodeBudget(10_000))
    assert decoded_err is not None
    complete_val, claim_val = decoded_err
    assert complete_val == b"OK"
    assert isinstance(claim_val, FerricStoreError)
    assert "BUSY" in str(claim_val)

    # Wrong tag or truncated bytes return None.
    assert _try_fast_complete_and_claim(b"\x80\x00", 0, DecodeBudget(10_000)) is None
    assert _try_fast_complete_and_claim(body[:-2], 0, DecodeBudget(10_000)) is None


def test_a_claim_over_a_running_limit_is_recognised_by_its_message() -> None:
    """The fused answer has room for a status and a message, not for the refusal's fields."""
    message = b"Governance credits exhausted for flow-running:mail/queued"
    body = (
        bytes([_COMPACT_FLOW_COMPLETE_AND_CLAIM, 0])
        + struct.pack(">I", 1)
        + bytes([1])
        + struct.pack(">H", 1)
        + _bin(message)
    )
    decoded = _try_fast_complete_and_claim(body, 0, DecodeBudget(10_000))
    assert decoded is not None
    complete_val, claim_val = decoded
    assert complete_val == b"OK"
    assert isinstance(claim_val, GovernanceError)
    assert claim_val.reason == "limit_exhausted"
    assert limit_is_full(claim_val)
