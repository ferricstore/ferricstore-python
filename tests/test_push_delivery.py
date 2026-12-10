from __future__ import annotations

import asyncio
import queue
import struct
from typing import Any

import pytest

from ferricstore.errors import FerricStoreError
from ferricstore.protocol_codec import DecodeBudget
from ferricstore.protocol_constants import (
    _COMPACT_FLOW_CLAIM_DUE_REQUEST,
    _COMPACT_FLOW_PUSH_BATCH,
    _COMPACT_FLOW_PUSH_CREDIT_REQUEST,
    _COMPACT_FLOW_PUSH_SUBSCRIBE_REQUEST,
    _COMPACT_FLOW_PUSH_UNSUBSCRIBE_REQUEST,
    _FLAG_CUSTOM_PAYLOAD,
    _OP_FLOW_PUSH_BATCH,
    _OP_FLOW_PUSH_CREDIT,
    _OP_FLOW_PUSH_UNSUBSCRIBE,
)
from ferricstore.protocol_flow_codec import (
    _compact_flow_push_credit_payload,
    _compact_flow_push_subscribe_payload,
    _compact_flow_push_unsubscribe_payload,
)
from ferricstore.protocol_push import (
    SyncFlowPushSubscription,
    adapter_supports_flow_push,
)
from ferricstore.protocol_push_async import AsyncFlowPushSubscription
from ferricstore.protocol_responses import (
    _supported_compact_response_codec_names,
    _try_fast_push_batch,
)


def _bin(data: bytes) -> bytes:
    return struct.pack(">I", len(data)) + data


def test_push_codec_advertised_and_request_encoding() -> None:
    supported = _supported_compact_response_codec_names({_OP_FLOW_PUSH_BATCH: "flow_push_batch_v1"})
    assert supported == ["flow_push_batch_v1"]

    sub_payload = _compact_flow_push_subscribe_payload(
        subscription_id=42,
        initial_credits=128,
        max_batch=32,
        claim_payload={
            "type": "jobs",
            "state": "queued",
            "worker": "w1",
            "lease_ms": 30_000,
            "return": "JOBS_COMPACT",
        },
    )
    assert sub_payload is not None
    tag, sub_id, credits, max_batch = struct.unpack_from(">BQII", sub_payload, 0)
    assert (tag, sub_id, credits, max_batch) == (
        _COMPACT_FLOW_PUSH_SUBSCRIBE_REQUEST,
        42,
        128,
        32,
    )
    assert sub_payload[17] == _COMPACT_FLOW_CLAIM_DUE_REQUEST

    credit_payload = _compact_flow_push_credit_payload(42, 16)
    assert credit_payload == struct.pack(">BQI", _COMPACT_FLOW_PUSH_CREDIT_REQUEST, 42, 16)

    unsub_payload = _compact_flow_push_unsubscribe_payload(42)
    assert unsub_payload == struct.pack(">BQ", _COMPACT_FLOW_PUSH_UNSUBSCRIBE_REQUEST, 42)


def test_try_fast_push_batch_decodes_jobs_and_termination() -> None:
    jobs_body = b"".join(
        [
            struct.pack(">BQBI", _COMPACT_FLOW_PUSH_BATCH, 99, 0, 2),
            _bin(b"f1") + _bin(b"p1") + _bin(b"tok1") + struct.pack(">q", 1),
            _bin(b"f2") + _bin(b"p2") + _bin(b"tok2") + struct.pack(">q", 2),
        ]
    )
    decoded = _try_fast_push_batch(jobs_body, 0, DecodeBudget(10_000))
    assert decoded == (
        99,
        "jobs",
        [
            [b"f1", b"p1", b"tok1", 1],
            [b"f2", b"p2", b"tok2", 2],
        ],
    )

    term_body = struct.pack(">BQBH", _COMPACT_FLOW_PUSH_BATCH, 99, 1, 5) + _bin(
        b"REROUTE not leader"
    )
    decoded_term = _try_fast_push_batch(term_body, 0, DecodeBudget(10_000))
    assert decoded_term is not None
    sub_id, kind, exc = decoded_term
    assert (sub_id, kind) == (99, "terminated")
    assert isinstance(exc, FerricStoreError)


def test_sync_push_subscription_recv_credit_and_close() -> None:
    class _FakeSyncAdapter:
        def __init__(self) -> None:
            self._compact_response_codecs = {_OP_FLOW_PUSH_BATCH: "flow_push_batch_v1"}
            self.no_reply_calls: list[tuple[int, int, bytes, int]] = []
            self.requests: list[tuple[int, int, bytes, int]] = []
            self.unregistered: list[int] = []

        def _send_no_reply(self, opcode: int, lane_id: int, payload: bytes, flags: int) -> None:
            self.no_reply_calls.append((opcode, lane_id, payload, flags))

        def _request(self, opcode: int, lane_id: int, payload: bytes, flags: int) -> str:
            self.requests.append((opcode, lane_id, payload, flags))
            return "OK"

        def _response_value(self, response: Any) -> Any:
            return response

        def _unregister_push_subscription(self, subscription_id: int) -> None:
            self.unregistered.append(subscription_id)

    adapter = _FakeSyncAdapter()
    assert adapter_supports_flow_push(adapter)
    inbox: queue.Queue[tuple[str, Any]] = queue.Queue()
    inbox.put(("jobs", [[b"f1", b"p1", b"t1", 1]]))

    with SyncFlowPushSubscription(adapter, 7, 1, inbox) as sub:
        assert sub.recv(timeout=0.1) == [[b"f1", b"p1", b"t1", 1]]
        assert sub.recv(timeout=0.01) is None
        sub.grant_credits(8, no_reply=True)
        sub.grant_credits(4, no_reply=False)

    assert adapter.no_reply_calls == [
        (_OP_FLOW_PUSH_CREDIT, 1, _compact_flow_push_credit_payload(7, 8), _FLAG_CUSTOM_PAYLOAD)
    ]
    assert adapter.requests == [
        (_OP_FLOW_PUSH_CREDIT, 1, _compact_flow_push_credit_payload(7, 4), _FLAG_CUSTOM_PAYLOAD),
        (
            _OP_FLOW_PUSH_UNSUBSCRIBE,
            1,
            _compact_flow_push_unsubscribe_payload(7),
            _FLAG_CUSTOM_PAYLOAD,
        ),
    ]
    assert adapter.unregistered == [7]

    # Termination raises stored server error.
    term_inbox: queue.Queue[tuple[str, Any]] = queue.Queue()
    term_inbox.put(("terminated", FerricStoreError("REROUTE not leader")))
    term_sub = SyncFlowPushSubscription(adapter, 8, 1, term_inbox)
    with pytest.raises(FerricStoreError, match="REROUTE"):
        term_sub.recv(timeout=0.1)
    assert term_sub.closed


def test_async_push_subscription_recv_credit_and_close() -> None:
    async def run() -> None:
        class _FakeAsyncAdapter:
            def __init__(self) -> None:
                self.no_reply_calls: list[tuple[int, int, bytes, int]] = []
                self.requests: list[tuple[int, int, bytes, int]] = []
                self.unregistered: list[int] = []

            async def _send_no_reply(
                self, opcode: int, lane_id: int, payload: bytes, flags: int
            ) -> None:
                self.no_reply_calls.append((opcode, lane_id, payload, flags))

            async def _request(self, opcode: int, lane_id: int, payload: bytes, flags: int) -> str:
                self.requests.append((opcode, lane_id, payload, flags))
                return "OK"

            def _response_value(self, response: Any) -> Any:
                return response

            def _unregister_push_subscription(self, subscription_id: int) -> None:
                self.unregistered.append(subscription_id)

        adapter = _FakeAsyncAdapter()
        inbox: asyncio.Queue[tuple[str, Any]] = asyncio.Queue()
        inbox.put_nowait(("jobs", [[b"f9", b"p9", b"t9", 3]]))
        async with AsyncFlowPushSubscription(adapter, 11, 1, inbox) as sub:
            assert await sub.recv(timeout=0.1) == [[b"f9", b"p9", b"t9", 3]]
            assert await sub.recv(timeout=0.01) is None
            await sub.grant_credits(16, no_reply=True)

        assert adapter.no_reply_calls == [
            (
                _OP_FLOW_PUSH_CREDIT,
                1,
                _compact_flow_push_credit_payload(11, 16),
                _FLAG_CUSTOM_PAYLOAD,
            )
        ]
        assert adapter.requests == [
            (
                _OP_FLOW_PUSH_UNSUBSCRIBE,
                1,
                _compact_flow_push_unsubscribe_payload(11),
                _FLAG_CUSTOM_PAYLOAD,
            )
        ]
        assert adapter.unregistered == [11]

    asyncio.run(run())
