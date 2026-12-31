"""Unit tests for ADR-066 Preferred States (ferricstore2 v0.2.18+)."""

from __future__ import annotations

import asyncio
import inspect
import struct
from typing import Any

import pytest

from ferricstore import (
    AsyncFlowClient,
    AsyncQueueFlowWorker,
    AsyncWorkflowClient,
    FerricStoreError,
    FlowClient,
    QueueFlowWorker,
    WorkflowClient,
    complete,
)
from ferricstore.claim_preference import ClaimPreference, append_claim_preference
from ferricstore.protocol_commands import build_protocol_command
from ferricstore.protocol_constants import (
    _FLAG_CUSTOM_PAYLOAD,
    _OP_COMMAND_EXEC,
    _OP_FLOW_CLAIM_DUE,
    _OP_FLOW_COMPLETE_AND_CLAIM,
    _OP_PIPELINE,
)
from ferricstore.protocol_flow_codec import (
    _COMPACT_CLAIM_PREFERS,
    _COMPACT_CLAIM_PREFERS_STATES,
    _compact_flow_claim_due_payload,
    _compact_flow_push_subscribe_payload,
)
from ferricstore.protocol_negotiation import (
    _FLOW_QUERY_CAPABILITIES,
    _FLOW_QUERY_SHAPES,
    parse_hello_capabilities,
)
from ferricstore.protocol_push import _try_complete_and_claim_payload, require_push_preference
from ferricstore.protocol_transport_commands import (
    compact_preferred_claim_request,
    validate_v0218_capabilities,
)


class _RecordingExecutor:
    def __init__(self, *, response: Any = None, error: Exception | None = None) -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.response = response if response is not None else []
        self.error = error

    def execute_command(self, *args: Any) -> Any:
        self.calls.append(args)
        if self.error is not None:
            raise self.error
        return self.response


class _AsyncRecordingExecutor:
    def __init__(self, *, response: Any = None, error: Exception | None = None) -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.response = response if response is not None else []
        self.error = error

    async def execute_command(self, *args: Any) -> Any:
        self.calls.append(args)
        if self.error is not None:
            raise self.error
        return self.response


class _FakeAdapter:
    def __init__(
        self,
        *,
        claim_preference: bool = True,
        claim_state_preference: bool = True,
        complete_and_claim: bool = True,
    ) -> None:
        self._claim_preference = claim_preference
        self._claim_state_preference = claim_state_preference
        self._worker_heartbeat = False
        self._flow_archive = False
        self.compression = "none"
        self.max_pending_request_bytes = 4 * 1024 * 1024
        self._compact_response_codecs = (
            {_OP_FLOW_COMPLETE_AND_CLAIM: "flow_complete_and_claim_v1"}
            if complete_and_claim
            else {}
        )

    def _build_protocol_command(self, *args: Any) -> Any:
        return build_protocol_command(*args)


def test_prefer_states_validation_rules() -> None:
    # Empty list means no preference and emits nothing.
    args: list[Any] = ["FLOW.CLAIM_DUE", "orders"]
    append_claim_preference(args, None, None, [])
    assert args == ["FLOW.CLAIM_DUE", "orders"]

    # Deduplicates preserving order and shares prefer_window_ms without prefer_partitions.
    args = ["FLOW.CLAIM_DUE", "orders"]
    append_claim_preference(args, None, 15_000, ["urgent", "fast", "urgent"])
    assert args == [
        "FLOW.CLAIM_DUE",
        "orders",
        "PREFER_STATES",
        2,
        "urgent",
        "fast",
        "PREFER_WINDOW_MS",
        15_000,
    ]

    # Refuses reserved states "running" and "any" (case-insensitive).
    for reserved in ("running", "RUNNING", "any", "ANY"):
        with pytest.raises(ValueError, match="reserved state"):
            append_claim_preference([], None, None, [reserved])

    # Refuses > 16 unique states and empty entries.
    with pytest.raises(ValueError, match="16"):
        append_claim_preference([], None, None, [f"s-{i}" for i in range(17)])
    with pytest.raises(ValueError):
        append_claim_preference([], None, None, [""])

    # Validates against state and states when given.
    with pytest.raises(ValueError, match="not in claimed state"):
        append_claim_preference([], None, None, ["urgent"], state="normal")
    with pytest.raises(ValueError, match="not in claimed states"):
        append_claim_preference([], None, None, ["urgent"], states=["normal", "slow"])
    # Matching state/states succeeds.
    args = []
    append_claim_preference(args, None, None, ["urgent"], states=["urgent", "normal"])
    assert args == ["PREFER_STATES", 1, "urgent"]

    # Combined footprint limit: max(1, p) * max(1, s) <= 64.
    args = []
    append_claim_preference(
        args,
        [f"p-{i}" for i in range(16)],
        None,
        [f"s-{i}" for i in range(4)],
    )
    assert "PREFER_PARTITIONS" in args and "PREFER_STATES" in args

    with pytest.raises(ValueError, match="64"):
        append_claim_preference(
            [],
            [f"p-{i}" for i in range(16)],
            None,
            [f"s-{i}" for i in range(5)],
        )
    with pytest.raises(ValueError, match="64"):
        append_claim_preference(
            [],
            [f"p-{i}" for i in range(9)],
            None,
            [f"s-{i}" for i in range(8)],
        )

    # prefer_window_ms without either prefer_partitions or prefer_states fails.
    with pytest.raises(ValueError, match="prefer_window_ms"):
        append_claim_preference([], None, 5_000, None)


def test_reclaim_does_not_accept_prefer_states() -> None:
    unsupported_kwargs: dict[str, Any] = {"prefer_states": ["urgent"]}

    sync_client = FlowClient(_RecordingExecutor())
    assert "prefer_states" not in inspect.signature(sync_client.reclaim).parameters
    with pytest.raises(TypeError):
        sync_client.reclaim("orders", worker="w1", **unsupported_kwargs)

    async_client = AsyncFlowClient(_AsyncRecordingExecutor())
    assert "prefer_states" not in inspect.signature(async_client.reclaim).parameters
    with pytest.raises(TypeError):
        async_client.reclaim("orders", worker="w1", **unsupported_kwargs)

    wf = WorkflowClient(sync_client).workflow(type="orders", initial_state="urgent")
    assert "prefer_states" not in inspect.signature(wf.reclaim).parameters
    with pytest.raises(TypeError):
        wf.reclaim(worker="w1", **unsupported_kwargs)


def _hello_map(**caps: Any) -> dict[str, Any]:
    return {
        "protocol": "ferricstore-native",
        "version": 1,
        "capabilities": {
            "limits": {"max_response_bytes": 64 * 1024 * 1024},
            "response_codecs": {"compact_response_opcodes": {}},
            "flow_query": {
                "request_contract": "ferric.flow.query.request/v1",
                "result_contract": "ferric.flow.query.result/v1",
                "explain_contract": "ferric.flow.explain/v1",
                "index_status_contract": "ferric.flow.query.indexes/v1",
                "capabilities": sorted(_FLOW_QUERY_CAPABILITIES),
                "language_versions": ["FQL1"],
                "shapes": sorted(_FLOW_QUERY_SHAPES),
            },
            "schemas": {
                "FLOW.POLICY.SET": {"fields": ["expected_generation", "replace"]},
                "FLOW.QUERY": {
                    "fields": ["version", "query", "params", "deadline_ms"],
                    "required": ["version", "query"],
                },
            },
            **caps,
        },
    }


def _read_compact_bin(buf: bytes, offset: int) -> tuple[bytes, int]:
    length = struct.unpack_from(">I", buf, offset)[0]
    offset += 4
    return buf[offset : offset + length], offset + length


def test_compact_claim_due_binary_encoding_states_only_and_combined() -> None:
    # Compact 0x91 supports state=None (all states) + prefer_states (and/or prefer_partitions).
    payload_states_only = {
        "type": "orders",
        "worker": "w1",
        "lease_ms": 30_000,
        "limit": 1,
        "prefer_states": ["urgent"],
        "return": "JOBS_COMPACT",
    }
    raw = _compact_flow_claim_due_payload(
        payload_states_only,
        preference=True,
        state_preference=True,
    )
    assert raw is not None
    assert raw[0] == 0x91
    offset = 1
    flow_type, offset = _read_compact_bin(raw, offset)
    assert flow_type == b"orders"
    # Optional state: 0xFFFFFFFF (-1 as i32) means None
    assert struct.unpack_from(">i", raw, offset)[0] == -1
    offset += 4
    worker, offset = _read_compact_bin(raw, offset)
    assert worker == b"w1"
    lease_ms, limit, _block_ms, _reclaim, _ratio, _prio, ret_mode, part_mode = struct.unpack_from(
        ">qqqBqqBB", raw, offset
    )
    offset += struct.calcsize(">qqqBqqBB")
    assert lease_ms == 30_000 and limit == 1 and ret_mode == 1
    # No partition filter (mode 0) | PREFERS_STATES (0x40)
    assert part_mode == _COMPACT_CLAIM_PREFERS_STATES
    # Default window encoded as -1 (server applies 60,000 ms default)
    window_ms = struct.unpack_from(">q", raw, offset)[0]
    offset += 8
    assert window_ms == -1
    pref_state_count = struct.unpack_from(">I", raw, offset)[0]
    offset += 4
    assert pref_state_count == 1
    state_name, offset = _read_compact_bin(raw, offset)
    assert state_name == b"urgent"
    assert offset == len(raw)

    # Combined prefer_partitions + prefer_states: 0xC0, window ONCE, partitions THEN states.
    payload_both = {
        "type": "orders",
        "worker": "w1",
        "lease_ms": 30_000,
        "limit": 1,
        "partition_key": "ANY",
        "prefer_partitions": ["p-a", "p-b"],
        "prefer_states": ["urgent"],
        "prefer_window_ms": 12_345,
        "return": "JOBS_COMPACT",
    }
    raw_both = _compact_flow_claim_due_payload(
        payload_both,
        preference=True,
        state_preference=True,
    )
    assert raw_both is not None
    off = 1
    _, off = _read_compact_bin(raw_both, off)
    off += 4  # optional state = None
    _, off = _read_compact_bin(raw_both, off)
    *_, part_mode = struct.unpack_from(">qqqBqqBB", raw_both, off)
    off += struct.calcsize(">qqqBqqBB")
    # partition_key="ANY" -> Partitions::One(b"ANY") (mode 1) | 0x80 | 0x40 = 0xC1
    assert part_mode == (1 | _COMPACT_CLAIM_PREFERS | _COMPACT_CLAIM_PREFERS_STATES)
    one_part, off = _read_compact_bin(raw_both, off)
    assert one_part == b"ANY"
    # i64 window sent ONCE
    assert struct.unpack_from(">q", raw_both, off)[0] == 12_345
    off += 8
    # preferred partitions FIRST
    pp_count = struct.unpack_from(">I", raw_both, off)[0]
    off += 4
    assert pp_count == 2
    got_parts = []
    for _ in range(pp_count):
        item, off = _read_compact_bin(raw_both, off)
        got_parts.append(item)
    assert got_parts == [b"p-a", b"p-b"]
    # preferred states SECOND
    ps_count = struct.unpack_from(">I", raw_both, off)[0]
    off += 4
    assert ps_count == 1
    ps_item, off = _read_compact_bin(raw_both, off)
    assert ps_item == b"urgent"
    assert off == len(raw_both)


def test_compact_complete_and_claim_and_push_subscribe_encode_prefer_states() -> None:
    adapter = _FakeAdapter(claim_preference=True, claim_state_preference=True)
    fused = _try_complete_and_claim_payload(
        adapter,
        [
            ("FLOW.COMPLETE_MANY", "p-a", "NOW", 1_000, "ITEMS", "f1", b"tok1", 1),
            (
                "FLOW.CLAIM_DUE",
                "orders",
                "WORKER",
                "w1",
                "LEASE_MS",
                30_000,
                "LIMIT",
                1,
                "PARTITION",
                "ANY",
                "PREFER_PARTITIONS",
                1,
                "p-a",
                "PREFER_STATES",
                1,
                "urgent",
                "PREFER_WINDOW_MS",
                9_000,
                "RETURN",
                "JOBS_COMPACT",
            ),
        ],
        None,
    )
    assert fused is not None
    assert b"urgent" in fused and b"p-a" in fused

    push_payload = _compact_flow_push_subscribe_payload(
        1,
        4,
        2,
        {
            "type": "orders",
            "worker": "w1",
            "lease_ms": 30_000,
            "limit": 2,
            "prefer_states": ["urgent"],
            "prefer_window_ms": 5_000,
            "return": "JOBS_COMPACT",
        },
    )
    assert push_payload is not None
    assert b"urgent" in push_payload


def test_handshake_capability_and_older_server_refusal() -> None:
    caps_new = parse_hello_capabilities(_hello_map(claim_state_preference=True))
    assert caps_new.claim_state_preference is True
    caps_old = parse_hello_capabilities(_hello_map(claim_preference=True))
    assert caps_old.claim_state_preference is False

    old_adapter = _FakeAdapter(claim_preference=True, claim_state_preference=False)
    # Typed FLOW.CLAIM_DUE with prefer_states fails fast (never silently dropped!).
    with pytest.raises(FerricStoreError, match=r"needs ferricstore2 0\.2\.18 or newer") as exc_info:
        compact_preferred_claim_request(
            old_adapter,
            _OP_FLOW_CLAIM_DUE,
            {"type": "orders", "worker": "w1", "prefer_states": ["urgent"]},
            0,
        )
    assert exc_info.value.retryable is False

    # COMMAND_EXEC text form with PREFER_STATES fails fast.
    with pytest.raises(FerricStoreError, match=r"needs ferricstore2 0\.2\.18 or newer"):
        validate_v0218_capabilities(
            old_adapter,
            _OP_COMMAND_EXEC,
            {"command": "FLOW.CLAIM_DUE", "args": ["orders", "PREFER_STATES", "1", "urgent"]},
        )

    # Nested PIPELINE fails fast.
    with pytest.raises(FerricStoreError, match=r"needs ferricstore2 0\.2\.18 or newer"):
        validate_v0218_capabilities(
            old_adapter,
            _OP_PIPELINE,
            {
                "commands": [
                    {
                        "opcode": _OP_FLOW_CLAIM_DUE,
                        "body": {"type": "orders", "worker": "w1", "prefer_states": ["urgent"]},
                    }
                ]
            },
        )

    # Complete-and-claim fails fast on older server.
    with pytest.raises(FerricStoreError, match=r"needs ferricstore2 0\.2\.18 or newer"):
        _try_complete_and_claim_payload(
            old_adapter,
            [
                ("FLOW.COMPLETE_MANY", "p-a", "ITEMS", "f1", "tok1", 1),
                (
                    "FLOW.CLAIM_DUE",
                    "orders",
                    "STATES",
                    "urgent,normal",
                    "WORKER",
                    "w1",
                    "PREFER_STATES",
                    1,
                    "urgent",
                    "RETURN",
                    "jobs_compact",
                ),
            ],
            None,
        )

    # Push subscribe fails fast on older server.
    with pytest.raises(FerricStoreError, match=r"needs ferricstore2 0\.2\.18 or newer"):
        require_push_preference(old_adapter, {"prefer_states": ["urgent"]})

    # New adapter upgrades compact-eligible FLOW.CLAIM_DUE with prefer_states to compact 0x91.
    new_adapter = _FakeAdapter(claim_preference=True, claim_state_preference=True)
    upgraded_body, upgraded_flags = compact_preferred_claim_request(
        new_adapter,
        _OP_FLOW_CLAIM_DUE,
        {
            "type": "orders",
            "worker": "w1",
            "lease_ms": 30_000,
            "limit": 1,
            "prefer_states": ["urgent"],
            "return": "JOBS_COMPACT",
        },
        0,
    )
    assert isinstance(upgraded_body, bytes)
    assert upgraded_flags & _FLAG_CUSTOM_PAYLOAD


def test_http_older_server_refusal_translation_sync_and_async() -> None:
    err = FerricStoreError("ERR unknown option PREFER_STATES")
    sync_client = FlowClient(_RecordingExecutor(error=err))
    with pytest.raises(FerricStoreError, match=r"needs ferricstore2 0\.2\.18 or newer") as exc_info:
        sync_client.claim_due(
            "orders",
            states=["urgent", "normal"],
            worker="w1",
            prefer_states=["urgent"],
        )
    assert exc_info.value.retryable is False

    async def _run_async() -> None:
        async_client = AsyncFlowClient(_AsyncRecordingExecutor(error=err))
        with pytest.raises(
            FerricStoreError, match=r"needs ferricstore2 0\.2\.18 or newer"
        ) as aexc_info:
            await async_client.claim_flows(
                "orders",
                states=["urgent", "normal"],
                worker="w1",
                prefer_states=["urgent"],
            )
        assert aexc_info.value.retryable is False

    asyncio.run(_run_async())


def test_high_level_workers_send_prefer_states_including_multi_state_workflows() -> None:
    # Sync QueueFlowWorker with dynamic prefer_states
    sync_exec = _RecordingExecutor(response=[])
    sync_client = FlowClient(sync_exec)
    q_worker = QueueFlowWorker(
        sync_client,
        type="orders",
        states=["urgent", "normal"],
        prefer_states=lambda: ["urgent"],
        prefer_window_ms=10_000,
    )
    q_worker.run_once(lambda _job: None)
    assert any("PREFER_STATES" in call and "urgent" in call for call in sync_exec.calls)
    q_worker.close()

    # Sync WorkflowWorker with prefer_states automatically enables multi-state claiming
    # even WITHOUT block_ms and WITH claim_payload=True!
    wf_exec = _RecordingExecutor(response=[])
    wf_client = FlowClient(wf_exec)
    orders = WorkflowClient(wf_client).workflow(type="orders", initial_state="urgent")

    @orders.state("urgent", claim_payload=True)
    def handle_urgent(_ctx: Any) -> Any:
        return complete(result="u")

    @orders.state("normal", claim_payload=True)
    def handle_normal(_ctx: Any) -> Any:
        return complete(result="n")

    wf_worker = orders.worker(prefer_states=["urgent"], prefer_window_ms=15_000)
    assert wf_worker._should_claim_any_state() is True
    wf_worker.run_once()
    assert len(wf_exec.calls) == 1
    cmd = wf_exec.calls[0]
    assert cmd.count("STATE") == 2 and "urgent" in cmd and "normal" in cmd
    assert "PREFER_STATES" in cmd
    assert "PREFER_WINDOW_MS" in cmd
    wf_worker.close()

    # Incompatible workflow state claim settings raise ValueError with prefer_states.
    bad = WorkflowClient(wf_client).workflow(type="bad", initial_state="a")

    @bad.state("a", claim_payload=True)
    def bad_a(_ctx: Any) -> Any:
        return complete()

    @bad.state("b", claim_payload=False)
    def bad_b(_ctx: Any) -> Any:
        return complete()

    with pytest.raises(ValueError, match="compatible claim settings"):
        bad.worker(prefer_states=["a"])

    # Async QueueFlowWorker and AsyncWorkflow with prefer_states
    async def _run_async_workers() -> None:
        async_exec = _AsyncRecordingExecutor(response=[])
        async_client = AsyncFlowClient(async_exec)
        aq_worker = AsyncQueueFlowWorker(
            async_client,
            type="orders",
            states=["urgent", "normal"],
            prefer_states=["urgent"],
            prefer_window_ms=10_000,
        )
        await aq_worker.run_once(lambda _job: None)
        assert any("PREFER_STATES" in call and "urgent" in call for call in async_exec.calls)
        await aq_worker.close()

        awf_exec = _AsyncRecordingExecutor(response=[])
        awf_client = AsyncFlowClient(awf_exec)
        aorders = AsyncWorkflowClient(awf_client).workflow(
            type="orders",
            states=["urgent", "normal"],
            initial_state="urgent",
            claim_payload=True,
            prefer_states=["urgent"],
        )

        @aorders.state("urgent")
        async def ahandle_urgent(_ctx: Any) -> Any:
            return complete(result="u")

        @aorders.state("normal")
        async def ahandle_normal(_ctx: Any) -> Any:
            return complete(result="n")

        assert aorders._should_claim_any_state() is True
        await aorders.run_once()
        assert len(awf_exec.calls) == 1
        assert awf_exec.calls[0].count("STATE") == 2
        assert "PREFER_STATES" in awf_exec.calls[0]
        await aorders.close()

    asyncio.run(_run_async_workers())

    # ClaimPreference dynamic cap helper works cleanly with prefer_states.
    pref = ClaimPreference.build(
        lambda: [f"p-{i}" for i in range(20)],
        30_000,
        ["s1", "s2", "s3", "s4", "s5"],
        cap_partitions=True,
    )
    opts = pref.claim_options()
    assert len(opts["prefer_partitions"]) == 12  # min(16, 64 // 5) == 12
    assert len(opts["prefer_states"]) == 5
