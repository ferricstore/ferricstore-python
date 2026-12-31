"""Unit tests for ADR-067 Worker Heartbeat & opt-in worker pool (ferricstore2 v0.2.18+)."""

from __future__ import annotations

import asyncio
import threading
import time
from typing import Any

import pytest

from ferricstore import (
    AsyncFlowClient,
    AsyncQueueFlow,
    AsyncQueueFlowWorker,
    AsyncWorkflowClient,
    FerricStoreError,
    FlowClient,
    PoolWorkerInfo,
    QueueFlowWorker,
    WorkerHeartbeatResult,
    WorkerPoolConfig,
    WorkerPoolList,
    WorkflowClient,
    complete,
)
from ferricstore.command_waits import current_command_timeout_override
from ferricstore.flow_routing import flow_command_route_keys
from ferricstore.protocol_commands import build_protocol_command
from ferricstore.protocol_constants import (
    _OP_COMMAND_EXEC,
    _OP_FLOW_PUSH_SUBSCRIBE,
    _OP_FLOW_PUSH_UNSUBSCRIBE,
    _OP_FLOW_WORKER_HEARTBEAT,
    _OP_FLOW_WORKER_LEAVE,
    _OP_FLOW_WORKERS,
    _OP_PIPELINE,
)
from ferricstore.protocol_negotiation import (
    _FLOW_QUERY_CAPABILITIES,
    _FLOW_QUERY_SHAPES,
    parse_hello_capabilities,
)
from ferricstore.protocol_push import sync_dispatch_push_batch, sync_open_push_subscription
from ferricstore.protocol_push_async import async_dispatch_push_batch, async_open_push_subscription
from ferricstore.protocol_transport_commands import validate_v0218_capabilities
from ferricstore.worker_pool_runtime import _PoolAssignmentState


class _MockWorkerExecutor:
    def __init__(self, handler: Any) -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.timeouts: list[float | None] = []
        self._handler = handler

    def execute_command(self, *args: Any) -> Any:
        self.calls.append(args)
        self.timeouts.append(current_command_timeout_override())
        return self._handler(args)


class _AsyncMockWorkerExecutor:
    def __init__(self, handler: Any) -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.timeouts: list[float | None] = []
        self._handler = handler

    async def execute_command(self, *args: Any) -> Any:
        self.calls.append(args)
        self.timeouts.append(current_command_timeout_override())
        result = self._handler(args)
        if asyncio.iscoroutine(result):
            return await result
        return result


def test_worker_heartbeat_validation_and_wire_encoding() -> None:
    # Reject empty / oversized pool & worker names.
    with pytest.raises(ValueError):
        WorkerPoolConfig("", ["a"])
    with pytest.raises(ValueError):
        WorkerPoolConfig("x" * 257, ["a"])
    with pytest.raises(ValueError):
        WorkerPoolConfig("render", ["a"], worker="w" * 257)
    with pytest.raises(ValueError):
        WorkerPoolConfig("render", [])
    with pytest.raises(ValueError):
        WorkerPoolConfig("render", [f"p-{i}" for i in range(1025)])
    with pytest.raises(ValueError):
        WorkerPoolConfig("render", ["x" * 257])
    with pytest.raises(ValueError):
        WorkerPoolConfig("render", ["a"], ttl_ms=999)
    with pytest.raises(ValueError):
        WorkerPoolConfig("render", ["a"], ttl_ms=600_001)

    # Deduplicates partition_keys preserving order.
    cfg = WorkerPoolConfig("render", ["b", "a", "b"], ttl_ms=1_000)
    assert cfg.partition_keys == ("b", "a")
    assert cfg.ttl_ms == 1_000

    # Native opcodes, typed payloads, and leader routing.
    hb_cmd = build_protocol_command(
        "FLOW.WORKER_HEARTBEAT", "render", "gpu-1", "TTL", 15_000, "PARTITIONS", 2, "a", "b"
    )
    assert hb_cmd.opcode == _OP_FLOW_WORKER_HEARTBEAT
    assert hb_cmd.payload == {
        "pool": "render",
        "worker": "gpu-1",
        "ttl_ms": 15_000,
        "partition_keys": ["a", "b"],
    }
    leave_cmd = build_protocol_command("FLOW.WORKER_LEAVE", "render", "gpu-1")
    assert leave_cmd.opcode == _OP_FLOW_WORKER_LEAVE
    assert leave_cmd.payload == {"pool": "render", "worker": "gpu-1"}

    list_cmd = build_protocol_command("FLOW.WORKERS", "render", "LIMIT", 25)
    assert list_cmd.opcode == _OP_FLOW_WORKERS
    assert list_cmd.payload == {"pool": "render", "limit": 25}

    # All 3 route to the global leader key.
    assert flow_command_route_keys(
        "FLOW.WORKER_HEARTBEAT", ("render", "gpu-1", "PARTITIONS", 1, "a")
    )
    assert flow_command_route_keys("FLOW.WORKER_LEAVE", ("render", "gpu-1"))
    assert flow_command_route_keys("FLOW.WORKERS", ("render",))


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


def test_worker_heartbeat_capability_gating_and_http_translation() -> None:
    assert parse_hello_capabilities(_hello_map(worker_heartbeat=True)).worker_heartbeat is True
    assert parse_hello_capabilities(_hello_map()).worker_heartbeat is False

    class _OldAdapter:
        _worker_heartbeat = False
        _flow_archive = False
        _claim_state_preference = False

    old = _OldAdapter()
    for op in (_OP_FLOW_WORKER_HEARTBEAT, _OP_FLOW_WORKER_LEAVE, _OP_FLOW_WORKERS):
        with pytest.raises(FerricStoreError, match=r"needs ferricstore2 0\.2\.18 or newer") as exc:
            validate_v0218_capabilities(old, op, {})
        assert exc.value.retryable is False

    with pytest.raises(FerricStoreError, match=r"needs ferricstore2 0\.2\.18 or newer"):
        validate_v0218_capabilities(
            old, _OP_COMMAND_EXEC, {"command": "FLOW.WORKERS", "args": ["render"]}
        )
    with pytest.raises(FerricStoreError, match=r"needs ferricstore2 0\.2\.18 or newer"):
        validate_v0218_capabilities(
            old,
            _OP_PIPELINE,
            {"commands": [{"opcode": _OP_FLOW_WORKER_LEAVE, "body": {}}]},
        )

    # HTTP unknown command translates cleanly.
    def _unknown(_args: tuple[Any, ...]) -> Any:
        raise FerricStoreError("ERR unknown command FLOW.WORKER_HEARTBEAT")

    client = FlowClient(_MockWorkerExecutor(_unknown))
    with pytest.raises(FerricStoreError, match=r"needs ferricstore2 0\.2\.18 or newer") as exc:
        client.worker_heartbeat("render", "w1", ["a"])
    assert exc.value.retryable is False

    # list_workers validates limit 1..1000.
    with pytest.raises(ValueError):
        client.list_workers("render", limit=0)
    with pytest.raises(ValueError):
        client.list_workers("render", limit=1001)


def test_sync_and_async_client_worker_heartbeat_methods() -> None:
    def _dispatch(args: tuple[Any, ...]) -> Any:
        cmd = args[0]
        if cmd == "FLOW.WORKER_HEARTBEAT":
            return {
                b"assigned_partitions": [b"p1", b"p2"],
                b"epoch": 3,
                b"settling": False,
                b"workers": 2,
            }
        if cmd == "FLOW.WORKER_LEAVE":
            return b"OK"
        if cmd == "FLOW.WORKERS":
            return {
                b"count": 2,
                b"epoch": 3,
                b"settling": True,
                b"workers": [
                    {b"worker": b"gpu-1", b"expires_in_ms": 20_000, b"assigned": 2},
                    {b"worker": b"gpu-2", b"expires_in_ms": 18_000, b"assigned": 2},
                ],
            }
        return []

    sync_exec = _MockWorkerExecutor(_dispatch)
    client = FlowClient(sync_exec)
    hb = client.worker_heartbeat("render", "gpu-1", ["p1", "p2", "p3"], ttl_ms=30_000)
    assert hb == WorkerHeartbeatResult(("p1", "p2"), epoch=3, settling=False, workers=2)
    assert client.worker_leave("render", "gpu-1") is None
    listed = client.list_workers("render", limit=10)
    assert listed == WorkerPoolList(
        count=2,
        epoch=3,
        settling=True,
        workers=(
            PoolWorkerInfo("gpu-1", 20_000, 2),
            PoolWorkerInfo("gpu-2", 18_000, 2),
        ),
    )

    async def _run_async() -> None:
        async_exec = _AsyncMockWorkerExecutor(_dispatch)
        aclient = AsyncFlowClient(async_exec)
        ahb = await aclient.worker_heartbeat("render", "gpu-1", ["p1", "p2"], ttl_ms=30_000)
        assert ahb.assigned_partitions == ("p1", "p2")
        assert await aclient.worker_leave("render", "gpu-1") is None
        alisted = await aclient.list_workers("render", limit=10)
        assert alisted.count == 2 and alisted.settling is True

    asyncio.run(_run_async())


def test_settling_semantics_and_unchanged_epoch() -> None:
    state = _PoolAssignmentState()
    # First heartbeat while settling=True: worker had none yet -> adopt!
    assert state.apply(WorkerHeartbeatResult(("a", "b"), epoch=1, settling=True, workers=1))
    assert state.assigned_partitions == ("a", "b")

    # Subsequent heartbeat while settling=True: keep previously held partitions!
    assert not state.apply(WorkerHeartbeatResult(("c",), epoch=2, settling=True, workers=2))
    assert state.assigned_partitions == ("a", "b")

    # settling=False: adopt answer EVEN IF epoch is unchanged!
    assert state.apply(WorkerHeartbeatResult(("a",), epoch=1, settling=False, workers=2))
    assert state.assigned_partitions == ("a",)
    assert not state.apply(WorkerHeartbeatResult(("a",), epoch=1, settling=False, workers=2))


def test_worker_pool_is_off_by_default_and_refuses_prefer_partitions() -> None:
    sync_exec = _MockWorkerExecutor(lambda _args: [])
    client = FlowClient(sync_exec)
    w = QueueFlowWorker(client, type="render", partition_key="ANY")
    w.run_once(lambda _job: None)
    w.close()
    assert not any(
        call[0] in {"FLOW.WORKER_HEARTBEAT", "FLOW.WORKER_LEAVE"} for call in sync_exec.calls
    )

    pool = WorkerPoolConfig("render", ["a", "b"])
    with pytest.raises(ValueError, match="mutually exclusive"):
        QueueFlowWorker(client, type="render", prefer_partitions=["a"], worker_pool=pool)

    wf = WorkflowClient(client).workflow(type="render", initial_state="queued")

    @wf.state("queued")
    def _h(_ctx: Any) -> Any:
        return complete()

    with pytest.raises(ValueError, match="mutually exclusive"):
        wf.worker(prefer_partitions=["a"], worker_pool=pool)

    aclient = AsyncFlowClient(_AsyncMockWorkerExecutor(lambda _args: []))
    with pytest.raises(ValueError, match="mutually exclusive"):
        AsyncQueueFlowWorker(aclient, type="render", prefer_partitions=["a"], worker_pool=pool)
    with pytest.raises(ValueError, match="mutually exclusive"):
        AsyncQueueFlow(aclient, type="render", prefer_partitions=["a"], worker_pool=pool)
    with pytest.raises(ValueError, match="mutually exclusive"):
        AsyncWorkflowClient(aclient).workflow(
            type="render", states=["queued"], prefer_partitions=["a"], worker_pool=pool
        )


def test_sync_worker_pool_lifecycle_fail_fast_cadence_caps_and_clean_stop() -> None:
    # 1. Fail-fast on older server: never claims!
    older_exec = _MockWorkerExecutor(
        lambda args: (_ for _ in ()).throw(
            FerricStoreError("this server does not support worker heartbeats; needs 0.2.18")
        )
    )
    older_worker = QueueFlowWorker(
        FlowClient(older_exec),
        type="render",
        partition_key="ANY",
        worker_pool=WorkerPoolConfig("render", ["p1", "p2"]),
    )
    with pytest.raises(FerricStoreError, match=r"0\.2\.18"):
        older_worker.run(lambda _job: None)
    assert [c[0] for c in older_exec.calls] == ["FLOW.WORKER_HEARTBEAT"]
    older_worker.close()

    # 2. Full lifecycle: periodic failure never stops claiming,
    # cap min(16, 64 // len(prefer_states)), finish held Flow BEFORE leave,
    # leave error swallowed, short leave timeout set!
    events: list[str] = []
    hb_count = 0
    claimed_once = False
    handler_started = threading.Event()
    allow_handler_finish = threading.Event()
    assigned_20 = [f"p-{i}".encode() for i in range(20)]

    def _dispatch(args: tuple[Any, ...]) -> Any:
        nonlocal hb_count, claimed_once
        cmd = args[0]
        if cmd == "FLOW.WORKER_HEARTBEAT":
            hb_count += 1
            if hb_count == 2:
                raise FerricStoreError("temporary leader failover")
            return {
                b"assigned_partitions": assigned_20,
                b"epoch": hb_count,
                b"settling": False,
                b"workers": 1,
            }
        if cmd == "FLOW.CLAIM_DUE":
            # Verify footprint cap: 5 prefer_states -> min(16, 64 // 5) == 12 preferred partitions!
            idx_pp = args.index("PREFER_PARTITIONS")
            assert args[idx_pp + 1] == 12
            idx_ps = args.index("PREFER_STATES")
            assert args[idx_ps + 1] == 5
            if not claimed_once:
                claimed_once = True
                return [[b"job-1", b"p-0", b"tok-1", 1]]
            return []
        if cmd == "FLOW.COMPLETE_MANY":
            events.append("complete")
            return [b"OK"]
        if cmd == "FLOW.WORKER_LEAVE":
            events.append("leave")
            raise FerricStoreError("leave network blip")
        return b"OK"

    exec_mock = _MockWorkerExecutor(_dispatch)
    pool = WorkerPoolConfig("render", [f"p-{i}" for i in range(20)], ttl_ms=1_000)
    worker = QueueFlowWorker(
        FlowClient(exec_mock),
        type="render",
        states=["s1", "s2", "s3", "s4", "s5", "s6"],
        partition_key="ANY",
        prefer_states=["s1", "s2", "s3", "s4", "s5"],
        worker_pool=pool,
        idle_sleep_s=0.02,
    )

    def _handler(_job: Any) -> str:
        handler_started.set()
        allow_handler_finish.wait(timeout=2.0)
        return "done"

    worker.start(_handler)
    assert handler_started.wait(timeout=2.0)
    # Wait for at least one periodic heartbeat failure (~0.33s) while handler runs.
    deadline = time.monotonic() + 2.0
    while hb_count < 2 and time.monotonic() < deadline:
        time.sleep(0.02)
    assert hb_count >= 2
    allow_handler_finish.set()
    # Clean stop: complete MUST happen before leave, and leave error MUST NOT fail stop/close!
    worker.stop()
    worker.join(timeout=3.0)
    worker.close()
    assert events == ["complete", "leave"]
    leave_idx = next(i for i, c in enumerate(exec_mock.calls) if c[0] == "FLOW.WORKER_LEAVE")
    assert exec_mock.timeouts[leave_idx] is not None
    assert exec_mock.timeouts[leave_idx] <= 2.5


def test_async_worker_pool_clean_stop_and_leave_order() -> None:
    async def _run() -> None:
        events: list[str] = []
        claimed_once = False

        def _dispatch(args: tuple[Any, ...]) -> Any:
            nonlocal claimed_once
            cmd = args[0]
            if cmd == "FLOW.WORKER_HEARTBEAT":
                return {
                    b"assigned_partitions": [b"p-0"],
                    b"epoch": 1,
                    b"settling": False,
                    b"workers": 1,
                }
            if cmd == "FLOW.CLAIM_DUE":
                assert "PREFER_PARTITIONS" in args
                if not claimed_once:
                    claimed_once = True
                    return [[b"job-1", b"p-0", b"tok-1", 1]]
                return []
            if cmd == "FLOW.COMPLETE_MANY":
                events.append("complete")
                return [b"OK"]
            if cmd == "FLOW.WORKER_LEAVE":
                events.append("leave")
                return b"OK"
            return b"OK"

        exec_mock = _AsyncMockWorkerExecutor(_dispatch)
        worker = AsyncQueueFlowWorker(
            AsyncFlowClient(exec_mock),
            type="render",
            partition_key="ANY",
            worker_pool=WorkerPoolConfig("render", ["p-0", "p-1"], ttl_ms=1_000),
            idle_sleep_s=0.01,
        )
        handled = asyncio.Event()

        async def _handler(_job: Any) -> str:
            handled.set()
            return "ok"

        task = worker.start(_handler)
        await asyncio.wait_for(handled.wait(), timeout=2.0)
        worker.stop()
        await asyncio.wait_for(task, timeout=2.0)
        await worker.close()
        assert events == ["complete", "leave"]

    asyncio.run(_run())


def test_sync_push_resubscribe_subscribes_new_first_and_never_drops_old_jobs() -> None:
    import struct

    order: list[str] = []
    sub_credits: dict[int, int] = {}
    unsub_event = threading.Event()

    class _FakePushAdapter:
        def __init__(self) -> None:
            self._push_lock = threading.Lock()
            self._push_subscriptions: dict[int, Any] = {}
            self._claim_preference = True
            self._claim_state_preference = True
            self._worker_heartbeat = True
            self._compact_response_codecs = {0x0260: "flow_push_batch_v1"}

        def _ensure_connected(self) -> None:
            return None

        def _request(self, opcode: int, _lane: int, body: bytes, _flags: int) -> Any:
            sub_id = struct.unpack_from(">Q", body, 1)[0]
            if opcode == _OP_FLOW_PUSH_SUBSCRIBE:
                initial_credits = struct.unpack_from(">I", body, 9)[0]
                sub_credits[sub_id] = initial_credits
                order.append(f"sub:{sub_id}")
            elif opcode == _OP_FLOW_PUSH_UNSUBSCRIBE:
                order.append(f"unsub:{sub_id}")
                sync_dispatch_push_batch(self, (sub_id, "terminated", None))
                if sub_id == 1:
                    unsub_event.set()
            return b"OK"

        def _response_value(self, response: Any) -> Any:
            return response

        def _send_no_reply(self, _opcode: int, _lane: int, _body: bytes, _flags: int) -> None:
            return None

    adapter = _FakePushAdapter()
    sub = sync_open_push_subscription(
        adapter,
        flow_type="orders",
        worker="w1",
        partition_key="ANY",
        prefer_partitions=["p1"],
        prefer_states=["urgent"],
        initial_credits=2,
    )
    assert order == ["sub:1"]
    assert sub_credits[1] == 2

    # Resubscribe with new preferred partitions: opens sub:2 with 0 credits and keeps sub:1
    # open in draining until its remaining 2 credits are delivered!
    sub.resubscribe(prefer_partitions=["p2"], prefer_states=["normal"])
    assert order == ["sub:1", "sub:2"]
    assert sub_credits[2] == 0
    assert sub.closed is False

    # First delivery on draining sub:1 leaves 1 credit -> sub:1 must remain open!
    sync_dispatch_push_batch(adapter, (1, "jobs", [["old-leased-job-1", "p1", b"tok1", 1]]))
    assert "unsub:1" not in order

    # Second delivery on draining sub:1 drains it to 0 -> asynchronously sends unsub:1!
    sync_dispatch_push_batch(adapter, (1, "jobs", [["old-leased-job-2", "p1", b"tok2", 1]]))
    assert unsub_event.wait(timeout=2.0)
    assert order == ["sub:1", "sub:2", "unsub:1"]
    assert sub.closed is False

    old_batch_1 = sub.recv(timeout=0.5)
    old_batch_2 = sub.recv(timeout=0.5)
    assert old_batch_1 is not None and old_batch_1[0][0] == "old-leased-job-1"
    assert old_batch_2 is not None and old_batch_2[0][0] == "old-leased-job-2"

    # New sub:2 continues delivering normally.
    sync_dispatch_push_batch(adapter, (2, "jobs", [["new-job", "p2", b"tok3", 1]]))
    new_batch = sub.recv(timeout=0.5)
    assert new_batch is not None and new_batch[0][0] == "new-job"
    sub.close()


def test_async_push_resubscribe_subscribes_new_first_and_never_drops_old_jobs() -> None:
    import struct

    async def _run() -> None:
        order: list[str] = []
        sub_credits: dict[int, int] = {}
        unsub_event = asyncio.Event()

        class _FakeAsyncPushAdapter:
            def __init__(self) -> None:
                self._push_subscriptions: dict[int, Any] = {}
                self._claim_preference = True
                self._claim_state_preference = True
                self._worker_heartbeat = True
                self._compact_response_codecs = {0x0260: "flow_push_batch_v1"}

            async def _ensure_connected(self) -> None:
                return None

            async def _request(self, opcode: int, _lane: int, body: bytes, _flags: int) -> Any:
                sub_id = struct.unpack_from(">Q", body, 1)[0]
                if opcode == _OP_FLOW_PUSH_SUBSCRIBE:
                    initial_credits = struct.unpack_from(">I", body, 9)[0]
                    sub_credits[sub_id] = initial_credits
                    order.append(f"sub:{sub_id}")
                elif opcode == _OP_FLOW_PUSH_UNSUBSCRIBE:
                    order.append(f"unsub:{sub_id}")
                    async_dispatch_push_batch(self, (sub_id, "terminated", None))
                    if sub_id == 1:
                        unsub_event.set()
                return b"OK"

            def _response_value(self, response: Any) -> Any:
                return response

            async def _send_no_reply(
                self, _opcode: int, _lane: int, _body: bytes, _flags: int
            ) -> None:
                return None

        adapter = _FakeAsyncPushAdapter()
        sub = await async_open_push_subscription(
            adapter,
            flow_type="orders",
            worker="w1",
            partition_key="ANY",
            prefer_partitions=["p1"],
            prefer_states=["urgent"],
            initial_credits=2,
        )
        assert order == ["sub:1"]
        assert sub_credits[1] == 2

        await sub.resubscribe(prefer_partitions=["p2"], prefer_states=["normal"])
        assert order == ["sub:1", "sub:2"]
        assert sub_credits[2] == 0
        assert sub.closed is False

        async_dispatch_push_batch(adapter, (1, "jobs", [["old-leased-job-1", "p1", b"tok1", 1]]))
        await asyncio.sleep(0)
        assert "unsub:1" not in order

        async_dispatch_push_batch(adapter, (1, "jobs", [["old-leased-job-2", "p1", b"tok2", 1]]))
        await asyncio.wait_for(unsub_event.wait(), timeout=2.0)
        assert order == ["sub:1", "sub:2", "unsub:1"]
        assert sub.closed is False

        old_batch_1 = await sub.recv(timeout=0.5)
        old_batch_2 = await sub.recv(timeout=0.5)
        assert old_batch_1 is not None and old_batch_1[0][0] == "old-leased-job-1"
        assert old_batch_2 is not None and old_batch_2[0][0] == "old-leased-job-2"

        async_dispatch_push_batch(adapter, (2, "jobs", [["new-job", "p2", b"tok3", 1]]))
        new_batch = await sub.recv(timeout=0.5)
        assert new_batch is not None and new_batch[0][0] == "new-job"
        await sub.close()

    asyncio.run(_run())
