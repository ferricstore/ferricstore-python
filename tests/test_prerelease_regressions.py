"""Regression tests for verified pre-release SDK bugs and performance fixes."""

from __future__ import annotations

import asyncio
import contextlib
import socket
import struct
import sys
import threading
import time
from concurrent.futures import Future
from typing import Any

import pytest

from ferricstore import (
    AsyncQueueClient,
    AsyncWorkflowClient,
    ClaimedFlow,
    FlowWorkflow,
    QueueClient,
    WorkflowClient,
)
from ferricstore.async_worker import AsyncQueueFlow, AsyncQueueFlowWorker, AsyncWorkflow
from ferricstore.async_workflow_execution import apply_taken_batch as async_apply_taken_batch
from ferricstore.claim_preference import ClaimPreference, append_claim_preference
from ferricstore.policy_types import PolicySnapshot
from ferricstore.protocol import AsyncProtocolAdapter, ProtocolAdapter
from ferricstore.protocol_codec import decode_value, encode_value
from ferricstore.protocol_constants import (
    _COMPACT_FLOW_CLAIM_DUE_REQUEST,
    _FLAG_CUSTOM_PAYLOAD,
    _FLAG_TRACE,
    _HEADER,
    _MAGIC,
    _OP_FLOW_CLAIM_DUE,
    _OP_FLOW_PUSH_BATCH,
    _OP_STARTUP,
    _OPCODES,
    _REQUEST_VERSION,
    _RESPONSE_VERSION,
)
from ferricstore.protocol_flow_codec import (
    _compact_flow_claim_due_payload,
    _compact_return_mode,
)
from ferricstore.protocol_push import (
    build_push_claim_payload,
    sync_open_push_subscription,
)
from ferricstore.protocol_push_async import async_open_push_subscription
from ferricstore.worker import QueueFlowWorker
from ferricstore.worker_drain import WorkerDrain
from ferricstore.worker_recovery import Settlement
from ferricstore.workflow import complete
from ferricstore.workflow_applied import AppliedWorkflowStep
from ferricstore.workflow_execution import apply_taken_batch as sync_apply_taken_batch
from ferricstore.workflow_worker import WorkflowWorker
from tests.test_v080_contract import _hello


def _job(id: str, *, partition_key: str = "p", run_state: str = "queued") -> ClaimedFlow:
    return ClaimedFlow(
        id=id,
        partition_key=partition_key,
        lease_token=id.encode(),
        fencing_token=1,
        run_state=run_state,
    )


def _wait_until(check: Any, timeout_s: float = 5.0) -> None:
    deadline = time.monotonic() + timeout_s
    while not check():
        assert time.monotonic() < deadline, "timed out waiting for condition"
        time.sleep(0.001)


# ---------------------------------------------------------------------------
# Finding 1: push subscription & compact claim_due validation
# ---------------------------------------------------------------------------


class _PushHost:
    def __init__(self, *, claim_preference: bool = True) -> None:
        self._compact_response_codecs = {_OP_FLOW_PUSH_BATCH: "flow_push_batch_v1"}
        self._claim_preference = claim_preference
        self.requests: list[bytes] = []

    def _ensure_connected(self) -> None:
        return None

    def _request(self, _opcode: int, _lane: int, payload: bytes, _flags: int) -> bytes:
        self.requests.append(payload)
        return b"OK"

    def _response_value(self, value: Any) -> Any:
        return value


class _AsyncPushHost(_PushHost):
    async def _ensure_connected(self) -> None:  # type: ignore[override]
        return None

    async def _request(self, *args: Any) -> bytes:  # type: ignore[override]
        return super()._request(*args)


@pytest.mark.parametrize(
    "bad_options",
    [
        {"prefer_partitions": "warm"},
        {"prefer_partitions": b"warm"},
        {"prefer_partitions": [""]},
        {"prefer_partitions": [b""]},
        {"prefer_partitions": [7]},
        {"prefer_partitions": ["warm"], "prefer_window_ms": -1},
        {"prefer_partitions": ["warm"], "prefer_window_ms": 0},
        {"prefer_partitions": ["warm"], "prefer_window_ms": 4_294_967_296},
        {"prefer_partitions": ["warm"], "prefer_window_ms": True},
        {"prefer_window_ms": 5_000},
    ],
)
def test_push_subscription_validates_prefer_partitions_and_window_ms(
    bad_options: dict[str, Any],
) -> None:
    base = {
        "flow_type": "t",
        "worker": "w",
        "initial_credits": 4,
        "max_batch": 10,
        "partition_key": "ANY",
    }
    sync_host = _PushHost()
    with pytest.raises(ValueError, match="prefer_"):
        sync_open_push_subscription(sync_host, **base, **bad_options)
    assert sync_host.requests == []

    async_host = _AsyncPushHost()
    with pytest.raises(ValueError, match="prefer_"):
        asyncio.run(async_open_push_subscription(async_host, **base, **bad_options))
    assert async_host.requests == []

    # Consistent with append_claim_preference and ClaimPreference.build.
    args: list[Any] = []
    with pytest.raises(ValueError, match="prefer_"):
        append_claim_preference(
            args,
            bad_options.get("prefer_partitions"),
            bad_options.get("prefer_window_ms"),
        )
    with pytest.raises(ValueError, match="prefer_"):
        ClaimPreference.build(
            bad_options.get("prefer_partitions"),
            bad_options.get("prefer_window_ms"),
        )


def test_push_claim_payload_accepts_u32_max_window_and_empty_preference_list() -> None:
    payload = build_push_claim_payload(
        flow_type="t",
        worker="w",
        max_batch=10,
        partition_key="ANY",
        prefer_partitions=["warm"],
        prefer_window_ms=4_294_967_295,
    )
    assert payload["prefer_partitions"] == ["warm"]
    assert payload["prefer_window_ms"] == 4_294_967_295

    empty = build_push_claim_payload(
        flow_type="t",
        worker="w",
        max_batch=10,
        partition_key="ANY",
        prefer_partitions=[],
        prefer_window_ms=5_000,
    )
    assert "prefer_partitions" not in empty
    assert "prefer_window_ms" not in empty


def test_compact_flow_claim_due_rejects_invalid_prefer_window_ms() -> None:
    base = {
        "type": "t",
        "worker": "w",
        "lease_ms": 30_000,
        "limit": 10,
        "partition_key": "ANY",
        "return": "jobs_compact",
    }
    for bad_window in (-5, -1, 0, 4_294_967_296, True, None):
        payload = {**base, "prefer_partitions": ["warm"], "prefer_window_ms": bad_window}
        assert _compact_flow_claim_due_payload(payload, preference=True) is None

    # prefer_window_ms without prefer_partitions must not be silently dropped.
    assert (
        _compact_flow_claim_due_payload({**base, "prefer_window_ms": 5_000}, preference=True)
        is None
    )

    # Boundary u32 max and omitted window encode compactly.
    max_compact = _compact_flow_claim_due_payload(
        {**base, "prefer_partitions": ["warm"], "prefer_window_ms": 4_294_967_295},
        preference=True,
    )
    assert max_compact is not None
    assert max_compact[0] == _COMPACT_FLOW_CLAIM_DUE_REQUEST


# ---------------------------------------------------------------------------
# Finding 2: ClaimPreference.page_size() <= MAX_FOOTPRINT and within filtering
# ---------------------------------------------------------------------------


class _ClaimRecorder:
    def __init__(self, *batches: list[ClaimedFlow]) -> None:
        self.claims: list[dict[str, Any]] = []
        self.batches = list(batches)

    def _record(self, options: dict[str, Any]) -> list[ClaimedFlow]:
        self.claims.append(options)
        return self.batches.pop(0) if self.batches else []

    def claim_flows(self, _type: str, **options: Any) -> list[ClaimedFlow]:
        return self._record(options)

    claim_due = claim_flows

    def complete_flows_and_claim_flows(self, _jobs: Any, **options: Any) -> list[ClaimedFlow]:
        return self._record(options)

    def complete_jobs(self, jobs: Any, **_options: Any) -> list[bytes]:
        return [b"OK"] * len(jobs)


class _AsyncClaimRecorder(_ClaimRecorder):
    def __init__(self, *batches: list[ClaimedFlow]) -> None:
        super().__init__(*batches)
        self.second_claim = asyncio.Event()

    def _record(self, options: dict[str, Any]) -> list[ClaimedFlow]:
        jobs = super()._record(options)
        if len(self.claims) >= 2:
            self.second_claim.set()
        return jobs

    async def claim_flows(self, _type: str, **options: Any) -> Any:  # type: ignore[override]
        return self._record(options)

    claim_due = claim_flows  # type: ignore[assignment]

    async def complete_flows_and_claim_flows(self, _jobs: Any, **options: Any) -> Any:  # type: ignore[override]
        return self._record(options)

    async def complete_jobs(self, jobs: Any, **_options: Any) -> list[bytes]:  # type: ignore[override]
        return [b"OK"] * len(jobs)


def test_claim_preference_page_size_respects_server_max_footprint() -> None:
    keys = [f"p{i}" for i in range(100)]
    pref = ClaimPreference.build(["p70", "p2"], None)

    assert pref.page_size(1, keys) == 64
    assert pref.page_size(None, keys, state_count=1) == 64
    assert pref.page_size(1, keys, state_count=3) == 21
    assert pref.page_size(1, keys[:10], state_count=2) == 10
    assert pref.page_size(1, keys, state_count=64) == 1
    assert ClaimPreference().page_size(5, keys, state_count=3) == 5

    q_worker = QueueFlowWorker(
        _ClaimRecorder(),  # type: ignore[arg-type]
        type="t",
        states=["s1", "s2", "s3"],
        partition_keys=keys,
        prefer_partitions=["p70", "p2"],
    )
    assert q_worker.claim_partition_batch_size == 21

    aq_worker = AsyncQueueFlowWorker(
        _AsyncClaimRecorder(),
        type="t",
        states=["s1", "s2", "s3"],
        partition_keys=keys,
        prefer_partitions=["p70", "p2"],
    )
    assert aq_worker.claim_partition_batch_size == 21

    wf = FlowWorkflow(_ClaimRecorder(), type="t", initial_state="s1")  # type: ignore[arg-type]
    wf.state("s1")(lambda _ctx: complete())
    wf_worker = wf.worker(partition_keys=keys, prefer_partitions=["p70", "p2"])
    assert wf_worker.claim_partition_batch_size == 64

    awf = AsyncWorkflow(
        _AsyncClaimRecorder(),
        type="t",
        states=["s1", "s2"],
        partition_keys=keys,
        prefer_partitions=["p70", "p2"],
    )
    assert awf.claim_partition_batch_size == 64


def test_all_workers_filter_prefer_partitions_to_claimed_subset() -> None:
    keys = [f"p{i}" for i in range(80)]
    preferred = ["p70", "p2"]

    # Sync QueueFlowWorker
    q_client = _ClaimRecorder()
    q_worker = QueueFlowWorker(
        q_client,  # type: ignore[arg-type]
        type="t",
        partition_keys=keys,
        prefer_partitions=preferred,
    )
    q_worker.run_once(lambda _j: None)
    q_worker.run_once(lambda _j: None)
    for claim in q_client.claims:
        claimed_keys = set(claim["partition_keys"])
        assert len(claimed_keys) == 64
        assert set(claim.get("prefer_partitions", ())) <= claimed_keys
    assert q_client.claims[0]["prefer_partitions"] == ["p2"]

    # Sync WorkflowWorker (single-state and any-state)
    for block_ms in (None, 10):
        wf_client = _ClaimRecorder()
        wf = FlowWorkflow(wf_client, type="t", initial_state="one")  # type: ignore[arg-type]
        for state_name in ("one", "two"):
            wf.state(state_name, claim_payload=False, claim_record=False)(lambda _ctx: complete())
        wf_worker = wf.worker(
            partition_keys=keys,
            prefer_partitions=preferred,
            block_ms=block_ms,
        )
        wf_worker.run_once()
        wf_worker.run_once()
        for claim in wf_client.claims:
            claimed_keys = set(claim["partition_keys"])
            assert len(claimed_keys) <= 64
            assert set(claim.get("prefer_partitions", ())) <= claimed_keys
        assert wf_client.claims[0]["prefer_partitions"] == ["p2"]
        assert wf_client.claims[1]["prefer_partitions"] == (
            ["p70"] if block_ms is None else ["p70", "p2"]
        )

    async def async_scenario() -> None:
        # AsyncQueueFlowWorker (regular + fused complete_flows_and_claim_flows)
        aq_client = _AsyncClaimRecorder([_job("a", partition_key="p2")], [])
        aq_worker = AsyncQueueFlowWorker(
            aq_client,
            type="t",
            partition_keys=keys,
            prefer_partitions=preferred,
            fuse_complete_claim=True,
            idle_sleep_s=0.001,
        )

        async def noop(_j: Any) -> None:
            return None

        aq_worker.start(noop)
        await asyncio.wait_for(aq_client.second_claim.wait(), 5)
        await aq_worker.close()
        assert len(aq_client.claims) >= 2
        for claim in aq_client.claims:
            claimed_keys = set(claim["partition_keys"])
            assert len(claimed_keys) == 64
            assert set(claim.get("prefer_partitions", ())) <= claimed_keys
        assert aq_client.claims[0]["prefer_partitions"] == ["p2"]

        # AsyncWorkflow (single-state and any-state)
        for block_ms in (None, 10):
            awf_client = _AsyncClaimRecorder()
            awf = AsyncWorkflow(
                awf_client,
                type="t",
                states=["one", "two"],
                partition_keys=keys,
                prefer_partitions=preferred,
                block_ms=block_ms,
                claim_payload=False,
            )
            for state_name in ("one", "two"):
                awf.state(state_name)(lambda _ctx: complete())
            await awf.run_once()
            await awf.run_once()
            for claim in awf_client.claims:
                claimed_keys = set(claim["partition_keys"])
                assert len(claimed_keys) == 64
                assert set(claim.get("prefer_partitions", ())) <= claimed_keys
            assert awf_client.claims[0]["prefer_partitions"] == ["p2"]

    asyncio.run(async_scenario())


# ---------------------------------------------------------------------------
# Finding 3: Standalone FLOW.CLAIM_DUE compact 0x91 on sync & async TCP
# ---------------------------------------------------------------------------


class _FakeNativeClaimServer:
    """Minimal FSNP server recording exact frames and toggling claim_preference."""

    def __init__(self, *, claim_preference: bool) -> None:
        self.claim_preference = claim_preference
        self.received_claims: list[tuple[int, bytes]] = []
        self._listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.bind(("127.0.0.1", 0))
        self.port = self._listener.getsockname()[1]
        self._listener.listen(8)
        self._listener.settimeout(0.1)
        self._stop = threading.Event()
        self._sockets: list[socket.socket] = []
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()

    def _hello_payload(self) -> dict[str, Any]:
        payload = _hello()
        payload["auth_required"] = False
        payload["capabilities"]["claim_preference"] = self.claim_preference
        return payload

    def _accept_loop(self) -> None:
        while not self._stop.is_set():
            try:
                conn, _addr = self._listener.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            self._sockets.append(conn)
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    @staticmethod
    def _recv_exact(conn: socket.socket, size: int) -> bytes:
        chunks = bytearray()
        while len(chunks) < size:
            data = conn.recv(size - len(chunks))
            if not data:
                raise EOFError
            chunks.extend(data)
        return bytes(chunks)

    def _serve(self, conn: socket.socket) -> None:
        status = struct.Struct(">H")
        try:
            while not self._stop.is_set():
                raw_header = self._recv_exact(conn, _HEADER.size)
                magic, version, flags, lane_id, opcode, req_id, body_len = _HEADER.unpack(
                    raw_header
                )
                assert magic == _MAGIC
                assert version == _REQUEST_VERSION
                body = self._recv_exact(conn, body_len)
                if opcode in {_OPCODES["HELLO"], _OP_STARTUP}:
                    resp_value: Any = self._hello_payload()
                elif opcode == _OP_FLOW_CLAIM_DUE:
                    self.received_claims.append((flags, body))
                    resp_value = []
                else:
                    resp_value = b"OK"
                resp_body = status.pack(0) + encode_value(resp_value)
                resp_header = _HEADER.pack(
                    _MAGIC,
                    _RESPONSE_VERSION,
                    0,
                    lane_id,
                    opcode,
                    req_id,
                    len(resp_body),
                )
                conn.sendall(resp_header + resp_body)
        except (EOFError, OSError):
            # Expected when the test closes the fake server or client socket.
            pass
        finally:
            conn.close()

    def close(self) -> None:
        self._stop.set()
        self._listener.close()
        for sock in self._sockets:
            with contextlib.suppress(OSError):
                sock.shutdown(socket.SHUT_RDWR)
            sock.close()
        self._thread.join(2)


def test_standalone_preferred_claim_uses_compact_0x91_on_sync_and_async_tcp() -> None:
    claim_args = (
        "FLOW.CLAIM_DUE",
        "jobs",
        "WORKER",
        "w1",
        "LEASE_MS",
        30_000,
        "LIMIT",
        10,
        "PARTITION",
        "ANY",
        "PREFER_PARTITIONS",
        2,
        "warm",
        b"next",
        "PREFER_WINDOW_MS",
        5_000,
        "RETURN",
        "JOBS_COMPACT",
    )
    server = _FakeNativeClaimServer(claim_preference=True)
    try:
        # Sync ProtocolAdapter: execute_command, submit_command, execute_command_with_trace
        sync_adapter = ProtocolAdapter("127.0.0.1", server.port, timeout=2.0)
        try:
            assert sync_adapter.execute_command(*claim_args) == []
            assert sync_adapter.submit_command(*claim_args).result(timeout=2.0) == []
            assert sync_adapter.execute_command_with_trace(*claim_args)["value"] == []

            assert len(server.received_claims) == 3
            for idx, (flags, body) in enumerate(server.received_claims):
                assert flags & _FLAG_CUSTOM_PAYLOAD
                if idx == 2:
                    assert flags & _FLAG_TRACE
                assert body[0] == _COMPACT_FLOW_CLAIM_DUE_REQUEST
                assert b"warm" in body and b"next" in body

            # Reconnect to an older server (claim_preference=False): must reset and send typed map.
            server.claim_preference = False
            server.received_claims.clear()
            sync_adapter.invalidate()
            assert sync_adapter.execute_command(*claim_args) == []
            assert len(server.received_claims) == 1
            flags, body = server.received_claims[0]
            assert flags == 0
            decoded, rest = decode_value(body)
            assert rest == b""
            assert isinstance(decoded, dict)
            assert decoded[b"prefer_partitions"] == [b"warm", b"next"]
            assert decoded[b"prefer_window_ms"] == 5_000
        finally:
            sync_adapter.close()

        # Async AsyncProtocolAdapter: initial lazy connect + reconnect downgrade
        async def async_scenario() -> None:
            server.claim_preference = True
            server.received_claims.clear()
            async_adapter = AsyncProtocolAdapter("127.0.0.1", server.port, timeout=2.0)
            try:
                assert await async_adapter.execute_command(*claim_args) == []
                assert (await async_adapter.execute_command_with_trace(*claim_args))["value"] == []
                assert len(server.received_claims) == 2
                for idx, (flags, body) in enumerate(server.received_claims):
                    assert flags & _FLAG_CUSTOM_PAYLOAD
                    if idx == 1:
                        assert flags & _FLAG_TRACE
                    assert body[0] == _COMPACT_FLOW_CLAIM_DUE_REQUEST

                server.claim_preference = False
                server.received_claims.clear()
                await async_adapter.invalidate()
                assert await async_adapter.execute_command(*claim_args) == []
                assert len(server.received_claims) == 1
                flags, body = server.received_claims[0]
                assert flags == 0
                decoded, rest = decode_value(body)
                assert rest == b""
                assert isinstance(decoded, dict)
                assert decoded[b"prefer_partitions"] == [b"warm", b"next"]
            finally:
                await async_adapter.close()

        asyncio.run(async_scenario())
    finally:
        server.close()


# ---------------------------------------------------------------------------
# Finding 4: QueueFlowWorker stops issuing claims/fused claims on drain/stop
# ---------------------------------------------------------------------------


def test_queue_worker_stops_claiming_and_fusing_after_drain_and_stop() -> None:
    class CountingClient:
        def __init__(self, batches: list[list[ClaimedFlow]]) -> None:
            self.batches = list(batches)
            self.claim_calls = 0
            self.fused_calls = 0
            self.async_fused_calls = 0
            self.completed: list[str] = []

        def claim_flows(self, _type: str, **_kwargs: Any) -> list[ClaimedFlow]:
            self.claim_calls += 1
            return self.batches.pop(0) if self.batches else []

        def complete_jobs(self, jobs: Any, **_kwargs: Any) -> list[bytes]:
            self.completed.extend(j.id for j in jobs)
            return [b"OK"] * len(jobs)

        def complete_flows_and_claim_flows(self, jobs: Any, **_kwargs: Any) -> list[ClaimedFlow]:
            self.fused_calls += 1
            return []

        def submit_complete_flows_and_claim_flows(
            self, jobs: Any, **_kwargs: Any
        ) -> tuple[Future[int], Future[list[ClaimedFlow]]]:
            self.async_fused_calls += 1
            done: Future[int] = Future()
            done.set_result(len(jobs))
            claimed: Future[list[ClaimedFlow]] = Future()
            claimed.set_result([])
            return done, claimed

        def release_many(self, *_args: Any, **_kwargs: Any) -> list[bytes]:
            return []

    # Case 1: claim_drain_batches > 1 + fuse_complete_claim (sync & async-complete)
    for async_depth in (0, 1):
        client = CountingClient([[_job("a")], [_job("b")], [_job("c")]])
        worker = QueueFlowWorker(
            client,  # type: ignore[arg-type]
            type="t",
            batch_size=1,
            claim_drain_batches=3,
            fuse_complete_claim=True,
            complete_async_depth=async_depth,
            idle_sleep_s=0.001,
        )

        def handler(_j: Any, w: QueueFlowWorker = worker) -> None:
            w.drain(timeout=5)

        worker.run_forever(handler)
        worker.close()
        assert client.claim_calls == 1
        assert client.fused_calls == 0
        assert client.async_fused_calls == 0
        assert client.completed == ["a"]

    # Case 2: scan_before_blocking must stop scanning pages and skip trailing blocking claim.
    scan_calls: list[dict[str, Any]] = []

    class ScanClient(CountingClient):
        def claim_flows(self, _type: str, **kwargs: Any) -> list[ClaimedFlow]:
            scan_calls.append(kwargs)
            scan_worker.stop()
            return []

    scan_worker = QueueFlowWorker(
        ScanClient([]),  # type: ignore[arg-type]
        type="t",
        partition_keys=["p1", "p2", "p3"],
        claim_partition_batch_size=1,
        scan_before_blocking=True,
        block_ms=5_000,
    )
    scan_worker.run_once(lambda _j: None)
    assert len(scan_calls) == 1
    assert scan_calls[0]["block_ms"] is None


# ---------------------------------------------------------------------------
# Finding 5: WorkflowWorker holds claimed batch before waiting on pending applies
# ---------------------------------------------------------------------------


def test_workflow_worker_holds_batch_before_waiting_for_pending_applies() -> None:
    gate = threading.Event()
    first_started = threading.Event()
    second_claimed = threading.Event()
    handled: list[str] = []

    class TwoBatchClient:
        def __init__(self) -> None:
            self.batches = [[_job("a")], [_job("b")]]
            self.completed: list[str] = []
            self.released: list[str] = []

        def claim_flows(self, _type: str, **_kwargs: Any) -> list[ClaimedFlow]:
            if not self.batches:
                return []
            batch = self.batches.pop(0)
            if batch[0].id == "b":
                second_claimed.set()
            return batch

        claim_due = claim_flows

        def complete_many(self, _pk: Any, jobs: Any, **_kwargs: Any) -> list[bytes]:
            self.completed.extend(j.id for j in jobs)
            return [b"OK"] * len(jobs)

        def release_many(self, _pk: Any, jobs: Any, **_kwargs: Any) -> list[bytes]:
            self.released.extend(j.id for j in jobs)
            return [b"OK"] * len(jobs)

    client = TwoBatchClient()
    workflow = FlowWorkflow(client, type="t")  # type: ignore[arg-type]

    @workflow.state("queued", claim_payload=False, claim_record=False)
    def queued(ctx: Any) -> Any:
        handled.append(ctx.id)
        if ctx.id == "a":
            first_started.set()
            gate.wait(5)
        return complete()

    worker = WorkflowWorker(workflow, idle_sleep_s=0.001, apply_async_depth=1)
    try:
        worker.start()
        assert first_started.wait(5)
        assert second_claimed.wait(5)
        # Worker thread is now blocked waiting for batch "a" in _drain_pending_applies.
        # Drain must immediately release "b" while "a" is still running.
        drain_result: list[Any] = []
        drain_thread = threading.Thread(target=lambda: drain_result.append(worker.drain(timeout=5)))
        drain_thread.start()
        _wait_until(lambda: client.released == ["b"])
        assert client.completed == []
        gate.set()
        drain_thread.join(5)
        assert not drain_thread.is_alive()
        assert handled == ["a"]
        assert client.completed == ["a"]
        assert client.released == ["b"]
        assert (drain_result[0].applied, drain_result[0].released) == (1, 1)
    finally:
        gate.set()
        worker.close()


# ---------------------------------------------------------------------------
# Finding 6: HeldJobs.take() atomically sets taken under drain.lock
# ---------------------------------------------------------------------------


def test_held_jobs_take_sets_taken_atomically_under_drain_lock() -> None:
    def run_once() -> None:
        drain = WorkerDrain()
        held = drain.hold([_job("a"), _job("b")], "queued")
        assert held.start(0)
        drain.begin("deploy")
        barrier = threading.Barrier(2)
        worker_saw_taken: list[bool] = []
        worker_won: list[bool] = []
        drain_won: list[bool] = []

        def worker_side() -> None:
            barrier.wait()
            won = held.settle() is not None
            worker_won.append(won)
            worker_saw_taken.append(held.taken)

        def drain_side() -> None:
            barrier.wait()
            drain_won.append(held.take())

        t1 = threading.Thread(target=worker_side)
        t2 = threading.Thread(target=drain_side)
        t1.start()
        t2.start()
        t1.join(5)
        t2.join(5)

        assert worker_won[0] != drain_won[0]
        if drain_won[0]:
            # Whenever drain won take(), worker MUST observe held.taken == True.
            assert worker_saw_taken[0] is True
        else:
            assert worker_saw_taken[0] is False

    for _ in range(200):
        run_once()


# ---------------------------------------------------------------------------
# Finding 7: _handle_held & _run_once_any_state release/untrack on exception
# ---------------------------------------------------------------------------


def test_workflow_worker_and_async_workflow_untrack_and_release_on_exception() -> None:
    class ReleaseClient:
        def __init__(self, batches: list[list[ClaimedFlow]]) -> None:
            self.batches = list(batches)
            self.released: list[str] = []

        def claim_flows(self, _type: str, **_kwargs: Any) -> list[ClaimedFlow]:
            return self.batches.pop(0) if self.batches else []

        claim_due = claim_flows

        def release_many(self, _pk: Any, jobs: Any, **_kwargs: Any) -> list[bytes]:
            self.released.extend(j.id for j in jobs)
            return [b"OK"] * len(jobs)

    class AsyncReleaseClient(ReleaseClient):
        async def claim_flows(self, _type: str, **_kwargs: Any) -> Any:  # type: ignore[override]
            return super().claim_flows(_type)

        claim_due = claim_flows  # type: ignore[assignment]

        async def release_many(self, _pk: Any, jobs: Any, **_kwargs: Any) -> list[bytes]:  # type: ignore[override]
            return super().release_many(_pk, jobs)

    # Sync WorkflowWorker._handle_held while draining
    sync_client = ReleaseClient([[_job("a"), _job("b")]])
    wf = FlowWorkflow(sync_client, type="t")  # type: ignore[arg-type]

    @wf.state("queued", on_error="raise", claim_payload=False, claim_record=False)
    def sync_boom(ctx: Any) -> Any:
        sync_worker._drain.begin("deploy")
        raise RuntimeError("boom")

    sync_worker = WorkflowWorker(wf)
    with pytest.raises(RuntimeError, match="boom"):
        sync_worker.run_once()
    assert sync_worker._drain._held == {}
    assert sorted(sync_client.released) == ["a", "b"]

    # Sync WorkflowWorker._run_once_any_state: state 1 fails, state 2 must be settled & released.
    sync_any_client = ReleaseClient([[_job("a", run_state="queued"), _job("b", run_state="ready")]])
    wf_any = FlowWorkflow(sync_any_client, type="t")  # type: ignore[arg-type]

    @wf_any.state("queued", on_error="raise", claim_payload=False, claim_record=False)
    def any_boom(ctx: Any) -> Any:
        any_worker._drain.begin("deploy")
        raise RuntimeError("state-1-failed")

    @wf_any.state("ready", claim_payload=False, claim_record=False)
    def any_ok(ctx: Any) -> Any:
        return complete()

    any_worker = WorkflowWorker(wf_any, block_ms=10)
    with pytest.raises(RuntimeError, match="state-1-failed"):
        any_worker.run_once()
    assert any_worker._drain._held == {}
    assert sorted(sync_any_client.released) == ["a", "b"]

    # AsyncWorkflow._handle_held & _run_once_any_state
    async def async_scenario() -> None:
        ac = AsyncReleaseClient([[_job("a", run_state="queued"), _job("b", run_state="ready")]])
        awf = AsyncWorkflow(
            ac,
            type="t",
            states=["queued", "ready"],
            on_error="raise",
            block_ms=10,
            claim_payload=False,
        )

        @awf.state("queued")
        async def async_boom(ctx: Any) -> Any:
            awf._drain.begin("deploy")
            raise RuntimeError("async-state-1-failed")

        @awf.state("ready")
        async def async_ok(ctx: Any) -> Any:
            return complete()

        with pytest.raises(RuntimeError, match="async-state-1-failed"):
            await awf.run_once()
        assert awf._drain._held == {}
        assert sorted(ac.released) == ["a", "b"]

    asyncio.run(async_scenario())


# ---------------------------------------------------------------------------
# Finding 8: restart-after-drain & waiting for cancelled handler cleanup
# ---------------------------------------------------------------------------


def test_async_workflow_and_queue_flow_restart_after_drain_and_unwind_cleanup() -> None:
    class AsyncClient:
        def __init__(self, *batches: list[ClaimedFlow]) -> None:
            self.batches = list(batches)
            self.completed: list[str] = []
            self.released: list[str] = []

        async def claim_flows(self, _type: str, **_kwargs: Any) -> list[ClaimedFlow]:
            await asyncio.sleep(0)
            return self.batches.pop(0) if self.batches else []

        claim_due = claim_flows

        async def complete_jobs(self, jobs: Any, **_kwargs: Any) -> list[bytes]:
            self.completed.extend(j.id for j in jobs)
            return [b"OK"] * len(jobs)

        async def complete_many(self, _pk: Any, jobs: Any, **_kwargs: Any) -> list[bytes]:
            return await self.complete_jobs(jobs)

        async def release_many(self, _pk: Any, jobs: Any, **_kwargs: Any) -> list[bytes]:
            self.released.extend(j.id for j in jobs)
            return [b"OK"] * len(jobs)

    async def scenario() -> None:
        # AsyncWorkflow: cleanup finishes BEFORE drain() returns, then restarts cleanly.
        wf_client = AsyncClient([_job("a")])
        workflow = AsyncWorkflow(
            wf_client,
            type="t",
            concurrency=2,
            idle_sleep_s=0.001,
            claim_payload=False,
        )
        running = asyncio.Event()
        cleaned_up: list[str] = []

        @workflow.state("queued")
        async def wf_handler(ctx: Any) -> Any:
            if ctx.id == "a":
                running.set()
                try:
                    await asyncio.sleep(60)
                finally:
                    await asyncio.sleep(0.02)
                    cleaned_up.append(ctx.id)
            return complete()

        workflow.start_workers()
        await asyncio.wait_for(running.wait(), 5)
        result = await workflow.drain(timeout=0.02)
        assert result.released == 1
        assert cleaned_up == ["a"]
        assert workflow._tasks == []

        # Restart after drain!
        wf_client.batches.append([_job("b")])
        workflow.start_workers()
        for _ in range(500):
            if wf_client.completed == ["b"]:
                break
            await asyncio.sleep(0.002)
        assert wf_client.completed == ["b"]
        await workflow.drain(timeout=5)
        await workflow.close()

        # AsyncQueueFlow: cleanup finishes BEFORE drain() returns, then restarts cleanly.
        q_client = AsyncClient([_job("x")])
        queue_flow = AsyncQueueFlow(
            q_client,
            type="t",
            workers=1,
            concurrency=2,
            idle_sleep_s=0.001,
        )
        q_running = asyncio.Event()
        q_cleaned: list[str] = []

        async def q_handler(held: Any) -> None:
            if held.id == "x":
                q_running.set()
                try:
                    await asyncio.sleep(60)
                finally:
                    await asyncio.sleep(0.02)
                    q_cleaned.append(held.id)

        queue_flow.start(q_handler)
        await asyncio.wait_for(q_running.wait(), 5)
        results = await queue_flow.drain(timeout=0.02)
        assert sum(r.released for r in results) == 1
        assert q_cleaned == ["x"]
        assert queue_flow._tasks == []
        assert queue_flow._workers == []

        # Restart after drain!
        q_client.batches.append([_job("y")])
        queue_flow.start(q_handler)
        for _ in range(500):
            if q_client.completed == ["y"]:
                break
            await asyncio.sleep(0.002)
        assert q_client.completed == ["y"]
        await queue_flow.drain(timeout=5)
        await queue_flow.close()

    asyncio.run(scenario())


# ---------------------------------------------------------------------------
# Finding 9: Self-drain under concurrency > 1 and nested CancelledError
# ---------------------------------------------------------------------------


def test_self_drain_does_not_deadlock_under_concurrency_gt_1() -> None:
    class SimpleClient:
        def __init__(self, batch: list[ClaimedFlow]) -> None:
            self.batches = [batch]
            self.completed: list[str] = []
            self.released: list[str] = []

        def claim_flows(self, _type: str, **_kwargs: Any) -> list[ClaimedFlow]:
            return self.batches.pop(0) if self.batches else []

        claim_due = claim_flows

        def complete_jobs(self, jobs: Any, **_kwargs: Any) -> list[bytes]:
            self.completed.extend(j.id for j in jobs)
            return [b"OK"] * len(jobs)

        def complete_many(self, _pk: Any, jobs: Any, **_kwargs: Any) -> list[bytes]:
            return self.complete_jobs(jobs)

        def release_many(self, _pk: Any, jobs: Any, **_kwargs: Any) -> list[bytes]:
            self.released.extend(j.id for j in jobs)
            return [b"OK"] * len(jobs)

    class AsyncSimpleClient(SimpleClient):
        async def claim_flows(self, _type: str, **_kwargs: Any) -> Any:  # type: ignore[override]
            await asyncio.sleep(0)
            return super().claim_flows(_type)

        claim_due = claim_flows  # type: ignore[assignment]

        async def complete_jobs(self, jobs: Any, **_kwargs: Any) -> list[bytes]:  # type: ignore[override]
            return super().complete_jobs(jobs)

        async def complete_many(self, _pk: Any, jobs: Any, **_kwargs: Any) -> list[bytes]:  # type: ignore[override]
            return super().complete_jobs(jobs)

        async def release_many(self, _pk: Any, jobs: Any, **_kwargs: Any) -> list[bytes]:  # type: ignore[override]
            return super().release_many(_pk, jobs)

    # Sync QueueFlowWorker concurrency=2
    q_client = SimpleClient([_job("a"), _job("b"), _job("c")])
    q_worker = QueueFlowWorker(q_client, type="t", concurrency=2, idle_sleep_s=0.001)  # type: ignore[arg-type]
    q_worker.run_forever(lambda _j: q_worker.drain(timeout=5))
    q_worker.close()
    assert len(q_client.completed) + len(q_client.released) == 3

    # Sync WorkflowWorker apply_async_depth=2
    wf_client = SimpleClient([_job("a"), _job("b")])
    wf = FlowWorkflow(wf_client, type="t")  # type: ignore[arg-type]
    wf_worker_box: list[WorkflowWorker] = []

    @wf.state("queued", claim_payload=False, claim_record=False)
    def wf_self_drain(ctx: Any) -> Any:
        wf_worker_box[0].drain(timeout=5)
        return complete()

    wf_worker = WorkflowWorker(wf, idle_sleep_s=0.001, apply_async_depth=2)
    wf_worker_box.append(wf_worker)
    wf_worker.run_forever()
    wf_worker.close()
    assert sorted(wf_client.completed + wf_client.released) == ["a", "b"]

    # AsyncQueueFlowWorker concurrency=2 and AsyncWorkflow concurrency=2
    async def async_scenario() -> None:
        aq_client = AsyncSimpleClient([_job("a"), _job("b"), _job("c")])
        aq_worker = AsyncQueueFlowWorker(aq_client, type="t", concurrency=2, idle_sleep_s=0.001)

        async def aq_handler(_j: Any) -> None:
            await aq_worker.drain(timeout=5)

        await asyncio.wait_for(aq_worker.run_forever(aq_handler), timeout=2.0)
        await aq_worker.close()
        assert len(aq_client.completed) + len(aq_client.released) == 3

        awf_client = AsyncSimpleClient([_job("a"), _job("b"), _job("c")])
        awf = AsyncWorkflow(
            awf_client,
            type="t",
            concurrency=2,
            idle_sleep_s=0.001,
            claim_payload=False,
        )

        @awf.state("queued")
        async def awf_handler(_ctx: Any) -> Any:
            await awf.drain(timeout=5)
            return complete()

        await asyncio.wait_for(awf.run(), timeout=2.0)
        await awf.close()
        assert len(awf_client.completed) + len(awf_client.released) == 3

    asyncio.run(async_scenario())


def test_held_jobs_run_propagates_external_and_nested_cancellation() -> None:
    async def scenario() -> None:
        # External cancellation without take() must propagate even if settled=True.
        drain1 = WorkerDrain()
        held1 = drain1.hold([_job("a")])
        entered1 = asyncio.Event()

        async def op1(_job: Any) -> None:
            entered1.set()
            await asyncio.sleep(60)

        task1 = asyncio.create_task(held1.run(0, op1))
        await entered1.wait()
        held1.settle()  # settled without taken=True
        task1.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task1

        # Nested external cancellation + take() must propagate on Python 3.11+.
        if sys.version_info >= (3, 11):
            drain2 = WorkerDrain()
            held2 = drain2.hold([_job("a")])
            entered2 = asyncio.Event()

            async def op2(_job: Any) -> None:
                entered2.set()
                await asyncio.sleep(60)

            task2 = asyncio.create_task(held2.run(0, op2))
            await entered2.wait()
            task2.cancel()  # external cancel (#1)
            assert held2.take()  # drain cancel (#2)
            with pytest.raises(asyncio.CancelledError):
                await task2

    asyncio.run(scenario())


# ---------------------------------------------------------------------------
# Finding 10: Dynamic callback return validation in ClaimPreference.claim_options
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("bad_return", ["warm", b"warm", [""], [b""], [123], 42])
def test_claim_preference_validates_dynamic_callback_return_before_filtering(
    bad_return: Any,
) -> None:
    pref = ClaimPreference.build(lambda: bad_return, 5_000)
    with pytest.raises(ValueError, match="prefer_partitions"):
        pref.claim_options()
    with pytest.raises(ValueError, match="prefer_partitions"):
        pref.claim_options(within=["other"])


def test_claim_preference_dynamic_callback_none_and_empty_return_empty_dict() -> None:
    assert ClaimPreference.build(lambda: None, 5_000).claim_options(within=["a"]) == {}  # type: ignore[arg-type, return-value]
    assert ClaimPreference.build(list, 5_000).claim_options(within=["a"]) == {}


# ---------------------------------------------------------------------------
# Finding 11: Drain timeout & error handling gaps
# ---------------------------------------------------------------------------


def test_apply_taken_batch_checks_applied_step_error_and_records_totals() -> None:
    class Client:
        def __init__(self) -> None:
            self.completed: list[str] = []
            self.released: list[str] = []

        def complete_many(self, _pk: Any, jobs: Any, **_kwargs: Any) -> list[bytes]:
            self.completed.extend(j.id for j in jobs)
            return [b"OK"] * len(jobs)

        def release_many(self, _pk: Any, jobs: Any, **_kwargs: Any) -> list[bytes]:
            self.released.extend(j.id for j in jobs)
            return [b"OK"] * len(jobs)

    client = Client()
    workflow = FlowWorkflow(client, type="t")  # type: ignore[arg-type]
    workflow.state("queued", claim_payload=False, claim_record=False)(lambda _ctx: complete())
    drain = WorkerDrain()
    j_ok, j_err, j_unfin = _job("ok"), _job("step-err"), _job("running")
    held = drain.hold([j_ok, j_err, j_unfin], "queued")
    assert held.start(0)
    held.answer(0, complete())
    assert held.start(1)
    held.answer(1, AppliedWorkflowStep(j_err, None, RuntimeError("post-step-boom")))
    assert held.start(2)
    drain.begin("deploy")
    assert held.take()

    recorded: list[tuple[int, int]] = []
    with pytest.raises(RuntimeError, match="post-step-boom"):
        sync_apply_taken_batch(
            workflow,
            held,
            Settlement("w"),
            lambda done: recorded.append((done.applied, done.released)),
        )

    assert recorded == [(1, 1)]
    assert client.completed == ["ok"]
    assert client.released == ["running"]


def test_drain_preserves_terminal_and_done_task_errors_on_timeout() -> None:
    # Sync QueueFlowWorker: terminal error present + CloseTimeoutError on held batch
    gate = threading.Event()
    running = threading.Event()

    class Client:
        def __init__(self) -> None:
            self.released: list[str] = []

        def claim_flows(self, _type: str, **_kwargs: Any) -> list[ClaimedFlow]:
            return [_job("a")]

        def complete_jobs(self, jobs: Any, **_kwargs: Any) -> list[bytes]:
            return [b"OK"] * len(jobs)

        def release_many(self, _pk: Any, jobs: Any, **_kwargs: Any) -> list[bytes]:
            self.released.extend(j.id for j in jobs)
            return [b"OK"] * len(jobs)

    q_client = Client()
    q_worker = QueueFlowWorker(q_client, type="t", idle_sleep_s=0.001)  # type: ignore[arg-type]

    def slow_handler(_j: Any) -> None:
        running.set()
        gate.wait(5)

    try:
        q_worker.start(slow_handler)
        assert running.wait(5)
        q_worker._terminal_state.capture(RuntimeError("preexisting-queue-error"))
        with pytest.raises(RuntimeError, match="preexisting-queue-error"):
            q_worker.drain(timeout=0.03)
        assert q_client.released == ["a"]
    finally:
        gate.set()
        with contextlib.suppress(RuntimeError):
            q_worker.close()

    # AsyncWorkflow: worker 0 fails while worker 1 hangs past drain timeout.
    async def async_scenario() -> None:
        class AsyncClient:
            def __init__(self) -> None:
                self.batches = [[_job("fail")], [_job("hang")]]
                self.released: list[str] = []

            async def claim_flows(self, _type: str, **_kwargs: Any) -> list[ClaimedFlow]:
                await asyncio.sleep(0)
                return self.batches.pop(0) if self.batches else []

            claim_due = claim_flows

            async def release_many(self, _pk: Any, jobs: Any, **_kwargs: Any) -> list[bytes]:
                self.released.extend(j.id for j in jobs)
                return [b"OK"] * len(jobs)

        ac = AsyncClient()
        awf = AsyncWorkflow(
            ac,
            type="t",
            workers=2,
            on_error="raise",
            idle_sleep_s=0.001,
            claim_payload=False,
        )
        hang_started = asyncio.Event()

        @awf.state("queued")
        async def handler(ctx: Any) -> Any:
            if ctx.id == "fail":
                raise RuntimeError("worker-0-boom")
            hang_started.set()
            await asyncio.sleep(60)
            return complete()

        awf.start_workers()
        await asyncio.wait_for(hang_started.wait(), 5)
        await asyncio.sleep(0.02)
        with pytest.raises(RuntimeError, match="worker-0-boom"):
            await awf.drain(timeout=0.02)
        assert ac.released == ["hang"]
        await awf.close()

    asyncio.run(async_scenario())


def test_workflow_worker_drain_drains_all_pending_applies_on_error() -> None:
    workflow = FlowWorkflow(_ClaimRecorder(), type="t")  # type: ignore[arg-type]
    workflow.state("queued", claim_payload=False, claim_record=False)(lambda _ctx: complete())
    worker = WorkflowWorker(workflow, apply_async_depth=2)
    try:
        from ferricstore.workflow_types import WorkflowWorkerResult

        f1: Future[WorkflowWorkerResult] = Future()
        f1.set_exception(RuntimeError("first-apply-failed"))
        f2: Future[WorkflowWorkerResult] = Future()
        f2.set_result(WorkflowWorkerResult(applied=2, released=1))
        worker._pending_applies.append(f1)
        worker._pending_applies.append(f2)

        with pytest.raises(RuntimeError, match="first-apply-failed"):
            worker.drain(timeout=5)

        assert not worker._pending_applies
        assert worker.stats.applied == 2
        assert worker.stats.released == 1
    finally:
        worker.close()


# ---------------------------------------------------------------------------
# Finding 12: Zero-set fast path when prefer_partitions is unset
# ---------------------------------------------------------------------------


def test_queue_worker_claim_preference_options_fast_path() -> None:
    worker = QueueFlowWorker(
        _ClaimRecorder(),  # type: ignore[arg-type]
        type="t",
        partition_keys=["p1", "p2", "p3"],
    )
    assert worker._own_partitions == frozenset({"p1", "p2", "p3"})
    assert worker._claim_preference_options("p1", None) == {}
    assert worker._claim_preference_options(None, ["p1", "p2"]) == {}

    class _CountingWithin:
        def __init__(self) -> None:
            self.iterated = False

        def __len__(self) -> int:
            return 2

        def __getitem__(self, index: int) -> str:
            self.iterated = True
            return ["p1", "p2"][index]

        def __iter__(self) -> Any:
            self.iterated = True
            return iter(["p1", "p2"])

    within = _CountingWithin()
    assert ClaimPreference.build(list, None).claim_options(within=within) == {}  # type: ignore[arg-type]
    assert not within.iterated


# ---------------------------------------------------------------------------
# Finding 13: Facade parity for max_releases and prefer_partitions
# ---------------------------------------------------------------------------


def test_facade_install_policy_forwards_max_releases() -> None:
    class PolicyRecorder:
        def __init__(self) -> None:
            self.calls: list[tuple[str, dict[str, Any]]] = []

        def install_policy(self, type: str, **kwargs: Any) -> PolicySnapshot:
            self.calls.append((type, kwargs))
            return PolicySnapshot(type=type, generation=1, max_releases=kwargs.get("max_releases"))

    class AsyncPolicyRecorder(PolicyRecorder):
        async def install_policy(self, type: str, **kwargs: Any) -> PolicySnapshot:  # type: ignore[override]
            return super().install_policy(type, **kwargs)

    sync_client = PolicyRecorder()
    qc = QueueClient(sync_client)  # type: ignore[arg-type]
    qc.install_policy("jobs", max_releases=5)
    qc.queue(type="jobs").install_policy(max_releases=6)

    wc = WorkflowClient(sync_client)  # type: ignore[arg-type]
    wc.install_policy("wf", max_releases=7)
    wf = wc.workflow(type="wf")
    wf.state("queued")(lambda _ctx: complete())
    wf.install_policy(max_releases=8)

    assert [call[1]["max_releases"] for call in sync_client.calls] == [5, 6, 7, 8]

    async def async_scenario() -> None:
        async_client = AsyncPolicyRecorder()
        aqc = AsyncQueueClient(async_client)
        await aqc.install_policy("jobs", max_releases=9)
        await aqc.queue(type="jobs").install_policy(max_releases=10)

        awc = AsyncWorkflowClient(async_client)
        await awc.install_policy("wf", max_releases=11)
        awf = awc.workflow(type="wf", states=["queued"])
        awf.state("queued")(lambda _ctx: complete())
        await awf.install_policy(max_releases=12)

        assert [call[1]["max_releases"] for call in async_client.calls] == [9, 10, 11, 12]

    asyncio.run(async_scenario())


def test_async_queue_flow_and_async_queue_worker_forward_prefer_partitions() -> None:
    async def scenario() -> None:
        client = _AsyncClaimRecorder()
        queue_client = AsyncQueueClient(client)
        queue = queue_client.queue(type="jobs")

        with pytest.raises(ValueError, match="prefer_"):
            queue.worker(prefer_partitions="warm")
        with pytest.raises(ValueError, match="prefer_"):
            AsyncQueueFlow(client, type="jobs", prefer_window_ms=5_000)

        worker = queue.worker(
            prefer_partitions=["__flow_auto__:1"],
            prefer_window_ms=5_000,
        )
        await worker.run_once(lambda _j: None)
        assert client.claims[0]["prefer_partitions"] == ["__flow_auto__:1"]
        assert client.claims[0]["prefer_window_ms"] == 5_000
        await worker.close()

    asyncio.run(scenario())


# ---------------------------------------------------------------------------
# Post-audit polish regressions (1-5)
# ---------------------------------------------------------------------------


def test_preferred_claim_compaction_observes_downgrade_inside_transport_lock() -> None:
    claim_args = (
        "FLOW.CLAIM_DUE",
        "jobs",
        "WORKER",
        "w1",
        "LEASE_MS",
        30_000,
        "LIMIT",
        10,
        "PARTITION",
        "ANY",
        "PREFER_PARTITIONS",
        1,
        "warm",
        "RETURN",
        "JOBS_COMPACT",
    )
    server = _FakeNativeClaimServer(claim_preference=True)
    try:
        # Sync ProtocolAdapter: capability downgraded while waiting for _lock.
        sync_adapter = ProtocolAdapter("127.0.0.1", server.port, timeout=2.0)
        try:
            assert sync_adapter._claim_preference is True
            done_event = threading.Event()
            error_box: list[Exception] = []

            def run_claim() -> None:
                try:
                    assert sync_adapter.execute_command(*claim_args) == []
                except Exception as exc:  # pragma: no cover - diagnostic
                    error_box.append(exc)
                finally:
                    done_event.set()

            with sync_adapter._lock:
                thread = threading.Thread(target=run_claim)
                thread.start()
                # Allow thread to pass _ensure_connected() and block on _lock.
                time.sleep(0.03)
                sync_adapter._claim_preference = False
            thread.join(5)
            assert done_event.is_set()
            assert not error_box
            assert len(server.received_claims) == 1
            flags, body = server.received_claims[0]
            assert flags == 0
            decoded, rest = decode_value(body)
            assert rest == b""
            assert isinstance(decoded, dict)
            assert decoded[b"prefer_partitions"] == [b"warm"]
        finally:
            sync_adapter.close()

        # Async AsyncProtocolAdapter: capability downgraded while waiting for _write_lock.
        async def async_scenario() -> None:
            server.received_claims.clear()
            async_adapter = AsyncProtocolAdapter("127.0.0.1", server.port, timeout=2.0)
            try:
                await async_adapter._ensure_connected()
                assert async_adapter._claim_preference is True
                async with async_adapter._write_lock:
                    task = asyncio.create_task(async_adapter.execute_command(*claim_args))
                    await asyncio.sleep(0.02)
                    async_adapter._claim_preference = False
                assert await task == []
                assert len(server.received_claims) == 1
                flags, body = server.received_claims[0]
                assert flags == 0
                decoded, rest = decode_value(body)
                assert rest == b""
                assert isinstance(decoded, dict)
                assert decoded[b"prefer_partitions"] == [b"warm"]
            finally:
                await async_adapter.close()

        asyncio.run(async_scenario())
    finally:
        server.close()


def test_raw_preferred_claim_without_return_uses_typed_map_not_compact_zero() -> None:
    assert _compact_return_mode(None) is None
    assert (
        _compact_flow_claim_due_payload(
            {
                "type": "jobs",
                "worker": "w1",
                "lease_ms": 30_000,
                "limit": 10,
                "partition_key": "ANY",
                "prefer_partitions": ["warm"],
            },
            preference=True,
        )
        is None
    )

    raw_claim_args = (
        "FLOW.CLAIM_DUE",
        "jobs",
        "WORKER",
        "w1",
        "LEASE_MS",
        30_000,
        "LIMIT",
        10,
        "PARTITION",
        "ANY",
        "PREFER_PARTITIONS",
        1,
        "warm",
    )
    server = _FakeNativeClaimServer(claim_preference=True)
    try:
        sync_adapter = ProtocolAdapter("127.0.0.1", server.port, timeout=2.0)
        try:
            assert sync_adapter.execute_command(*raw_claim_args) == []
            assert len(server.received_claims) == 1
            flags, body = server.received_claims[0]
            assert flags == 0
            decoded, rest = decode_value(body)
            assert rest == b""
            assert isinstance(decoded, dict)
            assert decoded[b"prefer_partitions"] == [b"warm"]
        finally:
            sync_adapter.close()

        async def async_scenario() -> None:
            server.received_claims.clear()
            async_adapter = AsyncProtocolAdapter("127.0.0.1", server.port, timeout=2.0)
            try:
                assert await async_adapter.execute_command(*raw_claim_args) == []
                assert len(server.received_claims) == 1
                flags, body = server.received_claims[0]
                assert flags == 0
                decoded, rest = decode_value(body)
                assert rest == b""
                assert isinstance(decoded, dict)
                assert decoded[b"prefer_partitions"] == [b"warm"]
            finally:
                await async_adapter.close()

        asyncio.run(async_scenario())
    finally:
        server.close()


def test_cancelled_async_drain_does_not_evict_failed_worker_tasks() -> None:
    async def scenario() -> None:
        # AsyncWorkflow: worker 0 fails, worker 1 hangs; cancelling drain preserves task 0.
        gate = asyncio.Event()
        hang_started = asyncio.Event()

        class WorkflowClientFake:
            def __init__(self) -> None:
                self.batches = [[_job("fail")], [_job("hang")]]

            async def claim_flows(self, _type: str, **_kwargs: Any) -> list[ClaimedFlow]:
                await asyncio.sleep(0)
                return self.batches.pop(0) if self.batches else []

            claim_due = claim_flows

            async def release_many(self, _pk: Any, jobs: Any, **_kwargs: Any) -> list[bytes]:
                return [b"OK"] * len(jobs)

            async def complete_many(self, _pk: Any, jobs: Any, **_kwargs: Any) -> list[bytes]:
                return [b"OK"] * len(jobs)

        awf = AsyncWorkflow(
            WorkflowClientFake(),
            type="t",
            workers=2,
            on_error="raise",
            idle_sleep_s=0.001,
            claim_payload=False,
        )

        @awf.state("queued")
        async def wf_handler(ctx: Any) -> Any:
            if ctx.id == "fail":
                raise RuntimeError("wf-worker-0-err")
            hang_started.set()
            await gate.wait()
            return complete()

        awf.start_workers()
        await asyncio.wait_for(hang_started.wait(), 5)
        await asyncio.sleep(0.02)
        drain_task = asyncio.create_task(awf.drain(timeout=5))
        await asyncio.sleep(0.02)
        drain_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await drain_task
        # Failed task was NOT evicted when drain() was cancelled.
        assert len(awf._tasks) == 2
        gate.set()
        with pytest.raises(RuntimeError, match="wf-worker-0-err"):
            await awf.close()

        # AsyncQueueFlow: worker 0 fails, worker 1 hangs; cancelling drain preserves worker 0.
        q_gate = asyncio.Event()
        q_hang_started = asyncio.Event()

        class QueueClientFake(WorkflowClientFake):
            async def complete_jobs(self, jobs: Any, **_kwargs: Any) -> list[bytes]:
                return [b"OK"] * len(jobs)

        qf = AsyncQueueFlow(
            QueueClientFake(),
            type="t",
            workers=2,
            on_error="raise",
            idle_sleep_s=0.001,
        )

        async def q_handler(held: Any) -> None:
            if held.id == "fail":
                raise RuntimeError("q-worker-0-err")
            q_hang_started.set()
            await q_gate.wait()

        qf.start(q_handler)
        await asyncio.wait_for(q_hang_started.wait(), 5)
        await asyncio.sleep(0.02)
        q_drain_task = asyncio.create_task(qf.drain(timeout=5))
        await asyncio.sleep(0.02)
        q_drain_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await q_drain_task
        assert len(qf._workers) == 2
        assert len(qf._tasks) == 2
        q_gate.set()
        with pytest.raises(RuntimeError, match="q-worker-0-err"):
            await qf.close()

    asyncio.run(scenario())


def test_async_apply_taken_batch_records_true_applied_count_on_step_error() -> None:
    async def scenario() -> None:
        class Client:
            def __init__(self) -> None:
                self.completed: list[str] = []
                self.released: list[str] = []

            async def complete_many(self, _pk: Any, jobs: Any, **_kwargs: Any) -> list[bytes]:
                self.completed.extend(j.id for j in jobs)
                return [b"OK"] * len(jobs)

            async def release_many(self, _pk: Any, jobs: Any, **_kwargs: Any) -> list[bytes]:
                self.released.extend(j.id for j in jobs)
                return [b"OK"] * len(jobs)

        client = Client()
        workflow = AsyncWorkflow(client, type="t", claim_payload=False)
        workflow.state("queued")(lambda _ctx: complete())
        drain = WorkerDrain()
        j_ok = _job("ok")
        j_err = _job("step-err")
        j_parked = _job("parked")
        j_running = _job("running")
        held = drain.hold([j_ok, j_err, j_parked, j_running], "queued")
        assert held.start(0)
        held.answer(0, complete())
        assert held.start(1)
        held.answer(1, AppliedWorkflowStep(j_err, None, RuntimeError("async-post-step")))
        assert held.start(2)
        held.answer(2, AppliedWorkflowStep(j_parked, None, None, parked=True))
        assert held.start(3)
        drain.begin("deploy")
        assert held.take()

        recorded: list[tuple[int, int]] = []
        with pytest.raises(RuntimeError, match="async-post-step"):
            await async_apply_taken_batch(
                workflow,
                held,
                Settlement("w"),
                lambda done: recorded.append((done.applied, done.released)),
            )

        assert recorded == [(2, 1)]
        assert client.completed == ["ok"]
        assert client.released == ["running"]

    asyncio.run(scenario())


@pytest.mark.parametrize("fatal_exc", [KeyboardInterrupt, SystemExit])
def test_sync_drain_does_not_swallow_keyboard_interrupt_or_system_exit(
    fatal_exc: type[BaseException],
) -> None:
    from ferricstore.worker_models import QueueFlowWorkerResult
    from ferricstore.workflow_types import WorkflowWorkerResult

    q_worker = QueueFlowWorker(_ClaimRecorder(), type="t", complete_async_depth=1)  # type: ignore[arg-type]
    try:
        qf: Future[QueueFlowWorkerResult] = Future()
        qf.set_exception(fatal_exc())
        q_worker._pending_completions.append(qf)
        with pytest.raises(fatal_exc):
            q_worker.drain(timeout=5)
    finally:
        q_worker.close()

    wf = FlowWorkflow(_ClaimRecorder(), type="t")  # type: ignore[arg-type]
    wf.state("queued", claim_payload=False, claim_record=False)(lambda _ctx: complete())
    wf_worker = WorkflowWorker(wf, apply_async_depth=1)
    try:
        wf_f: Future[WorkflowWorkerResult] = Future()
        wf_f.set_exception(fatal_exc())
        wf_worker._pending_applies.append(wf_f)
        with pytest.raises(fatal_exc):
            wf_worker.drain(timeout=5)
    finally:
        wf_worker.close()
