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


def _sync_fused_adapter(
    response_tuple: tuple[object, object],
    *,
    captured_kwargs: dict[str, object],
) -> object:
    from ferricstore import ProtocolAdapter
    from ferricstore.protocol_constants import ProtocolResponse

    adapter = object.__new__(ProtocolAdapter)
    adapter._compact_response_codecs = {
        _OP_FLOW_COMPLETE_AND_CLAIM: "flow_complete_and_claim_v1",
    }
    adapter._claim_preference = False
    adapter._compact_pipeline = False
    adapter.compression = "none"
    adapter.max_pending_request_bytes = 1024 * 1024
    adapter.max_batch_items = 1000

    def ensure_connected() -> None:
        return None

    def request(
        opcode: int,
        lane_id: int,
        payload: object,
        flags: int = 0,
        **kwargs: object,
    ) -> ProtocolResponse:
        captured_kwargs.clear()
        captured_kwargs.update(opcode=opcode, lane_id=lane_id, flags=flags, **kwargs)
        return ProtocolResponse(lane_id, opcode, 1, flags, 0, response_tuple)

    adapter._ensure_connected = ensure_connected  # type: ignore[method-assign]
    adapter._request = request  # type: ignore[method-assign]
    adapter._request_on_lane = request  # type: ignore[method-assign]
    adapter._response_value = lambda resp: resp.value  # type: ignore[method-assign]
    return adapter


def _async_fused_adapter(
    response_tuple: tuple[object, object],
    *,
    captured_kwargs: dict[str, object],
) -> object:
    from ferricstore import AsyncProtocolAdapter
    from ferricstore.protocol_constants import ProtocolResponse

    adapter = object.__new__(AsyncProtocolAdapter)
    adapter._compact_response_codecs = {
        _OP_FLOW_COMPLETE_AND_CLAIM: "flow_complete_and_claim_v1",
    }
    adapter._claim_preference = False
    adapter._compact_pipeline = False
    adapter.compression = "none"
    adapter.max_pending_request_bytes = 1024 * 1024
    adapter.max_batch_items = 1000

    async def ensure_connected() -> None:
        return None

    async def request(
        opcode: int,
        lane_id: int,
        payload: object,
        flags: int = 0,
        **kwargs: object,
    ) -> ProtocolResponse:
        captured_kwargs.clear()
        captured_kwargs.update(opcode=opcode, lane_id=lane_id, flags=flags, **kwargs)
        return ProtocolResponse(lane_id, opcode, 1, flags, 0, response_tuple)

    adapter._ensure_connected = ensure_connected  # type: ignore[method-assign]
    adapter._request = request  # type: ignore[method-assign]
    adapter._request_on_lane = request  # type: ignore[method-assign]
    adapter._response_value = lambda resp: resp.value  # type: ignore[method-assign]
    return adapter


def test_sync_fused_complete_and_claim_preserves_claimed_partial_errors_and_wait_s() -> None:
    import math

    import pytest

    from ferricstore import ClaimedFlow, FlowClient
    from ferricstore.errors import StaleLeaseError

    job1 = ClaimedFlow("job-1", b"lease-1", 1, partition_key="p1")
    job2 = ClaimedFlow("job-2", b"lease-2", 2, partition_key="p1")
    next_row = [b"job-3", b"p1", b"lease-3", 3]

    # (a) Completion raises StaleLeaseError while claim succeeds -> error.claimed preserved.
    captured: dict[str, object] = {}
    adapter = _sync_fused_adapter(
        (StaleLeaseError("ERR stale flow lease"), [next_row]),
        captured_kwargs=captured,
    )
    client = FlowClient(adapter)  # type: ignore[arg-type]
    with pytest.raises(StaleLeaseError) as exc_info:
        client.complete_flows_and_claim_flows([job1], type="mail", worker="w1", block_ms=5_000)
    assert exc_info.value.claimed is not None
    assert [job.id for job in exc_info.value.claimed] == ["job-3"]
    assert captured["opcode"] == _OP_FLOW_COMPLETE_AND_CLAIM
    assert captured["wait_s"] == 5.0

    # (b) Partial completion failure + claim limit_exhausted -> completion failure NOT swallowed!
    limit_err = GovernanceError("Governance credits exhausted for flow-running:mail/queued")
    assert limit_is_full(limit_err)
    adapter_partial = _sync_fused_adapter(
        ([b"OK", [b"error", b"ERR stale flow lease"]], limit_err),
        captured_kwargs=captured,
    )
    client_partial = FlowClient(adapter_partial)  # type: ignore[arg-type]
    with pytest.raises(StaleLeaseError) as partial_info:
        client_partial.complete_flows_and_claim_flows(
            [job1, job2], type="mail", worker="w1", block_ms=0
        )
    assert partial_info.value.claimed == []
    assert captured["wait_s"] == math.inf


def test_async_fused_complete_and_claim_preserves_claimed_partial_errors_and_wait_s() -> None:
    import asyncio
    import math

    import pytest

    from ferricstore import AsyncFlowClient, AsyncQueueFlowWorker, ClaimedFlow
    from ferricstore.errors import StaleLeaseError

    job1 = ClaimedFlow("job-1", b"lease-1", 1, partition_key="p1")
    job2 = ClaimedFlow("job-2", b"lease-2", 2, partition_key="p1")
    next_row = [b"job-3", b"p1", b"lease-3", 3]

    async def scenario() -> None:
        # (a) Completion error + claim success -> error.claimed preserved.
        captured: dict[str, object] = {}
        adapter = _async_fused_adapter(
            (StaleLeaseError("ERR stale flow lease"), [next_row]),
            captured_kwargs=captured,
        )
        client = AsyncFlowClient(adapter)  # type: ignore[arg-type]
        with pytest.raises(StaleLeaseError) as exc_info:
            await client.complete_flows_and_claim_flows(
                [job1], type="mail", worker="w1", block_ms=2_500
            )
        assert exc_info.value.claimed is not None
        assert [job.id for job in exc_info.value.claimed] == ["job-3"]
        assert captured["opcode"] == _OP_FLOW_COMPLETE_AND_CLAIM
        assert captured["wait_s"] == 2.5

        # (b) Partial completion failure + claim limit_exhausted -> failure NOT swallowed!
        limit_err = GovernanceError("Governance credits exhausted for flow-running:mail/queued")
        adapter_partial = _async_fused_adapter(
            ([b"OK", [b"error", b"ERR stale flow lease"]], limit_err),
            captured_kwargs=captured,
        )
        client_partial = AsyncFlowClient(adapter_partial)  # type: ignore[arg-type]
        with pytest.raises(StaleLeaseError) as partial_info:
            await client_partial.complete_flows_and_claim_flows(
                [job1, job2], type="mail", worker="w1", block_ms=0
            )
        assert partial_info.value.claimed == []
        assert captured["wait_s"] == math.inf

        # (c) AsyncQueueFlowWorker with fused StaleLeaseError does NOT crash and processes claimed!
        from ferricstore import AsyncProtocolAdapter
        from ferricstore.protocol_constants import ProtocolResponse

        class _WorkerAdapter(AsyncProtocolAdapter):
            def __init__(self) -> None:
                super().__init__()
                self._compact_response_codecs = {
                    _OP_FLOW_COMPLETE_AND_CLAIM: "flow_complete_and_claim_v1",
                }
                self._claim_preference = False
                self._compact_pipeline = False
                self.compression = "none"
                self.max_pending_request_bytes = 1024 * 1024
                self.max_batch_items = 1000
                self.claimed_once = False
                self.completed_ids: list[str] = []

            async def _ensure_connected(self) -> None:
                return None

            async def execute_command(self, *args: object) -> object:
                if args[0] == "FLOW.CLAIM_DUE":
                    if not self.claimed_once:
                        self.claimed_once = True
                        return [[b"job-1", b"p1", b"lease-1", 1]]
                    worker.stop()
                    return []
                if args[0] == "FLOW.COMPLETE_MANY":
                    idx = args.index("ITEMS")
                    self.completed_ids.append(str(args[idx + 1]))
                    return [b"OK"]
                raise AssertionError(f"unexpected command {args[0]!r}")

            async def _request(  # type: ignore[override]
                self, opcode: int, lane_id: int, payload: object, flags: int = 0, **kwargs: object
            ) -> ProtocolResponse:
                assert opcode == _OP_FLOW_COMPLETE_AND_CLAIM
                return ProtocolResponse(
                    lane_id,
                    opcode,
                    1,
                    flags,
                    0,
                    (StaleLeaseError("ERR stale flow lease"), [[b"job-2", b"p1", b"lease-2", 2]]),
                )

            def _response_value(self, response: ProtocolResponse) -> object:
                return response.value

        worker_adapter = _WorkerAdapter()
        worker_client = AsyncFlowClient(worker_adapter)
        seen: list[str] = []
        worker = AsyncQueueFlowWorker(
            worker_client,
            type="mail",
            batch_size=1,
            fuse_complete_claim=True,
            idle_sleep_s=0.001,
            lease_renewal=False,
        )

        async def handle(job: ClaimedFlow) -> None:
            seen.append(job.id)
            if job.id == "job-2":
                worker.stop()
            return None

        await worker.run(handle)
        await worker.close()
        assert seen == ["job-1", "job-2"]
        assert worker_adapter.completed_ids == ["job-2"]
        assert (worker.stats.claimed, worker.stats.completed, worker.stats.lost) == (2, 1, 1)

    asyncio.run(scenario())


def test_unfused_sequential_fallback_preserves_batch_results_sync_and_async() -> None:
    import asyncio

    import pytest

    from ferricstore import (
        AsyncFlowClient,
        AsyncProtocolAdapter,
        ClaimedFlow,
        FlowClient,
        ProtocolAdapter,
    )
    from ferricstore.errors import StaleLeaseError

    job1 = ClaimedFlow("job-1", b"lease-1", 1, partition_key="p1")
    job2 = ClaimedFlow("job-2", b"lease-2", 2, partition_key="p1")
    limit_err = GovernanceError("Governance credits exhausted for flow-running:mail/queued")

    # Sync unfused sequential fallback (no 0x025C advertised, FLOW.COMPLETE_MANY has custom payload)
    sync_adapter = object.__new__(ProtocolAdapter)
    sync_adapter._compact_response_codecs = {}
    sync_adapter._compact_pipeline = False
    sync_adapter.compression = "none"
    sync_adapter.max_pending_request_bytes = 1024 * 1024
    sync_adapter.max_batch_items = 1000

    def sync_exec(*args: object) -> object:
        if args[0] == "FLOW.COMPLETE_MANY":
            return [b"OK", [b"error", b"ERR stale flow lease"]]
        if args[0] == "FLOW.CLAIM_DUE":
            raise limit_err
        raise AssertionError(f"unexpected {args[0]!r}")

    sync_adapter.execute_command = sync_exec  # type: ignore[method-assign]
    with pytest.raises(StaleLeaseError):
        FlowClient(sync_adapter).complete_flows_and_claim_flows(
            [job1, job2], type="mail", worker="w1"
        )

    # Async unfused sequential fallback
    async def run_async() -> None:
        async_adapter = object.__new__(AsyncProtocolAdapter)
        async_adapter._compact_response_codecs = {}
        async_adapter._compact_pipeline = False
        async_adapter.compression = "none"
        async_adapter.max_pending_request_bytes = 1024 * 1024
        async_adapter.max_batch_items = 1000

        async def async_exec(*args: object) -> object:
            if args[0] == "FLOW.COMPLETE_MANY":
                return [b"OK", [b"error", b"ERR stale flow lease"]]
            if args[0] == "FLOW.CLAIM_DUE":
                raise limit_err
            raise AssertionError(f"unexpected {args[0]!r}")

        async_adapter.execute_command = async_exec  # type: ignore[method-assign]
        with pytest.raises(StaleLeaseError):
            await AsyncFlowClient(async_adapter).complete_flows_and_claim_flows(
                [job1, job2], type="mail", worker="w1"
            )

    asyncio.run(run_async())


def test_native_pipeline_forwards_summed_wait_s_sync_and_async() -> None:
    import asyncio
    from concurrent.futures import Future

    from ferricstore import AsyncProtocolAdapter, ProtocolAdapter
    from ferricstore.protocol_constants import _OP_PIPELINE, ProtocolResponse

    pipeline_cmds = [
        ("FLOW.SCHEDULE.FIRE_DUE", "BLOCK", 2_000),
        ("FLOW.CLAIM_DUE", "mail", "WORKER", "w1", "RETURN", "RECORD", "BLOCK", 3_000),
    ]

    # Sync _execute_batch native PIPELINE sums wait_s across blocking commands.
    sync_captured: dict[str, object] = {}
    sync_adapter = object.__new__(ProtocolAdapter)
    sync_adapter._compact_response_codecs = {}
    sync_adapter._compact_pipeline = False
    sync_adapter.compression = "none"
    sync_adapter.max_pending_request_bytes = 1024 * 1024
    sync_adapter.max_batch_items = 1000

    def sync_request(
        opcode: int, lane_id: int, payload: object, flags: int = 0, **kwargs: object
    ) -> ProtocolResponse:
        sync_captured.clear()
        sync_captured.update(opcode=opcode, **kwargs)
        return ProtocolResponse(lane_id, opcode, 1, flags, 0, [["ok", b"v1"], ["ok", b"v2"]])

    sync_adapter._request = sync_request  # type: ignore[method-assign]
    sync_adapter._response_value = lambda resp: resp.value  # type: ignore[method-assign]
    assert sync_adapter.execute_batch(pipeline_cmds) == [b"v1", b"v2"]
    assert sync_captured["opcode"] == _OP_PIPELINE
    assert sync_captured["wait_s"] == 5.0

    # Sync _submit_batch / submit_commands native PIPELINE sums wait_s.
    submit_captured: dict[str, object] = {}

    def sync_submit(
        opcode: int, lane_id: int, payload: object, flags: int = 0, **kwargs: object
    ) -> tuple[int, Future[ProtocolResponse]]:
        submit_captured.clear()
        submit_captured.update(opcode=opcode, **kwargs)
        fut: Future[ProtocolResponse] = Future()
        fut.set_result(
            ProtocolResponse(lane_id, opcode, 1, flags, 0, [["ok", b"v1"], ["ok", b"v2"]])
        )
        return 1, fut

    sync_adapter._submit_request = sync_submit  # type: ignore[method-assign]
    assert sync_adapter.submit_batch(pipeline_cmds).result(1) == [
        b"v1",
        b"v2",
    ]
    assert submit_captured["opcode"] == _OP_PIPELINE
    assert submit_captured["wait_s"] == 5.0

    # Async _execute_batch native PIPELINE sums wait_s.
    async def run_async() -> None:
        async_captured: dict[str, object] = {}
        async_adapter = object.__new__(AsyncProtocolAdapter)
        async_adapter._compact_response_codecs = {}
        async_adapter._compact_pipeline = False
        async_adapter.compression = "none"
        async_adapter.max_pending_request_bytes = 1024 * 1024
        async_adapter.max_batch_items = 1000

        async def async_request(
            opcode: int, lane_id: int, payload: object, flags: int = 0, **kwargs: object
        ) -> ProtocolResponse:
            async_captured.clear()
            async_captured.update(opcode=opcode, **kwargs)
            return ProtocolResponse(lane_id, opcode, 1, flags, 0, [["ok", b"v1"], ["ok", b"v2"]])

        async_adapter._request = async_request  # type: ignore[method-assign]
        async_adapter._response_value = lambda resp: resp.value  # type: ignore[method-assign]
        assert await async_adapter.execute_batch(pipeline_cmds) == [
            b"v1",
            b"v2",
        ]
        assert async_captured["opcode"] == _OP_PIPELINE
        assert async_captured["wait_s"] == 5.0

    asyncio.run(run_async())


def test_topology_multi_shard_single_item_refusal_preserves_sibling_results() -> None:
    import asyncio
    from types import SimpleNamespace

    import pytest

    from ferricstore import AsyncTopologyProtocolAdapterPool, TopologyProtocolAdapterPool
    from ferricstore.batch_core import SyncFanoutExecutor
    from ferricstore.errors import StaleLeaseError
    from ferricstore.protocol_planning import prepare_protocol_command

    class _SyncShardAdapter:
        def __init__(self, fail: bool) -> None:
            self.fail = fail

        def execute_batch(self, commands: list[tuple[object, ...]]) -> list[object]:
            if self.fail:
                raise StaleLeaseError("ERR stale flow lease")
            return [b"OK"] * len(commands)

    shard1 = _SyncShardAdapter(fail=True)
    shard2 = _SyncShardAdapter(fail=False)
    pool = object.__new__(TopologyProtocolAdapterPool)
    pool._batch_fanout = SyncFanoutExecutor()
    pool._prepare_routed_batch = lambda cmds: (  # type: ignore[method-assign]
        [
            (SimpleNamespace(adapter=shard1, lane_id=None), prepare_protocol_command(cmds[0])),
            (SimpleNamespace(adapter=shard2, lane_id=None), prepare_protocol_command(cmds[1])),
        ],
        [],
    )
    pool._release_adapter_lease = lambda _lease: None  # type: ignore[method-assign]
    try:
        with pytest.raises(StaleLeaseError) as exc_info:
            pool.execute_batch([("PING",), ("PING",)])
        assert exc_info.value.results is not None
        assert isinstance(exc_info.value.results[0], StaleLeaseError)
        assert exc_info.value.results[1] == b"OK"
    finally:
        pool._batch_fanout.close()

    class _AsyncShardAdapter:
        def __init__(self, fail: bool) -> None:
            self.fail = fail

        async def execute_batch(self, commands: list[tuple[object, ...]]) -> list[object]:
            if self.fail:
                raise StaleLeaseError("ERR stale flow lease")
            return [b"OK"] * len(commands)

    async def run_async() -> None:
        a_shard1 = _AsyncShardAdapter(fail=True)
        a_shard2 = _AsyncShardAdapter(fail=False)
        async_pool = object.__new__(AsyncTopologyProtocolAdapterPool)

        async def prepare(cmds: list[tuple[object, ...]]) -> tuple[object, list[object]]:
            return (
                [
                    (
                        SimpleNamespace(adapter=a_shard1, lane_id=None),
                        prepare_protocol_command(cmds[0]),
                    ),
                    (
                        SimpleNamespace(adapter=a_shard2, lane_id=None),
                        prepare_protocol_command(cmds[1]),
                    ),
                ],
                [],
            )

        async_pool._prepare_routed_batch = prepare  # type: ignore[method-assign]
        async_pool._release_adapter_lease = lambda _lease: None  # type: ignore[method-assign]
        with pytest.raises(StaleLeaseError) as a_exc:
            await async_pool.execute_batch([("PING",), ("PING",)])
        assert a_exc.value.results is not None
        assert isinstance(a_exc.value.results[0], StaleLeaseError)
        assert a_exc.value.results[1] == b"OK"

    asyncio.run(run_async())
