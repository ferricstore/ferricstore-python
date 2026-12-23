"""Claims that take Flows of some partitions first (ferricstore2 ADR-050)."""

from __future__ import annotations

import asyncio
import struct
from concurrent.futures import Future
from typing import Any

import pytest

from ferricstore import AsyncFlowClient, ClaimedFlow, FlowClient, FlowWorkflow
from ferricstore.async_worker import AsyncQueueFlowWorker, AsyncWorkflow
from ferricstore.flow_routing import flow_command_route_keys
from ferricstore.protocol_commands import build_protocol_command
from ferricstore.protocol_constants import (
    _FLAG_CUSTOM_PAYLOAD,
    _OP_FLOW_COMPLETE_AND_CLAIM,
    _OP_FLOW_COMPLETE_MANY,
    _OP_FLOW_PUSH_BATCH,
)
from ferricstore.protocol_flow_codec import _compact_flow_claim_due_payload
from ferricstore.protocol_push import (
    _try_complete_and_claim_payload,
    sync_open_push_subscription,
)
from ferricstore.protocol_push_async import async_open_push_subscription
from ferricstore.worker import QueueFlowWorker
from ferricstore.workflow import complete

PREFERENCE = ("PREFER_PARTITIONS", 2, "warm", b"next", "PREFER_WINDOW_MS", 5_000)


class RecordingExecutor:
    def __init__(self, response: Any = None) -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.response = [] if response is None else response

    def execute_command(self, *args: Any) -> Any:
        self.calls.append(args)
        return self.response

    def submit_command(self, *args: Any) -> Future[Any]:
        future: Future[Any] = Future()
        future.set_result(self.execute_command(*args))
        return future

    def execute_batch(self, commands: list[tuple[Any, ...]]) -> list[Any]:
        self.calls.extend(commands)
        return [b"OK", []]

    def submit_commands(self, commands: list[tuple[Any, ...]]) -> list[Future[Any]]:
        futures: list[Future[Any]] = [Future(), Future()]
        for future, answer in zip(futures, self.execute_batch(commands), strict=True):
            future.set_result(answer)
        return futures


class AsyncRecordingExecutor(RecordingExecutor):
    async def execute_command(self, *args: Any) -> Any:  # type: ignore[override]
        self.calls.append(args)
        return self.response

    async def execute_batch(self, commands: list[tuple[Any, ...]]) -> list[Any]:  # type: ignore[override]
        self.calls.extend(commands)
        return [b"OK", []]


def job(id: str = "a") -> ClaimedFlow:
    return ClaimedFlow(id=id, partition_key="warm", lease_token=b"lease", fencing_token=1)


def preference(call: tuple[Any, ...]) -> tuple[Any, ...]:
    """What the claim said it prefers, in the text form."""
    if "PREFER_PARTITIONS" not in call:
        return ()
    start = call.index("PREFER_PARTITIONS")
    end = start + 2 + call[start + 1]
    window = call[end : end + 2] if call[end : end + 1] == ("PREFER_WINDOW_MS",) else ()
    return (*call[start:end], *window)


CLAIM = {"worker": "w", "partition_key": "ANY"}
PREFER = {"prefer_partitions": ["warm", b"next"], "prefer_window_ms": 5_000}


@pytest.mark.parametrize(
    "claim",
    [
        lambda client: client.claim_due("t", **CLAIM, **PREFER),
        lambda client: client.claim_due_future("t", **CLAIM, **PREFER).result(),
        lambda client: client.claim_flows("t", **CLAIM, **PREFER),
        lambda client: client.claim_flows_future("t", **CLAIM, **PREFER).result(),
        lambda client: client.reclaim("t", **CLAIM, **PREFER),
        lambda client: client.complete_flows_and_claim_flows([], type="t", **CLAIM, **PREFER),
        lambda client: client.complete_flows_and_claim_flows([job()], type="t", **CLAIM, **PREFER),
        lambda client: client.submit_complete_flows_and_claim_flows(
            [job()], type="t", **CLAIM, **PREFER
        )[1].result(),
    ],
)
def test_every_claim_names_what_it_prefers(claim: Any) -> None:
    executor = RecordingExecutor()
    claim(FlowClient(executor))
    assert preference(executor.calls[-1]) == PREFERENCE


@pytest.mark.parametrize(
    "claim",
    [
        lambda client: client.claim_due("t", **CLAIM, **PREFER),
        lambda client: client.claim_flows("t", **CLAIM, **PREFER),
        lambda client: client.reclaim("t", **CLAIM, **PREFER),
        lambda client: client.complete_flows_and_claim_flows([], type="t", **CLAIM, **PREFER),
        lambda client: client.complete_flows_and_claim_flows([job()], type="t", **CLAIM, **PREFER),
    ],
)
def test_every_async_claim_names_what_it_prefers(claim: Any) -> None:
    executor = AsyncRecordingExecutor()
    asyncio.run(claim(AsyncFlowClient(executor)))
    assert preference(executor.calls[-1]) == PREFERENCE


def test_a_claim_that_prefers_nothing_is_the_claim_it_was() -> None:
    executor = RecordingExecutor()
    client = FlowClient(executor)
    client.claim_flows("t", **CLAIM)
    client.claim_flows("t", **CLAIM, prefer_partitions=[])
    client.claim_flows("t", **CLAIM, prefer_partitions=[], prefer_window_ms=5_000)
    assert executor.calls[0] == executor.calls[1] == executor.calls[2]
    client.claim_flows("t", **CLAIM, prefer_partitions=["warm"])
    assert preference(executor.calls[3]) == ("PREFER_PARTITIONS", 1, "warm")


@pytest.mark.parametrize(
    "options",
    [
        {"prefer_partitions": "warm"},
        {"prefer_partitions": [""]},
        {"prefer_partitions": [7]},
        {"prefer_partitions": ["warm"], "prefer_window_ms": 0},
        {"prefer_partitions": ["warm"], "prefer_window_ms": True},
        {"prefer_window_ms": 5_000},
    ],
)
def test_a_preference_that_cannot_be_one_is_refused(options: dict[str, Any]) -> None:
    executor = RecordingExecutor()
    client = FlowClient(executor)
    for claim in (client.claim_flows, client.reclaim):
        with pytest.raises(ValueError, match="prefer_"):
            claim("t", **CLAIM, **options)
    assert executor.calls == []


# --- the native protocol -------------------------------------------------


def test_a_preference_goes_out_as_a_map_an_older_server_can_refuse_by_name() -> None:
    for command, extra in (("FLOW.CLAIM_DUE", ()), ("FLOW.RECLAIM", ("NOW", 1))):
        built = build_protocol_command(
            command, "t", "WORKER", "w", "LEASE_MS", 30_000, "LIMIT", 1, *extra,
            "PARTITION", "ANY", *PREFERENCE, "RETURN", "JOBS_COMPACT",
        )  # fmt: skip
        assert built.flags == 0
        assert isinstance(built.payload, dict)
        assert built.payload["prefer_partitions"] == ["warm", b"next"]
        assert built.payload["prefer_window_ms"] == 5_000
        assert built.payload["partition_key"] == "ANY"


def test_a_preference_does_not_move_a_claim_to_another_node() -> None:
    claim = ("t", "WORKER", "w", "PARTITIONS", 2, "p", "q")
    preferring = (*claim, "PREFER_PARTITIONS", 1, "q", "RETURN", "JOBS_COMPACT")
    assert flow_command_route_keys("FLOW.CLAIM_DUE", claim)
    assert flow_command_route_keys("FLOW.CLAIM_DUE", preferring) == flow_command_route_keys(
        "FLOW.CLAIM_DUE", claim
    )
    first = ("t", "WORKER", "w", "PREFER_PARTITIONS", 1, "PARTITION", "PARTITION", "p")
    assert flow_command_route_keys("FLOW.CLAIM_DUE", first) == flow_command_route_keys(
        "FLOW.CLAIM_DUE", ("t", "WORKER", "w", "PARTITION", "p")
    )


def _bin(data: bytes) -> bytes:
    return struct.pack(">I", len(data)) + data


COMPACT_CLAIM = {
    "type": "t",
    "worker": "w",
    "lease_ms": 30_000,
    "limit": 10,
    "partition_key": "ANY",
    "return": "jobs_compact",
}
PLAIN_HEAD = (
    b"\x91" + _bin(b"t") + b"\xff\xff\xff\xff" + _bin(b"w")
    + struct.pack(">qqqBqqB", 30_000, 10, -1, 1, 25, -(1 << 63), 1)
)  # fmt: skip


def test_the_compact_form_sets_the_mode_bit_and_appends_window_and_names() -> None:
    names = struct.pack(">I", 2) + _bin(b"warm") + _bin(b"next")
    assert _compact_flow_claim_due_payload(COMPACT_CLAIM) == PLAIN_HEAD + b"\x01" + _bin(b"ANY")

    wanted = {**COMPACT_CLAIM, "prefer_partitions": ["warm", b"next"]}
    assert _compact_flow_claim_due_payload(wanted) is None
    assert _compact_flow_claim_due_payload(wanted, preference=True) == (
        PLAIN_HEAD + b"\x81" + _bin(b"ANY") + struct.pack(">q", -1) + names
    )
    wanted["prefer_window_ms"] = 5_000
    assert _compact_flow_claim_due_payload(wanted, preference=True) == (
        PLAIN_HEAD + b"\x81" + _bin(b"ANY") + struct.pack(">q", 5_000) + names
    )
    del wanted["partition_key"]
    wanted["partition_keys"] = ["warm", b"next"]
    assert _compact_flow_claim_due_payload(wanted, preference=True) == (
        PLAIN_HEAD + b"\x82" + names + struct.pack(">q", 5_000) + names
    )


class _Host:
    def __init__(self, *, claim_preference: bool) -> None:
        self._compact_response_codecs = {
            _OP_FLOW_COMPLETE_AND_CLAIM: "flow_complete_and_claim_v1",
            _OP_FLOW_PUSH_BATCH: "flow_push_batch_v1",
        }
        self._claim_preference = claim_preference
        self.requests: list[bytes] = []

    def _build_protocol_command(self, *args: Any) -> Any:
        return build_protocol_command(*args)

    def _ensure_connected(self) -> None:
        return None

    def _request(self, _opcode: int, _lane: int, payload: bytes, _flags: int) -> bytes:
        self.requests.append(payload)
        return b"OK"

    def _response_value(self, value: Any) -> Any:
        return value


class _AsyncHost(_Host):
    async def _ensure_connected(self) -> None:  # type: ignore[override]
        return None

    async def _request(self, *args: Any) -> bytes:  # type: ignore[override]
        return super()._request(*args)


def test_a_fused_claim_prefers_only_where_the_server_can() -> None:
    executor = RecordingExecutor()
    FlowClient(executor).complete_flows_and_claim_flows(
        [job()], type="t", worker="w", partition_key="ANY", limit=10, priority=None,
        include_attributes=False, **PREFER,
    )  # fmt: skip
    finish = build_protocol_command(*executor.calls[0])
    assert (finish.opcode, finish.flags) == (_OP_FLOW_COMPLETE_MANY, _FLAG_CUSTOM_PAYLOAD)

    fused = _try_complete_and_claim_payload(_Host(claim_preference=True), executor.calls, None)
    names = struct.pack(">I", 2) + _bin(b"warm") + _bin(b"next")
    assert fused is not None
    assert fused == (
        b"\x9f" + finish.payload + PLAIN_HEAD + b"\x81" + _bin(b"ANY")
        + struct.pack(">q", 5_000) + names
    )  # fmt: skip
    # Without it the two go apart, and the claim is refused by name.
    assert (
        _try_complete_and_claim_payload(_Host(claim_preference=False), executor.calls, None) is None
    )


def test_a_push_subscription_prefers_only_where_the_server_can() -> None:
    options = {
        "flow_type": "t", "worker": "w", "initial_credits": 4, "partition_key": "ANY",
        "max_batch": 10, "reclaim_expired": True, **PREFER,
    }  # fmt: skip
    wanted = PLAIN_HEAD + b"\x81" + _bin(b"ANY") + struct.pack(">qI", 5_000, 2)
    host = _Host(claim_preference=True)
    sync_open_push_subscription(host, **options)
    assert wanted in host.requests[0]
    async_host = _AsyncHost(claim_preference=True)
    asyncio.run(async_open_push_subscription(async_host, **options))
    assert wanted in async_host.requests[0]

    older = _Host(claim_preference=False)
    with pytest.raises(Exception, match=r"prefer_partitions.*0\.2\.12"):
        sync_open_push_subscription(older, **options)
    assert older.requests == []
    async_older = _AsyncHost(claim_preference=False)
    with pytest.raises(Exception, match=r"prefer_partitions.*0\.2\.12"):
        asyncio.run(async_open_push_subscription(async_older, **options))
    # A list that is empty just now is no preference.
    sync_open_push_subscription(older, **{**options, "prefer_partitions": []})
    assert len(older.requests) == 1


def test_a_client_passes_the_preference_of_a_push_subscription() -> None:
    seen: list[dict[str, Any]] = []

    class Executor:
        def open_flow_push_subscription(self, **options: Any) -> str:
            seen.append(options)
            return "subscription"

    class AsyncExecutor:
        async def open_flow_push_subscription(self, **options: Any) -> str:
            seen.append(options)
            return "subscription"

    FlowClient(Executor()).open_push_subscription(
        "t", worker="w", initial_credits=1, partition_key="ANY", **PREFER
    )
    asyncio.run(
        AsyncFlowClient(AsyncExecutor()).open_push_subscription(
            "t", worker="w", initial_credits=1, partition_key="ANY", **PREFER
        )
    )
    for options in seen:
        assert options["prefer_partitions"] == ["warm", b"next"]
        assert options["prefer_window_ms"] == 5_000
    assert len(seen) == 2


# --- workers --------------------------------------------------------------


class ClaimLog:
    """A client whose claims return the queued batches and are written down."""

    def __init__(self, *batches: list[ClaimedFlow]) -> None:
        self.claims: list[dict[str, Any]] = []
        self.batches = list(batches)

    def answer(self, options: dict[str, Any]) -> list[ClaimedFlow]:
        self.claims.append(options)
        return self.batches.pop(0) if self.batches else []

    def claim_flows(self, _type: str, **options: Any) -> list[ClaimedFlow]:
        return self.answer(options)

    claim_due = claim_flows

    def claim_flows_future(self, _type: str, **options: Any) -> Future[list[ClaimedFlow]]:
        future: Future[list[ClaimedFlow]] = Future()
        future.set_result(self.answer(options))
        return future

    claim_due_future = claim_flows_future

    def complete_flows_and_claim_flows(self, _jobs: Any, **options: Any) -> list[ClaimedFlow]:
        return self.answer(options)

    def submit_complete_flows_and_claim_flows(
        self, _jobs: Any, **options: Any
    ) -> tuple[Future[int], Future[list[ClaimedFlow]]]:
        done: Future[int] = Future()
        done.set_result(1)
        claimed: Future[list[ClaimedFlow]] = Future()
        claimed.set_result(self.answer(options))
        return done, claimed

    def complete_jobs(self, jobs: Any, **_options: Any) -> Any:
        return [b"OK"] * len(jobs)

    def close(self) -> None:
        return None

    def preferred(self) -> list[tuple[Any, Any]]:
        return [
            (claim.get("prefer_partitions"), claim.get("prefer_window_ms")) for claim in self.claims
        ]


class AsyncClaimLog(ClaimLog):
    def __init__(self, *batches: list[ClaimedFlow]) -> None:
        super().__init__(*batches)
        self.second_claim = asyncio.Event()

    def answer(self, options: dict[str, Any]) -> list[ClaimedFlow]:
        jobs = super().answer(options)
        if len(self.claims) == 2:
            self.second_claim.set()
        return jobs

    async def claim_flows(self, _type: str, **options: Any) -> Any:  # type: ignore[override]
        return self.answer(options)

    claim_due = claim_flows  # type: ignore[assignment]

    async def complete_flows_and_claim_flows(self, _jobs: Any, **options: Any) -> Any:  # type: ignore[override]
        return self.answer(options)

    async def complete_jobs(self, jobs: Any, **_options: Any) -> Any:
        return [b"OK"] * len(jobs)

    async def close(self) -> None:  # type: ignore[override]
        return None


def loaded_models() -> tuple[list[list[str]], Any]:
    """What a worker holds, changing from claim to claim."""
    held = [["a"], ["b", "a"], []]
    return held, lambda: held.pop(0) if held else ["c"]


def test_a_queue_worker_asks_what_it_prefers_before_each_claim() -> None:
    _held, prefers = loaded_models()
    client = ClaimLog([job()], [], [])
    worker = QueueFlowWorker(
        client, type="t", partition_key="ANY", prefer_partitions=prefers, prefer_window_ms=5_000
    )
    for _ in range(4):
        worker.run_once(lambda _job: None)
    assert client.preferred() == [
        (["a"], 5_000),
        (["b", "a"], 5_000),
        (None, None),
        (["c"], 5_000),
    ]


@pytest.mark.parametrize(
    "options",
    [
        {"claim_payload": True},
        {"claim_values": ["v"]},
        {"claim_prefetch": 1, "block_ms": 10},
        {"claim_prefetch": 1, "block_ms": 10, "claim_payload": True},
        {"fuse_complete_claim": True, "claim_drain_batches": 2},
        {"fuse_complete_claim": True, "claim_drain_batches": 2, "complete_async_depth": 1},
    ],
)
def test_every_way_a_queue_worker_claims_prefers(options: dict[str, Any]) -> None:
    client = ClaimLog([job()], [job("b")])
    worker = QueueFlowWorker(
        client, type="t", batch_size=1, partition_key="ANY", prefer_partitions=["warm"], **options
    )
    worker.run_once(lambda _job: None)
    worker.close()
    assert len(client.claims) >= 2 or "claim_prefetch" not in options
    assert set(map(str, client.preferred())) == {"(['warm'], None)"}


def test_a_worker_that_prefers_claims_from_all_its_partitions_at_once() -> None:
    # A claim that covered one partition of three could prefer nothing in it.
    keys = ["p", "q", "r"]
    for extra in ({}, {"claim_partition_batch_size": 1}):
        client = ClaimLog()
        worker = QueueFlowWorker(
            client, type="t", partition_keys=keys, prefer_partitions=["q"], **extra
        )
        worker.run_once(lambda _job: None)
        worker.run_once(lambda _job: None)
        assert [claim["partition_keys"] for claim in client.claims] == [keys, keys]
        assert client.preferred() == [(["q"], None)] * 2

    plain = ClaimLog()
    worker = QueueFlowWorker(plain, type="t", partition_keys=keys, claim_partition_batch_size=1)
    worker.run_once(lambda _job: None)
    assert plain.claims[0]["partition_key"] == "p"
    assert "prefer_partitions" not in plain.claims[0]


@pytest.mark.parametrize("scope", [{"partition_keys": ["a", "b", "c"]}, {"partition_key": "ANY"}])
def test_a_claim_of_some_partitions_prefers_only_among_them(scope: dict[str, Any]) -> None:
    client = ClaimLog()
    worker = QueueFlowWorker(client, type="t", prefer_partitions=[b"c", "a"], **scope)
    for keys in (["a", "b"], ["b", "c"], ["b"]):
        worker.run_batch_once_for_partition_keys(lambda _jobs: None, keys)
    assert client.preferred() == [(["a"], None), ([b"c"], None), (None, None)]


def test_an_async_queue_worker_prefers_as_the_sync_one_does() -> None:
    async def scenario() -> None:
        _held, prefers = loaded_models()
        client = AsyncClaimLog([job()], [])
        worker = AsyncQueueFlowWorker(
            client,
            type="t",
            partition_keys=["a", "b", "c"],
            prefer_partitions=prefers,
            prefer_window_ms=5_000,
        )
        for _ in range(3):
            await worker.run_once(lambda _job: None)
        assert client.preferred() == [(["a"], 5_000), (["b", "a"], 5_000), (None, None)]
        assert {tuple(claim["partition_keys"]) for claim in client.claims} == {("a", "b", "c")}

        payloads = AsyncClaimLog()
        worker = AsyncQueueFlowWorker(
            payloads, type="t", partition_key="ANY", claim_payload=True, prefer_partitions=["a"]
        )
        await worker.run_once(lambda _job: None)
        assert payloads.preferred() == [(["a"], None)]

    asyncio.run(scenario())


def test_an_async_queue_worker_prefers_in_its_fused_claim() -> None:
    async def scenario() -> None:
        client = AsyncClaimLog([job()], [])
        worker = AsyncQueueFlowWorker(
            client, type="t", partition_key="ANY", fuse_complete_claim=True,
            prefer_partitions=["a"], idle_sleep_s=0.001,
        )  # fmt: skip

        async def handler(_job: Any) -> None:
            return None

        worker.start(handler)
        await asyncio.wait_for(client.second_claim.wait(), 5)
        await worker.close()
        assert set(map(str, client.preferred())) == {"(['a'], None)"}

    asyncio.run(scenario())


def _workflow(client: Any, **state: Any) -> FlowWorkflow:
    workflow = FlowWorkflow(client, type="t", initial_state="one")
    for name in ("one", "two"):
        workflow.state(name, **state)(lambda _ctx: complete())
    return workflow


@pytest.mark.parametrize(
    ("state", "options"),
    [({}, {}), ({"claim_payload": True}, {}), ({}, {"block_ms": 10})],
)
def test_a_workflow_worker_prefers(state: dict[str, Any], options: dict[str, Any]) -> None:
    client = ClaimLog()
    worker = _workflow(client, **state).worker(
        partition_keys=["p", "q", "r"],
        claim_partition_batch_size=1,
        prefer_partitions=lambda: ["q"],
        prefer_window_ms=5_000,
        **options,
    )
    worker.run_once()
    worker.run_once()
    assert client.preferred() == [(["q"], 5_000)] * 2
    assert [claim["partition_keys"] for claim in client.claims] == [["p", "q", "r"]] * 2


def test_a_workflow_claims_with_a_preference() -> None:
    client = ClaimLog()
    workflow = _workflow(client)
    workflow.claim_due("one", **CLAIM, **PREFER)
    workflow.run_once("one", **CLAIM, **PREFER)
    workflow.run_batch_once("one", **CLAIM, **PREFER)
    assert client.preferred() == [(["warm", b"next"], 5_000)] * 3


@pytest.mark.parametrize("options", [{}, {"claim_payload": True}, {"block_ms": 10}])
def test_an_async_workflow_prefers(options: dict[str, Any]) -> None:
    async def scenario() -> None:
        client = AsyncClaimLog()
        workflow = AsyncWorkflow(
            client,
            type="t",
            states=["one", "two"],
            partition_keys=["p", "q", "r"],
            prefer_partitions=lambda: ["q"],
            prefer_window_ms=5_000,
            **options,
        )
        for name in ("one", "two"):
            workflow.state(name)(lambda _ctx: complete())
        await workflow.run_once()
        await workflow.run_once()
        assert client.preferred() == [(["q"], 5_000)] * 2
        assert [claim["partition_keys"] for claim in client.claims] == [["p", "q", "r"]] * 2

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "options",
    [
        {"prefer_partitions": "warm"},
        {"prefer_partitions": [""]},
        {"prefer_partitions": ["warm"], "prefer_window_ms": 0},
        {"prefer_window_ms": 5_000},
    ],
)
def test_a_worker_refuses_a_preference_that_cannot_be_one(options: dict[str, Any]) -> None:
    common = {"type": "t", "partition_key": "ANY", **options}
    with pytest.raises(ValueError, match="prefer_"):
        QueueFlowWorker(ClaimLog(), **common)
    with pytest.raises(ValueError, match="prefer_"):
        AsyncQueueFlowWorker(AsyncClaimLog(), **common)
    with pytest.raises(ValueError, match="prefer_"):
        AsyncWorkflow(AsyncClaimLog(), **common)
    with pytest.raises(ValueError, match="prefer_"):
        _workflow(ClaimLog()).worker(partition_key="ANY", **options)


def test_hello_says_whether_the_server_can_prefer() -> None:
    from ferricstore.protocol_negotiation import (
        apply_hello_negotiation,
        reset_hello_negotiation,
    )
    from tests.test_v080_contract import _hello

    host = _Host(claim_preference=False)
    host.max_response_chunks = 1  # type: ignore[attr-defined]
    hello = _hello()
    apply_hello_negotiation(host, hello)
    assert host._claim_preference is False
    hello["capabilities"]["claim_preference"] = True
    apply_hello_negotiation(host, hello)
    assert host._claim_preference is True
    reset_hello_negotiation(host)
    assert host._claim_preference is False
