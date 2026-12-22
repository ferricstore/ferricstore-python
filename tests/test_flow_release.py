"""FLOW.RELEASE: a worker hands a Flow back without spending an attempt."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from ferricstore import AsyncFlowClient, ClaimedFlow, FlowClient, FlowWorkflow
from ferricstore.flow_routing import flow_command_route_keys
from ferricstore.policy_types import PolicySnapshot
from ferricstore.protocol_commands import build_protocol_command
from ferricstore.types import FlowRecord
from ferricstore.workflow import complete, release


class RecordingExecutor:
    def __init__(self, response: Any = b"OK") -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.response = response

    def execute_command(self, *args: Any) -> Any:
        self.calls.append(args)
        return self.response


class AsyncRecordingExecutor(RecordingExecutor):
    async def execute_command(self, *args: Any) -> Any:  # type: ignore[override]
        self.calls.append(args)
        return self.response


def job(id: str, *, partition_key: str = "p", fence: int = 3) -> ClaimedFlow:
    return ClaimedFlow(
        id=id,
        partition_key=partition_key,
        lease_token=f"lease-{id}".encode(),
        fencing_token=fence,
    )


RELEASE_ARGS = (
    "FLOW.RELEASE",
    "a",
    b"lease-a",
    "FENCING",
    3,
    "NOW",
    1_000,
    "PARTITION",
    "p",
    "RUN_AT",
    2_000,
    "REASON",
    "spot",
)
MANY_ARGS = (
    "FLOW.RELEASE_MANY",
    "MIXED",
    "RUN_AT",
    2_000,
    "REASON",
    "spot",
    "NOW",
    1_000,
    "INDEPENDENT",
    "true",
    "ITEMS",
    "a",
    "p",
    b"lease-a",
    3,
    "b",
    "q",
    b"lease-b",
    4,
)


def test_release_sends_the_lease_and_when_the_flow_is_due() -> None:
    executor = RecordingExecutor()
    client = FlowClient(executor)

    response = client.release(
        "a",
        lease_token=b"lease-a",
        fencing_token=3,
        partition_key="p",
        run_at_ms=2_000,
        reason="spot",
        now_ms=1_000,
    )

    assert response == b"OK"
    assert executor.calls == [RELEASE_ARGS]


def test_release_many_sends_every_lease() -> None:
    executor = RecordingExecutor([b"OK", b"OK"])
    client = FlowClient(executor)

    response = client.release_many(
        None,
        [job("a"), job("b", partition_key="q", fence=4)],
        run_at_ms=2_000,
        reason="spot",
        now_ms=1_000,
        independent=True,
    )

    assert response == [b"OK", b"OK"]
    assert executor.calls == [MANY_ARGS]
    assert client.release_many(None, []) == []
    assert len(executor.calls) == 1


def test_async_client_releases_as_the_sync_one_does() -> None:
    async def scenario() -> None:
        executor = AsyncRecordingExecutor()
        client = AsyncFlowClient(executor)
        await client.release(
            "a",
            lease_token=b"lease-a",
            fencing_token=3,
            partition_key="p",
            run_at_ms=2_000,
            reason="spot",
            now_ms=1_000,
        )
        await client.release_many(
            None,
            [job("a"), job("b", partition_key="q", fence=4)],
            run_at_ms=2_000,
            reason="spot",
            now_ms=1_000,
            independent=True,
        )
        assert executor.calls == [RELEASE_ARGS, MANY_ARGS]
        assert await client.release_many(None, []) == []

    asyncio.run(scenario())


@pytest.mark.parametrize("reason", ["", "x" * 65, "é" * 33, 7])
def test_release_refuses_a_reason_the_server_would(reason: Any) -> None:
    executor = RecordingExecutor()
    client = FlowClient(executor)
    with pytest.raises((TypeError, ValueError), match="reason"):
        client.release("a", lease_token=b"l", fencing_token=1, reason=reason)
    with pytest.raises((TypeError, ValueError), match="reason"):
        client.release_many("p", [job("a")], reason=reason)
    assert executor.calls == []


def test_release_has_its_own_native_requests() -> None:
    single = build_protocol_command(*RELEASE_ARGS)
    assert single.opcode == 0x0261
    assert single.payload == {
        "id": "a",
        "lease_token": b"lease-a",
        "fencing_token": 3,
        "now_ms": 1_000,
        "partition_key": "p",
        "run_at_ms": 2_000,
        "reason": "spot",
    }

    many = build_protocol_command(*MANY_ARGS)
    assert many.opcode == 0x0262
    assert isinstance(many.payload, dict)
    assert many.payload["reason"] == "spot"
    assert many.payload["run_at_ms"] == 2_000
    assert many.payload["independent"] is True
    assert [item[0] for item in many.payload["items"]] == ["a", "b"]


def test_release_is_routed_as_a_retry_is() -> None:
    single = RELEASE_ARGS[1:11]
    assert flow_command_route_keys("FLOW.RELEASE", single)
    assert flow_command_route_keys("FLOW.RELEASE", single) == flow_command_route_keys(
        "FLOW.RETRY", single
    )
    many = ("p", "ITEMS", "a", b"lease-a", 3)
    assert flow_command_route_keys("FLOW.RELEASE_MANY", many)
    assert flow_command_route_keys("FLOW.RELEASE_MANY", many) == flow_command_route_keys(
        "FLOW.RETRY_MANY", many
    )


def test_policy_sets_and_reads_max_releases() -> None:
    executor = RecordingExecutor({"type": "t", "generation": 1, "max_releases": 7})
    client = FlowClient(executor)
    policy = client.install_policy("t", max_releases=7)
    assert executor.calls == [("FLOW.POLICY.SET", "t", "REPLACE", "false", "MAX_RELEASES", 7)]
    assert policy.max_releases == 7
    assert PolicySnapshot.from_resp({"type": "t", "generation": 1}).max_releases is None
    command = build_protocol_command("FLOW.POLICY.SET", "t", "MAX_RELEASES", 7)
    assert command.payload == {"type": "t", "max_releases": 7}
    for bad in (-1, 1_000_001, True):
        with pytest.raises((TypeError, ValueError), match="max_releases"):
            client.install_policy("t", max_releases=bad)

    async def scenario() -> None:
        async_executor = AsyncRecordingExecutor(executor.response)
        policy = await AsyncFlowClient(async_executor).install_policy("t", max_releases=7)
        assert async_executor.calls == [
            ("FLOW.POLICY.SET", "t", "REPLACE", "false", "MAX_RELEASES", 7)
        ]
        assert policy.max_releases == 7

    asyncio.run(scenario())


def test_a_record_shows_its_releases() -> None:
    record = {"id": "a", "type": "t", "state": "queued", "releases": 2}
    assert FlowRecord.from_resp(record).releases == 2
    del record["releases"]
    assert FlowRecord.from_resp(record).releases == 0


def test_a_workflow_handler_releases_its_flow() -> None:
    executor = RecordingExecutor()
    workflow = FlowWorkflow(FlowClient(executor), type="t")

    @workflow.state("queued")
    def queued(ctx: Any) -> Any:
        return release(reason="wrong model") if ctx.id != "done" else complete()

    def held(id: str) -> FlowRecord:
        return FlowRecord(
            id=id,
            type="t",
            state="running",
            run_state="queued",
            partition_key="p",
            lease_token=b"l",
            fencing_token=1,
        )

    workflow.handle(held("a"))
    assert executor.calls[-1][:5] == ("FLOW.RELEASE", "a", b"l", "FENCING", 1)
    assert executor.calls[-1][-2:] == ("REASON", "wrong model")

    executor.response = [b"OK", b"OK"]
    assert workflow.handle_claimed_batch_count("queued", [held("a"), held("b")]) == 2
    assert executor.calls[-1][0] == "FLOW.RELEASE_MANY"

    executor.response = b"OK"
    assert workflow.handle_claimed_batch_count("queued", [held("a"), held("done")]) == 2
    assert [call[0] for call in executor.calls[-2:]] == ["FLOW.RELEASE", "FLOW.COMPLETE"]
