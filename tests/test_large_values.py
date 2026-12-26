"""Values over the 64 KiB that ferricstore2 sends without being asked for more."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from ferricstore import AsyncFlowClient, ClaimedFlow, FlowClient, JsonCodec
from ferricstore.durable_step import durable_step_value_name
from ferricstore.errors import FerricStoreError

SERVER_LIMIT = 65_536
LARGE = "x" * 200_000
ENCODED = JsonCodec().encode(LARGE)
STEP = "write-report:v1"
JOB = ClaimedFlow(
    "flow-1", b"lease-1", 7, partition_key="tenant-1", type="order", run_state="written"
)


class Server:
    """Holds one large value. Without ``MAX_BYTES`` it sends only the size of it."""

    def __init__(self, *, largest: int | None = None) -> None:
        self.largest = largest
        self.reads: list[tuple[Any, ...]] = []

    def answer(self, *args: Any) -> Any:
        if args[0] == "FLOW.EXTEND_LEASE":
            return {
                b"id": b"flow-1",
                b"type": b"order",
                b"partition_key": b"tenant-1",
                b"state": b"running",
                b"run_state": b"written",
                b"lease_token": b"lease-1",
                b"fencing_token": 7,
                b"value_refs": {durable_step_value_name(STEP).encode(): {b"ref": b"report"}},
            }
        if args[0] == "FLOW.GET":
            return {
                b"id": b"flow-1",
                b"child_groups": {
                    b"reports": {
                        b"wait": b"all",
                        b"total": 1,
                        b"completed": 1,
                        b"children": {b"child-1": b"completed"},
                        b"results": {b"child-1": {b"result_ref": b"report"}},
                    }
                },
            }
        assert args[0] == "FLOW.VALUE.MGET"
        self.reads.append(args)
        limit = args[args.index("MAX_BYTES") + 1] if "MAX_BYTES" in args else SERVER_LIMIT
        if self.largest is not None:
            limit = min(limit, self.largest)
        if len(ENCODED) > limit:
            return [{b"ref": b"report", b"value_size": len(ENCODED), b"value_omitted": True}]
        return [ENCODED]


class SyncExecutor(Server):
    def execute_command(self, *args: Any) -> Any:
        return self.answer(*args)


class AsyncExecutor(Server):
    async def execute_command(self, *args: Any) -> Any:
        return self.answer(*args)


def call(
    flavour: str, method: str, /, *args: Any, server: dict[str, Any] | None = None, **kwargs: Any
) -> Any:
    """Call one method of a client and return its answer and the value reads it made."""
    if flavour == "sync":
        executor = SyncExecutor(**(server or {}))
        client = FlowClient(executor, codec=JsonCodec())
        return getattr(client, method)(*args, **kwargs), executor.reads

    async def run() -> Any:
        executor = AsyncExecutor(**(server or {}))
        client = AsyncFlowClient(executor, codec=JsonCodec())
        return await getattr(client, method)(*args, **kwargs), executor.reads

    return asyncio.run(run())


def must_not_run() -> Any:
    raise AssertionError("a step that was done ran again")


@pytest.mark.parametrize("flavour", ["sync", "async"])
def test_a_value_comes_whole_when_no_limit_is_given(flavour: str) -> None:
    values, reads = call(flavour, "value_mget", ["report"])

    assert values == [LARGE]
    assert len(reads) == 1


@pytest.mark.parametrize("flavour", ["sync", "async"])
def test_a_limit_leaves_the_value_out_and_tells_its_size(flavour: str) -> None:
    [value], _reads = call(flavour, "value_mget", ["report"], max_bytes=1_000)

    assert value["value_omitted"] is True
    assert value["value_size"] == len(ENCODED)


@pytest.mark.parametrize("flavour", ["sync", "async"])
def test_a_step_that_was_done_gives_back_its_large_result(flavour: str) -> None:
    (job, result), reads = call(
        flavour, "step", JOB, name=STEP, run=must_not_run, to_state="written"
    )

    assert job.run_state == "written"
    assert result == LARGE
    assert len(reads) == 1


@pytest.mark.parametrize("flavour", ["sync", "async"])
def test_a_step_never_takes_the_size_of_a_result_for_the_result(flavour: str) -> None:
    with pytest.raises(FerricStoreError, match="missing or omitted"):
        call(
            flavour,
            "step",
            JOB,
            name=STEP,
            run=must_not_run,
            to_state="written",
            server={"largest": SERVER_LIMIT},
        )


@pytest.mark.parametrize("flavour", ["sync", "async"])
def test_the_large_result_of_a_child_comes_whole(flavour: str) -> None:
    group, reads = call(flavour, "child_results", "flow-1", group_id="reports")

    assert [child.result for child in group.children] == [LARGE]
    assert len(reads) == 1


def test_omitted_payload_read_uses_whole_value_bytes_when_any_size_is_missing() -> None:
    from ferricstore.command_grammar import WHOLE_VALUE_BYTES
    from ferricstore.omitted_payloads import fill_omitted_payloads, omitted_payload_read
    from ferricstore.types import FlowRecord

    sized = FlowRecord.from_resp(
        {
            b"id": b"f1",
            b"type": b"order",
            b"state": b"running",
            b"payload_omitted": True,
            b"payload_ref": b"ref-1",
            b"payload_size": 70_000,
        }
    )
    unsized = FlowRecord.from_resp(
        {
            b"id": b"f2",
            b"type": b"order",
            b"state": b"running",
            b"payload_omitted": True,
            b"payload_ref": b"ref-2",
        }
    )
    read = omitted_payload_read([sized, unsized], payload=True, payload_max_bytes=None)
    assert read is not None
    indexes, args = read
    assert indexes == [0, 1]
    assert args == ["FLOW.VALUE.MGET", "ref-1", "ref-2", "MAX_BYTES", WHOLE_VALUE_BYTES]

    # If the server still returns an omission dict for one item, do not overwrite record.payload.
    filled = fill_omitted_payloads(
        [sized, unsized],
        indexes,
        [ENCODED, {b"ref": b"ref-2", b"value_omitted": True, b"value_size": 200_000}],
        JsonCodec(),
    )
    assert filled[0].payload == LARGE
    assert filled[1].payload is None
    assert filled[1].payload_omitted is True
