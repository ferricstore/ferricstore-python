from __future__ import annotations

import asyncio
from typing import Any

import pytest

from ferricstore import AsyncFlowClient, FlowClient
from ferricstore.client_claim_options import _claim_due_command_args
from ferricstore.protocol_commands import build_protocol_command

FORK_REPLY = {
    b"ids": [b"page-1270~bench~a~0", b"page-1270~bench~a~1"],
    b"type": b"comic_page#fork:bench:a",
    b"partition_key": b"__flow_fork__:bench",
    b"group": b"bench",
    b"arm": b"a",
    b"source_id": b"page-1270",
    b"event_id": b"1764885720000-42",
}


class RecordingExecutor:
    def __init__(self, reply: Any) -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.reply = reply

    def execute_command(self, *args: Any) -> Any:
        self.calls.append(args)
        return self.reply


class AsyncRecordingExecutor(RecordingExecutor):
    async def execute_command(self, *args: Any) -> Any:  # type: ignore[override]
        self.calls.append(args)
        return self.reply


def test_fork_commands_use_their_native_opcodes() -> None:
    fork = build_protocol_command(
        "FLOW.FORK",
        "page-1270",
        "TO_EVENT",
        "1764885720000-42",
        "GROUP",
        "bench",
        "ARM",
        "a",
        "COUNT",
        5,
        "PARTITION",
        "realm-7",
        "EXPECTED_VERSION",
        47,
        "TTL_MS",
        604_800_000,
        "ATTRIBUTE",
        "code",
        "v41",
    )
    assert fork.opcode == 0x0259
    assert fork.payload == {
        "id": "page-1270",
        "to_event": "1764885720000-42",
        "group": "bench",
        "arm": "a",
        "count": 5,
        "partition_key": "realm-7",
        "expected_version": 47,
        "ttl_ms": 604_800_000,
        "attributes": {"code": "v41"},
    }

    get = build_protocol_command("FLOW.FORK.GET", "bench")
    assert (get.opcode, get.payload) == (0x025A, {"group": "bench"})

    cancel = build_protocol_command("FLOW.FORK.CANCEL", "bench", "REASON", "done")
    assert (cancel.opcode, cancel.payload) == (0x025B, {"group": "bench", "reason": "done"})


def test_a_fork_claim_names_the_arm_and_uses_the_full_claim_payload() -> None:
    args = _claim_due_command_args(
        "comic_page", state="lettering", worker="bench-v42", fork=("bench", "b")
    )
    assert args[-4:] == ["FORK_GROUP", "bench", "FORK_ARM", "b"]

    command = build_protocol_command(*args)
    assert command.opcode == 0x0203
    assert isinstance(command.payload, dict)
    assert command.payload["fork_group"] == "bench"
    assert command.payload["fork_arm"] == "b"


@pytest.mark.parametrize(
    ("fork", "options", "error"),
    [
        (("bench", "b"), {"partition_key": "realm-7"}, ValueError),
        (("bench",), {}, TypeError),
        ("bench", {}, TypeError),
    ],
)
def test_a_fork_claim_refuses_partitions_and_malformed_arms(
    fork: Any, options: dict[str, Any], error: type[Exception]
) -> None:
    with pytest.raises(error):
        _claim_due_command_args("comic_page", worker="w", fork=fork, **options)


def test_client_fork_sends_the_command_and_decodes_the_reply() -> None:
    executor = RecordingExecutor(FORK_REPLY)
    client = FlowClient(executor)

    result = client.fork("page-1270", to_event="1764885720000-42", group="bench", arm="a", count=2)

    assert executor.calls == [
        (
            "FLOW.FORK",
            "page-1270",
            "TO_EVENT",
            "1764885720000-42",
            "GROUP",
            "bench",
            "ARM",
            "a",
            "COUNT",
            2,
        )
    ]
    assert result["ids"] == ["page-1270~bench~a~0", "page-1270~bench~a~1"]
    assert result["type"] == "comic_page#fork:bench:a"
    assert result["partition_key"] == "__flow_fork__:bench"


def test_client_fork_group_reads_and_cancels() -> None:
    executor = RecordingExecutor(
        {b"group": b"bench", b"arms": {b"a": {b"counts": {b"completed": 2}}}}
    )
    client = FlowClient(executor)

    assert client.fork_get("bench")["arms"]["a"]["counts"] == {"completed": 2}
    client.fork_cancel("bench", reason="done")
    assert executor.calls[-1] == ("FLOW.FORK.CANCEL", "bench", "REASON", "done")


def test_async_client_forks() -> None:
    executor = AsyncRecordingExecutor(FORK_REPLY)
    client = AsyncFlowClient(executor)

    result = asyncio.run(
        client.fork("page-1270", to_event="1764885720000-42", group="bench", arm="a")
    )

    assert result["source_id"] == "page-1270"
    assert executor.calls[0][0] == "FLOW.FORK"
