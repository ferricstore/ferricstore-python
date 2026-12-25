"""Which clock counts: the server's, unless the caller sets a time.

A waiting claim that carries a time never sees work created after the wait began, a client
clock that runs ahead delays new work, and one that is behind shortens leases.
"""

from __future__ import annotations

import asyncio
import struct
from collections.abc import Callable
from typing import Any

import pytest

from ferricstore import AsyncFlowClient, ChildSpec, ClaimedFlow, FlowClient
from ferricstore import protocol_compact_commands as compact
from ferricstore.mutation_core import JobMutation, MutationKind

JOB = ClaimedFlow(
    id="f1",
    type="order",
    state="running",
    run_state="queued",
    partition_key="shop",
    lease_token=b"token",
    fencing_token=3,
)
GUARD = {"lease_token": b"token", "fencing_token": 3, "partition_key": "shop"}

SINGLE_CALLS: dict[str, Callable[[Any, dict[str, Any]], Any]] = {
    "create": lambda c, now: c.create("f1", type="order", **now),
    "enqueue": lambda c, now: c.enqueue("f1", type="order", **now),
    "start_and_claim": lambda c, now: c.start_and_claim(
        "f1", type="order", initial_state="queued", worker="w1", **now
    ),
    "complete": lambda c, now: c.complete("f1", **GUARD, **now),
    "retry": lambda c, now: c.retry("f1", **GUARD, **now),
    "fail": lambda c, now: c.fail("f1", **GUARD, **now),
    "transition": lambda c, now: c.transition(
        "f1", from_state="queued", to_state="packed", **GUARD, **now
    ),
    "step_continue": lambda c, now: c.step_continue(
        "f1", from_state="queued", to_state="packed", **GUARD, **now
    ),
    "cancel": lambda c, now: c.cancel("f1", fencing_token=0, **now),
    "rewind": lambda c, now: c.rewind("f1", to_event="1-0", **now),
    "release": lambda c, now: c.release("f1", **GUARD, **now),
    "extend_lease": lambda c, now: c.extend_lease("f1", lease_ms=1, **GUARD, **now),
    "signal": lambda c, now: c.signal("f1", signal="paid", **now),
    "value_put": lambda c, now: c.value_put(b"v", **now),
    "reclaim": lambda c, now: c.reclaim("order", worker="w1", **now),
    "claim_due": lambda c, now: c.claim_due("order", worker="w1", block_ms=100, **now),
    "claim_flows": lambda c, now: c.claim_flows("order", worker="w1", block_ms=100, **now),
    "spawn_children": lambda c, now: c.spawn_children(
        "f1",
        [ChildSpec(id="c1", type="part")],
        group_id="g",
        wait="all",
        wait_state="packing",
        success="packed",
        failure="failed",
        from_state="queued",
        **GUARD,
        **now,
    ),
    "apply_job_mutations": lambda c, now: c.apply_job_mutations(
        [JobMutation(MutationKind.RETRY, JOB, {"error": "x"})], **now
    ),
}


class Recorder:
    """An executor that keeps what it is asked and answers OK."""

    def __init__(self) -> None:
        self.commands: list[tuple[Any, ...]] = []

    def answer(self, args: tuple[Any, ...]) -> Any:
        self.commands.append(args)
        if args[0] in {"FLOW.CLAIM_DUE", "FLOW.RECLAIM"}:
            return []
        if args[0] == "FLOW.GET":
            return {b"id": b"f1", b"type": b"order", b"state": b"queued"}
        return b"OK"

    def execute_command(self, *args: Any) -> Any:
        return self.answer(args)

    def execute_many(self, commands: Any) -> list[Any]:
        return [self.answer(tuple(command)) for command in commands]


class AsyncRecorder(Recorder):
    async def execute_command(self, *args: Any) -> Any:
        return self.answer(args)

    async def execute_many(self, commands: Any) -> list[Any]:
        return [self.answer(tuple(command)) for command in commands]


def option(command: tuple[Any, ...], name: str) -> Any:
    return command[command.index(name) + 1] if name in command else None


def sent(flavour: str, call: Callable[[Any, dict[str, Any]], Any], now: dict[str, Any]) -> Any:
    if flavour == "sync":
        recorder = Recorder()
        call(FlowClient(recorder), now)
        return recorder.commands

    async def run() -> Any:
        recorder = AsyncRecorder()
        await call(AsyncFlowClient(recorder), now)
        return recorder.commands

    return asyncio.run(run())


@pytest.mark.parametrize("flavour", ["sync", "async"])
@pytest.mark.parametrize("name", SINGLE_CALLS)
def test_a_command_for_one_flow_leaves_the_time_to_the_server(flavour: str, name: str) -> None:
    command = sent(flavour, SINGLE_CALLS[name], {})[0]

    assert "NOW" not in command
    assert "RUN_AT" not in command


@pytest.mark.parametrize("flavour", ["sync", "async"])
@pytest.mark.parametrize("name", SINGLE_CALLS)
def test_a_command_for_one_flow_carries_the_time_the_caller_sets(flavour: str, name: str) -> None:
    command = sent(flavour, SINGLE_CALLS[name], {"now_ms": 0})[0]

    assert option(command, "NOW") == 0


@pytest.mark.parametrize("flavour", ["sync", "async"])
@pytest.mark.parametrize("name", ["create", "transition"])
def test_a_flow_is_due_at_the_time_the_caller_sets(flavour: str, name: str) -> None:
    command = sent(flavour, SINGLE_CALLS[name], {"now_ms": 5})[0]

    assert option(command, "RUN_AT") == 5


CREATE = ("FLOW.CREATE", "f1", "TYPE", "order", "STATE", "queued", "PAYLOAD", b"p")
COMPLETE = ("FLOW.COMPLETE", "f1", b"token", "FENCING", 3, "PARTITION", "shop")
STEP = ("FLOW.STEP_CONTINUE", "f1", b"token", "a", "b", "FENCING", 3, "LEASE_MS", 30_000)
START = (
    *("FLOW.START_AND_CLAIM", "f1", "TYPE", "order", "INITIAL_STATE", "queued"),
    *("WORKER", "w1", "LEASE_MS", 30_000),
)
PUT = ("FLOW.VALUE.PUT", b"v")


@pytest.mark.parametrize("command", [CREATE, COMPLETE, STEP, START, PUT], ids=lambda c: c[0])
def test_compact_batches_bring_one_time_for_all(
    monkeypatch: pytest.MonkeyPatch, command: tuple[Any, ...]
) -> None:
    ticks = iter(range(1_700_000_000_000, 1_700_000_001_000))
    monkeypatch.setattr(compact, "_batch_clock", lambda: next(ticks))

    payloads = compact._compact_flow_many_payloads_from_raw([command, command])

    assert payloads is not None
    [(_opcode, payload, count)] = payloads
    assert count == 2
    assert struct.pack(">q", 1_700_000_000_000) in payload
    assert struct.pack(">q", 1_700_000_000_001) not in payload


def test_compact_signals_bring_one_time_for_all(monkeypatch: pytest.MonkeyPatch) -> None:
    ticks = iter(range(1_700_000_000_000, 1_700_000_001_000))
    monkeypatch.setattr(compact, "_batch_clock", lambda: next(ticks))
    signal = ("FLOW.SIGNAL", "f1", "SIGNAL", "paid", "IF_STATE", "a", "TRANSITION_TO", "b")

    payload = compact._compact_pipeline_payload_from_raw([signal, signal])

    assert payload is not None
    assert payload.count(struct.pack(">q", 1_700_000_000_000)) == 2
