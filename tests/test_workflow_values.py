"""``ctx.value`` for values that the claim did not bring."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from typing import Any

import pytest

from ferricstore import (
    AsyncFlowClient,
    AsyncWorkflowClient,
    ClaimedFlow,
    FlowClient,
    FlowRecord,
    WorkflowClient,
)
from ferricstore.async_workflow_context import AsyncWorkflowContext
from ferricstore.durable_step import durable_step_value_name
from ferricstore.workflow_models import WorkflowContext

LARGE = b"x" * 70_000


class Server:
    """Holds one Flow with the values ``small`` and ``large``, and leaves out large answers."""

    def __init__(self) -> None:
        self.stored = {b"ref-small": b"s", b"ref-large": LARGE}
        self.commands: list[tuple[Any, ...]] = []

    def answer(self, *args: Any) -> Any:
        self.commands.append(args)
        if args[0] == "FLOW.GET":
            return {
                b"id": b"f1",
                b"type": b"order",
                b"value_refs": {b"small": {b"ref": b"ref-small"}, b"large": {b"ref": b"ref-large"}},
            }
        assert args[0] == "FLOW.VALUE.MGET"
        refs = list(args[1:])
        limit = 65_536
        if "MAX_BYTES" in refs:
            limit = refs[refs.index("MAX_BYTES") + 1]
            refs = refs[: refs.index("MAX_BYTES")]
        answers = []
        for ref in refs:
            value = self.stored.get(ref.encode())
            if value is not None and len(value) > limit:
                answers.append({b"ref": ref, b"value_size": len(value), b"value_omitted": True})
            else:
                answers.append(value)
        return answers


class SyncExecutor(Server):
    def execute_command(self, *args: Any) -> Any:
        return self.answer(*args)


class AsyncExecutor(Server):
    async def execute_command(self, *args: Any) -> Any:
        return self.answer(*args)


SMALL_CLAIM = ClaimedFlow(id="f1", type="order", lease_token=b"t", fencing_token=1)
RECORD = FlowRecord(
    id="f1",
    type="order",
    state="running",
    partition_key=None,
    lease_token=b"t",
    fencing_token=1,
    value_refs={"small": {"ref": "ref-small"}, "large": {"ref": "ref-large"}},
)


def read(flavour: str, job: Any, *names: str, **options: Any) -> tuple[Any, list[str]]:
    if flavour == "sync":
        executor = SyncExecutor()
        workflow = WorkflowClient(FlowClient(executor)).workflow(type="order", initial_state="pack")
        context = WorkflowContext(workflow, job, "pack")
        return context.value_many(list(names), **options), [c[0] for c in executor.commands]

    async def run() -> tuple[Any, list[str]]:
        executor = AsyncExecutor()
        workflow = AsyncWorkflowClient(AsyncFlowClient(executor)).workflow(
            type="order", initial_state="pack"
        )
        context = AsyncWorkflowContext(workflow, job, "pack")
        values = await context.value_many(list(names), **options)
        return values, [c[0] for c in executor.commands]

    return asyncio.run(run())


@pytest.mark.parametrize("flavour", ["sync", "async"])
def test_a_small_claim_looks_up_which_values_the_flow_has(flavour: str) -> None:
    values, commands = read(flavour, SMALL_CLAIM, "small", "none")

    assert values == {"small": b"s"}
    assert commands == ["FLOW.GET", "FLOW.VALUE.MGET"]


@pytest.mark.parametrize("flavour", ["sync", "async"])
def test_a_large_value_comes_whole(flavour: str) -> None:
    values, commands = read(flavour, RECORD, "large", "small")

    assert values == {"large": LARGE, "small": b"s"}
    assert commands == ["FLOW.VALUE.MGET"]


@pytest.mark.parametrize("flavour", ["sync", "async"])
def test_a_record_says_by_itself_that_there_is_no_such_value(flavour: str) -> None:
    assert read(flavour, RECORD, "none") == ({}, [])


# The result of a step


STEP = durable_step_value_name("small")
AFTER_A_STEP = replace(RECORD, value_refs={STEP: {"ref": "ref-small"}})


@pytest.mark.parametrize("flavour", ["sync", "async"])
def test_the_result_of_a_step_has_the_name_of_the_step(flavour: str) -> None:
    assert read(flavour, AFTER_A_STEP, "small", "large")[0] == {"small": b"s"}


@pytest.mark.parametrize("flavour", ["sync", "async"])
def test_a_named_value_goes_before_a_step_of_the_same_name(flavour: str) -> None:
    job = replace(RECORD, value_refs={STEP: {"ref": "ref-large"}, "small": {"ref": "ref-small"}})
    assert read(flavour, job, "small")[0] == {"small": b"s"}


@pytest.mark.parametrize("flavour", ["sync", "async"])
def test_a_blank_name_is_no_step(flavour: str) -> None:
    assert read(flavour, AFTER_A_STEP, " ")[0] == {}
