"""What a policy can hold: retention, indexed attributes and a cap on running Flows."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest

from ferricstore.async_client_core import AsyncFlowClient
from ferricstore.async_queue_api import AsyncQueueClient
from ferricstore.async_workflow_client import AsyncWorkflowClient
from ferricstore.client_core import FlowClient
from ferricstore.errors import InvalidCommandError
from ferricstore.protocol_commands import build_protocol_command
from ferricstore.protocol_constants import _OPCODES
from ferricstore.queue_api import QueueClient
from ferricstore.retry_policy import RetryPolicy
from ferricstore.types import FlowStatePolicy
from ferricstore.workflow_client import WorkflowClient


class _Executor:
    def __init__(self) -> None:
        self.calls: list[tuple[Any, ...]] = []

    def execute_command(self, *args: Any) -> Any:
        self.calls.append(args)
        return {b"type": b"order", b"generation": 1}


class _AsyncExecutor(_Executor):
    async def execute_command(self, *args: Any) -> Any:
        return super().execute_command(*args)


_OPTIONS: dict[str, Any] = {
    "retention_ttl_ms": 86_400_000,
    "history_max_events": 500,
    "indexed_attributes": ["tenant", "country"],
}
_SENT = (
    "INDEXED_ATTRIBUTES",
    ["tenant", "country"],
    "RETENTION_TTL_MS",
    86_400_000,
    "HISTORY_MAX_EVENTS",
    500,
)


def _contains(call: tuple[Any, ...], part: tuple[Any, ...]) -> bool:
    return any(call[at : at + len(part)] == part for at in range(len(call)))


def _install_everywhere(options: dict[str, Any]) -> list[tuple[Any, ...]]:
    executor = _Executor()
    client = FlowClient(executor)
    client.install_policy("order", **options)
    queues = QueueClient(client)
    queues.install_policy("order", **options)
    queues.queue(type="order").install_policy(**options)
    flows = WorkflowClient(client)
    flows.install_policy("order", **options)
    flows.workflow(type="order", initial_state="new").install_policy(**options)

    async def installed() -> list[tuple[Any, ...]]:
        async_executor = _AsyncExecutor()
        async_client = AsyncFlowClient(async_executor)
        await async_client.install_policy("order", **options)
        async_queues = AsyncQueueClient(async_client)
        await async_queues.install_policy("order", **options)
        await async_queues.queue(type="order").install_policy(**options)
        async_flows = AsyncWorkflowClient(async_client)
        await async_flows.install_policy("order", **options)
        workflow = async_flows.workflow(type="order", initial_state="new")
        await workflow.install_policy(**options)
        return async_executor.calls

    return [*executor.calls, *asyncio.run(installed())]


def test_every_client_can_set_retention_and_indexed_attributes() -> None:
    calls = _install_everywhere(_OPTIONS)
    assert len(calls) == 10
    for call in calls:
        assert _contains(call, _SENT), call


def test_nothing_is_sent_for_what_was_left_out() -> None:
    for call in _install_everywhere({}):
        assert not {"RETENTION_TTL_MS", "HISTORY_MAX_EVENTS", "INDEXED_ATTRIBUTES"} & set(call)


def test_indexed_attributes_can_be_emptied() -> None:
    executor = _Executor()
    FlowClient(executor).install_policy("order", indexed_attributes=[])
    assert _contains(executor.calls[0], ("INDEXED_ATTRIBUTES", []))


@pytest.mark.parametrize(
    "options",
    [
        {"retention_ttl_ms": 0},
        {"history_max_events": 0},
        {"indexed_attributes": "tenant"},
        {"indexed_attributes": [""]},
        {"states": {"queued": FlowStatePolicy(max_running=1)}, "retention_ttl_ms": 1_000},
    ],
)
def test_options_that_cannot_work_are_refused_before_sending(options: dict[str, Any]) -> None:
    executor = _Executor()
    with pytest.raises((TypeError, ValueError)):
        FlowClient(executor).install_policy("order", **options)
    assert not executor.calls


def test_a_state_can_have_its_own_retention_and_cap() -> None:
    policy = FlowStatePolicy(
        mode="fifo",
        retry=RetryPolicy(max_retries=2),
        retention_ttl_ms=1_000,
        history_max_events=10,
        max_running=3,
    )
    executor = _Executor()
    FlowClient(executor).install_policy("order", states={"queued": policy})
    call = executor.calls[0]
    assert _contains(call, ("STATE", "queued", "MODE", "FIFO"))
    assert _contains(call, ("RETENTION_TTL_MS", 1_000, "HISTORY_MAX_EVENTS", 10))
    assert _contains(call, ("GOVERNANCE", {"limits": {"running": {"limit": 3}}}))


@pytest.mark.parametrize(
    "values", [{"max_running": 0}, {"retention_ttl_ms": 0}, {"history_max_events": -1}]
)
def test_a_state_policy_refuses_numbers_that_cannot_work(values: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        FlowStatePolicy(**values)


def test_a_workflow_adds_what_its_decorator_does_not_take() -> None:
    executor = _Executor()
    flow = WorkflowClient(FlowClient(executor)).workflow(type="order", initial_state="charge")

    @flow.state("charge", retry_policy=RetryPolicy(max_retries=7))
    def charge(ctx: Any) -> str:
        return "paid"

    flow.install_policy(
        states={
            "charge": FlowStatePolicy(max_running=2),
            "ship": RetryPolicy(max_retries=1),
        }
    )
    call = executor.calls[0]
    at = call.index("ship")
    assert _contains(call[:at], ("MAX_RETRIES", 7))
    assert _contains(call[:at], ("GOVERNANCE", {"limits": {"running": {"limit": 2}}}))
    assert _contains(call[at:], ("MAX_RETRIES", 1))


def test_a_state_policy_reaches_the_server_as_a_map() -> None:
    command = build_protocol_command(
        "FLOW.POLICY.SET",
        "order",
        "MAX_RETRIES",
        1,
        "STATE",
        "queued",
        "RETENTION_TTL_MS",
        1_000,
        "HISTORY_MAX_EVENTS",
        10,
        "GOVERNANCE",
        {"limits": {"running": {"limit": 3}}},
    )
    assert command.opcode == _OPCODES["FLOW.POLICY.SET"]
    assert command.payload == {
        "type": "order",
        "retry": {"max_retries": 1},
        "states": {
            "queued": {
                "retention": {"ttl_ms": 1_000, "history_max_events": 10},
                "governance": {"limits": {"running": {"limit": 3}}},
            }
        },
    }


def test_governance_can_be_json_text() -> None:
    text = json.dumps({"limits": {"running": {"limit": 3}}})
    command = build_protocol_command(
        "FLOW.POLICY.SET", "order", "STATE", "queued", "GOVERNANCE", text
    )
    assert command.payload["states"]["queued"]["governance"] == json.loads(text)
    with pytest.raises(InvalidCommandError, match="GOVERNANCE"):
        build_protocol_command("FLOW.POLICY.SET", "order", "STATE", "queued", "GOVERNANCE", "yes")


def test_the_retention_of_a_type_goes_out_as_text() -> None:
    """The map form of the command drops it without an error on every server."""
    command = build_protocol_command(
        "FLOW.POLICY.SET",
        "order",
        "REPLACE",
        True,
        "RETENTION_TTL_MS",
        5_000,
        "INDEXED_ATTRIBUTES",
        ["tenant"],
        "STATE",
        "queued",
        "MAX_RETRIES",
        2,
    )
    assert command.opcode == _OPCODES["COMMAND_EXEC"]
    assert command.payload == {
        "command": "FLOW.POLICY.SET",
        "args": [
            "order",
            "REPLACE",
            "true",
            "RETENTION_TTL_MS",
            "5000",
            "INDEXED_ATTRIBUTES",
            '["tenant"]',
            "STATE",
            "queued",
            "MAX_RETRIES",
            "2",
        ],
    }
    with pytest.raises(InvalidCommandError, match="two calls"):
        build_protocol_command(
            "FLOW.POLICY.SET",
            "order",
            "RETENTION_TTL_MS",
            5_000,
            "STATE",
            "queued",
            "GOVERNANCE",
            {"limits": {}},
        )
