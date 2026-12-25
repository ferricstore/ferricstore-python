"""Defaults of Flow calls, and what is refused before it is sent."""

from __future__ import annotations

import asyncio
import inspect
from types import SimpleNamespace
from typing import Any

import pytest

from ferricstore.async_client_core import AsyncFlowClient
from ferricstore.async_workflow_context import AsyncWorkflowContext
from ferricstore.client_core import FlowClient
from ferricstore.protocol_compact_commands import _compact_pipeline_payload_from_raw
from ferricstore.protocol_constants import _OP_FLOW_CREATE_MANY, _OP_MGET
from ferricstore.protocol_response_contracts import uniform_ok
from ferricstore.protocol_response_values import _flow_many_group_values
from ferricstore.types import ChildSpec, ClaimedFlow
from ferricstore.workflow_models import WorkflowContext


class _Executor:
    def __init__(self, answer: Any = b"OK") -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.answer = answer

    def execute_command(self, *args: Any) -> Any:
        self.calls.append(args)
        return self.answer


class _AsyncExecutor(_Executor):
    async def execute_command(self, *args: Any) -> Any:
        return super().execute_command(*args)


def _option(call: tuple[Any, ...], name: str) -> Any:
    return call[call.index(name) + 1] if name in call else None


def _spawn_calls(**options: Any) -> list[tuple[Any, ...]]:
    children = [ChildSpec("parcel-1", "parcel")]
    required = {"partition_key": "shop", "fencing_token": 1, **options}
    executor = _Executor()
    FlowClient(executor).spawn_children("order-1", children, **required)

    async def spawn() -> list[tuple[Any, ...]]:
        async_executor = _AsyncExecutor()
        await AsyncFlowClient(async_executor).spawn_children("order-1", children, **required)
        return async_executor.calls

    return [*executor.calls, *asyncio.run(spawn())]


def test_children_nobody_waits_for_need_only_the_next_state() -> None:
    for call in _spawn_calls(wait="none", success="packed"):
        assert _option(call, "SUCCESS") == "packed"
        assert _option(call, "FAILURE") == "packed"
    for call in _spawn_calls(wait="none", success="packed", failure="broken"):
        assert _option(call, "FAILURE") == "broken"


@pytest.mark.parametrize(
    ("options", "missing"),
    [
        ({"wait": "none"}, "success"),
        ({"wait": "all", "wait_state": "packing", "success": "packed"}, "failure"),
        ({"wait": "any", "wait_state": "packing", "failure": "broken"}, "success"),
        ({"wait": "all", "success": "packed", "failure": "broken"}, "wait_state"),
    ],
)
def test_spawning_names_what_is_missing(options: dict[str, Any], missing: str) -> None:
    with pytest.raises(ValueError, match=missing):
        _spawn_calls(**options)


def test_spending_can_keep_the_credits_longer() -> None:
    executor = _Executor({b"lease": {}})
    FlowClient(executor).limit_spend("old-db", shard_id=0, amount=1, ttl_ms=60_000)

    async def spend() -> None:
        client = AsyncFlowClient(async_executor)
        await client.limit_spend("old-db", shard_id=0, amount=1, ttl_ms=60_000)

    async_executor = _AsyncExecutor({b"lease": {}})
    asyncio.run(spend())
    for call in (*executor.calls, *async_executor.calls):
        assert _option(call, "TTL_MS") == 60_000
    with pytest.raises(ValueError, match="ttl_ms"):
        FlowClient(executor).limit_spend("old-db", shard_id=0, amount=1, ttl_ms=0)


def _host(client: Any) -> Any:
    return SimpleNamespace(
        client=client, type="order", initial_state="paid", _states={}, lease_ms=30_000
    )


def _job() -> ClaimedFlow:
    return ClaimedFlow(
        id="order-1",
        lease_token=b"token",
        fencing_token=3,
        partition_key="shop",
        state="running",
        run_state="paid",
        type="order",
    )


def test_a_step_from_a_handler_starts_in_the_state_the_flow_was_claimed_from() -> None:
    sent: list[dict[str, Any]] = []

    class _Client:
        def step_continue(self, flow_id: str, **options: Any) -> None:
            sent.append(options)

    class _AsyncClient(_Client):
        async def step_continue(self, flow_id: str, **options: Any) -> None:  # type: ignore[override]
            sent.append(options)

    WorkflowContext(_host(_Client()), _job(), "paid").flow.step_continue("ship")

    async def step() -> None:
        context = AsyncWorkflowContext(_host(_AsyncClient()), _job(), "paid")
        await context.flow.step_continue("ship")

    asyncio.run(step())
    assert [options["from_state"] for options in sent] == ["paid", "paid"]
    assert [options["lease_ms"] for options in sent] == [30_000, 30_000]


def test_a_batch_of_histories_reads_what_one_history_reads() -> None:
    plain = [("FLOW.HISTORY", "order-1"), ("FLOW.HISTORY", "order-2")]
    every = [(*command, "INCLUDE_COLD", True) for command in plain]
    recent = [(*command, "INCLUDE_COLD", False) for command in plain]

    assert _compact_pipeline_payload_from_raw(plain) == _compact_pipeline_payload_from_raw(every)
    assert _compact_pipeline_payload_from_raw(plain) != _compact_pipeline_payload_from_raw(recent)


def test_a_batch_answers_ok_as_a_single_command_does() -> None:
    assert _flow_many_group_values(b"ok", 2) == [b"OK", b"OK"]


@pytest.mark.parametrize("ok", [b"ok", "ok", b"OK"])
def test_every_ok_of_a_many_command_is_written_alike(ok: str | bytes) -> None:
    refused = [b"error", b"ERR flow already exists"]

    assert uniform_ok(_OP_FLOW_CREATE_MANY, [ok, refused]) == [b"OK", refused]
    assert uniform_ok(_OP_FLOW_CREATE_MANY, ok) == b"OK"
    assert uniform_ok(_OP_MGET, [ok]) == [ok]


@pytest.mark.parametrize("client_class", [FlowClient, AsyncFlowClient])
@pytest.mark.parametrize(
    "method",
    [
        "claim_due",
        "claim_flows",
        "claim_flows_future",
        "complete_flows_and_claim_flows",
        "submit_complete_flows_and_claim_flows",
        "subscribe_flow_wake",
        "reclaim",
    ],
)
def test_no_claim_leaves_out_urgent_flows_by_default(client_class: type, method: str) -> None:
    call = getattr(client_class, method, None)
    if call is None:
        pytest.skip("only the sync client has it")

    assert inspect.signature(call).parameters["priority"].default is None
