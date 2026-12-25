"""What the ways to start a Flow take, and what they send."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from ferricstore.async_client_core import AsyncFlowClient
from ferricstore.async_queue_api import AsyncQueueClient
from ferricstore.async_workflow_client import AsyncWorkflowClient
from ferricstore.client_core import FlowClient
from ferricstore.queue_api import QueueClient
from ferricstore.types import CreateItem, FencedItem
from ferricstore.workflow_client import WorkflowClient

FAMILY = {"parent_flow_id": "order-1", "root_flow_id": "cart-1", "correlation_id": "request-7"}


class _Executor:
    def __init__(self) -> None:
        self.calls: list[tuple[Any, ...]] = []

    def execute_command(self, *args: Any) -> Any:
        self.calls.append(args)
        return b"OK"


class _AsyncExecutor(_Executor):
    async def execute_command(self, *args: Any) -> Any:
        return super().execute_command(*args)


def _option(call: tuple[Any, ...], name: str) -> Any:
    return call[call.index(name) + 1]


def _calls_of_every_start() -> list[tuple[Any, ...]]:
    executor = _Executor()
    client = FlowClient(executor)
    client.enqueue("mail-1", type="mail", **FAMILY)
    QueueClient(client).queue(type="mail").enqueue("mail-1", **FAMILY)
    flow = WorkflowClient(client).workflow(type="mail", initial_state="queued")
    flow.enqueue("mail-1", **FAMILY)
    flow.start("mail-1", **FAMILY)

    async def started() -> list[tuple[Any, ...]]:
        async_executor = _AsyncExecutor()
        async_client = AsyncFlowClient(async_executor)
        await async_client.enqueue("mail-1", type="mail", **FAMILY)
        await AsyncQueueClient(async_client).queue(type="mail").enqueue("mail-1", **FAMILY)
        flows = AsyncWorkflowClient(async_client)
        workflow = flows.workflow(type="mail", initial_state="queued")
        await workflow.enqueue("mail-1", **FAMILY)
        await workflow.start_flow("mail-1", **FAMILY)
        return async_executor.calls

    return [*executor.calls, *asyncio.run(started())]


def test_a_flow_can_be_started_with_its_family_everywhere() -> None:
    calls = _calls_of_every_start()
    assert len(calls) == 8
    for call in calls:
        assert _option(call, "PARENT_FLOW_ID") == "order-1", call
        assert _option(call, "ROOT_FLOW_ID") == "cart-1", call
        assert _option(call, "CORRELATION_ID") == "request-7", call


def _orders(executor: _Executor) -> Any:
    client = WorkflowClient(FlowClient(executor))
    return client.workflow(type="order", initial_state="charge", partition_by=["customer"])


def test_create_many_uses_the_facts_of_partition_by() -> None:
    executor = _Executor()
    orders = _orders(executor)
    orders.create_many(None, [CreateItem("order-1"), CreateItem("order-2")], customer="ann")
    [call] = executor.calls
    assert orders.partition_key({"customer": "ann"}) in call
    assert "customer" not in call


def test_create_many_needs_the_facts_of_partition_by() -> None:
    executor = _Executor()
    with pytest.raises(KeyError, match="customer"):
        _orders(executor).create_many(None, [CreateItem("order-1")])
    assert not executor.calls


def test_create_many_keeps_partitions_that_are_given() -> None:
    executor = _Executor()
    orders = _orders(executor)
    orders.create_many("shop-1", [CreateItem("order-1")])
    orders.create_many(None, [CreateItem("order-1", partition_key="shop-2")])
    assert "shop-1" in executor.calls[0]
    assert "shop-2" in str(executor.calls[1])


def test_enqueue_many_takes_ids_and_pairs_in_both_clients() -> None:
    items: list[Any] = ["mail-1", ("mail-2", b"hi"), CreateItem("mail-3", b"yo")]
    executor = _Executor()
    QueueClient(FlowClient(executor)).queue(type="mail").enqueue_many(items)

    async def sent() -> tuple[Any, ...]:
        async_executor = _AsyncExecutor()
        queue = AsyncQueueClient(AsyncFlowClient(async_executor)).queue(type="mail")
        await queue.enqueue_many(items)
        return async_executor.calls[0]

    def without_the_clock(call: tuple[Any, ...]) -> list[Any]:
        at = {
            index + offset
            for index, arg in enumerate(call)
            if arg in ("NOW", "RUN_AT")
            for offset in (0, 1)
        }
        return [arg for index, arg in enumerate(call) if index not in at]

    assert without_the_clock(executor.calls[0]) == without_the_clock(asyncio.run(sent()))


def test_a_workflow_of_named_states_starts_in_the_first() -> None:
    flows = AsyncWorkflowClient(AsyncFlowClient(_AsyncExecutor()))
    assert flows.workflow(type="order", states=["charge", "ship"]).initial_state == "charge"


def _moved(kind: str, **options: Any) -> list[tuple[Any, ...]]:
    executor = _Executor() if kind == "sync" else _AsyncExecutor()
    if kind == "sync":
        FlowClient(executor).transition_many("shop", **options)
    else:
        asyncio.run(AsyncFlowClient(executor).transition_many("shop", **options))
    return executor.calls


@pytest.mark.parametrize("kind", ["sync", "async"])
def test_flows_that_wait_are_moved_together_without_a_lease(kind: str) -> None:
    items = [FencedItem("order-1", 0), FencedItem("order-2", 3, b"lease")]
    [call] = _moved(kind, from_state="paid", to_state="packed", items=items)
    assert call[call.index("ITEMS") :] == ("ITEMS", "order-1", 0, "-", "order-2", 3, b"lease")


@pytest.mark.parametrize("kind", ["sync", "async"])
def test_claimed_flows_are_moved_only_with_their_lease(kind: str) -> None:
    items = [FencedItem("order-1", 1)]
    with pytest.raises(ValueError, match="lease_token is required"):
        _moved(kind, from_state="running", to_state="packed", items=items)
    with pytest.raises(ValueError, match="lease_token"):
        _moved(kind, from_state="paid", to_state="packed", items=[FencedItem("o", 1, b"")])
