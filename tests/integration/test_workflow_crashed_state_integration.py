"""A worker dies with an order in "ship". The next claim, for "charge", brings it all the same."""

from __future__ import annotations

import asyncio
import contextlib
import os
import ssl
import time
import uuid
from typing import Any

import pytest

from ferricstore import AsyncFlowClient, AsyncWorkflow, FlowClient, FlowWorkflow, complete

pytestmark = pytest.mark.skipif(
    os.environ.get("FERRICSTORE_INTEGRATION") != "1",
    reason="set FERRICSTORE_INTEGRATION=1 to run FerricStore integration tests",
)

URL = os.environ.get("FERRICSTORE_URL", "ferric://127.0.0.1:6388")


def _client_options() -> dict[str, Any]:
    if not URL.startswith(("http://", "https://")):
        return {}
    options: dict[str, Any] = {"max_connections": 4}
    username = os.environ.get("FERRICSTORE_USERNAME")
    password = os.environ.get("FERRICSTORE_PASSWORD")
    ca_file = os.environ.get("FERRICSTORE_CA_FILE")
    compact = os.environ.get("FERRICSTORE_HTTP_COMPACT")
    if username is not None:
        options["username"] = username
    if password is not None:
        options["password"] = password
    if ca_file is not None:
        context = ssl.create_default_context(cafile=ca_file)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        options["ssl_context"] = context
    if compact is not None:
        options["compact"] = compact.lower() in {"1", "true", "yes"}
    return options


def die_in_ship(client: FlowClient, type: str) -> None:
    assert len(client.claim_flows(type, state="ship", worker="dies", lease_ms=50, limit=1)) == 1
    time.sleep(0.2)


@pytest.mark.parametrize("compact", [False, True])
def test_a_crashed_flow_goes_on_in_the_state_it_was_in(compact: bool) -> None:
    type = f"py-crashed-{uuid.uuid4().hex}"
    settings: dict[str, Any] = {"claim_record": False, "claim_payload": False} if compact else {}
    ran: list[str] = []
    with contextlib.closing(FlowClient.from_url(URL, **_client_options())) as client:
        workflow = FlowWorkflow(client, type=type, initial_state="ship")

        @workflow.state("charge", **settings)
        def charge(_ctx: Any) -> Any:
            ran.append("charge")
            return complete()

        @workflow.state("ship", **settings)
        def ship(_ctx: Any) -> Any:
            ran.append("ship")
            return complete()

        workflow.start("order-" + type)

        die_in_ship(client, type)
        cashier = workflow.worker(state="charge").run_once()
        assert (cashier.claimed, cashier.applied, cashier.released) == (1, 0, 1)
        assert ran == []
        assert workflow.get("order-" + type).state == "ship"

        die_in_ship(client, type)
        everybody = workflow.worker(states=["charge", "ship"]).run_once()
        assert (everybody.claimed, everybody.applied, everybody.released) == (1, 1, 0)
        assert ran == ["ship"]
        assert workflow.get("order-" + type).state == "completed"


def test_a_waiting_worker_leaves_flows_of_other_states_alone() -> None:
    type = f"py-waiting-{uuid.uuid4().hex}"
    settings: dict[str, Any] = {"claim_record": False, "claim_payload": False}
    ran: list[str] = []
    with contextlib.closing(FlowClient.from_url(URL, **_client_options())) as client:
        workflow = FlowWorkflow(client, type=type, initial_state="charge")
        for state in ("charge", "ship"):
            workflow.state(state, **settings)(lambda ctx: ran.append(ctx.id))
        client.create(type + "-unpaid", type=type, state="waits_for_payment")
        worker = workflow.worker(block_ms=200)

        assert worker.run_once().claimed == 0
        workflow.start(type + "-new")
        assert worker.run_once().applied == 1
        assert ran == [type + "-new"]
        assert workflow.get(type + "-unpaid").state == "waits_for_payment"


def test_an_async_worker_follows_the_same_rules() -> None:
    type = f"py-async-crashed-{uuid.uuid4().hex}"
    ran: list[str] = []

    async def turn(states: list[str], **options: Any) -> tuple[int, int, int]:
        client = AsyncFlowClient.from_url(URL, **_client_options())
        try:
            workflow = AsyncWorkflow(client, type=type, states=states, **options)
            for state in states:

                async def handler(_ctx: Any, state: str = state) -> Any:
                    ran.append(state)
                    return complete()

                workflow.state(state)(handler)
            result = await workflow.run_once()
            return result.claimed, result.applied, result.released
        finally:
            await client.close()

    with contextlib.closing(FlowClient.from_url(URL, **_client_options())) as client:
        client.create("order-" + type, type=type, state="ship")

        die_in_ship(client, type)
        assert asyncio.run(turn(["charge"])) == (1, 0, 1)
        die_in_ship(client, type)
        assert asyncio.run(turn(["charge", "pack"], block_ms=200)) == (1, 0, 1)
        assert ran == []
        die_in_ship(client, type)
        assert asyncio.run(turn(["charge", "ship"])) == (1, 1, 0)
        assert ran == ["ship"]
        assert client.get("order-" + type).state == "completed"
