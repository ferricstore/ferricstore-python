"""A handler that runs again does not make the call of ``ctx.effect`` again. On a real server."""

from __future__ import annotations

import asyncio
import contextlib
import os
import ssl
import uuid
from typing import Any

import pytest

from ferricstore import (
    AsyncFlowClient,
    AsyncWorkflow,
    FlowClient,
    FlowWorkflow,
    RetryPolicy,
    complete,
)
from ferricstore.errors import EffectAlreadyReservedError

pytestmark = pytest.mark.skipif(
    os.environ.get("FERRICSTORE_INTEGRATION") != "1",
    reason="set FERRICSTORE_INTEGRATION=1 to run FerricStore integration tests",
)

URL = os.environ.get("FERRICSTORE_URL", "ferric://127.0.0.1:6388")
AT_ONCE = RetryPolicy(max_retries=3, backoff="fixed", base_ms=1, max_ms=1, jitter_pct=0)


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


class Orders:
    """What happens around a payment. Only the first run has a fault."""

    def __init__(self, fault: str) -> None:
        self.fault = fault
        self.runs = 0
        self.payments = 0
        self.found: list[str] = []

    def pay(self) -> None:
        self.payments += 1
        if self.fault == "in the block" and self.runs == 1:
            raise TimeoutError("no answer from the bank")

    def go_on(self) -> None:
        if self.fault == "after the block" and self.runs == 1:
            raise RuntimeError("a later line of the handler")


FAULTS = pytest.mark.parametrize(
    ("fault", "status"), [("in the block", "failed"), ("after the block", "confirmed")]
)


@FAULTS
def test_a_flow_goes_on_without_paying_again(fault: str, status: str) -> None:
    type, orders = f"py-effect-{uuid.uuid4().hex}", Orders(fault)
    with contextlib.closing(FlowClient.from_url(URL, **_client_options())) as client:
        workflow = FlowWorkflow(client, type=type, initial_state="charge")

        @workflow.state("charge", retry_policy=AT_ONCE)
        def charge(ctx: Any) -> Any:
            orders.runs += 1
            try:
                with ctx.effect("charge", "payment", idempotency_key=ctx.id):
                    orders.pay()
            except EffectAlreadyReservedError as error:
                orders.found.append(error.reservation.status)
            orders.go_on()
            return complete()

        workflow.install_policy()
        workflow.start("order-" + type)
        worker = workflow.worker(block_ms=1_000)
        for _ in range(5):
            if workflow.get("order-" + type).state != "completed":
                worker.run_once()

        assert workflow.get("order-" + type).state == "completed"
        assert (orders.runs, orders.payments, orders.found) == (2, 1, [status])
        assert client.effect_get("order-" + type, "charge").status == status


@FAULTS
def test_an_async_flow_goes_on_without_paying_again(fault: str, status: str) -> None:
    type, orders = f"py-async-effect-{uuid.uuid4().hex}", Orders(fault)

    async def run() -> None:
        client = AsyncFlowClient.from_url(URL, **_client_options())
        try:
            workflow = AsyncWorkflow(client, type=type, initial_state="charge", block_ms=1_000)

            @workflow.state("charge", retry_policy=AT_ONCE)
            async def charge(ctx: Any) -> Any:
                orders.runs += 1
                try:
                    async with ctx.effect("charge", "payment", idempotency_key=ctx.id):
                        orders.pay()
                except EffectAlreadyReservedError as error:
                    orders.found.append(error.reservation.status)
                orders.go_on()
                return complete()

            await workflow.install_policy()
            await workflow.start_flow("order-" + type)
            for _ in range(5):
                if (await client.get("order-" + type)).state != "completed":
                    await workflow.run_once()

            assert (await client.get("order-" + type)).state == "completed"
            assert (orders.runs, orders.payments, orders.found) == (2, 1, [status])
            assert (await client.effect_get("order-" + type, "charge")).status == status
        finally:
            await client.close()

    asyncio.run(run())
