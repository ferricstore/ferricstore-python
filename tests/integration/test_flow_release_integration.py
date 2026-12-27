"""FLOW.RELEASE and a draining worker against a real server (ferricstore2 0.2.11+)."""

from __future__ import annotations

import asyncio
import os
import ssl
import threading
import time
import uuid
from collections.abc import Iterator
from typing import Any

import pytest

from ferricstore import AsyncFlowClient, ClaimedFlow, FlowClient
from ferricstore.async_worker import AsyncQueueFlowWorker
from ferricstore.errors import FerricStoreError, StaleLeaseError
from ferricstore.worker import QueueFlowWorker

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


@pytest.fixture
def client() -> Iterator[FlowClient]:
    client = FlowClient.from_url(URL, **_client_options())
    try:
        try:
            client.release(f"no-such-flow-{uuid.uuid4().hex}", lease_token=b"none", fencing_token=1)
        except FerricStoreError as error:
            if "unknown command" in str(error).lower() or "unsupported" in str(error).lower():
                pytest.skip("server predates FLOW.RELEASE (ferricstore2 0.2.11)")
        yield client
    finally:
        client.close()


def _type() -> str:
    return f"py-sdk-release-{uuid.uuid4().hex}"


def _claim(client: FlowClient, flow_type: str, limit: int = 10) -> list[ClaimedFlow]:
    return client.claim_flows(
        flow_type, state="queued", worker="w", partition_key=flow_type, limit=limit
    )


def _attempts(client: FlowClient, id: str, partition_key: str) -> int:
    record = client.get(id, partition_key=partition_key)
    assert record is not None and record.raw is not None
    raw = {str(k.decode() if isinstance(k, bytes) else k): v for k, v in record.raw.items()}
    return int(raw.get("attempts") or 0)


def test_a_released_flow_is_due_again_with_no_attempt_spent(client: FlowClient) -> None:
    flow_type = _type()
    client.create(f"{flow_type}:a", type=flow_type, state="queued", partition_key=flow_type)
    [held] = _claim(client, flow_type)
    lease = {"lease_token": held.lease_token, "fencing_token": held.fencing_token}
    client.release(held.id, partition_key=flow_type, reason="spot", **lease)

    record = client.get(held.id, partition_key=flow_type)
    assert record is not None
    assert (record.state, record.releases) == ("queued", 1)
    assert _attempts(client, held.id, flow_type) == 0
    with pytest.raises(StaleLeaseError):
        client.complete(held.id, partition_key=flow_type, **lease)
    [again] = _claim(client, flow_type)
    assert again.id == held.id


def test_release_many_can_wait_until_a_time(client: FlowClient) -> None:
    flow_type = _type()
    for name in "ab":
        client.create(
            f"{flow_type}:{name}", type=flow_type, state="queued", partition_key=flow_type
        )
    held = _claim(client, flow_type)
    assert len(held) == 2
    client.release_many(flow_type, held, run_at_ms=int(time.time() * 1000) + 60_000)
    assert _claim(client, flow_type) == []


def test_a_release_past_the_policy_limit_is_a_retry(client: FlowClient) -> None:
    flow_type = _type()
    assert client.install_policy(flow_type, max_releases=1).max_releases == 1
    client.create(f"{flow_type}:a", type=flow_type, state="queued", partition_key=flow_type)
    for attempts in (0, 1):
        [held] = _claim(client, flow_type)
        client.release(
            held.id,
            partition_key=flow_type,
            lease_token=held.lease_token,
            fencing_token=held.fencing_token,
            run_at_ms=0,
        )
        assert _attempts(client, held.id, flow_type) == attempts


def test_a_drained_worker_hands_back_what_it_did_not_finish(client: FlowClient) -> None:
    flow_type = _type()
    for index in range(4):
        client.create(
            f"{flow_type}:{index}", type=flow_type, state="queued", partition_key=flow_type
        )
    started, gate = threading.Event(), threading.Event()
    worker = QueueFlowWorker(client, type=flow_type, state="queued", partition_key=flow_type)

    def handler(job: ClaimedFlow) -> None:
        started.set()
        gate.wait(10)

    worker.start(handler)
    try:
        assert started.wait(10)
        assert worker.drain(timeout=0.2).released == 4
    finally:
        gate.set()
    worker.close()
    assert len(_claim(client, flow_type)) == 4


def test_a_drained_async_worker_hands_back_what_it_did_not_finish(client: FlowClient) -> None:
    flow_type = _type()
    for index in range(4):
        client.create(
            f"{flow_type}:{index}", type=flow_type, state="queued", partition_key=flow_type
        )

    async def scenario() -> None:
        async_client = AsyncFlowClient.from_url(URL, **_client_options())
        started = asyncio.Event()

        async def handler(job: ClaimedFlow) -> None:
            started.set()
            await asyncio.sleep(60)

        worker = AsyncQueueFlowWorker(
            async_client, type=flow_type, state="queued", partition_key=flow_type
        )
        worker.start(handler)
        await asyncio.wait_for(started.wait(), 10)
        assert (await worker.drain(timeout=0.2)).released == 4
        await worker.close()
        await async_client.close()

    asyncio.run(scenario())
    assert len(_claim(client, flow_type)) == 4
