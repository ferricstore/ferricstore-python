"""Claims that prefer partitions against a real server (ferricstore2 0.2.12+)."""

from __future__ import annotations

import asyncio
import os
import ssl
import time
import uuid
from collections.abc import Iterator
from typing import Any

import pytest

from ferricstore import AsyncFlowClient, ClaimedFlow, FlowClient
from ferricstore.async_worker import AsyncQueueFlowWorker
from ferricstore.errors import FerricStoreError
from ferricstore.worker import QueueFlowWorker

pytestmark = pytest.mark.skipif(
    os.environ.get("FERRICSTORE_INTEGRATION") != "1",
    reason="set FERRICSTORE_INTEGRATION=1 to run FerricStore integration tests",
)

URL = os.environ.get("FERRICSTORE_URL", "ferric://127.0.0.1:6388")


def _client_options() -> dict[str, Any]:
    if not URL.startswith(("http://", "https://")):
        return {}
    options: dict[str, Any] = {}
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
            client.claim_flows(
                f"none-{uuid.uuid4().hex}",
                worker="w",
                partition_key="ANY",
                prefer_partitions=["p"],
            )
        except FerricStoreError as error:
            # An older server refuses the option, it does not claim without it.
            refusal = "syntax error" if URL.startswith("http") else "prefer_partitions"
            assert refusal in str(error).lower()
            pytest.skip("server predates preferred partitions (ferricstore2 0.2.12)")
        yield client
    finally:
        client.close()


def _create(client: FlowClient, *partitions: str, apart_ms: int = 100) -> tuple[str, list[str]]:
    """One Flow in each partition, each due after the one before it."""
    run = f"py-sdk-prefer-{uuid.uuid4().hex[:12]}"
    now = int(time.time() * 1_000)
    names = [f"{run}-{partition}" for partition in partitions]
    for index, name in enumerate(names):
        client.create(
            f"{name}-flow",
            type=run,
            state="queued",
            partition_key=name,
            run_at_ms=now - apart_ms * (len(names) - index),
        )
    return run, names


def _partitions(jobs: list[ClaimedFlow]) -> list[str]:
    return [
        job.partition_key.decode() if isinstance(job.partition_key, bytes) else job.partition_key
        for job in jobs
        if job.partition_key is not None
    ]


def test_a_claim_takes_the_preferred_partitions_first_and_then_the_oldest(
    client: FlowClient,
) -> None:
    run, [a, b, c, d] = _create(client, "a", "b", "c", "d")
    taken = []
    for _ in range(4):
        jobs = client.claim_flows(
            run, worker="w", partition_key="ANY", limit=1, prefer_partitions=[d, c]
        )
        taken += _partitions(jobs)
    assert taken == [d, c, a, b]


def test_a_flow_is_not_passed_over_for_one_due_a_window_later(client: FlowClient) -> None:
    run, [old, warm] = _create(client, "old", "warm", apart_ms=5_000)
    claim: dict[str, Any] = {"worker": "w", "partition_keys": [old, warm], "limit": 1}
    jobs = client.claim_flows(run, **claim, prefer_partitions=[warm], prefer_window_ms=5_000)
    assert _partitions(jobs) == [old]

    run, [old, warm] = _create(client, "old", "warm", apart_ms=5_000)
    claim["partition_keys"] = [old, warm]
    records = client.claim_due(run, **claim, prefer_partitions=[warm], prefer_window_ms=5_001)
    assert [record.partition_key for record in records] == [warm]


def test_a_preference_outside_the_claims_partitions_is_refused(client: FlowClient) -> None:
    run, [a, b] = _create(client, "a", "b")
    with pytest.raises(FerricStoreError, match="prefer_partitions"):
        client.claim_flows(run, worker="w", partition_keys=[a], prefer_partitions=[b])


def test_complete_and_claim_prefers(client: FlowClient) -> None:
    run, [a, b, c] = _create(client, "a", "b", "c")
    held = client.claim_flows(run, worker="w", partition_key=a, limit=1)
    held = client.complete_flows_and_claim_flows(
        held, type=run, worker="w", partition_key="ANY", limit=1, prefer_partitions=[c]
    )
    assert _partitions(held) == [c]
    held = client.complete_flows_and_claim_flows(
        held, type=run, worker="w", partition_key="ANY", limit=1, prefer_partitions=[c]
    )
    assert _partitions(held) == [b]


def test_a_push_subscription_prefers(client: FlowClient) -> None:
    if URL.startswith("http"):
        pytest.skip("push delivery needs the native protocol")
    run, [_a, b, c] = _create(client, "a", "b", "c")
    with client.open_push_subscription(
        run,
        worker="w",
        initial_credits=1,
        max_batch=1,
        partition_key="ANY",
        prefer_partitions=[c, b],
    ) as subscription:
        jobs = subscription.recv(timeout=5)
        assert jobs is not None
        assert _partitions(jobs) == [c]


def test_a_worker_prefers_what_it_holds_now(client: FlowClient) -> None:
    run, keys = _create(client, "a", "b", "c", "d")
    [a, b, c, d] = keys
    loaded = [d]
    seen: list[str] = []

    def handler(job: Any) -> None:
        seen.extend(_partitions([job]))
        loaded[:] = [b]

    worker = QueueFlowWorker(
        client, type=run, batch_size=1, partition_keys=keys, prefer_partitions=lambda: loaded
    )
    for _ in range(4):
        worker.run_once(handler)
    worker.close()
    assert seen == [d, b, a, c]


def test_the_async_client_and_worker_prefer(client: FlowClient) -> None:
    run, keys = _create(client, "a", "b", "c")
    [a, b, c] = keys

    async def scenario() -> list[str]:
        seen: list[str] = []
        async_client = AsyncFlowClient.from_url(URL, **_client_options())
        try:
            jobs = await async_client.claim_flows(
                run, worker="w", partition_key="ANY", limit=1, prefer_partitions=[c]
            )
            seen += _partitions(jobs)

            async def handler(job: Any) -> None:
                seen.extend(_partitions([job]))

            worker = AsyncQueueFlowWorker(
                async_client,
                type=run,
                batch_size=1,
                partition_keys=keys,
                prefer_partitions=[b],
                fuse_complete_claim=True,
                idle_sleep_s=0.01,
            )
            worker.start(handler)
            async with asyncio.timeout(10):
                while len(seen) < 3:  # noqa: ASYNC110
                    await asyncio.sleep(0.01)
            await worker.close()
        finally:
            await async_client.close()
        return seen

    assert asyncio.run(scenario()) == [c, b, a]
