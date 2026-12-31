"""Live integration tests for ferricstore2 v0.2.18 features (ADR-066, ADR-067, ADR-068).

Runs against native TCP (``ferric://``) and HTTPS (JSON & MessagePack) endpoints.
"""

from __future__ import annotations

import asyncio
import os
import ssl
import time
import uuid
from collections.abc import Iterator
from typing import Any

import pytest

from ferricstore import (
    ArchiveStatus,
    AsyncFlowClient,
    AsyncQueueFlowWorker,
    AsyncWorkflowClient,
    FlowClient,
    QueueFlowWorker,
    WorkerPoolConfig,
    WorkflowClient,
    complete,
)
from ferricstore.errors import FerricStoreError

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
    c = FlowClient.from_url(URL, **_client_options())
    try:
        try:
            c.archive_status()
        except FerricStoreError as exc:
            if "0.2.18" in str(exc):
                pytest.skip("server predates ferricstore2 0.2.18")
            raise
        yield c
    finally:
        c.close()


def _create_states(
    client: FlowClient,
    *states: str,
    partition_key: str | None = None,
    apart_ms: int = 100,
) -> str:
    flow_type = f"py-v0218-state-{uuid.uuid4().hex[:10]}"
    now = int(time.time() * 1_000)
    for idx, state_name in enumerate(states):
        client.create(
            f"{flow_type}-{state_name}-{idx}",
            type=flow_type,
            state=state_name,
            partition_key=partition_key,
            run_at_ms=now - apart_ms * (len(states) - idx),
        )
    return flow_type


def test_prefer_states_ordering_window_combined_and_complete_and_claim(
    client: FlowClient,
) -> None:
    # 1. Preferred states are claimed first in listed order, then oldest remaining.
    flow_type = _create_states(client, "low", "med", "high", "urgent")
    taken: list[str] = []
    for _ in range(4):
        jobs = client.claim_flows(
            flow_type,
            states=["low", "med", "high", "urgent"],
            worker="w1",
            limit=1,
            prefer_states=["urgent", "high"],
            include_state=True,
        )
        assert len(jobs) == 1
        taken.append(jobs[0].run_state or "")
    assert taken == ["urgent", "high", "low", "med"]

    # 2. Shared prefer_window_ms bounds how long an older state may be passed over.
    ft_win = _create_states(client, "old", "warm", apart_ms=5_000)
    jobs_old = client.claim_due(
        ft_win,
        states=["old", "warm"],
        worker="w1",
        limit=1,
        prefer_states=["warm"],
        prefer_window_ms=5_000,
    )
    assert [j.run_state for j in jobs_old] == ["old"]

    ft_win2 = _create_states(client, "old", "warm", apart_ms=5_000)
    jobs_warm = client.claim_due(
        ft_win2,
        states=["old", "warm"],
        worker="w1",
        limit=1,
        prefer_states=["warm"],
        prefer_window_ms=5_001,
    )
    assert [j.run_state for j in jobs_warm] == ["warm"]

    # 3. Combined prefer_partitions + prefer_states.
    ft_combo = f"py-v0218-combo-{uuid.uuid4().hex[:10]}"
    now = int(time.time() * 1_000)
    for idx, (part, st) in enumerate(
        [("p-a", "low"), ("p-a", "urgent"), ("p-b", "low"), ("p-b", "urgent")]
    ):
        client.create(
            f"{ft_combo}-{idx}",
            type=ft_combo,
            state=st,
            partition_key=part,
            run_at_ms=now - (4 - idx) * 100,
        )
    first = client.claim_due(
        ft_combo,
        states=["low", "urgent"],
        worker="w1",
        partition_key="ANY",
        limit=1,
        prefer_partitions=["p-b"],
        prefer_states=["urgent"],
    )
    assert len(first) == 1
    assert first[0].partition_key == "p-b"
    assert first[0].run_state == "urgent"

    # 4. complete_flows_and_claim_flows with prefer_states.
    ft_cc = _create_states(client, "low", "urgent")
    held = client.claim_flows(ft_cc, state="low", worker="w1", limit=1, include_state=True)
    # Create another low + urgent, then complete held & claim preferring urgent.
    client.create(f"{ft_cc}-low2", type=ft_cc, state="low", run_at_ms=now - 500)
    next_jobs = client.complete_flows_and_claim_flows(
        held,
        type=ft_cc,
        states=["low", "urgent"],
        worker="w1",
        limit=1,
        prefer_states=["urgent"],
        include_state=True,
    )
    assert len(next_jobs) == 1
    assert next_jobs[0].run_state == "urgent"


def test_prefer_states_workflow_worker_and_push_sync(client: FlowClient) -> None:
    # Multi-state WorkflowWorker claims preferred state first.
    ft = f"py-v0218-wf-{uuid.uuid4().hex[:10]}"
    wf = WorkflowClient(client).workflow(type=ft, initial_state="low")
    seen: list[str] = []

    @wf.state("low")
    def handle_low(ctx: Any) -> Any:
        seen.append(f"low:{ctx.id}")
        return complete()

    @wf.state("urgent")
    def handle_urgent(ctx: Any) -> Any:
        seen.append(f"urgent:{ctx.id}")
        return complete()

    now = int(time.time() * 1_000)
    client.create(f"{ft}-1", type=ft, state="low", run_at_ms=now - 200)
    client.create(f"{ft}-2", type=ft, state="urgent", run_at_ms=now - 100)

    worker = wf.worker(batch_size=1, prefer_states=["urgent"])
    try:
        assert worker.run_once().applied == 1
        assert worker.run_once().applied == 1
    finally:
        worker.close()
    assert seen == [f"urgent:{ft}-2", f"low:{ft}-1"]

    # Native push subscription with prefer_states (state=None claims all states).
    if not URL.startswith("http"):
        ft_push = _create_states(client, "low", "urgent")
        with client.open_push_subscription(
            ft_push,
            worker="push-w",
            initial_credits=1,
            max_batch=1,
            prefer_states=["urgent"],
            include_state=True,
        ) as sub:
            batch = sub.recv(timeout=5.0)
            assert batch is not None and len(batch) == 1
            assert batch[0].run_state == "urgent"


def test_worker_heartbeat_commands_and_opt_in_pool_sync(client: FlowClient) -> None:
    pool_name = f"py-v0218-pool-{uuid.uuid4().hex[:10]}"
    partitions = ["p-a", "p-b", "p-c", "p-d"]

    hb1 = client.worker_heartbeat(pool_name, "w-1", partitions, ttl_ms=10_000)
    assert hb1.workers == 1
    assert set(hb1.assigned_partitions) == set(partitions)

    hb2 = client.worker_heartbeat(pool_name, "w-2", partitions, ttl_ms=10_000)
    assert hb2.workers == 2
    hb1_again = client.worker_heartbeat(pool_name, "w-1", partitions, ttl_ms=10_000)
    # Disjoint partition split across the 2 live workers.
    assert set(hb1_again.assigned_partitions).isdisjoint(set(hb2.assigned_partitions))
    assert set(hb1_again.assigned_partitions) | set(hb2.assigned_partitions) == set(partitions)

    listed = client.list_workers(pool_name, limit=10)
    assert listed.count == 2
    assert {w.worker for w in listed.workers} == {"w-1", "w-2"}

    assert client.worker_leave(pool_name, "w-2") is None
    hb1_solo = client.worker_heartbeat(pool_name, "w-1", partitions, ttl_ms=10_000)
    assert hb1_solo.workers == 1
    assert set(hb1_solo.assigned_partitions) == set(partitions)
    assert client.worker_leave(pool_name, "w-1") is None

    # Opt-in QueueFlowWorker with worker_pool heartbeats, claims, and leaves cleanly on close.
    pool2 = f"py-v0218-qpool-{uuid.uuid4().hex[:10]}"
    flow_type = f"py-v0218-qtype-{uuid.uuid4().hex[:10]}"
    client.create(f"{flow_type}-1", type=flow_type, partition_key="p-a")
    worker = QueueFlowWorker(
        client,
        type=flow_type,
        partition_key="ANY",
        worker="pool-q-worker",
        worker_pool=WorkerPoolConfig(pool=pool2, partition_keys=["p-a", "p-b"], ttl_ms=10_000),
    )
    try:
        res = worker.run_once(lambda _job: "ok")
        assert res.completed == 1
        active = client.list_workers(pool2)
        assert active.count == 1
        assert worker._pool_keeper is not None
        assert active.workers[0].worker == worker._pool_keeper.worker
        assert active.workers[0].worker.startswith("pool-q-worker-")
    finally:
        worker.close()
    assert client.list_workers(pool2).count == 0


def test_push_subscription_with_worker_pool_sync(client: FlowClient) -> None:
    if URL.startswith("http"):
        pytest.skip("push delivery needs the native protocol")
    pool_name = f"py-v0218-pushpool-{uuid.uuid4().hex[:10]}"
    flow_type = f"py-v0218-pushtype-{uuid.uuid4().hex[:10]}"
    client.create(f"{flow_type}-1", type=flow_type, partition_key="p-a")

    with client.open_push_subscription(
        flow_type,
        worker="push-pool-1",
        partition_key="ANY",
        initial_credits=2,
        worker_pool=WorkerPoolConfig(
            pool=pool_name,
            partition_keys=["p-a", "p-b"],
            ttl_ms=3_000,
        ),
    ) as sub:
        assert client.list_workers(pool_name).count == 1
        batch = sub.recv(timeout=5.0)
        assert batch is not None and len(batch) == 1
        assert batch[0].id == f"{flow_type}-1"
        client.complete(
            batch[0].id,
            lease_token=batch[0].lease_token,
            fencing_token=batch[0].fencing_token,
            partition_key=batch[0].partition_key,
        )
    assert client.list_workers(pool_name).count == 0


def test_archive_status_on_plain_node_sync(client: FlowClient) -> None:
    status = client.archive_status()
    assert isinstance(status, ArchiveStatus)
    assert status.configured is False
    assert status.classes == ()

    # Policy update without archive succeeds on plain node.
    ft = f"py-v0218-pol-{uuid.uuid4().hex[:10]}"
    pol = client.install_policy(ft, max_releases=50)
    assert pol.archive is None


def test_v0218_features_async_end_to_end() -> None:
    asyncio.run(_run_v0218_features_async_end_to_end())


async def _run_v0218_features_async_end_to_end() -> None:
    client = AsyncFlowClient.from_url(URL, **_client_options())
    try:
        try:
            status = await client.archive_status()
        except FerricStoreError as exc:
            if "0.2.18" in str(exc):
                pytest.skip("server predates ferricstore2 0.2.18")
            raise
        assert status.configured is False

        # Async prefer_states on claim_flows + AsyncWorkflow multi-state claiming.
        ft = f"py-v0218-awf-{uuid.uuid4().hex[:10]}"
        now = int(time.time() * 1_000)
        await client.create(f"{ft}-low", type=ft, state="low", run_at_ms=now - 200)
        await client.create(f"{ft}-urgent", type=ft, state="urgent", run_at_ms=now - 100)

        awf = AsyncWorkflowClient(client).workflow(
            type=ft,
            states=["low", "urgent"],
            initial_state="low",
            batch_size=1,
            prefer_states=["urgent"],
        )
        seen: list[str] = []

        @awf.state("low")
        async def _low(ctx: Any) -> Any:
            seen.append(f"low:{ctx.id}")
            return complete()

        @awf.state("urgent")
        async def _urgent(ctx: Any) -> Any:
            seen.append(f"urgent:{ctx.id}")
            return complete()

        try:
            assert (await awf.run_once()).applied == 1
            assert (await awf.run_once()).applied == 1
        finally:
            await awf.close()
        assert seen == [f"urgent:{ft}-urgent", f"low:{ft}-low"]

        # Async worker_heartbeat + list_workers + worker_leave + AsyncQueueFlowWorker worker_pool.
        pool_name = f"py-v0218-apool-{uuid.uuid4().hex[:10]}"
        hb = await client.worker_heartbeat(pool_name, "aw-1", ["a", "b"], ttl_ms=10_000)
        assert hb.workers == 1
        listed = await client.list_workers(pool_name)
        assert listed.count == 1
        await client.worker_leave(pool_name, "aw-1")
        assert (await client.list_workers(pool_name)).count == 0

        aq_type = f"py-v0218-aq-{uuid.uuid4().hex[:10]}"
        await client.create(f"{aq_type}-1", type=aq_type, partition_key="a")
        aq_worker = AsyncQueueFlowWorker(
            client,
            type=aq_type,
            partition_key="ANY",
            worker="async-pool-w",
            worker_pool=WorkerPoolConfig(pool=pool_name, partition_keys=["a", "b"], ttl_ms=10_000),
        )
        try:
            res = await aq_worker.run_once(lambda _job: "ok")
            assert res.completed == 1
            assert (await client.list_workers(pool_name)).count == 1
        finally:
            await aq_worker.close()
        assert (await client.list_workers(pool_name)).count == 0
    finally:
        await client.close()
