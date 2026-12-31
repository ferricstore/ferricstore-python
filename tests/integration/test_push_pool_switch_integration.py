"""Live integration tests for push resubscribe credit conservation and worker pool names.

Verifies against ferricstore2 v0.2.18+:
- Sync push rapid & steady preference switches never leak leased Flows (external FLOW.INFO check).
- Async push rapid & steady preference switches never leak leased Flows.
- Sync and async pool-backed push subscriptions handle live rebalances without leaking or stalling.
- Multiple workers sharing the same ``worker`` string without explicit
  ``WorkerPoolConfig(worker=...)`` register as distinct pool members in ``FLOW.WORKERS``
  and share partitions.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import threading
import time
import uuid
from typing import Any

import pytest

from ferricstore import (
    AsyncFlowClient,
    AsyncQueueFlowWorker,
    ClaimedFlow,
    FlowClient,
    QueueFlowWorker,
    WorkerPoolConfig,
)
from ferricstore.errors import FerricStoreError

pytestmark = pytest.mark.skipif(
    os.environ.get("FERRICSTORE_INTEGRATION") != "1",
    reason="set FERRICSTORE_INTEGRATION=1 to run FerricStore integration tests",
)

URL = os.environ.get("FERRICSTORE_URL", "ferric://127.0.0.1:6388")
PARTITIONS = ("p-0", "p-1", "p-2", "p-3")


def _require_native_v0218() -> str:
    if not URL.startswith(("ferric://", "ferrics://")):
        pytest.skip("push delivery needs the native protocol")
    client = FlowClient.from_url(URL)
    try:
        try:
            client.archive_status()
        except FerricStoreError as exc:
            if "0.2.18" in str(exc):
                pytest.skip("server predates ferricstore2 0.2.18")
            raise
    finally:
        client.close()
    return URL


def _seed_flows(
    client: FlowClient,
    flow_type: str,
    count: int,
    partitions: tuple[str, ...] = PARTITIONS,
) -> None:
    for start in range(0, count, 200):
        batch = range(start, min(count, start + 200))
        items: list[Any] = []
        for idx in batch:
            items.extend([f"{flow_type}-{idx}", partitions[idx % len(partitions)], ""])
        client.command(
            "FLOW.CREATE_MANY",
            "MIXED",
            "TYPE",
            flow_type,
            "STATE",
            "queued",
            "ITEMS",
            *items,
        )


def _running_count(
    client: FlowClient,
    flow_type: str,
    partitions: tuple[str, ...] = PARTITIONS,
) -> int:
    total = 0
    for partition in partitions:
        info = client.command("FLOW.INFO", flow_type, "PARTITION", partition)
        if isinstance(info, dict):
            raw = info.get(b"running", info.get("running", 0))
            total += int(raw)
    return total


def _watch_running_counts(
    url: str,
    flow_type: str,
    stop: threading.Event,
    partitions: tuple[str, ...] = PARTITIONS,
) -> tuple[threading.Thread, dict[str, Any]]:
    stats: dict[str, Any] = {"max_running": 0, "samples": []}

    def _run() -> None:
        watcher = FlowClient.from_url(url)
        try:
            while not stop.is_set():
                running = _running_count(watcher, flow_type, partitions)
                stats["max_running"] = max(stats["max_running"], running)
                stats["samples"].append(running)
                stop.wait(0.02)
        finally:
            watcher.close()

    thread = threading.Thread(target=_run, daemon=True)
    thread.start()
    return thread, stats


def test_sync_push_rapid_switch_does_not_leak_leased_flows() -> None:
    url = _require_native_v0218()
    flow_type = f"py-sync-rapid-{uuid.uuid4().hex[:10]}"
    initial_credits = 1

    admin = FlowClient.from_url(url)
    sub_client = FlowClient.from_url(url)
    done_client = FlowClient.from_url(url)
    stop_watch = threading.Event()
    stop_rotate = threading.Event()
    watch_thread: threading.Thread | None = None
    rotate_thread: threading.Thread | None = None

    try:
        _seed_flows(admin, flow_type, 800)
        watch_thread, stats = _watch_running_counts(url, flow_type, stop_watch)

        rotate_stats: dict[str, Any] = {"switches": 0, "errors": []}
        sub = sub_client.open_push_subscription(
            flow_type,
            worker="w-sync-rapid",
            initial_credits=initial_credits,
            max_batch=1,
            partition_key="ANY",
            lease_ms=60_000,
        )

        def _rotate() -> None:
            idx = 0
            while not stop_rotate.is_set():
                try:
                    if sub.resubscribe(prefer_partitions=[PARTITIONS[idx % len(PARTITIONS)]]):
                        rotate_stats["switches"] += 1
                except Exception as exc:
                    if not stop_rotate.is_set():
                        rotate_stats["errors"].append(repr(exc))
                idx += 1
                stop_rotate.wait(0.005)

        rotate_thread = threading.Thread(target=_rotate, daemon=True)
        rotate_thread.start()

        completed = 0
        granted = initial_credits
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline and completed < 400:
            batch = sub.recv(timeout=2.0)
            assert batch is not None, (
                f"sync push stalled after {completed} jobs; switches={rotate_stats}, watch={stats}"
            )
            for job in batch:
                done_client.complete(
                    job.id,
                    lease_token=job.lease_token,
                    fencing_token=job.fencing_token,
                    partition_key=job.partition_key,
                )
                completed += 1
                sub.grant_credits(1)
                granted += 1

        stop_rotate.set()
        rotate_thread.join(timeout=5.0)

        # Drain the remaining outstanding credits before closing so no in-flight credit
        # races with the final UNSUBSCRIBE on close().
        drain_deadline = time.monotonic() + 3.0
        while completed < granted and time.monotonic() < drain_deadline:
            leftover = sub.recv(timeout=0.5)
            if not leftover:
                continue
            for job in leftover:
                done_client.complete(
                    job.id,
                    lease_token=job.lease_token,
                    fencing_token=job.fencing_token,
                    partition_key=job.partition_key,
                )
                completed += 1
        sub.close()

        time.sleep(0.1)
        stop_watch.set()
        watch_thread.join(timeout=5.0)
        end_running = _running_count(admin, flow_type)

        assert completed >= 20, f"too few jobs completed: {completed}, rotate={rotate_stats}"
        assert completed == granted, (
            f"credit conservation mismatch: completed={completed}, granted={granted}, "
            f"end_running={end_running}, switches={rotate_stats['switches']}"
        )
        assert rotate_stats["switches"] >= 5, f"expected switches, got {rotate_stats}"
        assert not rotate_stats["errors"], f"switch errors: {rotate_stats['errors']}"
        assert stats["max_running"] <= initial_credits + 2, (
            f"sync rapid switch over-leased Flows: max_running={stats['max_running']}, "
            f"end_running={end_running}, switches={rotate_stats['switches']}, completed={completed}"
        )
        assert end_running == 0, (
            f"sync rapid switch leaked {end_running} leased Flows "
            f"(max_running={stats['max_running']}, switches={rotate_stats['switches']})"
        )
    finally:
        stop_rotate.set()
        stop_watch.set()
        if rotate_thread is not None:
            rotate_thread.join(timeout=2.0)
        if watch_thread is not None:
            watch_thread.join(timeout=2.0)
        done_client.close()
        sub_client.close()
        admin.close()


def test_sync_push_steady_switch_does_not_leak_leased_flows() -> None:
    url = _require_native_v0218()
    flow_type = f"py-sync-steady-{uuid.uuid4().hex[:10]}"
    initial_credits = 4

    admin = FlowClient.from_url(url)
    sub_client = FlowClient.from_url(url)
    done_client = FlowClient.from_url(url)
    stop_watch = threading.Event()
    stop_rotate = threading.Event()
    watch_thread: threading.Thread | None = None
    rotate_thread: threading.Thread | None = None

    try:
        _seed_flows(admin, flow_type, 600)
        watch_thread, stats = _watch_running_counts(url, flow_type, stop_watch)

        rotate_stats: dict[str, Any] = {"switches": 0, "errors": []}
        sub = sub_client.open_push_subscription(
            flow_type,
            worker="w-sync-steady",
            initial_credits=initial_credits,
            max_batch=2,
            partition_key="ANY",
            lease_ms=60_000,
        )

        def _rotate() -> None:
            idx = 0
            while not stop_rotate.is_set():
                try:
                    if sub.resubscribe(prefer_partitions=[PARTITIONS[idx % len(PARTITIONS)]]):
                        rotate_stats["switches"] += 1
                except Exception as exc:
                    if not stop_rotate.is_set():
                        rotate_stats["errors"].append(repr(exc))
                idx += 1
                stop_rotate.wait(0.15)

        rotate_thread = threading.Thread(target=_rotate, daemon=True)
        rotate_thread.start()

        completed = 0
        granted = initial_credits
        deadline = time.monotonic() + 2.5
        while time.monotonic() < deadline and completed < 300:
            batch = sub.recv(timeout=2.0)
            assert batch is not None, (
                f"sync steady push stalled after {completed} jobs; switches={rotate_stats}"
            )
            for job in batch:
                time.sleep(0.01)
                done_client.complete(
                    job.id,
                    lease_token=job.lease_token,
                    fencing_token=job.fencing_token,
                    partition_key=job.partition_key,
                )
                completed += 1
                sub.grant_credits(1)
                granted += 1

        stop_rotate.set()
        rotate_thread.join(timeout=5.0)

        drain_deadline = time.monotonic() + 3.0
        while completed < granted and time.monotonic() < drain_deadline:
            leftover = sub.recv(timeout=0.5)
            if not leftover:
                continue
            for job in leftover:
                done_client.complete(
                    job.id,
                    lease_token=job.lease_token,
                    fencing_token=job.fencing_token,
                    partition_key=job.partition_key,
                )
                completed += 1
        sub.close()

        time.sleep(0.1)
        stop_watch.set()
        watch_thread.join(timeout=5.0)
        end_running = _running_count(admin, flow_type)

        assert completed >= 20
        assert completed == granted, (
            f"sync steady credit mismatch: completed={completed}, granted={granted}, "
            f"end_running={end_running}"
        )
        assert rotate_stats["switches"] >= 5
        assert not rotate_stats["errors"]
        assert stats["max_running"] <= initial_credits + 2, (
            f"sync steady switch over-leased Flows: max_running={stats['max_running']}, "
            f"end_running={end_running}, switches={rotate_stats['switches']}"
        )
        assert end_running == 0, (
            f"sync steady switch leaked {end_running} leased Flows "
            f"(max_running={stats['max_running']}, switches={rotate_stats['switches']})"
        )
    finally:
        stop_rotate.set()
        stop_watch.set()
        if rotate_thread is not None:
            rotate_thread.join(timeout=2.0)
        if watch_thread is not None:
            watch_thread.join(timeout=2.0)
        done_client.close()
        sub_client.close()
        admin.close()


def test_async_push_rapid_switch_does_not_leak_leased_flows() -> None:
    url = _require_native_v0218()
    asyncio.run(_run_async_push_switch(url, rapid=True))


def test_async_push_steady_switch_does_not_leak_leased_flows() -> None:
    url = _require_native_v0218()
    asyncio.run(_run_async_push_switch(url, rapid=False))


async def _run_async_push_switch(url: str, *, rapid: bool) -> None:
    mode = "rapid" if rapid else "steady"
    flow_type = f"py-async-{mode}-{uuid.uuid4().hex[:10]}"
    initial_credits = 1 if rapid else 4
    max_batch = 1 if rapid else 2
    switch_interval_s = 0.005 if rapid else 0.15

    admin = FlowClient.from_url(url)
    sub_client = AsyncFlowClient.from_url(url)
    done_client = AsyncFlowClient.from_url(url)
    stop_watch = threading.Event()
    watch_thread: threading.Thread | None = None

    try:
        _seed_flows(admin, flow_type, 800)
        watch_thread, stats = _watch_running_counts(url, flow_type, stop_watch)

        sub = await sub_client.open_push_subscription(
            flow_type,
            worker=f"w-async-{mode}",
            initial_credits=initial_credits,
            max_batch=max_batch,
            partition_key="ANY",
            lease_ms=60_000,
        )

        stop_rotate = asyncio.Event()
        rotate_stats: dict[str, Any] = {"switches": 0, "errors": []}

        async def _rotate() -> None:
            idx = 0
            while not stop_rotate.is_set():
                try:
                    if await sub.resubscribe(prefer_partitions=[PARTITIONS[idx % len(PARTITIONS)]]):
                        rotate_stats["switches"] += 1
                except Exception as exc:
                    if not stop_rotate.is_set():
                        rotate_stats["errors"].append(repr(exc))
                idx += 1
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(stop_rotate.wait(), timeout=switch_interval_s)

        rotate_task = asyncio.create_task(_rotate())
        completed = 0
        granted = initial_credits
        deadline = time.monotonic() + (3.0 if rapid else 2.5)
        try:
            while time.monotonic() < deadline and completed < 400:
                batch = await sub.recv(timeout=2.0)
                assert batch is not None, (
                    f"async {mode} push stalled after {completed} jobs; switches={rotate_stats}"
                )
                for job in batch:
                    if not rapid:
                        await asyncio.sleep(0.01)
                    await done_client.complete(
                        job.id,
                        lease_token=job.lease_token,
                        fencing_token=job.fencing_token,
                        partition_key=job.partition_key,
                    )
                    completed += 1
                    await sub.grant_credits(1)
                    granted += 1
        finally:
            stop_rotate.set()
            await rotate_task

        drain_deadline = time.monotonic() + 3.0
        while completed < granted and time.monotonic() < drain_deadline:
            leftover = await sub.recv(timeout=0.5)
            if not leftover:
                continue
            for job in leftover:
                await done_client.complete(
                    job.id,
                    lease_token=job.lease_token,
                    fencing_token=job.fencing_token,
                    partition_key=job.partition_key,
                )
                completed += 1
        await sub.close()

        await asyncio.sleep(0.1)
        stop_watch.set()
        watch_thread.join(timeout=5.0)
        end_running = _running_count(admin, flow_type)

        assert completed >= 20
        assert completed == granted, (
            f"async {mode} credit mismatch: completed={completed}, granted={granted}, "
            f"end_running={end_running}"
        )
        assert rotate_stats["switches"] >= 5
        assert not rotate_stats["errors"], f"async {mode} switch errors: {rotate_stats['errors']}"
        assert stats["max_running"] <= initial_credits + 2, (
            f"async {mode} switch over-leased Flows: max_running={stats['max_running']}, "
            f"end_running={end_running}, switches={rotate_stats['switches']}"
        )
        assert end_running == 0, (
            f"async {mode} switch leaked {end_running} leased Flows "
            f"(max_running={stats['max_running']}, switches={rotate_stats['switches']})"
        )
    finally:
        stop_watch.set()
        if watch_thread is not None:
            watch_thread.join(timeout=2.0)
        await done_client.close()
        await sub_client.close()
        admin.close()


def test_sync_pool_push_worker_rebalances_without_leaking_flows() -> None:
    url = _require_native_v0218()
    flow_type = f"py-sync-poolpush-{uuid.uuid4().hex[:10]}"
    pool_name = f"pool-{flow_type}"
    initial_credits = 2

    admin = FlowClient.from_url(url)
    sub_client = FlowClient.from_url(url)
    done_client = FlowClient.from_url(url)
    peer_client = FlowClient.from_url(url)
    stop_watch = threading.Event()
    stop_churn = threading.Event()
    watch_thread: threading.Thread | None = None
    churn_thread: threading.Thread | None = None

    try:
        _seed_flows(admin, flow_type, 600)
        watch_thread, stats = _watch_running_counts(url, flow_type, stop_watch)

        sub = sub_client.open_push_subscription(
            flow_type,
            worker="pool-push-worker",
            initial_credits=initial_credits,
            max_batch=1,
            partition_key="ANY",
            lease_ms=60_000,
            worker_pool=WorkerPoolConfig(
                pool=pool_name,
                partition_keys=PARTITIONS,
                ttl_ms=1_000,
            ),
        )

        # Churn peer workers so FLOW.WORKER_HEARTBEAT changes assigned partitions repeatedly.
        def _churn_peers() -> None:
            idx = 0
            while not stop_churn.is_set():
                peer_name = f"peer-{idx}"
                with contextlib.suppress(Exception):
                    peer_client.worker_heartbeat(pool_name, peer_name, PARTITIONS, ttl_ms=1_000)
                if stop_churn.wait(0.4):
                    with contextlib.suppress(Exception):
                        peer_client.worker_leave(pool_name, peer_name)
                    break
                with contextlib.suppress(Exception):
                    peer_client.worker_leave(pool_name, peer_name)
                if stop_churn.wait(0.4):
                    break
                idx += 1

        churn_thread = threading.Thread(target=_churn_peers, daemon=True)
        churn_thread.start()

        completed = 0
        granted = initial_credits
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline and completed < 300:
            batch: list[ClaimedFlow] | None = sub.recv(timeout=2.0)
            assert batch is not None, f"sync pool push stalled after {completed} jobs"
            for job in batch:
                time.sleep(0.01)
                done_client.complete(
                    job.id,
                    lease_token=job.lease_token,
                    fencing_token=job.fencing_token,
                    partition_key=job.partition_key,
                )
                completed += 1
                sub.grant_credits(1)
                granted += 1

        stop_churn.set()
        churn_thread.join(timeout=5.0)

        drain_deadline = time.monotonic() + 3.0
        while completed < granted and time.monotonic() < drain_deadline:
            leftover = sub.recv(timeout=0.5)
            if not leftover:
                continue
            for job in leftover:
                done_client.complete(
                    job.id,
                    lease_token=job.lease_token,
                    fencing_token=job.fencing_token,
                    partition_key=job.partition_key,
                )
                completed += 1
        sub.close()

        time.sleep(0.1)
        stop_watch.set()
        watch_thread.join(timeout=5.0)
        end_running = _running_count(admin, flow_type)

        assert completed >= 20
        assert completed == granted, (
            f"sync pool push credit mismatch: completed={completed}, granted={granted}, "
            f"end_running={end_running}"
        )
        assert stats["max_running"] <= initial_credits + 2, (
            f"sync pool push over-leased Flows: max_running={stats['max_running']}, "
            f"end_running={end_running}"
        )
        assert end_running == 0, (
            f"sync pool push leaked {end_running} Flows (max_running={stats['max_running']})"
        )
    finally:
        stop_churn.set()
        stop_watch.set()
        if churn_thread is not None:
            churn_thread.join(timeout=2.0)
        if watch_thread is not None:
            watch_thread.join(timeout=2.0)
        peer_client.close()
        done_client.close()
        sub_client.close()
        admin.close()


def test_async_pool_push_worker_rebalances_without_leaking_flows() -> None:
    url = _require_native_v0218()
    asyncio.run(_run_async_pool_push_worker(url))


async def _run_async_pool_push_worker(url: str) -> None:
    flow_type = f"py-async-poolpush-{uuid.uuid4().hex[:10]}"
    pool_name = f"pool-{flow_type}"
    initial_credits = 2

    admin = FlowClient.from_url(url)
    sub_client = AsyncFlowClient.from_url(url)
    done_client = AsyncFlowClient.from_url(url)
    peer_client = AsyncFlowClient.from_url(url)
    stop_watch = threading.Event()
    watch_thread: threading.Thread | None = None

    try:
        _seed_flows(admin, flow_type, 600)
        watch_thread, stats = _watch_running_counts(url, flow_type, stop_watch)

        sub = await sub_client.open_push_subscription(
            flow_type,
            worker="async-pool-push-worker",
            initial_credits=initial_credits,
            max_batch=1,
            partition_key="ANY",
            lease_ms=60_000,
            worker_pool=WorkerPoolConfig(
                pool=pool_name,
                partition_keys=PARTITIONS,
                ttl_ms=1_000,
            ),
        )

        stop_churn = asyncio.Event()

        async def _churn_peers() -> None:
            idx = 0
            while not stop_churn.is_set():
                peer_name = f"apeer-{idx}"
                with contextlib.suppress(Exception):
                    await peer_client.worker_heartbeat(
                        pool_name, peer_name, PARTITIONS, ttl_ms=1_000
                    )
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(stop_churn.wait(), timeout=0.4)
                with contextlib.suppress(Exception):
                    await peer_client.worker_leave(pool_name, peer_name)
                if stop_churn.is_set():
                    break
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(stop_churn.wait(), timeout=0.4)
                idx += 1

        churn_task = asyncio.create_task(_churn_peers())
        completed = 0
        granted = initial_credits
        deadline = time.monotonic() + 3.0
        try:
            while time.monotonic() < deadline and completed < 300:
                batch = await sub.recv(timeout=2.0)
                assert batch is not None, f"async pool push stalled after {completed} jobs"
                for job in batch:
                    await asyncio.sleep(0.01)
                    await done_client.complete(
                        job.id,
                        lease_token=job.lease_token,
                        fencing_token=job.fencing_token,
                        partition_key=job.partition_key,
                    )
                    completed += 1
                    await sub.grant_credits(1)
                    granted += 1
        finally:
            stop_churn.set()
            await churn_task

        drain_deadline = time.monotonic() + 3.0
        while completed < granted and time.monotonic() < drain_deadline:
            leftover = await sub.recv(timeout=0.5)
            if not leftover:
                continue
            for job in leftover:
                await done_client.complete(
                    job.id,
                    lease_token=job.lease_token,
                    fencing_token=job.fencing_token,
                    partition_key=job.partition_key,
                )
                completed += 1
        await sub.close()

        await asyncio.sleep(0.1)
        stop_watch.set()
        watch_thread.join(timeout=5.0)
        end_running = _running_count(admin, flow_type)

        assert completed >= 20
        assert completed == granted, (
            f"async pool push credit mismatch: completed={completed}, granted={granted}, "
            f"end_running={end_running}"
        )
        assert stats["max_running"] <= initial_credits + 2, (
            f"async pool push over-leased Flows: max_running={stats['max_running']}, "
            f"end_running={end_running}"
        )
        assert end_running == 0, (
            f"async pool push leaked {end_running} Flows (max_running={stats['max_running']})"
        )
    finally:
        stop_watch.set()
        if watch_thread is not None:
            watch_thread.join(timeout=2.0)
        await peer_client.close()
        await done_client.close()
        await sub_client.close()
        admin.close()


def test_three_sync_workers_with_same_worker_name_register_distinctly_in_pool() -> None:
    url = _require_native_v0218()
    pool_name = f"py-names-sync-{uuid.uuid4().hex[:10]}"
    partitions = [f"p-{idx}" for idx in range(32)]
    admin = FlowClient.from_url(url)
    clients: list[FlowClient] = []
    workers: list[QueueFlowWorker] = []

    try:
        for _ in range(3):
            client = FlowClient.from_url(url)
            clients.append(client)
            worker = QueueFlowWorker(
                client,
                type=pool_name,
                worker="render",
                partition_key="ANY",
                worker_pool=WorkerPoolConfig(
                    pool=pool_name,
                    partition_keys=partitions,
                    ttl_ms=1_500,
                ),
                idle_sleep_s=0.05,
            )
            worker.start(lambda _job: None)
            workers.append(worker)

        # Wait for heartbeats to settle and report all 3 workers with disjoint partition shares.
        deadline = time.monotonic() + 6.0
        listed = admin.list_workers(pool_name)
        while time.monotonic() < deadline:
            listed = admin.list_workers(pool_name)
            shares = [
                len(w._pool_keeper.assigned_partitions())
                for w in workers
                if w._pool_keeper is not None
            ]
            if (
                listed.count == 3
                and not listed.settling
                and sum(shares) == len(partitions)
                and all(s > 0 for s in shares)
            ):
                break
            time.sleep(0.1)

        assert listed.count == 3, (
            f"expected 3 distinct pool members for worker='render', got count={listed.count}, "
            f"workers={[entry.worker for entry in listed.workers]}"
        )
        member_names = [entry.worker for entry in listed.workers]
        assert len(set(member_names)) == 3
        assert all(name.startswith("render-") for name in member_names)
        assigned_sets = [
            set(w._pool_keeper.assigned_partitions()) for w in workers if w._pool_keeper is not None
        ]
        assert set().union(*assigned_sets) == set(partitions)
        assert sum(len(s) for s in assigned_sets) == len(partitions)
        assert all(len(s) > 0 for s in assigned_sets), (
            f"expected each worker to receive partitions, got {[len(s) for s in assigned_sets]}"
        )
    finally:
        for worker in workers:
            worker.stop()
        for worker in workers:
            worker.join(timeout=3.0)
            worker.close()
        for client in clients:
            client.close()
        admin.close()


def test_three_async_workers_with_same_worker_name_register_distinctly_in_pool() -> None:
    url = _require_native_v0218()
    asyncio.run(_run_three_async_workers_same_name(url))


async def _run_three_async_workers_same_name(url: str) -> None:
    pool_name = f"py-names-async-{uuid.uuid4().hex[:10]}"
    partitions = [f"p-{idx}" for idx in range(32)]
    admin = AsyncFlowClient.from_url(url)
    clients: list[AsyncFlowClient] = []
    workers: list[AsyncQueueFlowWorker] = []
    tasks: list[asyncio.Task[Any]] = []

    try:
        for _ in range(3):
            client = AsyncFlowClient.from_url(url)
            clients.append(client)
            worker = AsyncQueueFlowWorker(
                client,
                type=pool_name,
                worker="render",
                partition_key="ANY",
                worker_pool=WorkerPoolConfig(
                    pool=pool_name,
                    partition_keys=partitions,
                    ttl_ms=1_500,
                ),
                idle_sleep_s=0.05,
            )
            tasks.append(worker.start(lambda _job: None))
            workers.append(worker)

        deadline = time.monotonic() + 6.0
        listed = await admin.list_workers(pool_name)
        while time.monotonic() < deadline:
            listed = await admin.list_workers(pool_name)
            shares = [
                len(w._pool_keeper.assigned_partitions())
                for w in workers
                if w._pool_keeper is not None
            ]
            if (
                listed.count == 3
                and not listed.settling
                and sum(shares) == len(partitions)
                and all(s > 0 for s in shares)
            ):
                break
            await asyncio.sleep(0.1)

        assert listed.count == 3, (
            f"expected 3 distinct async pool members for worker='render', "
            f"got count={listed.count}, workers={[entry.worker for entry in listed.workers]}"
        )
        member_names = [entry.worker for entry in listed.workers]
        assert len(set(member_names)) == 3
        assert all(name.startswith("render-") for name in member_names)
        assigned_sets = [
            set(w._pool_keeper.assigned_partitions()) for w in workers if w._pool_keeper is not None
        ]
        assert set().union(*assigned_sets) == set(partitions)
        assert sum(len(s) for s in assigned_sets) == len(partitions)
        assert all(len(s) > 0 for s in assigned_sets), (
            f"expected each async worker to receive partitions, "
            f"got {[len(s) for s in assigned_sets]}"
        )
    finally:
        for worker in workers:
            worker.stop()
        for task in tasks:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(task, timeout=3.0)
        for worker in workers:
            await worker.close()
        for client in clients:
            await client.close()
        await admin.close()
