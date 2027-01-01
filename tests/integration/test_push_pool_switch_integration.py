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
import logging
import os
import re
import signal
import subprocess
import threading
import time
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from ferricstore import (
    AsyncFlowClient,
    AsyncQueueFlowWorker,
    ClaimedFlow,
    FlowClient,
    QueueFlowWorker,
    RequestOutcomeUnknownError,
    WorkerPoolConfig,
)
from ferricstore.command_waits import command_timeout_override
from ferricstore.errors import FerricStoreError

_ROOT = Path(__file__).resolve().parents[2]

pytestmark = pytest.mark.skipif(
    os.environ.get("FERRICSTORE_INTEGRATION") != "1",
    reason="set FERRICSTORE_INTEGRATION=1 to run FerricStore integration tests",
)

URL = os.environ.get("FERRICSTORE_URL", "ferric://127.0.0.1:6388")
PARTITIONS = ("p-0", "p-1", "p-2", "p-3")
REFUSED_SWITCH_PARTITIONS = tuple(f"p-{i}" for i in range(24))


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


class _WarningRecorder(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.WARNING)
        self.messages: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.messages.append(record.getMessage())


def _resolve_ferricstore2_binary() -> str:
    explicit = os.environ.get("FERRICSTORE_BINARY")
    if explicit:
        return explicit
    script = _ROOT / "scripts" / "ensure_ferricstore2.sh"
    if not script.is_file():
        pytest.skip("FERRICSTORE_BINARY is not configured")
    result = subprocess.run(
        [str(script)],
        check=True,
        capture_output=True,
        text=True,
    )
    binary = result.stdout.strip()
    if not binary:
        pytest.skip("FERRICSTORE_BINARY is not configured")
    return binary


@contextlib.contextmanager
def _isolated_ferricstore2_server(tmp_path: Path) -> Iterator[tuple[subprocess.Popen[bytes], str]]:
    binary = _resolve_ferricstore2_binary()
    data_dir = tmp_path / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    out_path = tmp_path / "ferricstore2.out"
    err_path = tmp_path / "ferricstore2.err"
    child_env = dict(os.environ)
    child_env.pop("FERRICSTORE_BINARY", None)
    child_env.pop("FERRICSTORE_HTTP_COMPACT", None)

    with out_path.open("wb") as out_f, err_path.open("wb") as err_f:
        proc = subprocess.Popen(
            [
                binary,
                "--data-dir",
                str(data_dir),
                "--host",
                "127.0.0.1",
                "--port",
                "0",
                "--shards",
                "4",
                "--client-clock",
                "true",
            ],
            stdout=out_f,
            stderr=err_f,
            env=child_env,
        )
        try:
            port: int | None = None
            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    err_text = err_path.read_text(errors="replace")
                    raise AssertionError(
                        f"isolated ferricstore2 exited early ({proc.returncode}): {err_text}"
                    )
                out_text = out_path.read_text(errors="replace")
                match = re.search(r"^READY .*port=(\d+)", out_text, re.MULTILINE)
                if match is not None:
                    port = int(match.group(1))
                    break
                time.sleep(0.05)
            if port is None:
                raise AssertionError("timed out waiting for isolated ferricstore2 READY line")
            yield proc, f"ferric://127.0.0.1:{port}"
        finally:
            if proc.poll() is None:
                if hasattr(signal, "SIGCONT"):
                    with contextlib.suppress(ProcessLookupError):
                        os.kill(proc.pid, signal.SIGCONT)
                proc.terminate()
                try:
                    proc.wait(timeout=10.0)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=10.0)


def test_sync_refused_pool_switch_retries_logs_once_and_switches_when_room_opens() -> None:
    url = _require_native_v0218()
    flow_type = f"py-sync-refused-{uuid.uuid4().hex[:10]}"
    pool_name = f"pool-{flow_type}"
    recorder = _WarningRecorder()
    push_logger = logging.getLogger("ferricstore.protocol_push")
    push_logger.addHandler(recorder)

    try:
        with contextlib.ExitStack() as stack:
            sub_client = stack.enter_context(contextlib.closing(FlowClient.from_url(url)))
            peer_client = stack.enter_context(contextlib.closing(FlowClient.from_url(url)))
            sub = stack.enter_context(
                sub_client.open_push_subscription(
                    flow_type,
                    worker="w-sync-refused",
                    initial_credits=1,
                    max_batch=1,
                    partition_key="ANY",
                    worker_pool=WorkerPoolConfig(
                        pool=pool_name,
                        partition_keys=REFUSED_SWITCH_PARTITIONS,
                        ttl_ms=1_000,
                    ),
                )
            )
            initial_id = sub.subscription_id

            # Ensure initial server/pool settling window has cleared so rebalance adopts promptly.
            settle_deadline = time.monotonic() + 3.0
            while (
                time.monotonic() < settle_deadline and peer_client.list_workers(pool_name).settling
            ):
                time.sleep(0.1)

            # Fill all remaining 63 subscription slots on this connection (total 64/64).
            fillers = [
                stack.enter_context(
                    sub_client.open_push_subscription(
                        flow_type,
                        worker="w-filler",
                        initial_credits=0,
                        max_batch=1,
                        partition_key="ANY",
                    )
                )
                for _ in range(63)
            ]
            seq_before = int(getattr(sub._adapter, "_push_subscription_seq", 0))

            # Join a second pool worker so our subscription's assigned partitions shrink while full.
            peer_client.worker_heartbeat(
                pool_name, "other-peer", REFUSED_SWITCH_PARTITIONS, ttl_ms=1_000
            )
            for _ in range(6):
                time.sleep(0.3)
                peer_client.worker_heartbeat(
                    pool_name, "other-peer", REFUSED_SWITCH_PARTITIONS, ttl_ms=1_000
                )

            seq_after = int(getattr(sub._adapter, "_push_subscription_seq", 0))
            tries_while_refused = seq_after - seq_before
            assert sub.subscription_id == initial_id, "must stay on active subscription while full"
            assert 2 <= tries_while_refused <= 12, (
                f"expected bounded per-heartbeat retries while refused, got {tries_while_refused}"
            )
            refusal_warnings = [
                msg for msg in recorder.messages if "pool resubscribe failed" in msg
            ]
            assert len(refusal_warnings) == 1, (
                f"expected exactly 1 warning during continuous refusal, got {refusal_warnings!r}"
            )

            # Free 1 slot on the connection -> must switch within a couple heartbeats!
            fillers[0].close()
            switch_deadline = time.monotonic() + 3.0
            while time.monotonic() < switch_deadline and sub.subscription_id == initial_id:
                peer_client.worker_heartbeat(
                    pool_name, "other-peer", REFUSED_SWITCH_PARTITIONS, ttl_ms=1_000
                )
                time.sleep(0.15)

            assert sub.subscription_id != initial_id, (
                "pool subscription did not switch after a subscription slot became available"
            )
            assert sub._pool_keeper is not None
            assert sub._claim_payload is not None
            assert (
                tuple(sub._claim_payload.get("prefer_partitions", ()))
                == (sub._pool_keeper.assigned_partitions()[:16])
            )
            with contextlib.suppress(Exception):
                peer_client.worker_leave(pool_name, "other-peer")
    finally:
        push_logger.removeHandler(recorder)


def test_async_refused_pool_switch_retries_logs_once_and_switches_when_room_opens() -> None:
    url = _require_native_v0218()
    asyncio.run(_run_async_refused_pool_switch(url))


async def _run_async_refused_pool_switch(url: str) -> None:
    flow_type = f"py-async-refused-{uuid.uuid4().hex[:10]}"
    pool_name = f"pool-{flow_type}"
    recorder = _WarningRecorder()
    push_logger = logging.getLogger("ferricstore.protocol_push_async")
    push_logger.addHandler(recorder)

    try:
        async with contextlib.AsyncExitStack() as stack:
            sub_client = AsyncFlowClient.from_url(url)
            stack.push_async_callback(sub_client.close)
            peer_client = AsyncFlowClient.from_url(url)
            stack.push_async_callback(peer_client.close)
            sub = await stack.enter_async_context(
                await sub_client.open_push_subscription(
                    flow_type,
                    worker="w-async-refused",
                    initial_credits=1,
                    max_batch=1,
                    partition_key="ANY",
                    worker_pool=WorkerPoolConfig(
                        pool=pool_name,
                        partition_keys=REFUSED_SWITCH_PARTITIONS,
                        ttl_ms=1_000,
                    ),
                )
            )
            initial_id = sub.subscription_id

            for _ in range(30):
                if not (await peer_client.list_workers(pool_name)).settling:
                    break
                await asyncio.sleep(0.1)

            fillers = [
                await stack.enter_async_context(
                    await sub_client.open_push_subscription(
                        flow_type,
                        worker="w-async-filler",
                        initial_credits=0,
                        max_batch=1,
                        partition_key="ANY",
                    )
                )
                for _ in range(63)
            ]
            seq_before = int(getattr(sub._adapter, "_push_subscription_seq", 0))

            await peer_client.worker_heartbeat(
                pool_name, "other-peer", REFUSED_SWITCH_PARTITIONS, ttl_ms=1_000
            )
            for _ in range(6):
                await asyncio.sleep(0.3)
                await peer_client.worker_heartbeat(
                    pool_name, "other-peer", REFUSED_SWITCH_PARTITIONS, ttl_ms=1_000
                )

            seq_after = int(getattr(sub._adapter, "_push_subscription_seq", 0))
            tries_while_refused = seq_after - seq_before
            assert sub.subscription_id == initial_id, "must stay on active subscription while full"
            assert 2 <= tries_while_refused <= 12, (
                f"expected bounded per-heartbeat retries while refused, got {tries_while_refused}"
            )
            refusal_warnings = [
                msg for msg in recorder.messages if "pool resubscribe failed" in msg
            ]
            assert len(refusal_warnings) == 1, (
                f"expected exactly 1 warning during continuous refusal, got {refusal_warnings!r}"
            )

            await fillers[0].close()
            for _ in range(20):
                if sub.subscription_id != initial_id:
                    break
                await peer_client.worker_heartbeat(
                    pool_name, "other-peer", REFUSED_SWITCH_PARTITIONS, ttl_ms=1_000
                )
                await asyncio.sleep(0.15)

            assert sub.subscription_id != initial_id, (
                "async pool subscription did not switch after a slot became available"
            )
            assert sub._pool_keeper is not None
            assert sub._claim_payload is not None
            assert (
                tuple(sub._claim_payload.get("prefer_partitions", ()))
                == (sub._pool_keeper.assigned_partitions()[:16])
            )
            with contextlib.suppress(Exception):
                await peer_client.worker_leave(pool_name, "other-peer")
    finally:
        push_logger.removeHandler(recorder)


def test_sync_timed_out_resubscribe_does_not_leak_subscription_slot(tmp_path: Path) -> None:
    _require_native_v0218()
    if not (hasattr(signal, "SIGSTOP") and hasattr(signal, "SIGCONT")):
        pytest.skip("SIGSTOP/SIGCONT signals are required")

    flow_type = f"py-sync-timeout-{uuid.uuid4().hex[:10]}"
    with (
        _isolated_ferricstore2_server(tmp_path) as (proc, isolated_url),
        contextlib.ExitStack() as stack,
    ):
        client = stack.enter_context(contextlib.closing(FlowClient.from_url(isolated_url)))
        sub = stack.enter_context(
            client.open_push_subscription(
                flow_type,
                worker="w-sync-timeout",
                initial_credits=0,
                max_batch=1,
                partition_key="ANY",
            )
        )
        assert sub.resubscribe(prefer_partitions=["p-1"]) is True
        id_before_timeout = sub.subscription_id

        os.kill(proc.pid, signal.SIGSTOP)
        try:
            _wait_for_process_stopped(proc.pid)
            with pytest.raises(RequestOutcomeUnknownError), command_timeout_override(0.2):
                sub.resubscribe(prefer_partitions=["p-2"])
            time.sleep(0.2)
        finally:
            os.kill(proc.pid, signal.SIGCONT)

        # Allow late reply and best-effort UNSUBSCRIBE(new_sub_id) to settle on the server.
        time.sleep(0.3)

        # Subsequent switches succeed with strictly monotonic IDs (timed-out ID never reused).
        seen_ids = [id_before_timeout]
        for partition in ("p-2", "p-3", "p-0"):
            assert sub.resubscribe(prefer_partitions=[partition]) is True
            seen_ids.append(sub.subscription_id)
        assert seen_ids[1] >= id_before_timeout + 2
        assert seen_ids == sorted(set(seen_ids))

        # 1 active sub + 63 auxiliary 0-credit subs == all 64 slots available (0 leaked!).
        aux = [
            stack.enter_context(
                client.open_push_subscription(
                    flow_type,
                    worker="w-sync-aux",
                    initial_credits=0,
                    max_batch=1,
                    partition_key="ANY",
                )
            )
            for _ in range(63)
        ]
        assert len(aux) == 63


def test_async_timed_out_resubscribe_does_not_leak_subscription_slot(tmp_path: Path) -> None:
    _require_native_v0218()
    if not (hasattr(signal, "SIGSTOP") and hasattr(signal, "SIGCONT")):
        pytest.skip("SIGSTOP/SIGCONT signals are required")
    asyncio.run(_run_async_timed_out_resubscribe(tmp_path))


async def _run_async_timed_out_resubscribe(tmp_path: Path) -> None:
    flow_type = f"py-async-timeout-{uuid.uuid4().hex[:10]}"
    with _isolated_ferricstore2_server(tmp_path) as (proc, isolated_url):
        async with contextlib.AsyncExitStack() as stack:
            client = AsyncFlowClient.from_url(isolated_url)
            stack.push_async_callback(client.close)
            sub = await stack.enter_async_context(
                await client.open_push_subscription(
                    flow_type,
                    worker="w-async-timeout",
                    initial_credits=0,
                    max_batch=1,
                    partition_key="ANY",
                )
            )
            assert await sub.resubscribe(prefer_partitions=["p-1"]) is True
            id_before_timeout = sub.subscription_id

            os.kill(proc.pid, signal.SIGSTOP)
            try:
                _wait_for_process_stopped(proc.pid)
                with pytest.raises(RequestOutcomeUnknownError), command_timeout_override(0.2):
                    await sub.resubscribe(prefer_partitions=["p-2"])
                await asyncio.sleep(0.2)
            finally:
                os.kill(proc.pid, signal.SIGCONT)

            await asyncio.sleep(0.3)

            seen_ids = [id_before_timeout]
            for partition in ("p-2", "p-3", "p-0"):
                assert await sub.resubscribe(prefer_partitions=[partition]) is True
                seen_ids.append(sub.subscription_id)
            assert seen_ids[1] >= id_before_timeout + 2
            assert seen_ids == sorted(set(seen_ids))

            aux = [
                await stack.enter_async_context(
                    await client.open_push_subscription(
                        flow_type,
                        worker="w-async-aux",
                        initial_credits=0,
                        max_batch=1,
                        partition_key="ANY",
                    )
                )
                for _ in range(63)
            ]
            assert len(aux) == 63


def _wait_for_process_stopped(pid: int) -> None:
    stat_path = Path(f"/proc/{pid}/stat")
    if stat_path.exists():
        deadline = time.monotonic() + 1.0
        while time.monotonic() < deadline:
            try:
                stat = stat_path.read_text(encoding="utf-8")
            except OSError:
                break
            close_paren = stat.rfind(")")
            if close_paren >= 0 and stat[close_paren + 2 :].startswith("T"):
                return
            time.sleep(0.005)
    time.sleep(0.05)


def test_sync_timed_out_initial_subscribe_cleans_up_ghost_subscription(tmp_path: Path) -> None:
    _require_native_v0218()
    if not (hasattr(signal, "SIGSTOP") and hasattr(signal, "SIGCONT")):
        pytest.skip("SIGSTOP/SIGCONT signals are required")

    flow_type = f"py-sync-init-to-{uuid.uuid4().hex[:10]}"
    with (
        _isolated_ferricstore2_server(tmp_path) as (proc, isolated_url),
        contextlib.ExitStack() as stack,
    ):
        client = stack.enter_context(contextlib.closing(FlowClient.from_url(isolated_url)))
        admin = stack.enter_context(contextlib.closing(FlowClient.from_url(isolated_url)))
        # Keep 1 healthy 0-credit subscription on the connection so 63 places should remain.
        stack.enter_context(
            client.open_push_subscription(
                f"{flow_type}-keep",
                worker="w-keep",
                initial_credits=0,
                max_batch=1,
                partition_key="ANY",
                lease_ms=60_000,
            )
        )
        for i in range(5):
            admin.create(f"{flow_type}-{i}", type=flow_type, state="queued", partition_key="p-0")

        os.kill(proc.pid, signal.SIGSTOP)
        try:
            _wait_for_process_stopped(proc.pid)
            with pytest.raises(RequestOutcomeUnknownError), command_timeout_override(0.3):
                client.open_push_subscription(
                    flow_type,
                    worker="w-ghost",
                    initial_credits=10,
                    max_batch=1,
                    partition_key="ANY",
                    lease_ms=60_000,
                )
        finally:
            os.kill(proc.pid, signal.SIGCONT)

        time.sleep(0.8)
        taken_before = _running_count(admin, flow_type)
        for i in range(5, 10):
            admin.create(f"{flow_type}-{i}", type=flow_type, state="queued", partition_key="p-0")
        time.sleep(0.8)
        taken_by_nobody = _running_count(admin, flow_type) - taken_before
        assert taken_by_nobody == 0, (
            f"ghost initial subscription leased {taken_by_nobody} later Flows "
            f"(taken_before={taken_before})"
        )

        aux = [
            stack.enter_context(
                client.open_push_subscription(
                    f"{flow_type}-keep",
                    worker="w-aux",
                    initial_credits=0,
                    max_batch=1,
                    partition_key="ANY",
                )
            )
            for _ in range(63)
        ]
        assert len(aux) == 63


def test_async_timed_out_and_cancelled_initial_subscribe_clean_up_ghost_subscriptions(
    tmp_path: Path,
) -> None:
    _require_native_v0218()
    if not (hasattr(signal, "SIGSTOP") and hasattr(signal, "SIGCONT")):
        pytest.skip("SIGSTOP/SIGCONT signals are required")
    asyncio.run(_run_async_timed_out_initial_subscribe(tmp_path))


async def _run_async_timed_out_initial_subscribe(tmp_path: Path) -> None:
    flow_type = f"py-async-init-to-{uuid.uuid4().hex[:10]}"
    with _isolated_ferricstore2_server(tmp_path) as (proc, isolated_url):
        async with contextlib.AsyncExitStack() as stack:
            client = AsyncFlowClient.from_url(isolated_url)
            stack.push_async_callback(client.close)
            admin = FlowClient.from_url(isolated_url)
            stack.callback(admin.close)

            # Keep 1 healthy subscription -> 63 slots should remain free after both cases.
            await stack.enter_async_context(
                await client.open_push_subscription(
                    f"{flow_type}-keep",
                    worker="w-keep",
                    initial_credits=0,
                    max_batch=1,
                    partition_key="ANY",
                    lease_ms=60_000,
                )
            )

            # Case A: command timeout on initial open_push_subscription.
            for i in range(5):
                admin.create(
                    f"{flow_type}-a-{i}", type=f"{flow_type}-a", state="queued", partition_key="p-0"
                )
            os.kill(proc.pid, signal.SIGSTOP)
            try:
                _wait_for_process_stopped(proc.pid)
                with pytest.raises(RequestOutcomeUnknownError), command_timeout_override(0.3):
                    await client.open_push_subscription(
                        f"{flow_type}-a",
                        worker="w-ghost-a",
                        initial_credits=10,
                        max_batch=1,
                        partition_key="ANY",
                        lease_ms=60_000,
                    )
            finally:
                os.kill(proc.pid, signal.SIGCONT)

            await asyncio.sleep(0.8)
            taken_before_a = _running_count(admin, f"{flow_type}-a")
            for i in range(5, 10):
                admin.create(
                    f"{flow_type}-a-{i}", type=f"{flow_type}-a", state="queued", partition_key="p-0"
                )
            await asyncio.sleep(0.8)
            taken_by_nobody_a = _running_count(admin, f"{flow_type}-a") - taken_before_a
            assert taken_by_nobody_a == 0, (
                f"timed-out async initial subscription leased {taken_by_nobody_a} later Flows "
                f"(taken_before={taken_before_a})"
            )

            # Case B: cancelled await (asyncio.wait_for) on initial open_push_subscription.
            for i in range(5):
                admin.create(
                    f"{flow_type}-b-{i}", type=f"{flow_type}-b", state="queued", partition_key="p-0"
                )
            os.kill(proc.pid, signal.SIGSTOP)
            try:
                _wait_for_process_stopped(proc.pid)
                with pytest.raises(asyncio.TimeoutError):
                    await asyncio.wait_for(
                        client.open_push_subscription(
                            f"{flow_type}-b",
                            worker="w-ghost-b",
                            initial_credits=10,
                            max_batch=1,
                            partition_key="ANY",
                            lease_ms=60_000,
                        ),
                        timeout=0.3,
                    )
            finally:
                os.kill(proc.pid, signal.SIGCONT)

            await asyncio.sleep(0.8)
            taken_before_b = _running_count(admin, f"{flow_type}-b")
            for i in range(5, 10):
                admin.create(
                    f"{flow_type}-b-{i}", type=f"{flow_type}-b", state="queued", partition_key="p-0"
                )
            await asyncio.sleep(0.8)
            taken_by_nobody_b = _running_count(admin, f"{flow_type}-b") - taken_before_b
            assert taken_by_nobody_b == 0, (
                f"cancelled async initial subscription leased {taken_by_nobody_b} later Flows "
                f"(taken_before={taken_before_b})"
            )

            aux = [
                await stack.enter_async_context(
                    await client.open_push_subscription(
                        f"{flow_type}-keep",
                        worker="w-aux",
                        initial_credits=0,
                        max_batch=1,
                        partition_key="ANY",
                    )
                )
                for _ in range(63)
            ]
            assert len(aux) == 63
