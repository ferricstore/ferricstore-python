"""3-node cluster follower-routing tests for v0.2.18 leader-routed commands."""

from __future__ import annotations

import asyncio
import os
import socket
import subprocess
import time
import uuid
from pathlib import Path
from typing import Any

import pytest

from ferricstore import AsyncFlowClient, FerricStoreError, FlowClient, JsonCodec
from ferricstore.flow_routing import _FLOW_GLOBAL_ROUTE_KEY

_ROOT = Path(__file__).resolve().parents[2]


def _binary() -> str:
    explicit = os.environ.get("FERRICSTORE_BINARY")
    if explicit:
        return explicit
    result = subprocess.run(
        [str(_ROOT / "scripts" / "ensure_ferricstore2.sh")],
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout.strip()


def _free_ports(count: int) -> list[int]:
    sockets: list[socket.socket] = []
    ports: list[int] = []
    try:
        for _ in range(count):
            sock = socket.socket()
            sock.bind(("127.0.0.1", 0))
            ports.append(int(sock.getsockname()[1]))
            sockets.append(sock)
    finally:
        for sock in sockets:
            sock.close()
    return ports


def _node_id(route: dict[str, Any]) -> int:
    node = str(route["leader_node"])
    return int(node.rsplit("-", 1)[1])


def _start_cluster_node(
    binary: str,
    data_dir: Path,
    nodes_arg: str,
    node_id: int,
    port: int,
    peer_port: int,
) -> subprocess.Popen[str]:
    data_dir.mkdir(parents=True, exist_ok=True)
    proc = subprocess.Popen(
        [
            binary,
            "--data-dir",
            str(data_dir),
            "--discovery",
            "static",
            "--cluster-nodes",
            nodes_arg,
            "--node-id",
            str(node_id),
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--peer-port",
            str(peer_port),
            "--advertise-host",
            "127.0.0.1",
            "--shards",
            "4",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert proc.stdout is not None
    ready = proc.stdout.readline().strip()
    if not ready.startswith("READY "):
        stderr = proc.stderr.read() if proc.stderr is not None else ""
        proc.kill()
        proc.wait(timeout=10)
        raise AssertionError(f"node {node_id} failed: stdout={ready!r} stderr={stderr!r}")
    return proc


def _stop_node(proc: subprocess.Popen[str]) -> None:
    if proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=10)


def _open_sync_topology_client(urls: list[str], timeout: float = 90.0) -> FlowClient:
    deadline = time.monotonic() + timeout
    last_error: BaseException | None = None
    while time.monotonic() < deadline:
        try:
            return FlowClient.from_urls(
                urls,
                codec=JsonCodec(),
                endpoint_policy="any",
                max_connections=2,
                timeout=1.0,
            )
        except Exception as exc:
            last_error = exc
        time.sleep(0.2)
    raise AssertionError(f"cluster did not expose topology: {last_error!r}")


pytestmark = pytest.mark.skipif(
    os.environ.get("FERRICSTORE_CLUSTER_INTEGRATION") != "1",
    reason="set FERRICSTORE_CLUSTER_INTEGRATION=1 to run 3-node cluster tests",
)


def test_v0218_leader_routed_commands_succeed_when_seeded_from_follower(
    tmp_path: Path,
) -> None:
    asyncio.run(_run_leader_routed_cluster_test(tmp_path))


async def _run_leader_routed_cluster_test(tmp_path: Path) -> None:
    binary = _binary()
    ports = _free_ports(6)
    client_ports = ports[:3]
    peer_ports = ports[3:]
    nodes_arg = ",".join(
        f"127.0.0.1:{client_ports[node_id - 1]}:{peer_ports[node_id - 1]}" for node_id in (1, 2, 3)
    )
    urls = [f"ferric://127.0.0.1:{port}" for port in client_ports]

    procs: dict[int, subprocess.Popen[str]] = {}
    probe: FlowClient | None = None
    sync_follower_client: FlowClient | None = None
    async_follower_client: AsyncFlowClient | None = None

    try:
        for node_id in (1, 2, 3):
            procs[node_id] = _start_cluster_node(
                binary,
                tmp_path / f"node-{node_id}",
                nodes_arg,
                node_id,
                client_ports[node_id - 1],
                peer_ports[node_id - 1],
            )

        probe = _open_sync_topology_client(urls)
        global_route = probe.route(_FLOW_GLOBAL_ROUTE_KEY)
        leader_id = _node_id(global_route)
        follower_id = next(nid for nid in (1, 2, 3) if nid != leader_id)
        follower_url = urls[follower_id - 1]

        # Seed BOTH sync and async clients ONLY with a FOLLOWER node!
        sync_follower_client = FlowClient.from_urls(
            [follower_url],
            endpoint_policy="any",
            max_connections=2,
            timeout=5.0,
        )
        async_follower_client = AsyncFlowClient.from_urls(
            [follower_url],
            endpoint_policy="any",
            max_connections=2,
            timeout=5.0,
        )

        pool = f"cluster-pool-{uuid.uuid4().hex[:10]}"

        # Sync leader-routed commands from follower seed
        hb = sync_follower_client.worker_heartbeat(pool, "sync-w1", ["p1", "p2"], ttl_ms=10_000)
        assert hb.workers == 1
        assert set(hb.assigned_partitions) == {"p1", "p2"}
        listed = sync_follower_client.list_workers(pool)
        assert listed.count == 1 and listed.workers[0].worker == "sync-w1"
        assert sync_follower_client.worker_leave(pool, "sync-w1") is None
        assert sync_follower_client.list_workers(pool).count == 0

        # 0-arg FLOW.ARCHIVE.STATUS routes to leader from follower seed!
        status = sync_follower_client.archive_status()
        assert status.configured is False
        # objects=True on an unconfigured node also routes to leader and returns "no archive".
        with pytest.raises(FerricStoreError, match="no archive"):
            sync_follower_client.archive_status(objects=True)

        # Async leader-routed commands from follower seed
        ahb = await async_follower_client.worker_heartbeat(
            pool, "async-w1", ["p1", "p2"], ttl_ms=10_000
        )
        assert ahb.workers == 1
        alisted = await async_follower_client.list_workers(pool)
        assert alisted.count == 1 and alisted.workers[0].worker == "async-w1"
        assert await async_follower_client.worker_leave(pool, "async-w1") is None
        assert (await async_follower_client.list_workers(pool)).count == 0

        astatus = await async_follower_client.archive_status()
        assert astatus.configured is False
        with pytest.raises(FerricStoreError, match="no archive"):
            await async_follower_client.archive_status(objects=True)
    finally:
        if async_follower_client is not None:
            await async_follower_client.close()
        if sync_follower_client is not None:
            sync_follower_client.close()
        if probe is not None:
            probe.close()
        for proc in procs.values():
            _stop_node(proc)
