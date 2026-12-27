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
from ferricstore.flow_routing import flow_command_route_keys

pytestmark = pytest.mark.skipif(
    os.environ.get("FERRICSTORE_CLUSTER_INTEGRATION") != "1",
    reason="set FERRICSTORE_CLUSTER_INTEGRATION=1 to run cluster failover tests",
)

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
    if "-" not in node:
        raise AssertionError(f"unexpected cluster node name: {node!r}")
    node_id = int(node.rsplit("-", 1)[1])
    if node_id not in {1, 2, 3}:
        raise AssertionError(f"unexpected cluster node id: {node_id!r}")
    return node_id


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
        raise AssertionError(
            f"ferricstore2 node {node_id} failed to start: stdout={ready!r} stderr={stderr!r}"
        )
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
    raise AssertionError(f"ferricstore2 cluster did not expose a topology: {last_error!r}")


async def _wait_clients_rerouted(
    sync_client: FlowClient,
    async_client: AsyncFlowClient,
    route_key: str | bytes,
    old_leader: str,
    timeout: float = 90.0,
) -> tuple[dict[str, Any], dict[str, Any]]:
    deadline = time.monotonic() + timeout
    last_error: BaseException | None = None
    while time.monotonic() < deadline:
        try:
            sync_client.refresh_topology()
            await async_client.refresh_topology()
            sync_route = sync_client.route(route_key)
            async_route = await async_client.route(route_key)
            if (
                str(sync_route["leader_node"]) != old_leader
                and str(async_route["leader_node"]) != old_leader
            ):
                return sync_route, async_route
        except Exception as exc:
            last_error = exc
        await asyncio.sleep(0.2)
    raise AssertionError(f"sync/async clients did not reroute: {last_error!r}")


async def _wait_query_count(
    client: AsyncFlowClient,
    query: str,
    params: dict[str, Any],
    expected: int,
    *,
    timeout: float = 30.0,
) -> None:
    deadline = time.monotonic() + timeout
    last_error: BaseException | None = None
    while time.monotonic() < deadline:
        try:
            result = await client.query(query, params)
            if result.records is not None and len(result.records) == expected:
                return
        except Exception as exc:
            last_error = exc
        await asyncio.sleep(0.1)
    raise AssertionError(f"query did not return {expected} records: {last_error!r}")


async def _exercise_sync_and_async_failover(tmp_path: Path) -> None:
    binary = _binary()
    p1, p2, p3, pp1, pp2, pp3 = _free_ports(6)
    node_specs = {1: (p1, pp1), 2: (p2, pp2), 3: (p3, pp3)}
    nodes_arg = f"127.0.0.1:{p1}:{pp1},127.0.0.1:{p2}:{pp2},127.0.0.1:{p3}:{pp3}"
    urls = [f"ferric://127.0.0.1:{p1}", f"ferric://127.0.0.1:{p2}", f"ferric://127.0.0.1:{p3}"]
    procs: dict[int, subprocess.Popen[str]] = {}
    sync_client: FlowClient | None = None
    async_client: AsyncFlowClient | None = None

    try:
        for node_id, (port, peer_port) in node_specs.items():
            procs[node_id] = _start_cluster_node(
                binary,
                tmp_path / f"node-{node_id}",
                nodes_arg,
                node_id,
                port,
                peer_port,
            )

        sync_client = _open_sync_topology_client(urls)
        async_client = AsyncFlowClient.from_urls(
            urls,
            codec=JsonCodec(),
            endpoint_policy="any",
            max_connections=2,
            timeout=1.0,
        )

        suffix = uuid.uuid4().hex
        partition = f"py-sdk-dual-failover:{suffix}"
        flow_type = f"python-sdk-failover-{suffix}"
        before_flow_id = f"{partition}:before"
        sync_after_id = f"{partition}:sync-after"
        async_after_id = f"{partition}:async-after"
        route_key = flow_command_route_keys("FLOW.GET", (before_flow_id, "PARTITION", partition))[0]
        query = (
            "FROM runs WHERE partition_key = @partition AND type = @type AND state = @state "
            "ORDER BY updated_at_ms ASC LIMIT 10 RETURN RECORDS"
        )
        query_params = {"partition": partition, "type": flow_type, "state": "ready"}

        await async_client.refresh_topology()
        before = sync_client.route(route_key)
        old_leader = str(before["leader_node"])
        leader_id = _node_id(before)

        sync_client.create(
            before_flow_id,
            type=flow_type,
            state="ready",
            partition_key=partition,
            payload={"phase": "before"},
            now_ms=int(time.time() * 1000),
            idempotent=True,
        )
        before_async = await async_client.get(
            before_flow_id,
            partition_key=partition,
            payload=True,
        )
        assert before_async is not None
        assert before_async.payload == {"phase": "before"}
        await _wait_query_count(async_client, query, query_params, 1)

        await asyncio.to_thread(_stop_node, procs[leader_id])

        sync_route, async_route = await _wait_clients_rerouted(
            sync_client,
            async_client,
            route_key,
            old_leader,
        )
        assert str(sync_route["leader_node"]) != old_leader
        assert str(async_route["leader_node"]) != old_leader

        replicated = sync_client.get(before_flow_id, partition_key=partition, payload=True)
        assert replicated is not None
        assert replicated.payload == {"phase": "before"}

        assert sync_client.create(
            sync_after_id,
            type=flow_type,
            state="ready",
            partition_key=partition,
            payload={"phase": "sync-after"},
            idempotent=True,
        ) in {b"OK", "OK", True}
        sync_read = await async_client.get(sync_after_id, partition_key=partition, payload=True)
        assert sync_read is not None
        assert sync_read.payload == {"phase": "sync-after"}

        assert await async_client.create(
            async_after_id,
            type=flow_type,
            state="ready",
            partition_key=partition,
            payload={"phase": "async-after"},
            idempotent=True,
        ) in {b"OK", "OK", True}
        async_read = sync_client.get(async_after_id, partition_key=partition, payload=True)
        assert async_read is not None
        assert async_read.payload == {"phase": "async-after"}

        await _wait_query_count(async_client, query, query_params, 3)
    finally:
        if sync_client is not None:
            sync_client.close()
        if async_client is not None:
            await async_client.close()
        for proc in procs.values():
            _stop_node(proc)


def test_sync_and_async_clients_reroute_after_leader_stop(tmp_path: Path) -> None:
    try:
        asyncio.run(_exercise_sync_and_async_failover(tmp_path))
    except FerricStoreError:
        raise
