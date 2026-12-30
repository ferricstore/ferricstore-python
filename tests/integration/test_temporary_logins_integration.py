"""Live integration tests for temporary logins and zero-config worker self-renewal (v0.2.17+)."""

from __future__ import annotations

import asyncio
import contextlib
import os
import socket
import ssl
import subprocess
import time
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from ferricstore import (
    AsyncFlowClient,
    AsyncWorkflowClient,
    FerricStoreError,
    FlowClient,
    JsonCodec,
    LoginExpiringEvent,
    QueueClient,
    TemporaryLogin,
    WorkflowClient,
    complete,
)
from ferricstore.async_worker import AsyncQueueFlowWorker
from ferricstore.worker import QueueFlowWorker

pytestmark = pytest.mark.skipif(
    os.environ.get("FERRICSTORE_INTEGRATION") != "1",
    reason="set FERRICSTORE_INTEGRATION=1 to run FerricStore integration tests",
)

URL = os.environ.get("FERRICSTORE_URL", "ferric://127.0.0.1:6388")
IS_HTTP = URL.startswith(("http://", "https://"))


def _base_client_options() -> dict[str, Any]:
    if not IS_HTTP:
        return {}
    options: dict[str, Any] = {"max_connections": 4}
    ca_file = os.environ.get("FERRICSTORE_CA_FILE")
    compact = os.environ.get("FERRICSTORE_HTTP_COMPACT")
    if ca_file is not None:
        context = ssl.create_default_context(cafile=ca_file)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        options["ssl_context"] = context
    if compact is not None:
        options["compact"] = compact.lower() in {"1", "true", "yes"}
    return options


def _admin_options() -> dict[str, Any]:
    options = _base_client_options()
    if IS_HTTP:
        username = os.environ.get("FERRICSTORE_USERNAME")
        password = os.environ.get("FERRICSTORE_PASSWORD")
        if username is not None:
            options["username"] = username
        if password is not None:
            options["password"] = password
    return options


def _login_options(username: str, password: str) -> dict[str, Any]:
    options = _base_client_options()
    options["username"] = username
    options["password"] = password
    return options


@pytest.fixture
def admin() -> Iterator[FlowClient]:
    client = FlowClient.from_url(URL, **_admin_options())
    try:
        yield client
    finally:
        client.close()


def _wait_until(predicate: Any, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline, "timed out waiting for condition"
        time.sleep(0.05)


def test_temporary_login_crud_and_least_privilege_sync_and_async(admin: FlowClient) -> None:
    suffix = uuid.uuid4().hex[:10]
    tenant = f"acme-{suffix}"
    other_tenant = f"other-{suffix}"
    mail_type = f"mail-{suffix}"
    pay_type = f"pay-{suffix}"

    login = admin.issue_temporary_login(
        ttl_seconds=60,
        max_seconds=300,
        name=f"mailer-{suffix}",
        types=(mail_type, f"part-{suffix}"),
        rules=(f"~{tenant}:*", "+@worker"),
    )
    assert login.username.startswith(f"mailer-{suffix}.")
    assert login.can_self_renew is True
    assert login.max_expires_at_ms is not None
    assert login.password not in repr(login)
    assert login.password not in str(login)
    assert "[REDACTED]" in repr(login)

    try:
        # Listing (default, all, by issuer).
        listed = admin.list_temporary_logins()
        assert any(item.username == login.username for item in listed)
        listed_all = admin.list_temporary_logins(all_logins=True)
        assert any(item.username == login.username for item in listed_all)
        issuer = next(item.issuer for item in listed if item.username == login.username)
        listed_by = admin.list_temporary_logins(issued_by=issuer)
        assert any(item.username == login.username for item in listed_by)

        # Renew by issuer.
        renewed = admin.renew_temporary_login(login.username, ttl_seconds=120)
        assert renewed.username == login.username
        assert renewed.expires_at_ms >= login.expires_at_ms
        assert renewed.max_expires_at_ms == login.max_expires_at_ms

        # Seed allowed + disallowed work as admin.
        admin.create(f"m-{suffix}", type=mail_type, partition_key=f"{tenant}:1", payload=b"hello")
        admin.create(f"p-{suffix}", type=pay_type, partition_key=f"{tenant}:1", payload=b"x")
        admin.create(f"o-{suffix}", type=mail_type, partition_key=f"{other_tenant}:1", payload=b"x")

        # Connect with the temporary login and verify allowed + refused actions.
        worker_client = FlowClient.from_url(URL, **_login_options(login.username, login.password))
        try:
            [job] = worker_client.claim_due(
                mail_type, worker="w1", partition_key=f"{tenant}:1", payload=True
            )
            assert job.id == f"m-{suffix}"
            assert job.payload == b"hello"
            worker_client.complete(
                job.id,
                lease_token=job.lease_token,
                fencing_token=job.fencing_token,
                partition_key=job.partition_key,
            )

            # Disallowed: another type, another partition, ANY, create, issuing another login.
            with pytest.raises(FerricStoreError, match="NOPERM"):
                worker_client.claim_flows(pay_type, worker="w1", partition_key=f"{tenant}:1")
            with pytest.raises(FerricStoreError, match="NOPERM"):
                worker_client.get(f"o-{suffix}", partition_key=f"{other_tenant}:1")
            with pytest.raises(FerricStoreError, match="NOPERM"):
                worker_client.claim_flows(mail_type, worker="w1", partition_key="ANY")
            with pytest.raises(FerricStoreError, match="NOPERM"):
                worker_client.create(f"nope-{suffix}", type=mail_type, partition_key=f"{tenant}:1")
            with pytest.raises(FerricStoreError, match="NOPERM"):
                worker_client.issue_temporary_login(ttl_seconds=60, rules=["+ping"])
        finally:
            worker_client.close()

        # Revoke single login.
        assert admin.revoke_temporary_logins(login.username) == 1
        assert all(item.username != login.username for item in admin.list_temporary_logins())

        # Async CRUD smoke test.
        async def exercise_async() -> None:
            async_admin = AsyncFlowClient.from_url(URL, **_admin_options())
            try:
                async_login = await async_admin.issue_temporary_login(
                    ttl_seconds=30,
                    max_seconds=90,
                    name=f"async-{suffix}",
                    types=[mail_type],
                    rules=[f"~{tenant}:*", "+@worker"],
                )
                assert async_login.can_self_renew is True
                async_listed = await async_admin.list_temporary_logins()
                assert any(item.username == async_login.username for item in async_listed)
                async_renewed = await async_admin.renew_temporary_login(
                    async_login.username, ttl_seconds=45
                )
                assert async_renewed.expires_at_ms >= async_login.expires_at_ms
                assert await async_admin.revoke_temporary_logins([async_login.username]) == 1
            finally:
                await async_admin.close()

        asyncio.run(exercise_async())
    finally:
        admin.revoke_temporary_logins(login.username)


def test_sync_queue_worker_self_renews_past_ttl_and_drains_at_max(admin: FlowClient) -> None:
    suffix = uuid.uuid4().hex[:10]
    tenant = f"renew-q-{suffix}"
    flow_type = f"mail-q-{suffix}"

    login = admin.issue_temporary_login(
        ttl_seconds=2,
        max_seconds=6,
        name=f"qsync-{suffix}",
        types=[flow_type],
        rules=[f"~{tenant}:*", "+@worker"],
    )
    expiring_events: list[LoginExpiringEvent] = []
    handled: list[str] = []

    worker_client = FlowClient.from_url(URL, **_login_options(login.username, login.password))
    worker = QueueFlowWorker(
        worker_client,
        type=flow_type,
        state="queued",
        partition_key=f"{tenant}:1",
        claim_payload=True,
        idle_sleep_s=0.05,
        on_login_expiring=expiring_events.append,
    )
    try:
        worker.start(lambda job: handled.append(job.id) or b"ok")
        # Wait past initial 2s TTL so self-renewal MUST have kept the login alive!
        time.sleep(3.2)
        admin.create(
            f"after-ttl-{suffix}",
            type=flow_type,
            partition_key=f"{tenant}:1",
            payload=b"still-alive",
        )
        _wait_until(lambda: f"after-ttl-{suffix}" in handled, timeout=5.0)
        # Wait for MAX lifetime to be reached and graceful drain to complete cleanly.
        _wait_until(lambda: len(expiring_events) == 1, timeout=10.0)
        worker.join(timeout=5.0)
        assert not worker.is_running
        assert expiring_events[0].username == login.username
        assert expiring_events[0].reason == "max_lifetime_reached"
        done = admin.get(f"after-ttl-{suffix}", partition_key=f"{tenant}:1")
        assert done is not None and done.state == "completed"
    finally:
        worker.close()
        worker_client.close()
        admin.revoke_temporary_logins(login.username)


def test_async_queue_worker_self_renews_past_ttl_and_drains_at_max(admin: FlowClient) -> None:
    suffix = uuid.uuid4().hex[:10]
    tenant = f"renew-aq-{suffix}"
    flow_type = f"mail-aq-{suffix}"

    login = admin.issue_temporary_login(
        ttl_seconds=2,
        max_seconds=6,
        name=f"qasync-{suffix}",
        types=[flow_type],
        rules=[f"~{tenant}:*", "+@worker"],
    )

    async def scenario() -> None:
        expiring_events: list[LoginExpiringEvent] = []
        handled: list[str] = []
        handled_event = asyncio.Event()
        expiring_seen = asyncio.Event()

        def on_expiring(event: LoginExpiringEvent) -> None:
            expiring_events.append(event)
            expiring_seen.set()

        worker_client = AsyncFlowClient.from_url(
            URL, **_login_options(login.username, login.password)
        )
        worker = AsyncQueueFlowWorker(
            worker_client,
            type=flow_type,
            state="queued",
            partition_key=f"{tenant}:1",
            claim_payload=True,
            idle_sleep_s=0.05,
            on_login_expiring=on_expiring,
        )
        try:

            async def handle(job: Any) -> bytes:
                handled.append(job.id)
                if job.id == f"async-after-ttl-{suffix}":
                    handled_event.set()
                return b"ok"

            worker.start(handle)
            await asyncio.sleep(3.2)
            admin.create(
                f"async-after-ttl-{suffix}",
                type=flow_type,
                partition_key=f"{tenant}:1",
                payload=b"alive",
            )
            await asyncio.wait_for(handled_event.wait(), timeout=5.0)
            assert f"async-after-ttl-{suffix}" in handled

            await asyncio.wait_for(expiring_seen.wait(), timeout=10.0)
            assert len(expiring_events) == 1
            await asyncio.wait_for(worker.join(), timeout=5.0)
            assert expiring_events[0].reason == "max_lifetime_reached"
            done = admin.get(f"async-after-ttl-{suffix}", partition_key=f"{tenant}:1")
            assert done is not None and done.state == "completed"
        finally:
            await worker.close()
            await worker_client.close()

    try:
        asyncio.run(scenario())
    finally:
        admin.revoke_temporary_logins(login.username)


def test_sync_and_async_workflow_workers_self_renew_past_ttl_and_drain(admin: FlowClient) -> None:
    suffix = uuid.uuid4().hex[:10]
    tenant = f"renew-wf-{suffix}"
    sync_type = f"wfsync-{suffix}"
    async_type = f"wfasync-{suffix}"

    login_sync = admin.issue_temporary_login(
        ttl_seconds=2,
        max_seconds=6,
        name=f"wfs-{suffix}",
        types=[sync_type],
        rules=[f"~{tenant}:*", "+@worker"],
    )
    login_async: TemporaryLogin | None = None

    try:
        # Sync WorkflowWorker
        sync_events: list[LoginExpiringEvent] = []
        sync_flows = WorkflowClient.from_url(
            URL, codec=JsonCodec(), **_login_options(login_sync.username, login_sync.password)
        )
        wf = sync_flows.workflow(type=sync_type, initial_state="work")

        @wf.state("work")
        def do_work(ctx: Any) -> Any:
            return complete(result={"ok": True})

        wf_worker = wf.worker(
            partition_key=f"{tenant}:1",
            idle_sleep_s=0.05,
            on_login_expiring=sync_events.append,
        )
        try:
            wf_worker.start()
            time.sleep(3.2)
            admin.create(
                f"wf-sync-{suffix}",
                type=sync_type,
                state="work",
                partition_key=f"{tenant}:1",
            )
            _wait_until(
                lambda: (
                    (rec := admin.get(f"wf-sync-{suffix}", partition_key=f"{tenant}:1")) is not None
                    and rec.state == "completed"
                ),
                timeout=5.0,
            )
            _wait_until(lambda: len(sync_events) == 1, timeout=10.0)
            wf_worker.join(timeout=5.0)
            assert sync_events[0].reason == "max_lifetime_reached"
        finally:
            wf_worker.close()
            sync_flows.close()

        # Issue the async workflow's login right before starting it so its TTL is fresh.
        login_async = admin.issue_temporary_login(
            ttl_seconds=2,
            max_seconds=6,
            name=f"wfa-{suffix}",
            types=[async_type],
            rules=[f"~{tenant}:*", "+@worker"],
        )

        # Async AsyncWorkflow
        async def run_async_wf() -> None:
            async_events: list[LoginExpiringEvent] = []
            async_expiring_seen = asyncio.Event()

            def on_async_expiring(event: LoginExpiringEvent) -> None:
                async_events.append(event)
                async_expiring_seen.set()

            async_flows = AsyncWorkflowClient.from_url(
                URL,
                codec=JsonCodec(),
                **_login_options(login_async.username, login_async.password),
            )
            awf = async_flows.workflow(
                type=async_type,
                initial_state="work",
                states=["work"],
                partition_key=f"{tenant}:1",
                idle_sleep_s=0.05,
                on_login_expiring=on_async_expiring,
            )

            @awf.state("work")
            async def do_async_work(ctx: Any) -> Any:
                return complete(result={"ok": True})

            try:
                awf.start_workers()
                await asyncio.sleep(3.2)
                admin.create(
                    f"wf-async-{suffix}",
                    type=async_type,
                    state="work",
                    partition_key=f"{tenant}:1",
                )
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline:
                    rec = admin.get(f"wf-async-{suffix}", partition_key=f"{tenant}:1")
                    if rec is not None and rec.state == "completed":
                        break
                    await asyncio.sleep(0.05)
                done = admin.get(f"wf-async-{suffix}", partition_key=f"{tenant}:1")
                assert done is not None and done.state == "completed"

                await asyncio.wait_for(async_expiring_seen.wait(), timeout=10.0)
                assert len(async_events) == 1
                await asyncio.wait_for(awf.join(), timeout=5.0)
                assert async_events[0].reason == "max_lifetime_reached"
            finally:
                await awf.close()
                await async_flows.close()

        asyncio.run(run_async_wf())
    finally:
        usernames = [login_sync.username]
        if login_async is not None:
            usernames.append(login_async.username)
        admin.revoke_temporary_logins(usernames)


def test_non_renewable_temporary_login_runs_quietly_without_self_renew_errors(
    admin: FlowClient,
) -> None:
    suffix = uuid.uuid4().hex[:10]
    tenant = f"norenew-{suffix}"
    flow_type = f"mail-nr-{suffix}"

    login = admin.issue_temporary_login(
        ttl_seconds=30,
        name=f"nr-{suffix}",
        types=[flow_type],
        rules=[f"~{tenant}:*", "+@worker"],
    )
    assert login.can_self_renew is False
    events: list[LoginExpiringEvent] = []
    handled: list[str] = []

    admin.create(f"nr-job-{suffix}", type=flow_type, partition_key=f"{tenant}:1", payload=b"ok")
    worker_client = QueueClient.from_url(URL, **_login_options(login.username, login.password))
    worker = worker_client.queue(type=flow_type).worker(
        partition_key=f"{tenant}:1",
        idle_sleep_s=0.05,
        on_login_expiring=events.append,
    )
    try:
        worker.start(lambda job: handled.append(job.id) or b"done")
        _wait_until(lambda: f"nr-job-{suffix}" in handled, timeout=5.0)
        time.sleep(0.3)
        worker.stop()
        worker.join(timeout=5.0)
        assert events == []
    finally:
        worker.close()
        worker_client.close()
        admin.revoke_temporary_logins(login.username)


def test_revoked_temporary_login_stops_worker_with_callback_and_no_spin(
    admin: FlowClient,
) -> None:
    suffix = uuid.uuid4().hex[:10]
    tenant = f"rev-{suffix}"
    flow_type = f"mail-rev-{suffix}"

    login = admin.issue_temporary_login(
        ttl_seconds=3,
        max_seconds=30,
        name=f"rev-{suffix}",
        types=[flow_type],
        rules=[f"~{tenant}:*", "+@worker"],
    )
    events: list[LoginExpiringEvent] = []
    worker_client = FlowClient.from_url(URL, **_login_options(login.username, login.password))
    worker = QueueFlowWorker(
        worker_client,
        type=flow_type,
        partition_key=f"{tenant}:1",
        idle_sleep_s=0.05,
        on_login_expiring=events.append,
    )
    try:
        worker.start(lambda _job: b"ok")
        time.sleep(0.4)
        assert admin.revoke_temporary_logins(login.username) == 1
        # Either the claim loop hits WRONGPASS and ends, or LoginKeeper sees revocation and drains.
        _wait_until(lambda: not worker.is_running, timeout=8.0)
    finally:
        with contextlib.suppress(FerricStoreError):
            worker.close()
        worker_client.close()


@pytest.mark.skipif(IS_HTTP, reason="push subscriptions require native TCP transport")
def test_push_subscription_self_renews_past_ttl_and_drains_at_max(admin: FlowClient) -> None:
    suffix = uuid.uuid4().hex[:10]
    tenant = f"push-{suffix}"
    flow_type = f"mail-push-{suffix}"

    login = admin.issue_temporary_login(
        ttl_seconds=2,
        max_seconds=6,
        name=f"psync-{suffix}",
        types=[flow_type],
        rules=[f"~{tenant}:*", "+@worker"],
    )
    events: list[LoginExpiringEvent] = []
    client = FlowClient.from_url(URL, **_login_options(login.username, login.password))
    try:
        with client.open_push_subscription(
            flow_type,
            worker="pw1",
            initial_credits=4,
            lease_ms=10_000,
            partition_key=f"{tenant}:1",
            on_login_expiring=events.append,
        ) as jobs:
            time.sleep(3.2)
            admin.create(
                f"push-after-ttl-{suffix}",
                type=flow_type,
                partition_key=f"{tenant}:1",
                payload=b"pushed",
            )
            batch = jobs.recv(timeout=5.0)
            assert batch and batch[0].id == f"push-after-ttl-{suffix}"
            job = batch[0]
            client.complete(
                job.id,
                lease_token=job.lease_token,
                fencing_token=job.fencing_token,
                partition_key=job.partition_key,
            )
            _wait_until(lambda: len(events) == 1, timeout=10.0)
            assert events[0].reason == "max_lifetime_reached"
            assert jobs.closed is True
    finally:
        client.close()
        admin.revoke_temporary_logins(login.username)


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


@pytest.mark.skipif(
    IS_HTTP or not os.environ.get("FERRICSTORE_BINARY"),
    reason="3-node cluster test requires FERRICSTORE_BINARY on native TCP run",
)
def test_three_node_cluster_issue_renew_revoke_across_followers(tmp_path: Path) -> None:
    binary = os.environ["FERRICSTORE_BINARY"]
    p1, p2, p3, pp1, pp2, pp3 = _free_ports(6)
    node_specs = {1: (p1, pp1), 2: (p2, pp2), 3: (p3, pp3)}
    nodes_arg = f"127.0.0.1:{p1}:{pp1},127.0.0.1:{p2}:{pp2},127.0.0.1:{p3}:{pp3}"
    procs: list[subprocess.Popen[str]] = []
    try:
        for node_id, (port, peer_port) in node_specs.items():
            data_dir = tmp_path / f"node-{node_id}"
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
            assert ready.startswith("READY "), f"node {node_id} failed: {ready}"
            procs.append(proc)

        # Wait until cluster topology is ready.
        urls = [f"ferric://127.0.0.1:{p}" for p in (p1, p2, p3)]
        deadline = time.monotonic() + 45.0
        topo_admin: FlowClient | None = None
        while time.monotonic() < deadline:
            try:
                topo_admin = FlowClient.from_urls(urls, endpoint_policy="any", timeout=2.0)
                break
            except Exception:
                time.sleep(0.2)
        assert topo_admin is not None

        # Connect directly to each individual node to test issuing/renewing/revoking on ANY member!
        node1 = FlowClient.from_url(urls[0], timeout=5.0)
        node2 = FlowClient.from_url(urls[1], timeout=5.0)
        node3 = FlowClient.from_url(urls[2], timeout=5.0)
        try:
            # Verify an unfinalized cluster raises a clear non-retryable format-level error,
            # then finalize the cluster upgrade to format level 4.
            try:
                node2.issue_temporary_login(
                    ttl_seconds=5,
                    name="precheck",
                    rules=["~acme:*", "+@worker"],
                )
            except FerricStoreError as exc:
                assert "CLUSTER.UPGRADE FINALIZE" in str(exc)
                assert exc.retryable is False
                node1.command("CLUSTER.UPGRADE", "FINALIZE")

            # Issue on node 2 (often a follower), verify self-renewal via topology pool across
            # all nodes, and revoke on node 3!
            login = node2.issue_temporary_login(
                ttl_seconds=2,
                max_seconds=7,
                name="clusterw",
                types=["mail"],
                rules=["~acme:*", "+@worker"],
            )
            worker_urls = [
                f"ferric://{login.username}:{login.password}@127.0.0.1:{p}" for p in (p1, p2, p3)
            ]
            # Wait briefly for Raft replication of ACL record across cluster.
            worker_client: FlowClient | None = None
            auth_deadline = time.monotonic() + 10.0
            while time.monotonic() < auth_deadline:
                try:
                    worker_client = FlowClient.from_urls(
                        worker_urls, endpoint_policy="any", timeout=2.0
                    )
                    break
                except Exception:
                    time.sleep(0.1)
            assert worker_client is not None

            events: list[LoginExpiringEvent] = []
            handled: list[str] = []
            worker = QueueFlowWorker(
                worker_client,
                type="mail",
                partition_key="acme:1",
                claim_payload=True,
                idle_sleep_s=0.05,
                on_login_expiring=events.append,
            )
            try:
                worker.start(lambda job: handled.append(job.id) or b"ok")
                time.sleep(3.2)
                topo_admin.create(
                    "cluster-job-1", type="mail", partition_key="acme:1", payload=b"ok"
                )
                _wait_until(lambda: "cluster-job-1" in handled, timeout=10.0)
                # Verify direct renew works on node 1 and revoke works on node 3!
                renewed = node1.renew_temporary_login(login.username, ttl_seconds=10)
                assert renewed.username == login.username
                assert node3.revoke_temporary_logins(login.username) == 1
            finally:
                with contextlib.suppress(FerricStoreError):
                    worker.close()
                worker_client.close()
        finally:
            node1.close()
            node2.close()
            node3.close()
            topo_admin.close()
    finally:
        for proc in procs:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
