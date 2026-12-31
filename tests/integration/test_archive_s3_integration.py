"""Live MinIO / S3 Flow archive integration tests (ADR-068, ferricstore2 v0.2.18+).

Gated on ``FERRICSTORE_ARCHIVE_TEST_ENDPOINT`` (e.g. ``http://127.0.0.1:55934``).
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import time
import uuid
from collections.abc import Iterator
from pathlib import Path

import pytest

from ferricstore import (
    AsyncFlowClient,
    FlowAlreadyExistsError,
    FlowClient,
    FlowNotFoundError,
    JsonCodec,
)

_ROOT = Path(__file__).resolve().parents[2]
ARCHIVE_ENDPOINT = os.environ.get("FERRICSTORE_ARCHIVE_TEST_ENDPOINT")
ARCHIVE_BUCKET = os.environ.get("FERRICSTORE_ARCHIVE_TEST_BUCKET", "sdk-python")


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


def _stop_node(proc: subprocess.Popen[str]) -> None:
    if proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=10)


pytestmark = pytest.mark.skipif(
    not ARCHIVE_ENDPOINT,
    reason="set FERRICSTORE_ARCHIVE_TEST_ENDPOINT to run live S3 Flow archive tests",
)


@pytest.fixture
def archive_server_url(tmp_path: Path) -> Iterator[str]:
    binary = _binary()
    data_dir = tmp_path / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    prefix = f"test-{uuid.uuid4().hex[:12]}"

    env = os.environ.copy()
    env.pop("FERRICSTORE_BINARY", None)
    env.pop("FERRICSTORE_HTTP_COMPACT", None)
    env.update(
        {
            "AWS_ENDPOINT_URL": str(ARCHIVE_ENDPOINT),
            "AWS_ALLOW_HTTP": os.environ.get("AWS_ALLOW_HTTP", "true"),
            "AWS_REGION": os.environ.get("AWS_REGION", "us-east-1"),
            "AWS_ACCESS_KEY_ID": os.environ.get("AWS_ACCESS_KEY_ID", "minioadmin"),
            "AWS_SECRET_ACCESS_KEY": os.environ.get("AWS_SECRET_ACCESS_KEY", "minioadmin"),
            "FERRICSTORE_ARCHIVE_URL": f"s3://{ARCHIVE_BUCKET}/{prefix}",
            "FERRICSTORE_ARCHIVE_CLASSES": "audit",
            "FERRICSTORE_ARCHIVE_MAX_WAIT_MS": "1000",
        }
    )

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
            "2",
            "--client-clock",
            "true",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    assert proc.stdout is not None
    ready = ""
    deadline = time.monotonic() + 30.0
    while time.monotonic() < deadline:
        line = proc.stdout.readline().strip()
        if line.startswith("READY "):
            ready = line
            break
        if proc.poll() is not None:
            break
    if not ready:
        stderr = proc.stderr.read() if proc.stderr is not None else ""
        _stop_node(proc)
        raise AssertionError(f"ferricstore2 with S3 archive failed to start: stderr={stderr!r}")

    port = ""
    for part in ready.split():
        if part.startswith("port="):
            port = part.split("=", 1)[1]
            break
    assert port, f"could not parse port from READY line: {ready!r}"

    try:
        yield f"ferric://127.0.0.1:{port}"
    finally:
        _stop_node(proc)


def _wait_archived(
    client: FlowClient,
    flow_id: str,
    partition_key: str,
    timeout_s: float = 20.0,
) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if (
            client.get(flow_id, partition_key=partition_key) is None
            and client.archive_get(flow_id, partition_key=partition_key) is not None
        ):
            return
        time.sleep(0.2)
    raise AssertionError(f"Flow {flow_id!r} was not archived within {timeout_s}s")


def test_live_s3_archive_sync_and_async_end_to_end(archive_server_url: str) -> None:
    asyncio.run(_run_live_s3_archive_test(archive_server_url))


async def _run_live_s3_archive_test(archive_server_url: str) -> None:
    codec = JsonCodec()
    sync_client = FlowClient.from_url(archive_server_url, codec=codec, timeout=15.0)
    async_client = AsyncFlowClient.from_url(archive_server_url, codec=codec, timeout=15.0)

    try:
        # 1. Status shows configured archive with "audit" class.
        init_status = sync_client.archive_status()
        assert init_status.configured is True
        assert init_status.last_error is None
        assert any(cls.archive_class == "audit" for cls in init_status.classes)

        # 2. Configure type policy with archive="audit" and short retention, verify preservation!
        flow_type = f"invoice-{uuid.uuid4().hex[:8]}"
        p1 = sync_client.install_policy(flow_type, retention_ttl_ms=50, archive="audit")
        assert p1.archive == "audit"

        # Unrelated update MUST NOT wipe archive!
        p2 = sync_client.install_policy(flow_type, max_releases=50)
        assert p2.archive == "audit"
        assert sync_client.policy_get(flow_type).archive == "audit"

        # 3. Create & finish 2 Flows (one restored later, one left archived-only).
        sync_client.run_steps_many(
            [{"id": "inv-1", "partition_key": "acme"}, {"id": "inv-2", "partition_key": "acme"}],
            type=flow_type,
            states=["draft", "sent"],
            worker="billing",
            payload={"books": 3},
            result={"paid": True},
            retention_ttl_ms=50,
        )

        # 4. Wait until both leave the live node and land in MinIO S3 archive packs.
        _wait_archived(sync_client, "inv-1", "acme")
        _wait_archived(sync_client, "inv-2", "acme")

        # FLOW.GET MUST NEVER auto-fall-back to archive!
        assert sync_client.get("inv-1", partition_key="acme") is None
        assert await async_client.get("inv-2", partition_key="acme") is None

        # 5. archive_status(objects=True) reports committed packs & bucket objects.
        status_with_objs = sync_client.archive_status(objects=True)
        assert status_with_objs.configured is True
        assert status_with_objs.objects is not None and len(status_with_objs.objects) >= 2
        audit_cls = next(c for c in status_with_objs.classes if c.archive_class == "audit")
        assert audit_cls.packs >= 1 and audit_cls.flows >= 2

        astatus = await async_client.archive_status(objects=True)
        assert astatus.configured is True and astatus.objects is not None

        # 6. archive_get decodes JSON payload/result + history + archive location (sync & async).
        arch1 = sync_client.archive_get("inv-1", partition_key="acme", history=10)
        assert arch1 is not None
        assert arch1.id == "inv-1"
        assert arch1.state == "completed"
        assert arch1.payload == {"books": 3}
        assert arch1.result == {"paid": True}
        assert arch1.archive.archive_class == "audit"
        assert arch1.archive.pack
        assert arch1.history is not None and len(arch1.history) >= 1
        assert sync_client.archive_get("inv-missing", partition_key="acme") is None

        arch2 = await async_client.archive_get("inv-2", partition_key="acme", history=5)
        assert arch2 is not None
        assert arch2.payload == {"books": 3}
        assert arch2.result == {"paid": True}
        assert arch2.history is not None and len(arch2.history) >= 1
        assert await async_client.archive_get("inv-missing", partition_key="acme") is None

        # 7. archive_list & iter_archive_list / aiter_archive_list across pages (limit=1).
        first_page = sync_client.archive_list(flow_type, partition_key="acme", limit=1)
        assert len(first_page.flows) == 1
        sync_ids = [
            item.id
            for item in sync_client.iter_archive_list(flow_type, partition_key="acme", limit=1)
        ]
        assert set(sync_ids) == {"inv-1", "inv-2"}
        assert len(sync_ids) == 2

        async_ids = [
            item.id
            async for item in async_client.aiter_archive_list(
                flow_type, partition_key="acme", limit=1
            )
        ]
        assert set(async_ids) == {"inv-1", "inv-2"}
        assert len(async_ids) == 2

        # 8. archive_restore brings inv-1 back onto node + classifies already-exists / not-found.
        restored = sync_client.archive_restore(
            "inv-1", partition_key="acme", retention_ttl_ms=60_000
        )
        assert restored.id == "inv-1"
        assert restored.state == "completed"
        assert restored.archive.archive_class == "audit"
        live = sync_client.get("inv-1", partition_key="acme", payload=True)
        assert live is not None
        assert live.payload == {"books": 3}
        assert live.result == {"paid": True}

        with pytest.raises(FlowAlreadyExistsError):
            sync_client.archive_restore("inv-1", partition_key="acme")
        with pytest.raises(FlowNotFoundError):
            sync_client.archive_restore("inv-missing", partition_key="acme")

        # Async restore error classification too
        with pytest.raises(FlowAlreadyExistsError):
            await async_client.archive_restore("inv-1", partition_key="acme")
        with pytest.raises(FlowNotFoundError):
            await async_client.archive_restore("inv-missing", partition_key="acme")

        # 9. archive_erase removes Flows from packs (sync for inv-1 with node="finished",
        # async for inv-2 with node=None) and second erase is idempotent with zeros.
        erased1 = sync_client.archive_erase("inv-1", partition_key="acme")
        assert erased1.flows == 1
        assert erased1.packs == 1
        assert erased1.node == "finished"
        assert sync_client.archive_get("inv-1", partition_key="acme") is None
        erased1_again = sync_client.archive_erase("inv-1", partition_key="acme")
        assert erased1_again.flows == 0 and erased1_again.packs == 0

        erased2 = await async_client.archive_erase("inv-2", partition_key="acme")
        assert erased2.flows == 1
        assert erased2.packs == 1
        assert erased2.node is None
        assert await async_client.archive_get("inv-2", partition_key="acme") is None
        erased2_again = await async_client.archive_erase("inv-2", partition_key="acme")
        assert erased2_again.flows == 0 and erased2_again.packs == 0

        # 10. Explicit archive=None clears archiving on the policy.
        p_cleared = await async_client.install_policy(flow_type, archive=None)
        assert p_cleared.archive is None
        assert (await async_client.policy_get(flow_type)).archive is None
    finally:
        await async_client.close()
        sync_client.close()
